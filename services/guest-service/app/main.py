from __future__ import annotations

import json
from contextlib import asynccontextmanager
from uuid import UUID, uuid4

from fastapi import Depends, FastAPI, HTTPException, Request, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.database import AsyncSessionLocal, get_db_session, set_tenant_rls_context
from vorvik_shared.domain import write_outbox_event
from vorvik_shared.entitlements import require_feature
import importlib.util
import sys
from pathlib import Path

from vorvik_shared.observability import setup_observability
from vorvik_shared.phase2_schema import ensure_phase2_schema
from vorvik_shared.phase9_schema import ensure_phase9_schema
from vorvik_shared.phase10_schema import ensure_phase10_schema
from vorvik_shared.phase12c_schema import ensure_phase12c_schema
from vorvik_shared.security import TenantContext, require_auth, require_permission
from vorvik_shared.vision_ai import extract_identity_document

_rep_spec = importlib.util.spec_from_file_location(
    "vorvik_guest_reputation", Path(__file__).resolve().parent / "reputation.py"
)
assert _rep_spec is not None and _rep_spec.loader is not None
_rep_mod = importlib.util.module_from_spec(_rep_spec)
sys.modules["vorvik_guest_reputation"] = _rep_mod
_rep_spec.loader.exec_module(_rep_mod)
reputation_router = _rep_mod.router

_dp_spec = importlib.util.spec_from_file_location(
    "vorvik_guest_dining_pulse", Path(__file__).resolve().parent / "dining_pulse.py"
)
assert _dp_spec is not None and _dp_spec.loader is not None
_dp_mod = importlib.util.module_from_spec(_dp_spec)
sys.modules["vorvik_guest_dining_pulse"] = _dp_mod
_dp_spec.loader.exec_module(_dp_mod)
dining_pulse_router = _dp_mod.router


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    return forwarded or (request.client.host if request.client else "unknown")


async def init_guest_schema() -> None:
    async with AsyncSessionLocal() as session:
        await session.execute(
            text(
                """
                CREATE TABLE IF NOT EXISTS gst.guests (
                    id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                    organization_id UUID NOT NULL,
                    code            VARCHAR(32) NOT NULL UNIQUE,
                    initials        VARCHAR(8) NOT NULL,
                    full_name       VARCHAR(160) NOT NULL,
                    tier            VARCHAR(32) NOT NULL DEFAULT 'First-Time',
                    location        VARCHAR(160) NOT NULL,
                    status          VARCHAR(32) NOT NULL DEFAULT 'Upcoming',
                    email           VARCHAR(255) NOT NULL,
                    phone           VARCHAR(64) NOT NULL,
                    stays           INT NOT NULL DEFAULT 1,
                    last_visit      VARCHAR(64) NOT NULL DEFAULT '',
                    lifetime_spend  NUMERIC(12, 2) NOT NULL DEFAULT 0,
                    preferences     JSONB NOT NULL DEFAULT '[]'::jsonb,
                    staff_note      TEXT NOT NULL DEFAULT '',
                    recent_stays    JSONB NOT NULL DEFAULT '[]'::jsonb,
                    consent_source  VARCHAR(64),
                    consent_at      TIMESTAMPTZ,
                    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
                """
            )
        )
        await ensure_phase2_schema(session)
        await ensure_phase9_schema(session)
        await ensure_phase10_schema(session)
        await session.commit()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    try:
        await init_guest_schema()
    except Exception:
        pass
    yield


app = FastAPI(title="VORWIK Guest CRM & Reputation Intelligence Service", version="2.2.0", lifespan=lifespan)
setup_observability(app, "guest-service")
app.include_router(reputation_router)
app.include_router(dining_pulse_router)

_gst_schema_ready = False


@app.middleware("http")
async def _ensure_gst_schema_once(request: Request, call_next):
    global _gst_schema_ready
    if not _gst_schema_ready and request.url.path != "/health":
        try:
            await init_guest_schema()
            _gst_schema_ready = True
        except Exception:
            pass
    return await call_next(request)


class CreateGuestRequest(BaseModel):
    name: str = Field(min_length=2, max_length=160)
    email: str = "guest@example.com"
    phone: str = ""
    city: str = ""
    tier: str = "First-Time"
    idType: str = ""
    idNumber: str = ""
    nationality: str = ""
    address: str = ""
    vipFlag: bool = False
    doNotRent: bool = False
    dnrReason: str = ""


class UpdateGuestComplianceRequest(BaseModel):
    idType: str | None = None
    idNumber: str | None = None
    nationality: str | None = None
    address: str | None = None
    vipFlag: bool | None = None
    doNotRent: bool | None = None
    dnrReason: str | None = None
    staffNote: str | None = None


class GuestIdOcrRequest(BaseModel):
    imageBase64: str | None = Field(default=None, max_length=8_500_000)
    mimeType: str = Field(default="image/jpeg", max_length=64)
    rawText: str = Field(default="", max_length=4000)


@app.get("/health")
async def health():
    return {"service": "guest-service", "status": "ok"}


@app.post("/api/v1/guests/ocr-id")
async def ocr_guest_identity(
    body: GuestIdOcrRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("guests:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Privacy-first AI Passport / National ID OCR for check-in (raw image is never persisted)."""
    await require_feature(session, str(ctx.organization_id), "ai_passport_ocr")
    if not body.imageBase64 and not body.rawText.strip():
        raise HTTPException(status_code=400, detail="Upload an ID/Passport photo or provide document text.")
    try:
        result = await extract_identity_document(
            image_base64=body.imageBase64,
            mime_type=body.mimeType,
            raw_text=body.rawText,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    await set_tenant_rls_context(session, ctx.organization_id)
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        action="guest.id_ocr_scanned",
        entity_ref=f"guest_ocr:{ctx.organization_id}",
        ip_address=_client_ip(request),
        metadata={"provider": result.get("provider"), "idType": result.get("idType"), "confidence": result.get("confidence")},
    )
    await session.commit()
    return result


@app.get("/api/v1/guests")
async def list_guests(
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT code, initials, full_name, tier, location, status, email, phone,
                       stays, last_visit, lifetime_spend, preferences, staff_note, recent_stays,
                       id_type, id_number, nationality, address, vip_flag, do_not_rent, dnr_reason
                FROM gst.guests
                WHERE organization_id = :org_id
                ORDER BY created_at DESC
                """
            ),
            {"org_id": ctx.organization_id},
        )
    ).mappings().all()
    return [
        {
            "id": r["code"],
            "initials": r["initials"],
            "name": r["full_name"],
            "tier": r["tier"],
            "location": r["location"],
            "status": r["status"],
            "email": r["email"],
            "phone": r["phone"],
            "stays": r["stays"],
            "lastVisit": r["last_visit"],
            "lifetimeSpend": float(r["lifetime_spend"]),
            "preferences": r["preferences"] or [],
            "staffNote": r["staff_note"] or "",
            "recentStays": r["recent_stays"] or [],
            "idType": r["id_type"] or "",
            "idNumber": r["id_number"] or "",
            "nationality": r["nationality"] or "",
            "address": r["address"] or "",
            "vipFlag": bool(r["vip_flag"]) or r["tier"] == "VIP",
            "doNotRent": bool(r["do_not_rent"]),
            "dnrReason": r["dnr_reason"] or "",
        }
        for r in rows
    ]


@app.post("/api/v1/guests", status_code=status.HTTP_201_CREATED)
async def create_guest(
    body: CreateGuestRequest,
    ctx: TenantContext = Depends(require_permission("guests:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    count = (await session.execute(text("SELECT COUNT(*) FROM gst.guests"))).scalar() or 0
    code = f"G-{count + 101:04d}"
    guest_id = str(uuid4())
    initials = "".join(p[0].upper() for p in body.name.strip().split()[:2]) or "GS"
    loc = f"{body.city or 'Direct'} · {body.tier}"

    await session.execute(
        text(
            """
            INSERT INTO gst.guests (
                id, organization_id, code, initials, full_name, tier, location,
                status, email, phone, preferences, staff_note, recent_stays,
                id_type, id_number, nationality, address, vip_flag, do_not_rent, dnr_reason
            )
            VALUES (
                :id, :org, :code, :init, :fn, :tier, :loc, 'Upcoming', :em, :ph,
                '[]'::jsonb, '', '[]'::jsonb,
                :idt, :idn, :nat, :addr, :vip, :dnr, :dnr_r
            )
            """
        ),
        {
            "id": guest_id,
            "org": ctx.organization_id,
            "code": code,
            "init": initials,
            "fn": body.name.strip(),
            "tier": body.tier,
            "loc": loc,
            "em": body.email.strip(),
            "ph": body.phone.strip(),
            "idt": body.idType.strip(),
            "idn": body.idNumber.strip(),
            "nat": body.nationality.strip(),
            "addr": body.address.strip(),
            "vip": body.vipFlag or body.tier == "VIP",
            "dnr": body.doNotRent,
            "dnr_r": body.dnrReason.strip(),
        },
    )
    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=None,
        aggregate_type="guest",
        aggregate_id=UUID(guest_id),
        event_type="guest.created",
        payload={"code": code, "name": body.name.strip()},
    )
    await session.commit()
    return {
        "id": code,
        "initials": initials,
        "name": body.name.strip(),
        "tier": body.tier,
        "location": loc,
        "status": "Upcoming",
        "email": body.email.strip(),
        "phone": body.phone.strip(),
        "stays": 1,
        "lastVisit": "",
        "lifetimeSpend": 0.0,
        "preferences": [],
        "staffNote": "",
        "recentStays": [],
        "idType": body.idType.strip(),
        "idNumber": body.idNumber.strip(),
        "nationality": body.nationality.strip(),
        "address": body.address.strip(),
        "vipFlag": body.vipFlag or body.tier == "VIP",
        "doNotRent": body.doNotRent,
        "dnrReason": body.dnrReason.strip(),
    }


@app.patch("/api/v1/guests/{code}")
async def update_guest_compliance(
    code: str,
    body: UpdateGuestComplianceRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("guests:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text(
                """
                UPDATE gst.guests
                SET id_type = COALESCE(:idt, id_type),
                    id_number = COALESCE(:idn, id_number),
                    nationality = COALESCE(:nat, nationality),
                    address = COALESCE(:addr, address),
                    vip_flag = COALESCE(:vip, vip_flag),
                    tier = CASE WHEN :vip = TRUE THEN 'VIP' ELSE tier END,
                    do_not_rent = COALESCE(:dnr, do_not_rent),
                    dnr_reason = COALESCE(:dnr_r, dnr_reason),
                    staff_note = COALESCE(:note, staff_note)
                WHERE organization_id = :org AND code = :code
                RETURNING code, full_name, vip_flag, do_not_rent, dnr_reason, id_type, id_number, nationality
                """
            ),
            {
                "idt": body.idType,
                "idn": body.idNumber,
                "nat": body.nationality,
                "addr": body.address,
                "vip": body.vipFlag,
                "dnr": body.doNotRent,
                "dnr_r": body.dnrReason,
                "note": body.staffNote,
                "org": ctx.organization_id,
                "code": code,
            },
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Guest not found")

    if body.doNotRent is not None:
        await record_audit_log(
            session,
            organization_id=ctx.organization_id,
            actor_id=ctx.user_id,
            actor_email=ctx.email,
            actor_role=ctx.role,
            action="guest.dnr_updated",
            entity_ref=code,
            metadata={"doNotRent": bool(row["do_not_rent"]), "guest": row["full_name"]},
            reason=row["dnr_reason"] or "",
            ip_address=_client_ip(request),
        )
    await session.commit()
    return {
        "id": row["code"],
        "name": row["full_name"],
        "vipFlag": bool(row["vip_flag"]),
        "doNotRent": bool(row["do_not_rent"]),
        "dnrReason": row["dnr_reason"] or "",
        "idType": row["id_type"] or "",
        "idNumber": row["id_number"] or "",
        "nationality": row["nationality"] or "",
    }


# ---------------------------------------------------------------------------
# Phase 12C: Duplicate Guest Detection & Profile Merge
# ---------------------------------------------------------------------------
class MergeGuestsRequest(BaseModel):
    primaryGuestCode: str = Field(min_length=2, max_length=32)
    duplicateGuestCode: str = Field(min_length=2, max_length=32)


def _norm_phone(p: str) -> str:
    return "".join(ch for ch in (p or "") if ch.isdigit())[-9:]


@app.get("/api/v1/guests/duplicates")
async def detect_duplicate_guests(
    ctx: TenantContext = Depends(require_permission("guests:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12c_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT code, full_name, email, phone, stays, lifetime_spend, tier, created_at
                FROM gst.guests
                WHERE organization_id = :org
                ORDER BY created_at ASC
                """
            ),
            {"org": ctx.organization_id},
        )
    ).mappings().all()

    guests = [dict(r) for r in rows]
    pairs = []
    seen: set[tuple[str, str]] = set()
    for i in range(len(guests)):
        a = guests[i]
        for j in range(i + 1, len(guests)):
            b = guests[j]
            reasons = []
            em_a = (a["email"] or "").strip().lower()
            em_b = (b["email"] or "").strip().lower()
            if em_a and em_b and em_a == em_b and not em_a.endswith("@example.com") and em_a != "guest@example.com":
                reasons.append("Same Email")
            ph_a = _norm_phone(a["phone"] or "")
            ph_b = _norm_phone(b["phone"] or "")
            if len(ph_a) >= 7 and ph_a == ph_b:
                reasons.append("Same Phone")
            nm_a = " ".join((a["full_name"] or "").lower().split())
            nm_b = " ".join((b["full_name"] or "").lower().split())
            if nm_a and nm_a == nm_b:
                reasons.append("Exact Name Match")
            if reasons:
                key = tuple(sorted((a["code"], b["code"])))
                if key not in seen:
                    seen.add(key)
                    pairs.append(
                        {
                            "reason": " · ".join(reasons),
                            "primary": {
                                "id": a["code"],
                                "name": a["full_name"],
                                "email": a["email"],
                                "phone": a["phone"],
                                "stays": int(a["stays"] or 0),
                                "lifetimeSpend": float(a["lifetime_spend"] or 0),
                            },
                            "duplicate": {
                                "id": b["code"],
                                "name": b["full_name"],
                                "email": b["email"],
                                "phone": b["phone"],
                                "stays": int(b["stays"] or 0),
                                "lifetimeSpend": float(b["lifetime_spend"] or 0),
                            },
                        }
                    )
    return {"count": len(pairs), "pairs": pairs}


@app.post("/api/v1/guests/merge")
async def merge_guest_profiles(
    body: MergeGuestsRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("guests:write")),
    session: AsyncSession = Depends(get_db_session),
):
    if body.primaryGuestCode.strip() == body.duplicateGuestCode.strip():
        raise HTTPException(status_code=422, detail="Primary and duplicate guest codes must differ")

    await ensure_phase12c_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)

    pri = (
        await session.execute(
            text("SELECT * FROM gst.guests WHERE organization_id = :org AND code = :c FOR UPDATE"),
            {"org": ctx.organization_id, "c": body.primaryGuestCode.strip()},
        )
    ).mappings().first()
    dup = (
        await session.execute(
            text("SELECT * FROM gst.guests WHERE organization_id = :org AND code = :c FOR UPDATE"),
            {"org": ctx.organization_id, "c": body.duplicateGuestCode.strip()},
        )
    ).mappings().first()
    if not pri or not dup:
        raise HTTPException(status_code=404, detail="Primary or duplicate guest profile not found")

    merged_stays = int(pri["stays"] or 0) + int(dup["stays"] or 0)
    merged_spend = round(float(pri["lifetime_spend"] or 0) + float(dup["lifetime_spend"] or 0), 2)
    merged_prefs = list(dict.fromkeys(list(pri["preferences"] or []) + list(dup["preferences"] or [])))
    merged_recent = list(pri["recent_stays"] or []) + list(dup["recent_stays"] or [])
    merged_vip = bool(pri["vip_flag"]) or bool(dup["vip_flag"]) or pri["tier"] == "VIP" or dup["tier"] == "VIP"
    merged_dnr = bool(pri["do_not_rent"]) or bool(dup["do_not_rent"])
    merged_dnr_r = pri["dnr_reason"] or dup["dnr_reason"] or ""
    merged_tier = "VIP" if merged_vip else ("Returning" if merged_stays >= 2 else pri["tier"])
    merged_note = " | ".join(x for x in [pri["staff_note"], dup["staff_note"]] if x and x.strip())

    await session.execute(
        text(
            """
            UPDATE gst.guests
            SET email = CASE WHEN (email = '' OR email = 'guest@example.com') AND :dup_em <> '' THEN :dup_em ELSE email END,
                phone = CASE WHEN phone = '' AND :dup_ph <> '' THEN :dup_ph ELSE phone END,
                id_type = CASE WHEN COALESCE(id_type, '') = '' THEN COALESCE(:dup_idt, '') ELSE id_type END,
                id_number = CASE WHEN COALESCE(id_number, '') = '' THEN COALESCE(:dup_idn, '') ELSE id_number END,
                nationality = CASE WHEN COALESCE(nationality, '') = '' THEN COALESCE(:dup_nat, '') ELSE nationality END,
                address = CASE WHEN COALESCE(address, '') = '' THEN COALESCE(:dup_addr, '') ELSE address END,
                stays = :stays,
                lifetime_spend = :spend,
                preferences = CAST(:prefs AS jsonb),
                recent_stays = CAST(:recent AS jsonb),
                vip_flag = :vip,
                tier = :tier,
                do_not_rent = :dnr,
                dnr_reason = :dnr_r,
                staff_note = :note
            WHERE id = :pid AND organization_id = :org
            """
        ),
        {
            "dup_em": dup["email"] or "",
            "dup_ph": dup["phone"] or "",
            "dup_idt": dup["id_type"] or "",
            "dup_idn": dup["id_number"] or "",
            "dup_nat": dup["nationality"] or "",
            "dup_addr": dup["address"] or "",
            "stays": merged_stays,
            "spend": merged_spend,
            "prefs": json.dumps(merged_prefs),
            "recent": json.dumps(merged_recent[:25]),
            "vip": merged_vip,
            "tier": merged_tier,
            "dnr": merged_dnr,
            "dnr_r": merged_dnr_r,
            "note": merged_note,
            "pid": str(pri["id"]),
            "org": ctx.organization_id,
        },
    )
    await session.execute(
        text("DELETE FROM gst.guests WHERE id = :did AND organization_id = :org"),
        {"did": str(dup["id"]), "org": ctx.organization_id},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        action="guest.merged",
        entity_ref=f"{pri['code']}<-{dup['code']}",
        metadata={"mergedStays": merged_stays, "mergedSpend": merged_spend, "removedGuest": dup["full_name"]},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {
        "primaryGuestCode": pri["code"],
        "removedGuestCode": dup["code"],
        "stays": merged_stays,
        "lifetimeSpend": merged_spend,
        "tier": merged_tier,
    }
