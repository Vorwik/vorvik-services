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
import importlib.util
import sys
from pathlib import Path

from vorvik_shared.observability import setup_observability
from vorvik_shared.phase2_schema import ensure_phase2_schema
from vorvik_shared.phase9_schema import ensure_phase9_schema
from vorvik_shared.phase10_schema import ensure_phase10_schema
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
    imageBase64: str | None = None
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
    if not body.imageBase64 and not body.rawText.strip():
        raise HTTPException(status_code=400, detail="Upload an ID/Passport photo or provide document text.")
    result = await extract_identity_document(
        image_base64=body.imageBase64,
        mime_type=body.mimeType,
        raw_text=body.rawText,
    )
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
