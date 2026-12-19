from __future__ import annotations

import importlib.util
import json
import sys
from contextlib import asynccontextmanager
from datetime import date
from pathlib import Path
from typing import Any, Literal
from uuid import UUID, uuid4

from fastapi import Depends, FastAPI, HTTPException, Query, Request, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.database import AsyncSessionLocal, get_db_session, set_tenant_rls_context
from vorvik_shared.domain import write_outbox_event
from vorvik_shared.entitlements import require_feature
from vorvik_shared.observability import setup_observability
from vorvik_shared.phase2_schema import ensure_phase2_schema
from vorvik_shared.phase9_schema import ensure_phase9_schema
from vorvik_shared.phase10_schema import ensure_phase10_schema
from vorvik_shared.phase12c_schema import ensure_phase12c_schema
from vorvik_shared.phase25_b6_schema import ensure_phase25_b6_schema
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


def _norm_phone(p: str) -> str:
    return "".join(ch for ch in (p or "") if ch.isdigit())[-9:]


def _norm_id(v: str) -> str:
    return "".join(ch for ch in (v or "").upper() if ch.isalnum())


def _parse_dob(val: str | None) -> date | None:
    if not val or not val.strip():
        return None
    try:
        return date.fromisoformat(val.strip()[:10])
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="Invalid dateOfBirth format (YYYY-MM-DD).") from exc


def _serialize_guest_row(r: Any) -> dict[str, Any]:
    dob = r.get("date_of_birth")
    bl_at = r.get("blacklisted_at")
    return {
        "id": r["code"],
        "initials": r["initials"],
        "name": r["full_name"],
        "tier": r["tier"],
        "location": r["location"],
        "status": r["status"],
        "email": r["email"],
        "phone": r["phone"],
        "stays": int(r["stays"] or 0),
        "lastVisit": r["last_visit"] or "",
        "lifetimeSpend": round(float(r["lifetime_spend"] or 0), 2),
        "preferences": list(r["preferences"] or []),
        "staffNote": r["staff_note"] or "",
        "recentStays": list(r["recent_stays"] or []),
        "idType": r.get("id_type") or "",
        "idNumber": r.get("id_number") or "",
        "nationality": r.get("nationality") or "",
        "address": r.get("address") or "",
        "dateOfBirth": dob.isoformat() if isinstance(dob, date) else (str(dob) if dob else ""),
        "gender": r.get("gender") or "",
        "companyName": r.get("company_name") or "",
        "emergencyContact": r.get("emergency_contact") or "",
        "vehiclePlate": r.get("vehicle_plate") or "",
        "marketingOptIn": bool(r.get("marketing_opt_in", False)),
        "vipFlag": bool(r.get("vip_flag")) or r["tier"] == "VIP",
        "doNotRent": bool(r.get("do_not_rent")),
        "dnrReason": r.get("dnr_reason") or "",
        "blacklistedAt": bl_at.isoformat() if hasattr(bl_at, "isoformat") else (str(bl_at) if bl_at else None),
        "blacklistedBy": r.get("blacklisted_by") or "",
    }


async def _load_guest_stay_history(
    session: AsyncSession,
    org_id: str,
    *,
    email: str,
    phone: str,
    id_number: str,
    full_name: str,
) -> list[dict[str, Any]]:
    """Query live reservations across all properties for this guest using email, phone, NIC/passport, or name."""
    em = (email or "").strip().lower()
    if em in ("guest@example.com", "group@guest.local", "dayuse@guest.local", "walkin@guest.local"):
        em = ""
    ph_tail = _norm_phone(phone)
    id_clean = (id_number or "").strip().lower()
    nm_clean = (full_name or "").strip().lower()

    rows = (
        await session.execute(
            text(
                """
                SELECT r.code, r.guest_name, r.email, r.phone, r.room_number, r.room_type,
                       r.check_in_date, r.check_out_date, r.nights, r.nightly_rate,
                       r.tax_amount, r.paid_amount, r.total_amount, r.currency,
                       r.channel, r.booking_status, r.payment_status,
                       COALESCE(r.group_code, '') AS group_code,
                       COALESCE(r.package_code, '') AS package_code,
                       COALESCE(r.special_requests, '') AS special_requests,
                       COALESCE(r.guest_id_number, '') AS guest_id_number,
                       COALESCE(p.name, 'Property') AS property_name
                FROM res.reservations r
                LEFT JOIN prop.properties p ON p.id = r.property_id
                WHERE r.organization_id = :org
                  AND (
                    (:em <> '' AND LOWER(r.email) = :em)
                    OR (:idn <> '' AND LOWER(COALESCE(r.guest_id_number, '')) = :idn)
                    OR (:nm <> '' AND LOWER(r.guest_name) = :nm)
                  )
                ORDER BY r.check_in_date DESC, r.created_at DESC
                LIMIT 100
                """
            ),
            {"org": org_id, "em": em, "idn": id_clean, "nm": nm_clean},
        )
    ).mappings().all()

    history: list[dict[str, Any]] = []
    for s in rows:
        tot = float(s.get("total_amount") or (float(s.get("nightly_rate") or 0) * int(s.get("nights") or 1)))
        paid = float(s.get("paid_amount") or 0)
        ci = s.get("check_in_date")
        co = s.get("check_out_date")
        history.append(
            {
                "code": s["code"],
                "propertyName": s.get("property_name") or "Property",
                "roomNumber": s["room_number"],
                "roomType": s.get("room_type") or "",
                "checkInDate": ci.isoformat() if hasattr(ci, "isoformat") else str(ci or ""),
                "checkOutDate": co.isoformat() if hasattr(co, "isoformat") else str(co or ""),
                "nights": int(s.get("nights") or 1),
                "nightlyRate": round(float(s.get("nightly_rate") or 0), 2),
                "totalAmount": round(tot, 2),
                "paidAmount": round(paid, 2),
                "currency": s.get("currency") or "USD",
                "channel": s.get("channel") or "Direct",
                "bookingStatus": s.get("booking_status") or "Confirmed",
                "paymentStatus": s.get("payment_status") or "Pending",
                "groupCode": s.get("group_code") or "",
                "packageCode": s.get("package_code") or "",
                "specialRequests": s.get("special_requests") or "",
            }
        )
    # Also include normalized phone matches if exact email/id/name yielded none and ph_tail is strong
    if not history and len(ph_tail) >= 7:
        phone_rows = (
            await session.execute(
                text(
                    """
                    SELECT r.code, r.guest_name, r.email, r.phone, r.room_number, r.room_type,
                           r.check_in_date, r.check_out_date, r.nights, r.nightly_rate,
                           r.tax_amount, r.paid_amount, r.total_amount, r.currency,
                           r.channel, r.booking_status, r.payment_status,
                           COALESCE(r.group_code, '') AS group_code,
                           COALESCE(r.package_code, '') AS package_code,
                           COALESCE(r.special_requests, '') AS special_requests,
                           COALESCE(p.name, 'Property') AS property_name
                    FROM res.reservations r
                    LEFT JOIN prop.properties p ON p.id = r.property_id
                    WHERE r.organization_id = :org AND r.phone <> ''
                    ORDER BY r.check_in_date DESC
                    LIMIT 250
                    """
                ),
                {"org": org_id},
            )
        ).mappings().all()
        for s in phone_rows:
            if _norm_phone(s.get("phone") or "") == ph_tail:
                tot = float(s.get("total_amount") or (float(s.get("nightly_rate") or 0) * int(s.get("nights") or 1)))
                ci = s.get("check_in_date")
                co = s.get("check_out_date")
                history.append(
                    {
                        "code": s["code"],
                        "propertyName": s.get("property_name") or "Property",
                        "roomNumber": s["room_number"],
                        "roomType": s.get("room_type") or "",
                        "checkInDate": ci.isoformat() if hasattr(ci, "isoformat") else str(ci or ""),
                        "checkOutDate": co.isoformat() if hasattr(co, "isoformat") else str(co or ""),
                        "nights": int(s.get("nights") or 1),
                        "nightlyRate": round(float(s.get("nightly_rate") or 0), 2),
                        "totalAmount": round(tot, 2),
                        "paidAmount": round(float(s.get("paid_amount") or 0), 2),
                        "currency": s.get("currency") or "USD",
                        "channel": s.get("channel") or "Direct",
                        "bookingStatus": s.get("booking_status") or "Confirmed",
                        "paymentStatus": s.get("payment_status") or "Pending",
                        "groupCode": s.get("group_code") or "",
                        "packageCode": s.get("package_code") or "",
                        "specialRequests": s.get("special_requests") or "",
                    }
                )
    return history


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
        await ensure_phase25_b6_schema(session)
        await session.commit()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    try:
        await init_guest_schema()
    except Exception:
        pass
    yield


app = FastAPI(title="VORWIK Guest CRM & Reputation Intelligence Service", version="2.3.0", lifespan=lifespan)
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


# ---------------------------------------------------------------------------
# Request Models
# ---------------------------------------------------------------------------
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
    dateOfBirth: str = ""
    gender: str = ""
    companyName: str = ""
    emergencyContact: str = ""
    vehiclePlate: str = ""
    marketingOptIn: bool = False
    preferences: list[str] = Field(default_factory=list)
    staffNote: str = ""
    vipFlag: bool = False
    doNotRent: bool = False
    dnrReason: str = ""


class UpdateGuestProfileRequest(BaseModel):
    name: str | None = Field(default=None, min_length=2, max_length=160)
    email: str | None = None
    phone: str | None = None
    city: str | None = None
    tier: str | None = None
    idType: str | None = None
    idNumber: str | None = None
    nationality: str | None = None
    address: str | None = None
    dateOfBirth: str | None = None
    gender: str | None = None
    companyName: str | None = None
    emergencyContact: str | None = None
    vehiclePlate: str | None = None
    marketingOptIn: bool | None = None
    preferences: list[str] | None = None
    vipFlag: bool | None = None
    doNotRent: bool | None = None
    dnrReason: str | None = None
    staffNote: str | None = None


class GuestNoteCreateRequest(BaseModel):
    category: Literal[
        "General",
        "Preference",
        "Housekeeping",
        "F&B / Dietary",
        "VIP Service",
        "Billing",
        "Security / Blacklist",
    ] = "General"
    note: str = Field(min_length=2, max_length=1500)
    isPinned: bool = False


class GuestIdOcrRequest(BaseModel):
    imageBase64: str | None = Field(default=None, max_length=8_500_000)
    mimeType: str = Field(default="image/jpeg", max_length=64)
    rawText: str = Field(default="", max_length=4000)


class MergeGuestsRequest(BaseModel):
    primaryGuestCode: str = Field(min_length=2, max_length=32)
    duplicateGuestCode: str = Field(min_length=2, max_length=32)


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
    search: str | None = Query(default=None),
    tier: str | None = Query(default=None),
    blacklisted: bool | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase25_b6_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT code, initials, full_name, tier, location, status, email, phone,
                       stays, last_visit, lifetime_spend, preferences, staff_note, recent_stays,
                       id_type, id_number, nationality, address, vip_flag, do_not_rent, dnr_reason,
                       date_of_birth, COALESCE(gender, '') AS gender,
                       COALESCE(company_name, '') AS company_name,
                       COALESCE(emergency_contact, '') AS emergency_contact,
                       COALESCE(vehicle_plate, '') AS vehicle_plate,
                       COALESCE(marketing_opt_in, FALSE) AS marketing_opt_in,
                       blacklisted_at, COALESCE(blacklisted_by, '') AS blacklisted_by
                FROM gst.guests
                WHERE organization_id = :org_id
                ORDER BY do_not_rent DESC, vip_flag DESC, created_at DESC
                """
            ),
            {"org_id": ctx.organization_id},
        )
    ).mappings().all()

    q = (search or "").strip().lower()
    tier_f = (tier or "").strip().lower()
    out = []
    for r in rows:
        item = _serialize_guest_row(r)
        if blacklisted is not None and item["doNotRent"] != blacklisted:
            continue
        if tier_f and tier_f != "all":
            if tier_f == "blacklisted" and not item["doNotRent"]:
                continue
            elif tier_f != "blacklisted" and item["tier"].lower() != tier_f:
                continue
        if q:
            hay = " ".join(
                [
                    item["id"],
                    item["name"],
                    item["email"],
                    item["phone"],
                    item["idNumber"],
                    item["nationality"],
                    item["address"],
                    item["companyName"],
                    item["location"],
                ]
            ).lower()
            if q not in hay:
                continue
        out.append(item)
    return out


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
                SELECT code, full_name, email, phone, COALESCE(id_number, '') AS id_number,
                       stays, lifetime_spend, tier, created_at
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
            id_a = _norm_id(a.get("id_number") or "")
            id_b = _norm_id(b.get("id_number") or "")
            if len(id_a) >= 5 and id_a == id_b:
                reasons.append("Same NIC / Passport")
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
                                "idNumber": a.get("id_number") or "",
                                "stays": int(a["stays"] or 0),
                                "lifetimeSpend": float(a["lifetime_spend"] or 0),
                            },
                            "duplicate": {
                                "id": b["code"],
                                "name": b["full_name"],
                                "email": b["email"],
                                "phone": b["phone"],
                                "idNumber": b.get("id_number") or "",
                                "stays": int(b["stays"] or 0),
                                "lifetimeSpend": float(b["lifetime_spend"] or 0),
                            },
                        }
                    )
    return {"count": len(pairs), "pairs": pairs}


@app.get("/api/v1/guests/{code}")
async def get_guest_360(
    code: str,
    ctx: TenantContext = Depends(require_permission("guests:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """Return full Guest 360 profile including live reservation stay history & chronological staff notes."""
    await ensure_phase25_b6_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text(
                """
                SELECT code, initials, full_name, tier, location, status, email, phone,
                       stays, last_visit, lifetime_spend, preferences, staff_note, recent_stays,
                       id_type, id_number, nationality, address, vip_flag, do_not_rent, dnr_reason,
                       date_of_birth, COALESCE(gender, '') AS gender,
                       COALESCE(company_name, '') AS company_name,
                       COALESCE(emergency_contact, '') AS emergency_contact,
                       COALESCE(vehicle_plate, '') AS vehicle_plate,
                       COALESCE(marketing_opt_in, FALSE) AS marketing_opt_in,
                       blacklisted_at, COALESCE(blacklisted_by, '') AS blacklisted_by
                FROM gst.guests
                WHERE organization_id = :org AND code = :code
                LIMIT 1
                """
            ),
            {"org": str(ctx.organization_id), "code": code.strip()},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Guest not found")

    profile = _serialize_guest_row(row)
    stay_history = await _load_guest_stay_history(
        session,
        str(ctx.organization_id),
        email=profile["email"],
        phone=profile["phone"],
        id_number=profile["idNumber"],
        full_name=profile["name"],
    )

    notes_rows = (
        await session.execute(
            text(
                """
                SELECT id, category, note, is_pinned, created_by, created_at
                FROM gst.guest_notes
                WHERE organization_id = :org AND guest_code = :code
                ORDER BY is_pinned DESC, created_at DESC
                LIMIT 50
                """
            ),
            {"org": str(ctx.organization_id), "code": code.strip()},
        )
    ).mappings().all()

    active_stays = [s for s in stay_history if s["bookingStatus"] not in ("Cancelled", "No-Show")]
    live_nights = sum(int(s["nights"] or 0) for s in active_stays)
    live_spend = round(sum(float(s["totalAmount"] or 0) for s in active_stays), 2)
    live_stays_count = max(profile["stays"], len(active_stays))
    effective_spend = max(profile["lifetimeSpend"], live_spend)

    profile["stays"] = live_stays_count
    profile["lifetimeSpend"] = effective_spend
    profile["totalNights"] = live_nights
    if active_stays and active_stays[0]["checkInDate"]:
        profile["lastVisit"] = active_stays[0]["checkInDate"]
    if any(s["bookingStatus"] == "Checked In" for s in active_stays):
        profile["status"] = "In-House"
    elif any(s["bookingStatus"] == "Confirmed" for s in active_stays):
        profile["status"] = "Upcoming"
    elif active_stays:
        profile["status"] = "Past Guest"

    return {
        **profile,
        "stayHistory": stay_history,
        "notes": [
            {
                "id": str(n["id"]),
                "category": n["category"],
                "note": n["note"],
                "isPinned": bool(n["is_pinned"]),
                "createdBy": n["created_by"],
                "createdAt": n["created_at"].isoformat() if hasattr(n["created_at"], "isoformat") else str(n["created_at"]),
            }
            for n in notes_rows
        ],
    }


@app.post("/api/v1/guests", status_code=status.HTTP_201_CREATED)
async def create_guest(
    body: CreateGuestRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("guests:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase25_b6_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)

    if body.doNotRent and len(body.dnrReason.strip()) < 4:
        raise HTTPException(status_code=422, detail="Blacklist reason (min 4 chars) is required when flagging Do-Not-Rent.")

    dob = _parse_dob(body.dateOfBirth)
    count = (await session.execute(text("SELECT COUNT(*) FROM gst.guests"))).scalar() or 0
    code = f"G-{count + 101:04d}"
    guest_id = str(uuid4())
    initials = "".join(p[0].upper() for p in body.name.strip().split()[:2]) or "GS"
    loc = f"{body.city.strip() or body.nationality.strip() or 'Direct'} · {body.tier}"
    clean_prefs = list(dict.fromkeys(p.strip() for p in body.preferences if p and p.strip()))

    await session.execute(
        text(
            """
            INSERT INTO gst.guests (
                id, organization_id, code, initials, full_name, tier, location,
                status, email, phone, preferences, staff_note, recent_stays,
                id_type, id_number, nationality, address, vip_flag, do_not_rent, dnr_reason,
                date_of_birth, gender, company_name, emergency_contact, vehicle_plate,
                marketing_opt_in, blacklisted_at, blacklisted_by
            )
            VALUES (
                :id, :org, :code, :init, :fn, :tier, :loc, 'Upcoming', :em, :ph,
                CAST(:prefs AS jsonb), :note, '[]'::jsonb,
                :idt, :idn, :nat, :addr, :vip, :dnr, :dnr_r,
                :dob, :gen, :comp, :emerg, :veh,
                :mkt, CASE WHEN :dnr THEN NOW() ELSE NULL END,
                CASE WHEN :dnr THEN :by ELSE '' END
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
            "prefs": json.dumps(clean_prefs),
            "note": body.staffNote.strip(),
            "idt": body.idType.strip(),
            "idn": body.idNumber.strip(),
            "nat": body.nationality.strip(),
            "addr": body.address.strip(),
            "vip": body.vipFlag or body.tier == "VIP",
            "dnr": body.doNotRent,
            "dnr_r": body.dnrReason.strip(),
            "dob": dob,
            "gen": body.gender.strip(),
            "comp": body.companyName.strip(),
            "emerg": body.emergencyContact.strip(),
            "veh": body.vehiclePlate.strip(),
            "mkt": body.marketingOptIn,
            "by": ctx.email,
        },
    )
    if body.doNotRent:
        await record_audit_log(
            session,
            organization_id=ctx.organization_id,
            actor_id=ctx.user_id,
            actor_email=ctx.email,
            actor_role=ctx.role,
            action="guest.blacklisted",
            entity_ref=code,
            reason=body.dnrReason.strip(),
            ip_address=_client_ip(request),
            metadata={"guest": body.name.strip(), "idNumber": body.idNumber.strip()},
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
        "preferences": clean_prefs,
        "staffNote": body.staffNote.strip(),
        "recentStays": [],
        "idType": body.idType.strip(),
        "idNumber": body.idNumber.strip(),
        "nationality": body.nationality.strip(),
        "address": body.address.strip(),
        "dateOfBirth": dob.isoformat() if dob else "",
        "gender": body.gender.strip(),
        "companyName": body.companyName.strip(),
        "emergencyContact": body.emergencyContact.strip(),
        "vehiclePlate": body.vehiclePlate.strip(),
        "marketingOptIn": body.marketingOptIn,
        "vipFlag": body.vipFlag or body.tier == "VIP",
        "doNotRent": body.doNotRent,
        "dnrReason": body.dnrReason.strip(),
        "blacklistedAt": date.today().isoformat() if body.doNotRent else None,
        "blacklistedBy": ctx.email if body.doNotRent else "",
    }


@app.patch("/api/v1/guests/{code}")
async def update_guest_profile(
    code: str,
    body: UpdateGuestProfileRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("guests:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Update full Guest 360 profile (identity, contact, preferences, notes, VIP & Blacklist/DNR flag)."""
    await ensure_phase25_b6_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)

    cur = (
        await session.execute(
            text("SELECT full_name, tier, do_not_rent, dnr_reason FROM gst.guests WHERE organization_id = :org AND code = :code FOR UPDATE"),
            {"org": str(ctx.organization_id), "code": code.strip()},
        )
    ).mappings().first()
    if not cur:
        raise HTTPException(status_code=404, detail="Guest not found")

    if body.doNotRent is True:
        eff_reason = (body.dnrReason if body.dnrReason is not None else cur["dnr_reason"] or "").strip()
        if len(eff_reason) < 4:
            raise HTTPException(
                status_code=422,
                detail="A blacklist reason (minimum 4 characters) is required when flagging a guest Do-Not-Rent.",
            )

    dob = _parse_dob(body.dateOfBirth) if body.dateOfBirth is not None else None
    new_name = body.name.strip() if body.name else None
    new_init = "".join(p[0].upper() for p in new_name.split()[:2]) if new_name else None
    new_prefs_json = (
        json.dumps(list(dict.fromkeys(p.strip() for p in body.preferences if p and p.strip())))
        if body.preferences is not None
        else None
    )
    eff_tier = body.tier
    if body.vipFlag is True and not eff_tier:
        eff_tier = "VIP"
    new_loc = (
        f"{body.city.strip() or 'Direct'} · {eff_tier or cur['tier']}"
        if body.city is not None
        else None
    )

    row = (
        await session.execute(
            text(
                """
                UPDATE gst.guests
                SET full_name = COALESCE(:fn, full_name),
                    initials = COALESCE(:init, initials),
                    email = COALESCE(:em, email),
                    phone = COALESCE(:ph, phone),
                    tier = COALESCE(:tier, tier),
                    location = COALESCE(:loc, location),
                    id_type = COALESCE(:idt, id_type),
                    id_number = COALESCE(:idn, id_number),
                    nationality = COALESCE(:nat, nationality),
                    address = COALESCE(:addr, address),
                    date_of_birth = COALESCE(:dob, date_of_birth),
                    gender = COALESCE(:gen, gender),
                    company_name = COALESCE(:comp, company_name),
                    emergency_contact = COALESCE(:emerg, emergency_contact),
                    vehicle_plate = COALESCE(:veh, vehicle_plate),
                    marketing_opt_in = COALESCE(:mkt, marketing_opt_in),
                    preferences = CASE WHEN :prefs IS NOT NULL THEN CAST(:prefs AS jsonb) ELSE preferences END,
                    vip_flag = COALESCE(:vip, vip_flag),
                    do_not_rent = COALESCE(:dnr, do_not_rent),
                    dnr_reason = COALESCE(:dnr_r, dnr_reason),
                    staff_note = COALESCE(:note, staff_note),
                    blacklisted_at = CASE
                        WHEN :dnr IS TRUE AND do_not_rent IS FALSE THEN NOW()
                        WHEN :dnr IS FALSE THEN NULL
                        ELSE blacklisted_at
                    END,
                    blacklisted_by = CASE
                        WHEN :dnr IS TRUE THEN :by
                        WHEN :dnr IS FALSE THEN ''
                        ELSE blacklisted_by
                    END,
                    updated_at = NOW()
                WHERE organization_id = :org AND code = :code
                RETURNING code, initials, full_name, tier, location, status, email, phone,
                          stays, last_visit, lifetime_spend, preferences, staff_note, recent_stays,
                          id_type, id_number, nationality, address, vip_flag, do_not_rent, dnr_reason,
                          date_of_birth, gender, company_name, emergency_contact, vehicle_plate,
                          marketing_opt_in, blacklisted_at, blacklisted_by
                """
            ),
            {
                "fn": new_name,
                "init": new_init,
                "em": body.email.strip() if body.email is not None else None,
                "ph": body.phone.strip() if body.phone is not None else None,
                "tier": eff_tier,
                "loc": new_loc,
                "idt": body.idType.strip() if body.idType is not None else None,
                "idn": body.idNumber.strip() if body.idNumber is not None else None,
                "nat": body.nationality.strip() if body.nationality is not None else None,
                "addr": body.address.strip() if body.address is not None else None,
                "dob": dob,
                "gen": body.gender.strip() if body.gender is not None else None,
                "comp": body.companyName.strip() if body.companyName is not None else None,
                "emerg": body.emergencyContact.strip() if body.emergencyContact is not None else None,
                "veh": body.vehiclePlate.strip() if body.vehiclePlate is not None else None,
                "mkt": body.marketingOptIn,
                "prefs": new_prefs_json,
                "vip": body.vipFlag,
                "dnr": body.doNotRent,
                "dnr_r": body.dnrReason.strip() if body.dnrReason is not None else None,
                "note": body.staffNote.strip() if body.staffNote is not None else None,
                "by": ctx.email,
                "org": str(ctx.organization_id),
                "code": code.strip(),
            },
        )
    ).mappings().first()

    if body.doNotRent is not None and body.doNotRent != bool(cur["do_not_rent"]):
        action_lbl = "Blacklisted (DNR enabled)" if row["do_not_rent"] else "Removed from Blacklist (DNR cleared)"
        await session.execute(
            text(
                """
                INSERT INTO gst.guest_notes (organization_id, guest_code, category, note, is_pinned, created_by)
                VALUES (:org, :gc, 'Security / Blacklist', :nt, :pin, :by)
                """
            ),
            {
                "org": str(ctx.organization_id),
                "gc": code.strip(),
                "nt": f"{action_lbl}: {row['dnr_reason'] or 'No reason supplied'}",
                "pin": bool(row["do_not_rent"]),
                "by": ctx.email,
            },
        )
        await record_audit_log(
            session,
            organization_id=ctx.organization_id,
            actor_id=ctx.user_id,
            actor_email=ctx.email,
            actor_role=ctx.role,
            action="guest.dnr_updated",
            entity_ref=code.strip(),
            metadata={"doNotRent": bool(row["do_not_rent"]), "guest": row["full_name"]},
            reason=row["dnr_reason"] or "",
            ip_address=_client_ip(request),
        )
    else:
        await record_audit_log(
            session,
            organization_id=ctx.organization_id,
            actor_id=ctx.user_id,
            actor_email=ctx.email,
            actor_role=ctx.role,
            action="guest.profile_updated",
            entity_ref=code.strip(),
            metadata={"guest": row["full_name"]},
            ip_address=_client_ip(request),
        )

    await session.commit()
    return _serialize_guest_row(row)


@app.post("/api/v1/guests/{code}/notes", status_code=status.HTTP_201_CREATED)
async def add_guest_note(
    code: str,
    body: GuestNoteCreateRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("guests:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Append a categorized chronological note or pinned front-desk alert to a guest profile."""
    await ensure_phase25_b6_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    exists = (
        await session.execute(
            text("SELECT full_name FROM gst.guests WHERE organization_id = :org AND code = :c"),
            {"org": str(ctx.organization_id), "c": code.strip()},
        )
    ).first()
    if not exists:
        raise HTTPException(status_code=404, detail="Guest not found")

    nid = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO gst.guest_notes (id, organization_id, guest_code, category, note, is_pinned, created_by)
            VALUES (:id, :org, :gc, :cat, :nt, :pin, :by)
            """
        ),
        {
            "id": nid,
            "org": str(ctx.organization_id),
            "gc": code.strip(),
            "cat": body.category,
            "nt": body.note.strip(),
            "pin": body.isPinned,
            "by": ctx.email,
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        action="guest.note_added",
        entity_ref=code.strip(),
        ip_address=_client_ip(request),
        metadata={"category": body.category, "isPinned": body.isPinned},
    )
    await session.commit()
    return {
        "id": nid,
        "category": body.category,
        "note": body.note.strip(),
        "isPinned": body.isPinned,
        "createdBy": ctx.email,
    }


@app.delete("/api/v1/guests/{code}/notes/{note_id}")
async def delete_guest_note(
    code: str,
    note_id: str,
    ctx: TenantContext = Depends(require_permission("guests:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase25_b6_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    res = await session.execute(
        text("DELETE FROM gst.guest_notes WHERE id = :id AND organization_id = :org AND guest_code = :gc"),
        {"id": note_id, "org": str(ctx.organization_id), "gc": code.strip()},
    )
    if (res.rowcount or 0) == 0:
        raise HTTPException(status_code=404, detail="Guest note not found")
    await session.commit()
    return {"status": "deleted", "id": note_id}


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
    await ensure_phase25_b6_schema(session)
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
                company_name = CASE WHEN COALESCE(company_name, '') = '' THEN COALESCE(:dup_comp, '') ELSE company_name END,
                emergency_contact = CASE WHEN COALESCE(emergency_contact, '') = '' THEN COALESCE(:dup_emg, '') ELSE emergency_contact END,
                vehicle_plate = CASE WHEN COALESCE(vehicle_plate, '') = '' THEN COALESCE(:dup_veh, '') ELSE vehicle_plate END,
                stays = :stays,
                lifetime_spend = :spend,
                preferences = CAST(:prefs AS jsonb),
                recent_stays = CAST(:recent AS jsonb),
                vip_flag = :vip,
                tier = :tier,
                do_not_rent = :dnr,
                dnr_reason = :dnr_r,
                staff_note = :note,
                updated_at = NOW()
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
            "dup_comp": dup.get("company_name") or "",
            "dup_emg": dup.get("emergency_contact") or "",
            "dup_veh": dup.get("vehicle_plate") or "",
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
        text("UPDATE gst.guest_notes SET guest_code = :pc WHERE organization_id = :org AND guest_code = :dc"),
        {"pc": pri["code"], "org": ctx.organization_id, "dc": dup["code"]},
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
        "vipFlag": merged_vip,
        "doNotRent": merged_dnr,
    }
