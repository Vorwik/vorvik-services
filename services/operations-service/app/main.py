from __future__ import annotations

import asyncio
import importlib.util
import json
import logging
import secrets
import sys
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from uuid import UUID, uuid4

import httpx

from fastapi import Body, Depends, FastAPI, HTTPException, Query, Request, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.cache import cache_delete_prefix, cache_get_json, cache_set_json, check_rate_limit
from vorvik_shared.database import AsyncSessionLocal, get_db_session, set_tenant_rls_context
from vorvik_shared.domain import to_money, write_outbox_event
from vorvik_shared.dormitory_locks import (
    RESTRICTING_OPERATIONAL_STATUSES,
    derive_effective_operational_status,
    record_room_status_change,
    validate_unit_and_hierarchy_availability,
)
from vorvik_shared.entitlements import get_org_entitlements, require_feature
from vorvik_shared.events import claim_event_once, run_event_consumer
from vorvik_shared.observability import setup_observability
from vorvik_shared.phase2_schema import ensure_phase2_schema
from vorvik_shared.phase3_schema import ensure_phase3_schema
from vorvik_shared.phase7_schema import ensure_phase7_schema
from vorvik_shared.phase8_schema import ensure_phase8_schema
from vorvik_shared.phase16_r1_schema import ensure_phase16_r1_schema
from vorvik_shared.phase17_r2_schema import ensure_phase17_r2_schema
from vorvik_shared.phase18_r4_schema import ensure_phase18_r4_schema
from vorvik_shared.phase19_r6_schema import ensure_phase19_r6_schema
from vorvik_shared.phase21_r3_schema import ensure_phase21_r3_schema
from vorvik_shared.phase22_r3_qr_schema import ensure_phase22_r3_qr_schema
from vorvik_shared.security import TenantContext, require_auth, require_permission
from vorvik_shared.stay_folio_sync import (
    compute_early_checkin_quote,
    compute_extension_financials,
    compute_late_checkout_quote,
    compute_room_move_financials,
    compute_tax_breakdown,
    load_property_stay_policy,
    local_hhmm_now,
    post_stay_folio_adjustment,
    record_stay_event,
    record_stay_payment_atomic,
)

logger = logging.getLogger("vorvik.operations")

DEFAULT_ORG_ID = "11111111-1111-1111-1111-111111111111"
ALDER_PROP_ID = "22222222-2222-2222-2222-222222222221"


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    return forwarded or (request.client.host if request.client else "unknown")


async def init_operations_schema() -> None:
    async with AsyncSessionLocal() as session:
        for ddl in [
            """
            CREATE TABLE IF NOT EXISTS ops.front_desk_items (
                id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                organization_id UUID NOT NULL,
                property_id     UUID NOT NULL,
                code            VARCHAR(32) NOT NULL UNIQUE,
                guest_name      VARCHAR(160) NOT NULL,
                meta            VARCHAR(160) NOT NULL,
                room            VARCHAR(32),
                room_type       VARCHAR(80) NOT NULL,
                readiness       VARCHAR(32) NOT NULL,
                eta_or_time     VARCHAR(32) NOT NULL,
                balance         NUMERIC(12, 2) NOT NULL DEFAULT 0,
                queue           VARCHAR(24) NOT NULL,
                created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS ops.housekeeping_tasks (
                id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                organization_id UUID NOT NULL,
                property_id     UUID NOT NULL,
                code            VARCHAR(32) NOT NULL UNIQUE,
                room            VARCHAR(32) NOT NULL,
                room_type       VARCHAR(80) NOT NULL,
                task_type       VARCHAR(160) NOT NULL,
                subtitle        VARCHAR(160) NOT NULL,
                priority        VARCHAR(24) NOT NULL,
                assigned_staff  VARCHAR(120),
                status          VARCHAR(32) NOT NULL,
                category        VARCHAR(32) NOT NULL,
                created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """,
        ]:
            await session.execute(text(ddl))
        await ensure_phase2_schema(session)
        await ensure_phase3_schema(session)
        await session.commit()


async def _handle_operations_event(event: dict) -> None:
    etype = event.get("event_type")
    payload = event.get("payload") or {}
    res_code = str(payload.get("code") or "")
    if not res_code:
        return

    org_id = str(event.get("organization_id") or DEFAULT_ORG_ID)
    prop_id = str(event.get("property_id") or ALDER_PROP_ID)

    if etype == "reservation.created":
        async with AsyncSessionLocal() as session:
            event_id = str(event.get("event_id") or "")
            if event_id and not await claim_event_once(session, event_id, "vorvik-operations-consumer"):
                return
            await session.execute(
                text(
                    """
                    INSERT INTO ops.front_desk_items (
                        organization_id, property_id, code, guest_name, meta,
                        room, room_type, readiness, eta_or_time, balance, queue
                    )
                    VALUES (
                        :org, :prop, :code, :gn, :meta,
                        :rm, :rt, 'Inspected', '15:00', :bal, 'arrivals'
                    )
                    ON CONFLICT (code) DO NOTHING
                    """
                ),
                {
                    "org": org_id,
                    "prop": prop_id,
                    "code": res_code,
                    "gn": str(payload.get("guest_name") or "Hotel Guest"),
                    "meta": f"{payload.get('channel', 'Direct')} · {payload.get('nights', 1)} Nights",
                    "rm": payload.get("room_number"),
                    "rt": str(payload.get("room_type") or "Standard Room"),
                    "bal": float(payload.get("total_amount") or 0),
                },
            )
            await session.commit()
    elif etype == "reservation.cancelled":
        async with AsyncSessionLocal() as session:
            event_id = str(event.get("event_id") or "")
            if event_id and not await claim_event_once(session, event_id, "vorvik-operations-consumer"):
                return
            await session.execute(
                text("DELETE FROM ops.front_desk_items WHERE organization_id = :org AND code = :code"),
                {"org": org_id, "code": res_code},
            )
            await session.commit()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    try:
        await init_operations_schema()
    except Exception:
        pass
    stop_event = asyncio.Event()
    consumer_task = asyncio.create_task(
        run_event_consumer(
            group_id="vorvik-operations-consumer",
            handler=_handle_operations_event,
            stop_event=stop_event,
        )
    )
    try:
        yield
    finally:
        stop_event.set()
        consumer_task.cancel()
        try:
            await consumer_task
        except asyncio.CancelledError:
            pass


app = FastAPI(title="VORWIK Operations Service (Front Desk, Housekeeping & Maintenance)", version="2.1.0", lifespan=lifespan)
setup_observability(app, "operations-service")

_fdo_spec = importlib.util.spec_from_file_location(
    "vorvik_ops_front_desk_ops", Path(__file__).resolve().parent / "front_desk_ops.py"
)
assert _fdo_spec is not None and _fdo_spec.loader is not None
_fdo_mod = importlib.util.module_from_spec(_fdo_spec)
sys.modules["vorvik_ops_front_desk_ops"] = _fdo_mod
_fdo_spec.loader.exec_module(_fdo_mod)
app.include_router(_fdo_mod.router)

_ll_spec = importlib.util.spec_from_file_location(
    "vorvik_ops_linen_laundry", Path(__file__).resolve().parent / "linen_laundry.py"
)
assert _ll_spec is not None and _ll_spec.loader is not None
_ll_mod = importlib.util.module_from_spec(_ll_spec)
sys.modules["vorvik_ops_linen_laundry"] = _ll_mod
_ll_spec.loader.exec_module(_ll_mod)
app.include_router(_ll_mod.router)

_amcp_spec = importlib.util.spec_from_file_location(
    "vorvik_ops_automation_mcp", Path(__file__).resolve().parent / "automation_mcp.py"
)
assert _amcp_spec is not None and _amcp_spec.loader is not None
_amcp_mod = importlib.util.module_from_spec(_amcp_spec)
sys.modules["vorvik_ops_automation_mcp"] = _amcp_mod
_amcp_spec.loader.exec_module(_amcp_mod)
app.include_router(_amcp_mod.router)

_ops_schema_ready = False


@app.middleware("http")
async def _ensure_ops_schema_once(request: Request, call_next):
    global _ops_schema_ready
    if not _ops_schema_ready and request.url.path != "/health":
        try:
            await init_operations_schema()
            _ops_schema_ready = True
        except Exception:
            pass
    return await call_next(request)


async def _resolve_property_id(
    session: AsyncSession,
    ctx: TenantContext,
    requested_property_id: str | None = None,
) -> str:
    candidate = requested_property_id or ctx.active_property_id
    if candidate:
        row = (
            await session.execute(
                text(
                    """
                    SELECT id FROM prop.properties
                    WHERE organization_id = :org AND (CAST(id AS text) = :cand OR slug = :cand)
                    """
                ),
                {"org": ctx.organization_id, "cand": candidate},
            )
        ).first()
        if not row:
            raise HTTPException(status_code=404, detail="Property not found in organization")
        prop_id = str(row[0])
        ctx.assert_tenant_scope(ctx.organization_id, prop_id)
        return prop_id

    row = (
        await session.execute(
            text(
                """
                SELECT id FROM prop.properties
                WHERE organization_id = :org
                ORDER BY created_at ASC, rooms_count DESC
                LIMIT 1
                """
            ),
            {"org": ctx.organization_id},
        )
    ).first()
    if not row:
        raise HTTPException(status_code=404, detail="No properties configured for organization")
    prop_id = str(row[0])
    ctx.assert_tenant_scope(ctx.organization_id, prop_id)
    return prop_id


class CheckInRequest(BaseModel):
    guestIdType: str = ""  # passport | national_id | drivers_license
    guestIdNumber: str = ""
    guestNationality: str = ""
    guestAddress: str = ""
    roomNumber: str = ""
    overrideDirtyRoom: bool = False
    overrideDnr: bool = False
    overrideUnconfirmed: bool = False
    overrideReason: str = ""
    earlyCheckinAction: str = Field(default="none", pattern="^(none|charge|waive)$")
    earlyCheckinAmount: float | None = Field(default=None, ge=0.0)
    earlyCheckinTime: str = Field(default="", max_length=10)
    earlyCheckinReason: str = Field(default="", max_length=300)


class CheckOutRequest(BaseModel):
    allowUnsettled: bool = False
    reason: str = ""
    lateCheckoutAction: str = Field(default="none", pattern="^(none|charge|waive)$")
    lateCheckoutAmount: float | None = Field(default=None, ge=0.0)
    lateCheckoutTime: str = Field(default="", max_length=10)
    lateCheckoutReason: str = Field(default="", max_length=300)
    collectPaymentAmount: float = Field(default=0.0, ge=0.0)
    paymentMethod: str = Field(default="Card", max_length=32)
    paymentReference: str = Field(default="", max_length=80)


class StayTimeRequest(BaseModel):
    requestType: str = Field(pattern="^(early_checkin|late_checkout)$")
    requestedTime: str = Field(min_length=4, max_length=10)
    feeAction: str = Field(default="none", pattern="^(none|charge|waive)$")
    feeAmount: float | None = Field(default=None, ge=0.0)
    reason: str = Field(default="", max_length=300)


class QrRequestDecision(BaseModel):
    decision: str = Field(pattern="^(approve|decline)$")
    waiveFee: bool = False
    overrideAmount: float | None = Field(default=None, ge=0.0)
    targetRoomNumber: str = Field(default="", max_length=32)
    staffNotes: str = Field(default="", max_length=500)


class AssignRoomRequest(BaseModel):
    room: str


class WalkInRequest(BaseModel):
    guestName: str = Field(min_length=2)
    room: str
    email: str = "walkin@guest.local"
    nights: int = Field(default=1, ge=1, le=30)


class CreateHousekeepingRequest(BaseModel):
    room: str
    roomType: str = "Standard Room"
    taskType: str = "Checkout Turnover"
    priority: str = "High"
    assignedStaff: str | None = None


class AssignTaskRequest(BaseModel):
    staffName: str = "Staff"


class CreateMaintenanceRequest(BaseModel):
    roomNumber: str = Field(min_length=1, max_length=32)
    title: str = Field(min_length=2, max_length=160)
    description: str = Field(default="", max_length=1000)
    priority: str = Field(default="High")  # Low | Normal | High | Urgent
    category: str = Field(default="General", max_length=48)
    blocksRoom: bool = False
    oooStartDate: date | None = None
    oooEndDate: date | None = None
    assignedTo: str | None = None
    estimatedCost: float = Field(default=0.0, ge=0.0)


class AssignMaintenanceRequest(BaseModel):
    assignedTo: str = Field(min_length=2, max_length=160)
    priority: str | None = None
    notes: str = Field(default="", max_length=500)


class UpdateMaintenanceRequest(BaseModel):
    title: str | None = Field(default=None, min_length=2, max_length=160)
    description: str | None = Field(default=None, max_length=1000)
    priority: str | None = None
    category: str | None = Field(default=None, max_length=48)
    assignedTo: str | None = None
    estimatedCost: float | None = Field(default=None, ge=0.0)
    notes: str = Field(default="", max_length=500)


class ResolveMaintenanceRequest(BaseModel):
    resolutionNotes: str = Field(default="", max_length=1000)
    resolvedBy: str | None = Field(default=None, max_length=160)
    actualCost: float | None = Field(default=None, ge=0.0)


class ReopenMaintenanceRequest(BaseModel):
    reason: str = Field(min_length=2, max_length=500)
    assignedTo: str | None = Field(default=None, max_length=160)


@app.get("/health")
async def health():
    return {"service": "operations-service", "status": "ok"}


# ---------------------------------------------------------------------------
# Front Desk (Check-In Gate, Check-Out Auto-Housekeeping, Walk-In)
# ---------------------------------------------------------------------------
@app.get("/api/v1/front-desk")
async def list_front_desk(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase7_schema(session)
    await ensure_phase21_r3_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT f.code, f.guest_name, f.meta, f.room, f.room_type,
                       COALESCE(
                           CASE WHEN f.queue = 'in-house' THEN 'Occupied' ELSE r.housekeeping END,
                           f.readiness
                       ) AS live_readiness,
                       r.occupancy AS room_occupancy,
                       f.eta_or_time, f.balance, f.queue,
                       COALESCE(f.early_checkin_approved, FALSE) AS early_checkin_approved,
                       COALESCE(f.early_checkin_time, '') AS early_checkin_time,
                       COALESCE(f.early_checkin_fee, 0) AS early_checkin_fee,
                       COALESCE(f.late_checkout_approved, FALSE) AS late_checkout_approved,
                       COALESCE(f.late_checkout_time, '') AS late_checkout_time,
                       COALESCE(f.late_checkout_fee, 0) AS late_checkout_fee,
                       res.email, res.phone, res.check_in_date, res.check_out_date,
                       COALESCE(res.booking_status, '') AS res_booking_status,
                       COALESCE(res.nights, 1) AS nights,
                       COALESCE(res.nightly_rate, 0) AS nightly_rate,
                       COALESCE(res.total_amount, 0) AS total_amount,
                       COALESCE(res.paid_amount, 0) AS paid_amount,
                       COALESCE(res.room_move_count, 0) AS room_move_count,
                       res.guest_id_type, res.guest_id_number, res.guest_nationality, res.guest_address,
                       res.checkin_token, COALESCE(res.pre_checkin_completed, FALSE) AS pre_checkin_completed,
                       COALESCE(res.guest_eta, '') AS guest_eta, COALESCE(res.vehicle_plate, '') AS vehicle_plate,
                       COALESCE(g.vip_flag, FALSE) AS vip_flag,
                       COALESCE(g.do_not_rent, FALSE) AS do_not_rent,
                       COALESCE(g.dnr_reason, '') AS dnr_reason
                FROM ops.front_desk_items f
                LEFT JOIN prop.rooms r
                  ON r.property_id = f.property_id AND r.room_number = f.room AND r.is_active = TRUE
                LEFT JOIN res.reservations res
                  ON res.organization_id = f.organization_id AND res.code = f.code
                LEFT JOIN gst.guests g
                  ON g.organization_id = f.organization_id
                 AND (
                    LOWER(g.email) = LOWER(res.email)
                    OR (COALESCE(res.guest_id_number, '') <> '' AND LOWER(g.id_number) = LOWER(res.guest_id_number))
                 )
                WHERE f.organization_id = :org_id AND f.property_id = :pid
                ORDER BY f.created_at DESC
                """
            ),
            {"org_id": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()
    return [
        {
            "id": r["code"],
            "guestName": r["guest_name"],
            "meta": r["meta"],
            "room": r["room"],
            "roomType": r["room_type"],
            "readiness": "Out of Order" if r["room_occupancy"] == "Out of Order" else r["live_readiness"],
            "etaOrTime": r["eta_or_time"],
            "balance": float(r["balance"]),
            "queue": r["queue"],
            "bookingStatus": r.get("res_booking_status") or ("Checked In" if r["queue"] == "in_house" else "Confirmed"),
            "nights": int(r["nights"] or 1),
            "nightlyRate": float(r["nightly_rate"] or 0),
            "totalAmount": float(r["total_amount"] or 0),
            "paidAmount": float(r["paid_amount"] or 0),
            "roomMoveCount": int(r["room_move_count"] or 0),
            "earlyCheckinApproved": bool(r["early_checkin_approved"]),
            "earlyCheckinTime": r["early_checkin_time"] or "",
            "earlyCheckinFee": float(r["early_checkin_fee"] or 0),
            "lateCheckoutApproved": bool(r["late_checkout_approved"]),
            "lateCheckoutTime": r["late_checkout_time"] or "",
            "lateCheckoutFee": float(r["late_checkout_fee"] or 0),
            "email": r["email"] or "",
            "phone": r["phone"] or "",
            "checkInDate": r["check_in_date"].isoformat() if r["check_in_date"] else None,
            "checkOutDate": r["check_out_date"].isoformat() if r["check_out_date"] else None,
            "guestIdType": r["guest_id_type"] or "",
            "guestIdNumber": r["guest_id_number"] or "",
            "guestNationality": r["guest_nationality"] or "",
            "guestAddress": r["guest_address"] or "",
            "checkinToken": r["checkin_token"] or "",
            "preCheckinCompleted": bool(r["pre_checkin_completed"]),
            "guestEta": r["guest_eta"] or "",
            "vehiclePlate": r["vehicle_plate"] or "",
            "vipFlag": bool(r["vip_flag"]),
            "doNotRent": bool(r["do_not_rent"]),
            "dnrReason": r["dnr_reason"] or "",
        }
        for r in rows
    ]


@app.get("/api/v1/front-desk/{code}/stay-summary")
async def get_stay_lifecycle_summary(
    code: str,
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    """Return full Mews/OPERA-grade stay folio, Early C/I & Late C/O fee quotes, policy, and stay event log."""
    await ensure_phase21_r3_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)

    res = (
        await session.execute(
            text(
                """
                SELECT r.code, r.property_id, r.guest_name, r.email, r.phone,
                       r.room_number, r.room_type, r.check_in_date, r.check_out_date,
                       r.dates_full, r.nights, r.nightly_rate, r.tax_amount,
                       r.total_amount, r.paid_amount, r.currency, r.booking_status,
                       r.payment_status,
                       COALESCE(r.early_checkin_approved, FALSE) AS early_checkin_approved,
                       COALESCE(r.early_checkin_time, '') AS early_checkin_time,
                       COALESCE(r.early_checkin_fee, 0) AS early_checkin_fee,
                       COALESCE(r.late_checkout_approved, FALSE) AS late_checkout_approved,
                       COALESCE(r.late_checkout_time, '') AS late_checkout_time,
                       COALESCE(r.late_checkout_fee, 0) AS late_checkout_fee,
                       COALESCE(r.room_move_count, 0) AS room_move_count
                FROM res.reservations r
                WHERE r.organization_id = :org AND r.code = :code
                LIMIT 1
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()

    fd = (
        await session.execute(
            text(
                """
                SELECT id, property_id, guest_name, room, room_type, readiness, balance, queue,
                       COALESCE(early_checkin_approved, FALSE) AS early_checkin_approved,
                       COALESCE(early_checkin_time, '') AS early_checkin_time,
                       COALESCE(early_checkin_fee, 0) AS early_checkin_fee,
                       COALESCE(late_checkout_approved, FALSE) AS late_checkout_approved,
                       COALESCE(late_checkout_time, '') AS late_checkout_time,
                       COALESCE(late_checkout_fee, 0) AS late_checkout_fee
                FROM ops.front_desk_items
                WHERE organization_id = :org AND code = :code
                LIMIT 1
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()

    if not res and not fd:
        raise HTTPException(status_code=404, detail="Stay not found")

    prop_id = str((res["property_id"] if res else fd["property_id"]))
    policy = await load_property_stay_policy(session, ctx.organization_id, prop_id)
    now_hhmm = local_hhmm_now(policy["timezone"])
    nightly_rate = float(res["nightly_rate"] or 0) if res else 0.0

    early_quote = compute_early_checkin_quote(
        standard_checkin_time=policy["checkInTime"],
        fee_type=policy["earlyCheckinFeeType"],
        fee_value=policy["earlyCheckinFeeValue"],
        nightly_rate=nightly_rate,
        check_in_date=res["check_in_date"] if res else date.today(),
        arrival_hhmm=(fd["early_checkin_time"] if fd else "") or now_hhmm,
        tax_rate_pct=policy["taxRatePct"],
        tax_mode=policy["taxMode"],
    )
    late_req_time = (
        (res["late_checkout_time"] if res else "")
        or (fd["late_checkout_time"] if fd else "")
        or now_hhmm
    )
    late_quote = compute_late_checkout_quote(
        standard_checkout_time=policy["checkOutTime"],
        cutoff_time=policy["lateCheckoutCutoffTime"],
        fee_type=policy["lateCheckoutFeeType"],
        fee_value=policy["lateCheckoutFeeValue"],
        nightly_rate=nightly_rate,
        check_out_date=res["check_out_date"] if res else date.today(),
        departure_hhmm=late_req_time,
        tax_rate_pct=policy["taxRatePct"],
        tax_mode=policy["taxMode"],
    )

    folio = (
        await session.execute(
            text(
                """
                SELECT id, code, currency, total_amount, balance_amount, status
                FROM bil.folios
                WHERE organization_id = :org AND reservation_id = :code
                LIMIT 1
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()

    folio_items = []
    if folio:
        fi_rows = (
            await session.execute(
                text(
                    """
                    SELECT id, label, category, amount, currency, is_credit, window_no,
                           COALESCE(is_voided, FALSE) AS is_voided, charge_date, posted_by
                    FROM bil.folio_items
                    WHERE organization_id = :org AND folio_id = :fid
                    ORDER BY created_at ASC
                    """
                ),
                {"org": ctx.organization_id, "fid": str(folio["id"])},
            )
        ).mappings().all()
        folio_items = [
            {
                "id": str(i["id"]),
                "label": i["label"],
                "category": i.get("category") or "charge",
                "amount": float(i["amount"] or 0),
                "currency": i["currency"],
                "isCredit": bool(i["is_credit"]),
                "windowNo": int(i.get("window_no") or 1),
                "isVoided": bool(i.get("is_voided")),
                "chargeDate": i["charge_date"].isoformat() if i.get("charge_date") else None,
                "postedBy": i.get("posted_by") or "",
            }
            for i in fi_rows
        ]

    ev_rows = (
        await session.execute(
            text(
                """
                SELECT id, event_type, room_number, previous_room, previous_co_date, new_co_date,
                       fee_amount, rate_delta, actor_name, actor_email, actor_role, notes, created_at
                FROM ops.stay_events
                WHERE organization_id = :org AND reservation_code = :code
                ORDER BY created_at DESC
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().all()

    return {
        "code": code,
        "guestName": (res["guest_name"] if res else fd["guest_name"]),
        "roomNumber": (res["room_number"] if res else fd["room"]) or "",
        "roomType": (res["room_type"] if res else fd["room_type"]),
        "checkInDate": res["check_in_date"].isoformat() if res and res["check_in_date"] else None,
        "checkOutDate": res["check_out_date"].isoformat() if res and res["check_out_date"] else None,
        "nights": int(res["nights"] or 1) if res else 1,
        "nightlyRate": nightly_rate,
        "bookingStatus": res["booking_status"] if res else (fd["queue"] if fd else "Confirmed"),
        "earlyCheckinApproved": bool((res or fd)["early_checkin_approved"]),
        "earlyCheckinTime": (res or fd)["early_checkin_time"] or "",
        "earlyCheckinFee": float((res or fd)["early_checkin_fee"] or 0),
        "lateCheckoutApproved": bool((res or fd)["late_checkout_approved"]),
        "lateCheckoutTime": (res or fd)["late_checkout_time"] or "",
        "lateCheckoutFee": float((res or fd)["late_checkout_fee"] or 0),
        "roomMoveCount": int(res["room_move_count"] or 0) if res else 0,
        "policy": policy,
        "earlyCheckinQuote": early_quote,
        "lateCheckoutQuote": late_quote,
        "folio": {
            "code": folio["code"] if folio else None,
            "status": folio["status"] if folio else "Open",
            "total": float(folio["total_amount"]) if folio else (float(res["total_amount"] or 0) if res else float(fd["balance"] or 0)),
            "paid": float(res["paid_amount"] or 0) if res else 0.0,
            "balance": float(folio["balance_amount"]) if folio else float((fd["balance"] if fd else res["total_amount"]) or 0),
            "items": folio_items,
        },
        "events": [
            {
                "id": str(ev["id"]),
                "eventType": ev["event_type"],
                "roomNumber": ev["room_number"],
                "previousRoom": ev["previous_room"],
                "previousCheckOut": ev["previous_co_date"].isoformat() if ev.get("previous_co_date") else None,
                "newCheckOut": ev["new_co_date"].isoformat() if ev.get("new_co_date") else None,
                "feeAmount": float(ev["fee_amount"] or 0),
                "rateDelta": float(ev["rate_delta"] or 0),
                "actorName": ev["actor_name"] or ev["actor_email"],
                "actorRole": ev["actor_role"],
                "notes": ev["notes"],
                "createdAt": ev["created_at"].isoformat() if ev.get("created_at") else None,
            }
            for ev in ev_rows
        ],
    }


@app.post("/api/v1/front-desk/{code}/time-request")
async def configure_early_late_request(
    code: str,
    body: StayTimeRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    """Pre-approve or post Early Check-In / Late Check-Out time & fee, prioritizing Housekeeping when needed."""
    await ensure_phase21_r3_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)

    fd = (
        await session.execute(
            text(
                """
                SELECT f.id, f.property_id, f.guest_name, f.room, f.balance,
                       COALESCE(f.early_checkin_fee, 0) AS prev_eci_fee,
                       COALESCE(f.late_checkout_fee, 0) AS prev_lco_fee,
                       res.dates_full, res.currency, res.nightly_rate,
                       res.check_in_date, res.check_out_date
                FROM ops.front_desk_items f
                LEFT JOIN res.reservations res
                  ON res.organization_id = f.organization_id AND res.code = f.code
                WHERE f.organization_id = :org AND f.code = :code
                FOR UPDATE OF f
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not fd:
        raise HTTPException(status_code=404, detail="Stay not found")

    prop_id = str(fd["property_id"])
    policy = await load_property_stay_policy(session, ctx.organization_id, prop_id)
    nightly_rate = float(fd.get("nightly_rate") or 0)
    req_time = body.requestedTime.strip()[:10]
    fee_posted = 0.0
    folio_res = None

    if body.feeAction == "charge":
        if body.feeAmount is not None:
            _, tax_amt, gross_amt = compute_tax_breakdown(
                Decimal(str(body.feeAmount)), policy["taxRatePct"], policy["taxMode"]
            )
        elif body.requestType == "early_checkin":
            q = compute_early_checkin_quote(
                standard_checkin_time=policy["checkInTime"],
                fee_type=policy["earlyCheckinFeeType"],
                fee_value=policy["earlyCheckinFeeValue"],
                nightly_rate=nightly_rate,
                check_in_date=fd.get("check_in_date"),
                arrival_hhmm=req_time,
                tax_rate_pct=policy["taxRatePct"],
                tax_mode=policy["taxMode"],
            )
            gross_amt = Decimal(str(q["suggestedGrossAmount"]))
            tax_amt = Decimal(str(q["suggestedTaxAmount"]))
        else:
            q = compute_late_checkout_quote(
                standard_checkout_time=policy["checkOutTime"],
                cutoff_time=policy["lateCheckoutCutoffTime"],
                fee_type=policy["lateCheckoutFeeType"],
                fee_value=policy["lateCheckoutFeeValue"],
                nightly_rate=nightly_rate,
                check_out_date=fd.get("check_out_date"),
                departure_hhmm=req_time,
                tax_rate_pct=policy["taxRatePct"],
                tax_mode=policy["taxMode"],
            )
            gross_amt = Decimal(str(q["suggestedGrossAmount"]))
            tax_amt = Decimal(str(q["suggestedTaxAmount"]))

        fee_posted = float(gross_amt)
        if fee_posted > 0:
            label = (
                f"Early Check-In Fee ({req_time})"
                if body.requestType == "early_checkin"
                else f"Late Check-Out Fee ({req_time})"
            )
            folio_res = await post_stay_folio_adjustment(
                session,
                org_id=ctx.organization_id,
                prop_id=prop_id,
                reservation_code=code,
                guest_name=fd["guest_name"],
                room_label=fd["room"] or "TBD",
                stay_dates=fd.get("dates_full") or "",
                currency=fd.get("currency") or policy["currencyCode"],
                label=label,
                category="fee",
                gross_amount=fee_posted,
                tax_amount=tax_amt,
                posted_by=ctx.email,
            )

    if body.requestType == "early_checkin":
        new_fee_val = fee_posted if fee_posted > 0 else float(fd["prev_eci_fee"] or 0)
        await session.execute(
            text(
                """
                UPDATE ops.front_desk_items
                SET early_checkin_approved = TRUE, early_checkin_time = :tm,
                    early_checkin_fee = :fee, eta_or_time = :eta
                WHERE id = :id
                """
            ),
            {"tm": req_time, "fee": new_fee_val, "eta": f"Early {req_time}", "id": str(fd["id"])},
        )
        await session.execute(
            text(
                """
                UPDATE res.reservations
                SET early_checkin_approved = TRUE, early_checkin_time = :tm, early_checkin_fee = :fee
                WHERE organization_id = :org AND code = :code
                """
            ),
            {"tm": req_time, "fee": new_fee_val, "org": ctx.organization_id, "code": code},
        )
        if fd["room"]:
            await session.execute(
                text(
                    """
                    UPDATE ops.housekeeping_tasks
                    SET priority = 'Urgent',
                        subtitle = :sub
                    WHERE organization_id = :org AND property_id = :pid AND room = :rm AND status <> 'Inspected'
                    """
                ),
                {
                    "sub": f"Rush Turn — Early Check-In approved at {req_time} ({code})",
                    "org": ctx.organization_id,
                    "pid": prop_id,
                    "rm": fd["room"],
                },
            )
        evt = "early_checkin_fee_posted" if fee_posted > 0 else "early_checkin_approved"
    else:
        new_fee_val = fee_posted if fee_posted > 0 else float(fd["prev_lco_fee"] or 0)
        await session.execute(
            text(
                """
                UPDATE ops.front_desk_items
                SET late_checkout_approved = TRUE, late_checkout_time = :tm,
                    late_checkout_fee = :fee, eta_or_time = :eta
                WHERE id = :id
                """
            ),
            {"tm": req_time, "fee": new_fee_val, "eta": f"Late {req_time}", "id": str(fd["id"])},
        )
        await session.execute(
            text(
                """
                UPDATE res.reservations
                SET late_checkout_approved = TRUE, late_checkout_time = :tm, late_checkout_fee = :fee
                WHERE organization_id = :org AND code = :code
                """
            ),
            {"tm": req_time, "fee": new_fee_val, "org": ctx.organization_id, "code": code},
        )
        evt = "late_checkout_fee_posted" if fee_posted > 0 else "late_checkout_approved"

    note = f"{req_time} · Fee action: {body.feeAction}" + (f" · {body.reason.strip()}" if body.reason.strip() else "")
    await record_stay_event(
        session,
        org_id=ctx.organization_id,
        prop_id=prop_id,
        reservation_code=code,
        event_type=evt,
        room_number=fd["room"] or "",
        fee_amount=fee_posted,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_name=ctx.full_name,
        actor_role=ctx.role,
        notes=note,
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action=f"frontdesk.{evt}",
        entity_ref=code,
        reason=body.reason.strip(),
        metadata={"requestedTime": req_time, "feeAction": body.feeAction, "feeAmount": fee_posted},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {
        "id": code,
        "requestType": body.requestType,
        "requestedTime": req_time,
        "feeAction": body.feeAction,
        "feePosted": fee_posted,
        "balance": folio_res["balance"] if folio_res else float(fd["balance"] or 0),
    }


@app.get("/api/v1/front-desk/qr-requests")
async def list_front_desk_qr_requests(
    property_id: str | None = Query(default=None),
    status_filter: str | None = Query(default=None, alias="status"),
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    """List guest self-service QR stay requests (extensions, early C/I, late C/O, upgrades, express C/O)."""
    await ensure_phase22_r3_qr_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, property_id)

    rows = (
        await session.execute(
            text(
                """
                SELECT id, reservation_code, guest_name, room_number, source, request_type,
                       requested_check_out, delta_nights, requested_time, target_room_type,
                       target_room_number, quoted_amount, currency, guest_notes, status,
                       fee_waived, reviewed_by, reviewed_at, staff_notes, created_at
                FROM ops.stay_qr_requests
                WHERE organization_id = :org AND property_id = :pid
                ORDER BY CASE status WHEN 'pending' THEN 1 ELSE 2 END, created_at DESC
                LIMIT 100
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()

    st_q = (status_filter or "").strip().lower()
    items = []
    for r in rows:
        if st_q and st_q != "all" and r["status"] != st_q:
            continue
        items.append(
            {
                "id": str(r["id"]),
                "reservationCode": r["reservation_code"],
                "guestName": r["guest_name"],
                "roomNumber": r["room_number"],
                "source": r["source"],
                "requestType": r["request_type"],
                "requestedCheckOut": r["requested_check_out"].isoformat() if r["requested_check_out"] else None,
                "deltaNights": int(r["delta_nights"] or 0),
                "requestedTime": r["requested_time"] or "",
                "targetRoomType": r["target_room_type"] or "",
                "targetRoomNumber": r["target_room_number"] or "",
                "quotedAmount": float(r["quoted_amount"] or 0),
                "currency": r["currency"] or "USD",
                "guestNotes": r["guest_notes"] or "",
                "status": r["status"],
                "feeWaived": bool(r["fee_waived"]),
                "reviewedBy": r["reviewed_by"] or "",
                "reviewedAt": r["reviewed_at"].isoformat() if r["reviewed_at"] else None,
                "staffNotes": r["staff_notes"] or "",
                "createdAt": r["created_at"].isoformat() if r["created_at"] else None,
            }
        )
    return items


@app.post("/api/v1/front-desk/qr-requests/{req_id}/decide")
async def decide_front_desk_qr_request(
    req_id: str,
    body: QrRequestDecision,
    request: Request,
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    """Approve & atomically execute (or Decline) a guest self-service QR request."""
    await ensure_phase16_r1_schema(session)
    await ensure_phase17_r2_schema(session)
    await ensure_phase21_r3_schema(session)
    await ensure_phase22_r3_qr_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)

    req_row = (
        await session.execute(
            text(
                """
                SELECT * FROM ops.stay_qr_requests
                WHERE id = :rid AND organization_id = :org
                FOR UPDATE
                """
            ),
            {"rid": req_id, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not req_row:
        raise HTTPException(status_code=404, detail="Guest QR request not found")
    if req_row["status"] != "pending":
        raise HTTPException(status_code=409, detail=f"Request is already '{req_row['status']}'.")

    res_code = req_row["reservation_code"]
    prop_id = str(req_row["property_id"])
    reviewer = ctx.full_name or ctx.email

    if body.decision == "decline":
        await session.execute(
            text(
                """
                UPDATE ops.stay_qr_requests
                SET status = 'declined', reviewed_by = :by, reviewed_at = NOW(),
                    staff_notes = :sn, updated_at = NOW()
                WHERE id = :rid
                """
            ),
            {"by": reviewer, "sn": body.staffNotes.strip() or "Declined by Front Desk", "rid": req_id},
        )
        await record_stay_event(
            session,
            org_id=ctx.organization_id,
            prop_id=prop_id,
            reservation_code=res_code,
            event_type="guest_qr_declined",
            room_number=req_row["room_number"] or "",
            actor_id=ctx.user_id,
            actor_email=ctx.email,
            actor_name=ctx.full_name,
            actor_role=ctx.role,
            notes=body.staffNotes.strip() or f"Declined {req_row['request_type']}",
        )
        await record_audit_log(
            session,
            organization_id=ctx.organization_id,
            actor_id=ctx.user_id,
            actor_email=ctx.email,
            actor_role=ctx.role,
            property_id=prop_id,
            action=f"frontdesk.qr_{req_row['request_type']}_declined",
            entity_ref=res_code,
            reason=body.staffNotes.strip(),
            ip_address=_client_ip(request),
        )
        await session.commit()
        return {"id": req_id, "status": "declined", "reservationCode": res_code}

    # Approve & execute underlying R3 workflow atomically
    res = (
        await session.execute(
            text(
                """
                SELECT id, guest_name, room_number, room_type, room_type_id,
                       check_in_date, check_out_date, dates_full, nights, nightly_rate,
                       tax_amount, total_amount, currency, channel, booking_status
                FROM res.reservations
                WHERE organization_id = :org AND code = :code
                FOR UPDATE
                """
            ),
            {"org": ctx.organization_id, "code": res_code},
        )
    ).mappings().first()
    if not res:
        raise HTTPException(status_code=404, detail="Reservation not found")

    policy = await load_property_stay_policy(session, ctx.organization_id, prop_id)
    curr = res.get("currency") or policy["currencyCode"]
    rtype = req_row["request_type"]
    applied_charge = 0.0

    if rtype == "stay_extension":
        new_co = req_row["requested_check_out"]
        ci: date = res["check_in_date"]
        old_co: date = res["check_out_date"]
        if not new_co or new_co <= ci:
            raise HTTPException(status_code=422, detail="Invalid requested check-out date")
        if new_co > old_co and res["room_number"]:
            await validate_unit_and_hierarchy_availability(
                session, prop_id, res["room_number"], ci, new_co, exclude_reservation_id=str(res["id"])
            )
        old_nights = int(res["nights"] or (old_co - ci).days or 1)
        new_nights = (new_co - ci).days
        rate_used = (
            Decimal(str(body.overrideAmount))
            if body.overrideAmount is not None
            else Decimal(str(res["nightly_rate"] or 0))
        )
        fin = compute_extension_financials(
            old_nights=old_nights,
            new_nights=new_nights,
            effective_rate=rate_used,
            tax_rate_pct=policy["taxRatePct"],
            tax_mode=policy["taxMode"],
        )
        dates_short = f"{ci.strftime('%b %d')} – {new_co.strftime('%d')}"
        dates_full = f"{ci.strftime('%b %d')} – {new_co.strftime('%b %d')}"
        await session.execute(
            text(
                """
                UPDATE res.reservations
                SET nights = :n, check_out_date = :co, dates_short = :ds, dates_full = :df,
                    tax_amount = GREATEST(0, COALESCE(tax_amount, 0) + :tdelta)
                WHERE id = :id
                """
            ),
            {
                "n": new_nights,
                "co": new_co,
                "ds": dates_short,
                "df": dates_full,
                "tdelta": Decimal(0) if body.waiveFee else fin["roomTaxDelta"],
                "id": str(res["id"]),
            },
        )
        ch_lbl = res.get("channel") or "Direct"
        await session.execute(
            text(
                "UPDATE ops.front_desk_items SET meta = :meta, eta_or_time = :eta "
                "WHERE organization_id = :org AND code = :code"
            ),
            {
                "meta": f"{ch_lbl} · {new_nights} Night{'s' if new_nights != 1 else ''}",
                "eta": new_co.strftime("%b %d") if res["booking_status"] == "Checked In" else ci.strftime("%b %d"),
                "org": ctx.organization_id,
                "code": res_code,
            },
        )
        await session.execute(
            text("UPDATE bil.folios SET stay_dates = :sd WHERE organization_id = :org AND reservation_id = :code"),
            {"sd": dates_full, "org": ctx.organization_id, "code": res_code},
        )
        if not body.waiveFee and fin["roomGrossDelta"] != 0.0:
            applied_charge = fin["roomGrossDelta"]
            await post_stay_folio_adjustment(
                session,
                org_id=ctx.organization_id,
                prop_id=prop_id,
                reservation_code=res_code,
                guest_name=res["guest_name"],
                room_label=res["room_number"] or "TBD",
                stay_dates=dates_full,
                currency=curr,
                label=f"QR Stay Extension (+{fin['deltaNights']} Night(s) → {new_co.isoformat()})",
                category="room" if fin["deltaNights"] > 0 else "room_adjustment",
                gross_amount=applied_charge,
                tax_amount=fin["roomTaxDelta"],
                posted_by=ctx.email,
            )
        await record_stay_event(
            session,
            org_id=ctx.organization_id,
            prop_id=prop_id,
            reservation_code=res_code,
            event_type="stay_extended",
            room_number=res["room_number"] or "",
            previous_co_date=old_co,
            new_co_date=new_co,
            rate_delta=applied_charge,
            actor_id=ctx.user_id,
            actor_email=ctx.email,
            actor_name=ctx.full_name,
            actor_role=ctx.role,
            notes=f"Approved Guest QR extension ({old_co.isoformat()} → {new_co.isoformat()})",
        )

    elif rtype in ("early_checkin", "late_checkout"):
        tm = req_row["requested_time"] or ("11:00" if rtype == "early_checkin" else "15:00")
        if not body.waiveFee:
            raw_amt = (
                Decimal(str(body.overrideAmount))
                if body.overrideAmount is not None
                else Decimal(str(req_row["quoted_amount"] or 0))
            )
            # quoted_amount is already gross; if overrideAmount supplied, compute tax cleanly
            if body.overrideAmount is not None:
                _, f_tax, f_gross = compute_tax_breakdown(raw_amt, policy["taxRatePct"], policy["taxMode"])
                applied_charge = float(f_gross)
            else:
                _, f_tax, f_gross = compute_tax_breakdown(raw_amt, policy["taxRatePct"], "inclusive")
                applied_charge = float(raw_amt)
            if applied_charge > 0:
                await post_stay_folio_adjustment(
                    session,
                    org_id=ctx.organization_id,
                    prop_id=prop_id,
                    reservation_code=res_code,
                    guest_name=res["guest_name"],
                    room_label=res["room_number"] or "TBD",
                    stay_dates=res.get("dates_full") or "",
                    currency=curr,
                    label=f"QR {'Early Check-In' if rtype == 'early_checkin' else 'Late Check-Out'} Fee ({tm})",
                    category="fee",
                    gross_amount=applied_charge,
                    tax_amount=f_tax,
                    posted_by=ctx.email,
                )
        col_prefix = "early_checkin" if rtype == "early_checkin" else "late_checkout"
        eta_lbl = f"{'Early' if rtype == 'early_checkin' else 'Late'} {tm}"
        await session.execute(
            text(
                f"UPDATE res.reservations SET {col_prefix}_approved = TRUE, {col_prefix}_time = :tm, "
                f"{col_prefix}_fee = GREATEST({col_prefix}_fee, :fee) WHERE organization_id = :org AND code = :code"
            ),
            {"tm": tm, "fee": applied_charge, "org": ctx.organization_id, "code": res_code},
        )
        await session.execute(
            text(
                f"UPDATE ops.front_desk_items SET {col_prefix}_approved = TRUE, {col_prefix}_time = :tm, "
                f"{col_prefix}_fee = GREATEST({col_prefix}_fee, :fee), eta_or_time = :eta "
                "WHERE organization_id = :org AND code = :code"
            ),
            {"tm": tm, "fee": applied_charge, "eta": eta_lbl, "org": ctx.organization_id, "code": res_code},
        )
        if rtype == "early_checkin" and res["room_number"]:
            await session.execute(
                text(
                    "UPDATE ops.housekeeping_tasks SET priority = 'Urgent', subtitle = :sub "
                    "WHERE organization_id = :org AND property_id = :pid AND room = :rm AND status <> 'Inspected'"
                ),
                {
                    "sub": f"Rush Turn — Guest QR Early C/I approved at {tm} ({res_code})",
                    "org": ctx.organization_id,
                    "pid": prop_id,
                    "rm": res["room_number"],
                },
            )
        await record_stay_event(
            session,
            org_id=ctx.organization_id,
            prop_id=prop_id,
            reservation_code=res_code,
            event_type=f"{col_prefix}_fee_posted" if applied_charge > 0 else f"{col_prefix}_approved",
            room_number=res["room_number"] or "",
            fee_amount=applied_charge,
            actor_id=ctx.user_id,
            actor_email=ctx.email,
            actor_name=ctx.full_name,
            actor_role=ctx.role,
            notes=f"Approved Guest QR {col_prefix.replace('_', ' ')} at {tm}" + (" (Fee waived)" if body.waiveFee else ""),
        )

    elif rtype == "room_change" and body.targetRoomNumber.strip():
        new_rm_num = body.targetRoomNumber.strip()
        old_rm_num = res["room_number"]
        tgt = (
            await session.execute(
                text(
                    """
                    SELECT r.id, r.room_number, r.room_type, r.room_type_id, r.housekeeping,
                           r.occupancy, r.operational_status, r.base_rate_override, COALESCE(rt.base_rate, 0) AS rt_rate
                    FROM prop.rooms r LEFT JOIN prop.room_types rt ON rt.id = r.room_type_id
                    WHERE r.organization_id = :org AND r.property_id = :pid AND (r.room_number = :rn OR r.room_key = :rn) AND r.is_active = TRUE
                    """
                ),
                {"org": ctx.organization_id, "pid": prop_id, "rn": new_rm_num},
            )
        ).mappings().first()
        if not tgt:
            raise HTTPException(status_code=404, detail=f"Room '{new_rm_num}' not found")
        await validate_unit_and_hierarchy_availability(
            session, prop_id, tgt["room_number"], res["check_in_date"], res["check_out_date"], exclude_reservation_id=str(res["id"])
        )
        tgt_rate = (
            Decimal(str(body.overrideAmount))
            if body.overrideAmount is not None
            else (
                Decimal(str(tgt["base_rate_override"]))
                if tgt.get("base_rate_override") is not None
                else Decimal(str(tgt.get("rt_rate") or res["nightly_rate"] or 0))
            )
        )
        mv = compute_room_move_financials(
            old_nightly_rate=float(res["nightly_rate"] or 0),
            target_room_rate=tgt_rate,
            check_in_date=res["check_in_date"],
            check_out_date=res["check_out_date"],
            strategy="keep_original" if body.waiveFee else "use_target_rate",
            tax_rate_pct=policy["taxRatePct"],
            tax_mode=policy["taxMode"],
        )
        await session.execute(
            text(
                "UPDATE res.reservations SET room_number = :rm, room_type = :rt, room_type_id = :rtid, "
                "nightly_rate = :nrate, room_move_count = COALESCE(room_move_count, 0) + 1 WHERE id = :id"
            ),
            {
                "rm": tgt["room_number"],
                "rt": tgt["room_type"],
                "rtid": str(tgt["room_type_id"]) if tgt["room_type_id"] else None,
                "nrate": mv["newNightlyRate"],
                "id": str(res["id"]),
            },
        )
        await session.execute(
            text("UPDATE ops.front_desk_items SET room = :rm, room_type = :rt WHERE organization_id = :org AND code = :code"),
            {"rm": tgt["room_number"], "rt": tgt["room_type"], "org": ctx.organization_id, "code": res_code},
        )
        if mv["grossDelta"] != 0.0:
            applied_charge = mv["grossDelta"]
            await post_stay_folio_adjustment(
                session,
                org_id=ctx.organization_id,
                prop_id=prop_id,
                reservation_code=res_code,
                guest_name=res["guest_name"],
                room_label=tgt["room_number"],
                stay_dates=res.get("dates_full") or "",
                currency=curr,
                label=f"QR Room Upgrade ({old_rm_num} → {tgt['room_number']})",
                category="room" if applied_charge > 0 else "room_adjustment",
                gross_amount=applied_charge,
                tax_amount=mv["taxDelta"],
                posted_by=ctx.email,
            )
        if res["booking_status"] == "Checked In":
            await session.execute(
                text(
                    "UPDATE prop.rooms SET occupancy = 'Available', housekeeping = 'Dirty', operational_status = 'Dirty', occupant_or_note = '' "
                    "WHERE property_id = :pid AND room_number = :old_rm"
                ),
                {"pid": prop_id, "old_rm": old_rm_num},
            )
            await session.execute(
                text(
                    "UPDATE prop.rooms SET occupancy = 'Occupied', operational_status = 'Occupied', occupant_or_note = :gn "
                    "WHERE id = :rid"
                ),
                {"gn": res["guest_name"], "rid": str(tgt["id"])},
            )
        await record_stay_event(
            session,
            org_id=ctx.organization_id,
            prop_id=prop_id,
            reservation_code=res_code,
            event_type="room_moved",
            room_number=tgt["room_number"],
            previous_room=old_rm_num,
            rate_delta=applied_charge,
            actor_id=ctx.user_id,
            actor_email=ctx.email,
            actor_name=ctx.full_name,
            actor_role=ctx.role,
            notes=f"Approved Guest QR room change ({old_rm_num} → {tgt['room_number']})",
        )

    await session.execute(
        text(
            """
            UPDATE ops.stay_qr_requests
            SET status = 'approved',
                fee_waived = :waived,
                target_room_number = CASE WHEN :trm <> '' THEN :trm ELSE target_room_number END,
                reviewed_by = :by,
                reviewed_at = NOW(),
                staff_notes = :sn,
                updated_at = NOW()
            WHERE id = :rid
            """
        ),
        {
            "waived": body.waiveFee,
            "trm": body.targetRoomNumber.strip(),
            "by": reviewer,
            "sn": body.staffNotes.strip() or ("Approved (Complimentary)" if body.waiveFee else "Approved & applied"),
            "rid": req_id,
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action=f"frontdesk.qr_{rtype}_approved",
        entity_ref=res_code,
        metadata={"requestId": req_id, "appliedCharge": applied_charge, "feeWaived": body.waiveFee},
        reason=body.staffNotes.strip(),
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {
        "id": req_id,
        "status": "approved",
        "reservationCode": res_code,
        "requestType": rtype,
        "appliedCharge": applied_charge,
        "feeWaived": body.waiveFee,
    }


@app.post("/api/v1/front-desk/{code}/check-in")
async def check_in(
    code: str,
    request: Request,
    body: CheckInRequest = Body(default_factory=CheckInRequest),
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    """Commercial Check-In: supports inline room assignment, Dirty/OOO/DNR gates, Early Check-In Fee & Legal ID capture."""
    await ensure_phase17_r2_schema(session)
    await ensure_phase21_r3_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text(
                """
                SELECT f.id, f.property_id, f.guest_name, f.room, f.room_type, f.readiness,
                       f.balance, COALESCE(f.early_checkin_fee, 0) AS prev_eci_fee,
                       r.id AS room_uuid, r.housekeeping AS live_hk, r.occupancy AS live_occ,
                       r.operational_status AS live_op_status, r.category AS room_category,
                       h.room_number AS parent_hall_number, h.occupancy AS parent_hall_occ,
                       h.operational_status AS parent_hall_op_status,
                       res.id AS res_id, res.email AS res_email, res.dates_full, res.currency,
                       COALESCE(res.booking_status, 'Confirmed') AS res_booking_status,
                       res.check_in_date, res.check_out_date, COALESCE(res.nightly_rate, 0) AS nightly_rate
                FROM ops.front_desk_items f
                LEFT JOIN prop.rooms r
                  ON r.property_id = f.property_id AND r.room_number = f.room AND r.is_active = TRUE
                LEFT JOIN prop.rooms h
                  ON h.id = r.parent_unit_id AND h.is_active = TRUE
                LEFT JOIN res.reservations res
                  ON res.organization_id = f.organization_id AND res.code = f.code
                WHERE f.organization_id = :org AND f.code = :code
                FOR UPDATE OF f
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Arrival not found")

    target_room = body.roomNumber.strip() or (row["room"] or "")
    if not target_room:
        raise HTTPException(status_code=409, detail="Assign a physical room before check-in")

    # If user picked or changed room inline during Check-In, resolve & validate it atomically
    room_uuid = row["room_uuid"]
    live_hk = row["live_hk"]
    live_occ = row["live_occ"]
    live_op_status = row["live_op_status"]
    room_cat = row["room_category"]
    parent_hall_num = row["parent_hall_number"]
    parent_hall_occ = row["parent_hall_occ"]
    parent_hall_op = row["parent_hall_op_status"]
    if target_room != (row["room"] or ""):
        rm_new = (
            await session.execute(
                text(
                    """
                    SELECT r.id, r.room_number, r.room_type, r.housekeeping, r.occupancy, r.operational_status,
                           r.category, h.room_number AS hall_num, h.occupancy AS hall_occ, h.operational_status AS hall_op
                    FROM prop.rooms r
                    LEFT JOIN prop.rooms h ON h.id = r.parent_unit_id AND h.is_active = TRUE
                    WHERE r.property_id = :pid AND (r.room_number = :rn OR r.room_key = :rn) AND r.is_active = TRUE
                    """
                ),
                {"pid": str(row["property_id"]), "rn": target_room},
            )
        ).mappings().first()
        if not rm_new:
            raise HTTPException(status_code=404, detail=f"Unit '{target_room}' not found in property")
        target_room = rm_new["room_number"]
        await validate_unit_and_hierarchy_availability(
            session,
            str(row["property_id"]),
            target_room,
            row["check_in_date"] or date.today(),
            row["check_out_date"] or (date.today() + timedelta(days=1)),
            exclude_reservation_id=str(row["res_id"]) if row["res_id"] else None,
        )
        room_uuid = rm_new["id"]
        live_hk = rm_new["housekeeping"]
        live_occ = rm_new["occupancy"]
        live_op_status = rm_new["operational_status"]
        room_cat = rm_new["category"]
        parent_hall_num = rm_new["hall_num"]
        parent_hall_occ = rm_new["hall_occ"]
        parent_hall_op = rm_new["hall_op"]
        await session.execute(
            text("UPDATE res.reservations SET room_number = :rm, room_type = :rt WHERE organization_id = :org AND code = :code"),
            {"rm": target_room, "rt": rm_new["room_type"], "org": ctx.organization_id, "code": code},
        )
        await session.execute(
            text("UPDATE ops.front_desk_items SET room = :rm, room_type = :rt WHERE id = :id"),
            {"rm": target_room, "rt": rm_new["room_type"], "id": str(row["id"])},
        )

    if live_occ in RESTRICTING_OPERATIONAL_STATUSES or live_op_status in RESTRICTING_OPERATIONAL_STATUSES:
        raise HTTPException(
            status_code=409,
            detail=f"Unit {target_room} is {live_op_status or live_occ}. Move guest to an available unit first.",
        )

    if room_cat == "dormitory_bed" and (
        parent_hall_occ in RESTRICTING_OPERATIONAL_STATUSES
        or parent_hall_op in RESTRICTING_OPERATIONAL_STATUSES
    ):
        raise HTTPException(
            status_code=409,
            detail=f"Cannot check into bed {target_room}: parent hall {parent_hall_num} is {parent_hall_op or parent_hall_occ}.",
        )

    effective_hk = live_hk or row["readiness"]
    if effective_hk not in ("Inspected", "Clean"):
        if not body.overrideDirtyRoom:
            raise HTTPException(
                status_code=409,
                detail=f"Dirty-Room Gate: {target_room} is currently '{effective_hk}'. Housekeeping must inspect it first (or Manager override required).",
            )
        if not ctx.has_permission("frontdesk:override_dirty"):
            raise HTTPException(
                status_code=403,
                detail="Only a Manager, Administrator, or Owner can override a Dirty-Room check-in gate",
            )
        if not body.overrideReason.strip():
            raise HTTPException(
                status_code=422,
                detail="A written overrideReason is required to override a Dirty-Room gate",
            )
        await record_audit_log(
            session,
            organization_id=ctx.organization_id,
            actor_id=ctx.user_id,
            actor_email=ctx.email,
            actor_role=ctx.role,
            property_id=str(row["property_id"]),
            action="frontdesk.dirty_checkin_override",
            entity_ref=code,
            metadata={"room": target_room, "roomState": effective_hk},
            reason=body.overrideReason.strip(),
            ip_address=_client_ip(request),
        )

    # Check Do-Not-Rent (DNR) flag on Guest CRM (by email or NIC/Passport number)
    check_em = (row.get("res_email") or "").strip()
    check_idn = (getattr(body, "guestIdNumber", "") or "").strip()
    if check_em or check_idn:
        dnr = (
            await session.execute(
                text(
                    """
                    SELECT do_not_rent, dnr_reason FROM gst.guests
                    WHERE organization_id = :org
                      AND ((:em <> '' AND LOWER(email) = LOWER(:em)) OR (:idn <> '' AND LOWER(id_number) = LOWER(:idn)))
                    ORDER BY do_not_rent DESC
                    LIMIT 1
                    """
                ),
                {"org": ctx.organization_id, "em": check_em, "idn": check_idn},
            )
        ).mappings().first()
        if dnr and dnr["do_not_rent"]:
            if not body.overrideDnr:
                raise HTTPException(
                    status_code=409,
                    detail=f"Guest is flagged Do-Not-Rent (DNR): {dnr['dnr_reason'] or 'Restricted guest'}. Manager override required.",
                )
            if not ctx.has_permission("frontdesk:override_dirty"):
                raise HTTPException(status_code=403, detail="Only Management can override a DNR alert")
            await record_audit_log(
                session,
                organization_id=ctx.organization_id,
                actor_id=ctx.user_id,
                actor_email=ctx.email,
                actor_role=ctx.role,
                property_id=str(row["property_id"]),
                action="frontdesk.dnr_override",
                entity_ref=code,
                metadata={"guest": row["guest_name"], "dnrReason": dnr["dnr_reason"]},
                reason=body.overrideReason.strip() or "Manager override",
                ip_address=_client_ip(request),
            )

    # B7 Gate: Pending / Awaiting payment arrivals cannot check in without payment/confirmation or Manager override
    res_bstat = row.get("res_booking_status") or "Confirmed"
    if res_bstat in ("Pending", "Awaiting payment"):
        if not body.overrideUnconfirmed:
            raise HTTPException(
                status_code=409,
                detail=f"Reservation {code} is currently '{res_bstat}'. Confirm booking / record payment first or supply Manager override.",
            )
        if not ctx.has_permission("frontdesk:override_dirty"):
            raise HTTPException(status_code=403, detail="Only Management can override unconfirmed / awaiting payment check-in")
        await record_audit_log(
            session,
            organization_id=ctx.organization_id,
            actor_id=ctx.user_id,
            actor_email=ctx.email,
            actor_role=ctx.role,
            property_id=str(row["property_id"]),
            action="frontdesk.unconfirmed_checkin_override",
            entity_ref=code,
            metadata={"previousStatus": res_bstat},
            reason=body.overrideReason.strip() or "Manager override",
            ip_address=_client_ip(request),
        )

    # 1. Update Front Desk Queue
    await session.execute(
        text("UPDATE ops.front_desk_items SET queue = 'in-house', readiness = 'Occupied' WHERE id = :id"),
        {"id": str(row["id"])},
    )

    # 2. Update Reservation status + Legal ID/Passport capture
    await session.execute(
        text(
            """
            UPDATE res.reservations
            SET booking_status = 'Checked In',
                overview_status = 'Checked In',
                checked_in_at = NOW(),
                guest_id_type = CASE WHEN :idt <> '' THEN :idt ELSE guest_id_type END,
                guest_id_number = CASE WHEN :idn <> '' THEN :idn ELSE guest_id_number END,
                guest_nationality = CASE WHEN :nat <> '' THEN :nat ELSE guest_nationality END,
                guest_address = CASE WHEN :addr <> '' THEN :addr ELSE guest_address END
            WHERE organization_id = :org AND code = :code
            """
        ),
        {
            "idt": body.guestIdType.strip(),
            "idn": body.guestIdNumber.strip(),
            "nat": body.guestNationality.strip(),
            "addr": body.guestAddress.strip(),
            "org": ctx.organization_id,
            "code": code,
        },
    )

    # 3. Sync legal ID/Passport to Guest CRM
    if row["res_email"] and (body.guestIdNumber.strip() or body.guestNationality.strip()):
        await session.execute(
            text(
                """
                UPDATE gst.guests
                SET status = 'In-House',
                    id_type = CASE WHEN :idt <> '' THEN :idt ELSE id_type END,
                    id_number = CASE WHEN :idn <> '' THEN :idn ELSE id_number END,
                    nationality = CASE WHEN :nat <> '' THEN :nat ELSE nationality END,
                    address = CASE WHEN :addr <> '' THEN :addr ELSE address END
                WHERE organization_id = :org AND LOWER(email) = LOWER(:em)
                """
            ),
            {
                "idt": body.guestIdType.strip(),
                "idn": body.guestIdNumber.strip(),
                "nat": body.guestNationality.strip(),
                "addr": body.guestAddress.strip(),
                "org": ctx.organization_id,
                "em": row["res_email"],
            },
        )

    # 4. Sync physical Room occupancy & record status audit
    if room_uuid:
        prev_op = derive_effective_operational_status(live_occ, live_hk, live_op_status)
        await session.execute(
            text(
                """
                UPDATE prop.rooms
                SET occupancy = 'Occupied', operational_status = 'Occupied', occupant_or_note = :gn
                WHERE id = :rid
                """
            ),
            {"gn": row["guest_name"], "rid": str(room_uuid)},
        )
        if prev_op != "Occupied":
            await record_room_status_change(
                session,
                organization_id=ctx.organization_id,
                property_id=row["property_id"],
                room_id=room_uuid,
                room_number=target_room,
                actor_id=ctx.user_id,
                actor_email=ctx.email,
                actor_name=ctx.full_name,
                actor_role=ctx.role,
                previous_state=prev_op,
                new_state="Occupied",
                reason=f"Guest check-in ({code})",
                source="checkin",
                ip_address=_client_ip(request),
            )

    # 5. Optional Early Check-In fee posting or waiver
    early_fee_posted = 0.0
    updated_balance = float(row["balance"] or 0)
    prop_id_str = str(row["property_id"])
    if body.earlyCheckinAction in ("charge", "waive"):
        policy = await load_property_stay_policy(session, ctx.organization_id, prop_id_str)
        eci_time = body.earlyCheckinTime.strip() or local_hhmm_now(policy["timezone"])
        if body.earlyCheckinAction == "charge" and float(row["prev_eci_fee"] or 0) == 0.0:
            if body.earlyCheckinAmount is not None:
                _, e_tax, e_gross = compute_tax_breakdown(
                    Decimal(str(body.earlyCheckinAmount)), policy["taxRatePct"], policy["taxMode"]
                )
            else:
                q = compute_early_checkin_quote(
                    standard_checkin_time=policy["checkInTime"],
                    fee_type=policy["earlyCheckinFeeType"],
                    fee_value=policy["earlyCheckinFeeValue"],
                    nightly_rate=float(row.get("nightly_rate") or 0),
                    check_in_date=row.get("check_in_date"),
                    arrival_hhmm=eci_time,
                    tax_rate_pct=policy["taxRatePct"],
                    tax_mode=policy["taxMode"],
                )
                e_gross = Decimal(str(q["suggestedGrossAmount"]))
                e_tax = Decimal(str(q["suggestedTaxAmount"]))
            early_fee_posted = float(e_gross)
            if early_fee_posted > 0:
                f_res = await post_stay_folio_adjustment(
                    session,
                    org_id=ctx.organization_id,
                    prop_id=prop_id_str,
                    reservation_code=code,
                    guest_name=row["guest_name"],
                    room_label=target_room,
                    stay_dates=row.get("dates_full") or "",
                    currency=row.get("currency") or policy["currencyCode"],
                    label=f"Early Check-In Charge ({eci_time})",
                    category="fee",
                    gross_amount=early_fee_posted,
                    tax_amount=e_tax,
                    posted_by=ctx.email,
                )
                updated_balance = f_res["balance"]
        await session.execute(
            text(
                "UPDATE ops.front_desk_items SET early_checkin_approved = TRUE, early_checkin_time = :tm, "
                "early_checkin_fee = GREATEST(early_checkin_fee, :fee) WHERE id = :id"
            ),
            {"tm": eci_time, "fee": early_fee_posted, "id": str(row["id"])},
        )
        await session.execute(
            text(
                "UPDATE res.reservations SET early_checkin_approved = TRUE, early_checkin_time = :tm, "
                "early_checkin_fee = GREATEST(early_checkin_fee, :fee) WHERE organization_id = :org AND code = :code"
            ),
            {"tm": eci_time, "fee": early_fee_posted, "org": ctx.organization_id, "code": code},
        )
        await record_stay_event(
            session,
            org_id=ctx.organization_id,
            prop_id=prop_id_str,
            reservation_code=code,
            event_type="early_checkin_fee_posted" if early_fee_posted > 0 else "early_checkin_approved",
            room_number=target_room,
            fee_amount=early_fee_posted,
            actor_id=ctx.user_id,
            actor_email=ctx.email,
            actor_name=ctx.full_name,
            actor_role=ctx.role,
            notes=body.earlyCheckinReason.strip() or f"Early arrival at {eci_time} ({body.earlyCheckinAction})",
        )

    await record_stay_event(
        session,
        org_id=ctx.organization_id,
        prop_id=prop_id_str,
        reservation_code=code,
        event_type="checked_in",
        room_number=target_room,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_name=ctx.full_name,
        actor_role=ctx.role,
        notes=f"Checked into {target_room}" + (f" (ID verified: {body.guestIdType})" if body.guestIdNumber.strip() else ""),
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id_str,
        action="guest.checked_in",
        entity_ref=code,
        metadata={
            "room": target_room,
            "idCaptured": bool(body.guestIdNumber.strip()),
            "earlyCheckinFee": early_fee_posted,
        },
        ip_address=_client_ip(request),
    )
    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=row["property_id"],
        aggregate_type="front_desk",
        aggregate_id=UUID(str(row["id"])),
        event_type="guest.checked_in",
        payload={"code": code, "room": target_room},
    )
    await session.commit()
    await cache_set_json(
        f"room_status:version:{row['property_id']}",
        {"ts": datetime.now(timezone.utc).isoformat(), "room": target_room, "status": "Occupied"},
        ttl_seconds=3600,
    )
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    return {
        "id": code,
        "queue": "in-house",
        "readiness": "Occupied",
        "room": target_room,
        "idCaptured": bool(body.guestIdNumber.strip()),
        "earlyCheckinFee": early_fee_posted,
        "balance": updated_balance,
    }


@app.post("/api/v1/front-desk/{code}/check-out")
async def check_out(
    code: str,
    request: Request,
    body: CheckOutRequest = Body(default_factory=CheckOutRequest),
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    """Commercial Checkout: optional Late Check-Out charge, instant settlement payment, folio balance gate, Occupied -> Dirty & Auto-HK Turnover."""
    await ensure_phase17_r2_schema(session)
    await ensure_phase21_r3_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text(
                """
                SELECT f.id, f.property_id, f.guest_name, f.room, f.room_type, f.balance,
                       COALESCE(f.late_checkout_fee, 0) AS prev_lco_fee,
                       res.dates_full, res.currency, res.check_out_date,
                       COALESCE(res.nightly_rate, 0) AS nightly_rate,
                       COALESCE(res.total_amount, 0) AS res_total,
                       COALESCE(res.paid_amount, 0) AS res_paid
                FROM ops.front_desk_items f
                LEFT JOIN res.reservations res
                  ON res.organization_id = f.organization_id AND res.code = f.code
                WHERE f.organization_id = :org AND f.code = :code
                FOR UPDATE OF f
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Stay not found")

    prop_id_str = str(row["property_id"])
    policy = await load_property_stay_policy(session, ctx.organization_id, prop_id_str)
    current_balance = float(row["balance"] or 0)
    final_total = float(row.get("res_total") or current_balance or 0)
    paid_total = float(row.get("res_paid") or 0)
    late_fee_posted = 0.0

    # 1. Optional Late Check-Out fee posting or waiver (skips duplicate if already pre-charged)
    if body.lateCheckoutAction in ("charge", "waive"):
        lco_time = body.lateCheckoutTime.strip() or local_hhmm_now(policy["timezone"])
        if body.lateCheckoutAction == "charge" and float(row["prev_lco_fee"] or 0) == 0.0:
            if body.lateCheckoutAmount is not None:
                _, l_tax, l_gross = compute_tax_breakdown(
                    Decimal(str(body.lateCheckoutAmount)), policy["taxRatePct"], policy["taxMode"]
                )
            else:
                q = compute_late_checkout_quote(
                    standard_checkout_time=policy["checkOutTime"],
                    cutoff_time=policy["lateCheckoutCutoffTime"],
                    fee_type=policy["lateCheckoutFeeType"],
                    fee_value=policy["lateCheckoutFeeValue"],
                    nightly_rate=float(row.get("nightly_rate") or 0),
                    check_out_date=row.get("check_out_date"),
                    departure_hhmm=lco_time,
                    tax_rate_pct=policy["taxRatePct"],
                    tax_mode=policy["taxMode"],
                )
                l_gross = Decimal(str(q["suggestedGrossAmount"]))
                l_tax = Decimal(str(q["suggestedTaxAmount"]))
            late_fee_posted = float(l_gross)
            if late_fee_posted > 0:
                f_res = await post_stay_folio_adjustment(
                    session,
                    org_id=ctx.organization_id,
                    prop_id=prop_id_str,
                    reservation_code=code,
                    guest_name=row["guest_name"],
                    room_label=row["room"] or "TBD",
                    stay_dates=row.get("dates_full") or "",
                    currency=row.get("currency") or policy["currencyCode"],
                    label=f"Late Check-Out Charge ({lco_time})",
                    category="fee",
                    gross_amount=late_fee_posted,
                    tax_amount=l_tax,
                    posted_by=ctx.email,
                )
                current_balance = f_res["balance"]
                final_total = f_res["total"]
                paid_total = f_res["paid"]
        await session.execute(
            text(
                "UPDATE res.reservations SET late_checkout_approved = TRUE, late_checkout_time = :tm, "
                "late_checkout_fee = GREATEST(late_checkout_fee, :fee) WHERE organization_id = :org AND code = :code"
            ),
            {"tm": lco_time, "fee": late_fee_posted, "org": ctx.organization_id, "code": code},
        )
        await record_stay_event(
            session,
            org_id=ctx.organization_id,
            prop_id=prop_id_str,
            reservation_code=code,
            event_type="late_checkout_fee_posted" if late_fee_posted > 0 else "late_checkout_approved",
            room_number=row["room"] or "",
            fee_amount=late_fee_posted,
            actor_id=ctx.user_id,
            actor_email=ctx.email,
            actor_name=ctx.full_name,
            actor_role=ctx.role,
            notes=body.lateCheckoutReason.strip() or f"Departure at {lco_time} ({body.lateCheckoutAction})",
        )

    # 2. Optional Atomic Settlement Payment at Check-Out
    collected_payment = 0.0
    if float(body.collectPaymentAmount or 0) > 0:
        pay_res = await record_stay_payment_atomic(
            session,
            org_id=ctx.organization_id,
            prop_id=prop_id_str,
            reservation_code=code,
            guest_name=row["guest_name"],
            room_label=row["room"] or "TBD",
            stay_dates=row.get("dates_full") or "",
            currency=row.get("currency") or policy["currencyCode"],
            amount=body.collectPaymentAmount,
            method=body.paymentMethod.strip() or "Card",
            reference_no=body.paymentReference.strip(),
            received_by=ctx.email,
        )
        collected_payment = pay_res["appliedAmount"]
        current_balance = pay_res.get("balance", max(0.0, round(current_balance - collected_payment, 2)))
        final_total = pay_res.get("total", final_total)
        paid_total = pay_res.get("paid", paid_total + collected_payment)
        await record_stay_event(
            session,
            org_id=ctx.organization_id,
            prop_id=prop_id_str,
            reservation_code=code,
            event_type="payment_collected",
            room_number=row["room"] or "",
            fee_amount=collected_payment,
            actor_id=ctx.user_id,
            actor_email=ctx.email,
            actor_name=ctx.full_name,
            actor_role=ctx.role,
            notes=f"{body.paymentMethod} {policy['currencyCode']} {collected_payment:.2f}",
        )

    # 3. Balance Settlement Gate
    if current_balance > 0.01 and not body.allowUnsettled:
        raise HTTPException(
            status_code=409,
            detail=f"Folio has unpaid balance ({current_balance:.2f}). Settle payment first or authorize City Ledger checkout.",
        )

    await session.execute(text("DELETE FROM ops.front_desk_items WHERE id = :id"), {"id": str(row["id"])})
    await session.execute(
        text(
            """
            UPDATE res.reservations
            SET booking_status = 'Checked Out', overview_status = 'Checked Out', checked_out_at = NOW()
            WHERE organization_id = :org AND code = :code
            """
        ),
        {"org": ctx.organization_id, "code": code},
    )

    hk_task_code = None
    if row["room"]:
        rm_prev = (
            await session.execute(
                text(
                    """
                    SELECT id, occupancy, housekeeping, operational_status FROM prop.rooms
                    WHERE property_id = :pid AND room_number = :rm AND is_active = TRUE
                    FOR UPDATE
                    """
                ),
                {"pid": str(row["property_id"]), "rm": row["room"]},
            )
        ).mappings().first()
        prev_op = (
            derive_effective_operational_status(rm_prev["occupancy"], rm_prev["housekeeping"], rm_prev["operational_status"])
            if rm_prev
            else "Occupied"
        )
        await session.execute(
            text(
                """
                UPDATE prop.rooms
                SET occupancy = 'Available', housekeeping = 'Dirty', operational_status = 'Dirty', occupant_or_note = ''
                WHERE property_id = :pid AND room_number = :rm
                """
            ),
            {"pid": str(row["property_id"]), "rm": row["room"]},
        )
        if rm_prev and prev_op != "Dirty":
            await record_room_status_change(
                session,
                organization_id=ctx.organization_id,
                property_id=row["property_id"],
                room_id=rm_prev["id"],
                room_number=row["room"],
                actor_id=ctx.user_id,
                actor_email=ctx.email,
                actor_name=ctx.full_name,
                actor_role=ctx.role,
                previous_state=prev_op,
                new_state="Dirty",
                reason=f"Guest check-out ({code})",
                source="checkout",
                ip_address=_client_ip(request),
            )
        hk_seq = (await session.execute(text("SELECT nextval('ops.housekeeping_code_seq')"))).scalar()
        hk_task_code = f"HK-{hk_seq}"
        await session.execute(
            text(
                """
                INSERT INTO ops.housekeeping_tasks (
                    organization_id, property_id, code, room, room_type,
                    task_type, subtitle, priority, assigned_staff, status, category
                )
                VALUES (
                    :org, :prop, :code, :rm, :rt, 'Checkout Turnover',
                    :sub, 'High', NULL, 'Dirty', 'cleaning'
                )
                """
            ),
            {
                "org": ctx.organization_id,
                "prop": str(row["property_id"]),
                "code": hk_task_code,
                "rm": row["room"],
                "rt": row["room_type"],
                "sub": f"Auto-created on checkout of {row['guest_name']} ({code})",
            },
        )

    await record_stay_event(
        session,
        org_id=ctx.organization_id,
        prop_id=str(row["property_id"]),
        reservation_code=code,
        event_type="checked_out",
        room_number=row["room"] or "",
        fee_amount=late_fee_posted,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_name=ctx.full_name,
        actor_role=ctx.role,
        notes=(
            f"Checked out ({'City Ledger' if body.allowUnsettled else 'Settled'})"
            + (f" · Late C/O fee {late_fee_posted:.2f}" if late_fee_posted > 0 else "")
            + (f" · Paid {collected_payment:.2f} via {body.paymentMethod}" if collected_payment > 0 else "")
        ),
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(row["property_id"]),
        action="guest.checked_out",
        entity_ref=code,
        metadata={
            "room": row["room"],
            "autoHousekeepingTask": hk_task_code,
            "unsettledOverride": body.allowUnsettled,
            "lateCheckoutFee": late_fee_posted,
            "collectedPayment": collected_payment,
            "remainingBalance": current_balance,
        },
        reason=body.reason,
        ip_address=_client_ip(request),
    )
    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=row["property_id"],
        aggregate_type="front_desk",
        aggregate_id=UUID(str(row["id"])),
        event_type="guest.checked_out",
        payload={"code": code, "room": row["room"], "housekeeping_task": hk_task_code},
    )
    await session.commit()
    if row["room"]:
        await cache_set_json(
            f"room_status:version:{row['property_id']}",
            {"ts": datetime.now(timezone.utc).isoformat(), "room": row["room"], "status": "Dirty"},
            ttl_seconds=3600,
        )
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    return {
        "id": code,
        "status": "checked_out",
        "housekeepingTask": hk_task_code,
        "lateCheckoutFee": late_fee_posted,
        "collectedPayment": collected_payment,
        "finalTotal": final_total,
        "paidAmount": paid_total,
        "remainingBalance": current_balance,
    }


@app.post("/api/v1/front-desk/{code}/assign-room")
async def assign_room(
    code: str,
    body: AssignRoomRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase17_r2_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    fd = (
        await session.execute(
            text(
                """
                SELECT f.property_id, res.id AS res_id, res.check_in_date, res.check_out_date
                FROM ops.front_desk_items f
                LEFT JOIN res.reservations res
                  ON res.organization_id = f.organization_id AND res.code = f.code
                WHERE f.organization_id = :org AND f.code = :code
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not fd:
        raise HTTPException(status_code=404, detail="Arrival not found")

    prop_id = str(fd["property_id"])
    rm = (
        await session.execute(
            text(
                """
                SELECT r.id, r.room_number, r.housekeeping, r.occupancy, r.operational_status,
                       r.category, r.parent_unit_id,
                       h.room_number AS hall_number, h.occupancy AS hall_occ,
                       h.housekeeping AS hall_hk, h.operational_status AS hall_op
                FROM prop.rooms r
                LEFT JOIN prop.rooms h ON h.id = r.parent_unit_id AND h.is_active = TRUE
                WHERE r.property_id = :pid AND (r.room_number = :rm OR r.room_key = :rm) AND r.is_active = TRUE
                """
            ),
            {"pid": prop_id, "rm": body.room},
        )
    ).mappings().first()
    if not rm:
        raise HTTPException(status_code=404, detail=f"Unit '{body.room}' not found in property")

    unit_op = derive_effective_operational_status(rm["occupancy"], rm["housekeeping"], rm["operational_status"])
    if unit_op in RESTRICTING_OPERATIONAL_STATUSES:
        raise HTTPException(status_code=409, detail=f"Unit {rm['room_number']} is currently {unit_op} and cannot be assigned.")
    if rm["category"] == "dormitory_bed" and rm["parent_unit_id"]:
        hall_op = derive_effective_operational_status(rm["hall_occ"], rm["hall_hk"], rm["hall_op"])
        if hall_op in RESTRICTING_OPERATIONAL_STATUSES:
            raise HTTPException(
                status_code=409,
                detail=f"Cannot assign bed {rm['room_number']}: parent hall {rm['hall_number']} is {hall_op}.",
            )

    ci = fd["check_in_date"] or date.today()
    co = fd["check_out_date"] or (ci + timedelta(days=1))
    await validate_unit_and_hierarchy_availability(
        session,
        prop_id,
        rm["room_number"],
        ci,
        co,
        exclude_reservation_id=str(fd["res_id"]) if fd["res_id"] else None,
    )

    real_num = rm["room_number"]
    real_hk = rm["housekeeping"]
    await session.execute(
        text(
            """
            UPDATE ops.front_desk_items
            SET room = :room, readiness = :hk
            WHERE organization_id = :org AND code = :code
            """
        ),
        {"room": real_num, "hk": real_hk, "org": ctx.organization_id, "code": code},
    )
    await session.execute(
        text("UPDATE res.reservations SET room_number = :room WHERE organization_id = :org AND code = :code"),
        {"room": real_num, "org": ctx.organization_id, "code": code},
    )
    if ci <= date.today() and unit_op in ("Available", "Inspected"):
        await session.execute(
            text("UPDATE prop.rooms SET occupancy = 'Reserved', operational_status = 'Reserved' WHERE id = :id"),
            {"id": str(rm["id"])},
        )
        await record_room_status_change(
            session,
            organization_id=ctx.organization_id,
            property_id=prop_id,
            room_id=rm["id"],
            room_number=real_num,
            actor_id=ctx.user_id,
            actor_email=ctx.email,
            actor_name=ctx.full_name,
            actor_role=ctx.role,
            previous_state=unit_op,
            new_state="Reserved",
            reason=f"Assigned to arrival ({code})",
            source="reservation",
            ip_address=_client_ip(request),
        )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="frontdesk.room_assigned",
        entity_ref=code,
        metadata={"room": real_num, "readiness": real_hk},
        ip_address=_client_ip(request),
    )
    await session.commit()
    await cache_set_json(
        f"room_status:version:{prop_id}",
        {"ts": datetime.now(timezone.utc).isoformat(), "room": real_num, "status": "Reserved" if ci <= date.today() and unit_op in ("Available", "Inspected") else unit_op},
        ttl_seconds=3600,
    )
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    return {"id": code, "room": real_num, "readiness": real_hk}


@app.post("/api/v1/front-desk/{code}/payment")
async def record_desk_payment(
    code: str,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text(
                """
                UPDATE ops.front_desk_items SET balance = 0
                WHERE organization_id = :org AND code = :code
                RETURNING property_id
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Stay not found")
    await session.execute(
        text(
            """
            UPDATE res.reservations SET paid_amount = total_amount, payment_status = 'Paid'
            WHERE organization_id = :org AND code = :code
            """
        ),
        {"org": ctx.organization_id, "code": code},
    )
    try:
        async with session.begin_nested():
            fol = (
                await session.execute(
                    text(
                        "SELECT id, currency, balance_amount FROM bil.folios "
                        "WHERE organization_id = :org AND reservation_id = :code FOR UPDATE"
                    ),
                    {"org": ctx.organization_id, "code": code},
                )
            ).mappings().first()
            if fol and Decimal(str(fol["balance_amount"] or 0)) > Decimal("0.00"):
                rem_bal = Decimal(str(fol["balance_amount"]))
                await session.execute(
                    text(
                        "INSERT INTO bil.payments (id, organization_id, folio_id, amount, currency, method, status, received_by) "
                        "VALUES (:pid, :org, :fid, :amt, :cur, 'Cash', 'Captured', :by)"
                    ),
                    {"pid": str(uuid4()), "org": ctx.organization_id, "fid": str(fol["id"]), "amt": rem_bal, "cur": fol["currency"] or "USD", "by": ctx.email},
                )
                await session.execute(
                    text(
                        "INSERT INTO bil.folio_items (organization_id, folio_id, label, amount, currency, is_credit, window_no, category, charge_date, posted_by) "
                        "VALUES (:org, :fid, 'Front Desk Payment Settlement', :amt, :cur, TRUE, 1, 'payment', CURRENT_DATE, :by)"
                    ),
                    {"org": ctx.organization_id, "fid": str(fol["id"]), "amt": -rem_bal, "cur": fol["currency"] or "USD", "by": ctx.email},
                )
            await session.execute(
                text(
                    "UPDATE bil.folios SET balance_amount = 0, status = 'Settled' "
                    "WHERE organization_id = :org AND reservation_id = :code"
                ),
                {"org": ctx.organization_id, "code": code},
            )
    except Exception:
        pass
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(row["property_id"]),
        action="frontdesk.payment_settled",
        entity_ref=code,
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"id": code, "balance": 0.0}


@app.post("/api/v1/front-desk/walk-in", status_code=status.HTTP_201_CREATED)
async def create_walk_in(
    body: WalkInRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase17_r2_schema(session)
    await ensure_phase21_r3_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx)
    seq_val = (await session.execute(text("SELECT nextval('res.reservation_code_seq')"))).scalar()
    code = f"VRV-{seq_val}"

    rm = (
        await session.execute(
            text(
                """
                SELECT id, room_number, room_type, room_type_id, base_rate_override, housekeeping, occupancy, operational_status
                FROM prop.rooms
                WHERE property_id = :pid AND (room_number = :rm OR room_key = :rm) AND is_active = TRUE
                """
            ),
            {"pid": prop_id, "rm": body.room},
        )
    ).mappings().first()
    if rm:
        op = derive_effective_operational_status(rm["occupancy"], rm["housekeeping"], rm["operational_status"])
        if op in RESTRICTING_OPERATIONAL_STATUSES:
            raise HTTPException(status_code=409, detail=f"Unit {rm['room_number']} is {op} and cannot take walk-ins.")

    room_num = rm["room_number"] if rm else body.room
    room_type = rm["room_type"] if rm else "Standard Room"
    rt_id = str(rm["room_type_id"]) if rm and rm.get("room_type_id") else None
    ci = date.today()
    co = ci + timedelta(days=body.nights)
    await validate_unit_and_hierarchy_availability(session, prop_id, room_num, ci, co)

    rt_row = (
        await session.execute(
            text(
                """
                SELECT id, name, base_rate
                FROM prop.room_types
                WHERE property_id = :pid AND (CAST(id AS text) = :rtid OR name = :rtname)
                ORDER BY CASE WHEN CAST(id AS text) = :rtid THEN 0 ELSE 1 END
                LIMIT 1
                """
            ),
            {"pid": prop_id, "rtid": rt_id or "", "rtname": room_type},
        )
    ).mappings().first()
    if not rt_id and rt_row:
        rt_id = str(rt_row["id"])
    raw_rate = (
        rm.get("base_rate_override")
        if rm and rm.get("base_rate_override") is not None
        else (rt_row["base_rate"] if rt_row else 0)
    )
    nightly_rate = to_money(raw_rate)
    policy = await load_property_stay_policy(session, ctx.organization_id, prop_id)
    room_subtotal = to_money(nightly_rate * body.nights)
    net_amt, tax_amt, gross_amt = compute_tax_breakdown(
        room_subtotal, policy["taxRatePct"], policy["taxMode"]
    )
    currency = policy["currencyCode"] or "USD"
    dates_short = f"{ci.strftime('%b %d')}–{co.strftime('%d')}" if ci.month == co.month else f"{ci.strftime('%b %d')}–{co.strftime('%b %d')}"
    dates_full = f"{ci.strftime('%b %d')} – {co.strftime('%b %d, %Y')}"
    nightly_brk = [
        {"date": (ci + timedelta(days=i)).isoformat(), "rate": float(nightly_rate)}
        for i in range(body.nights)
    ]

    res_id = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO res.reservations (
                id, organization_id, property_id, room_type_id, code, guest_name, guests_label,
                email, phone, room_number, room_type, check_in_date, check_out_date,
                dates_short, dates_full, nights, nightly_rate, subtotal_amount,
                discount_amount, promo_code, service_charge_amount, tax_amount,
                total_amount, paid_amount, currency, nightly_breakdown, special_requests,
                channel, payment_status, booking_status, overview_status,
                checked_in_at, actual_checkin_time
            )
            VALUES (
                :id, :org, :prop, :rt_id, :code, :gn, '1 Adult',
                :em, '', :rn, :rt, :ci, :co,
                :ds, :df, :n, :nr, :sub,
                0, NULL, 0, :tx,
                :tot, 0, :cur, CAST(:brk AS jsonb), 'Walk-in check-in at front desk',
                'Walk-In', 'Pending', 'Checked In', 'Checked In',
                NOW(), :act_in
            )
            """
        ),
        {
            "id": res_id,
            "org": ctx.organization_id,
            "prop": prop_id,
            "rt_id": rt_id,
            "code": code,
            "gn": body.guestName.strip(),
            "em": body.email.strip() or "walkin@guest.local",
            "rn": room_num,
            "rt": room_type,
            "ci": ci,
            "co": co,
            "ds": dates_short,
            "df": dates_full,
            "n": body.nights,
            "nr": nightly_rate,
            "sub": net_amt,
            "tx": tax_amt,
            "tot": gross_amt,
            "cur": currency[:3],
            "brk": json.dumps(nightly_brk),
            "act_in": local_hhmm_now(policy.get("timezone")),
        },
    )

    await session.execute(
        text(
            """
            INSERT INTO ops.front_desk_items (
                organization_id, property_id, code, guest_name, meta,
                room, room_type, readiness, eta_or_time, balance, queue
            )
            VALUES (
                :org, :prop, :code, :gn, :meta,
                :room, :rt, 'Occupied', :eta, :bal, 'in-house'
            )
            """
        ),
        {
            "org": ctx.organization_id,
            "prop": prop_id,
            "code": code,
            "gn": body.guestName.strip(),
            "meta": f"Walk-In · {body.nights} Night{'s' if body.nights > 1 else ''}",
            "room": room_num,
            "rt": room_type,
            "eta": co.strftime("%b %d"),
            "bal": gross_amt,
        },
    )
    if float(gross_amt) > 0:
        await post_stay_folio_adjustment(
            session,
            org_id=ctx.organization_id,
            prop_id=prop_id,
            reservation_code=code,
            guest_name=body.guestName.strip(),
            room_label=room_num,
            stay_dates=dates_full,
            currency=currency[:3],
            label=f"Room Charge · {body.nights} Night{'s' if body.nights != 1 else ''} ({room_num})",
            category="room",
            gross_amount=gross_amt,
            tax_amount=tax_amt,
            posted_by=ctx.email,
        )
    await record_stay_event(
        session,
        org_id=ctx.organization_id,
        prop_id=prop_id,
        reservation_code=code,
        event_type="checked_in",
        room_number=room_num,
        new_co_date=co,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_name=ctx.full_name,
        actor_role=ctx.role,
        notes=f"Walk-In Check-In · {body.nights} night(s) ({currency[:3]} {gross_amt})",
        metadata={"channel": "Walk-In", "roomNumber": room_num, "nights": body.nights},
    )
    if rm:
        prev_op = derive_effective_operational_status(rm["occupancy"], rm["housekeeping"], rm["operational_status"])
        await session.execute(
            text(
                "UPDATE prop.rooms SET occupancy = 'Occupied', operational_status = 'Occupied', occupant_or_note = :gn "
                "WHERE id = :rid"
            ),
            {"gn": body.guestName.strip(), "rid": str(rm["id"])},
        )
        if prev_op != "Occupied":
            await record_room_status_change(
                session,
                organization_id=ctx.organization_id,
                property_id=prop_id,
                room_id=rm["id"],
                room_number=room_num,
                actor_id=ctx.user_id,
                actor_email=ctx.email,
                actor_name=ctx.full_name,
                actor_role=ctx.role,
                previous_state=prev_op,
                new_state="Occupied",
                reason=f"Walk-in check-in ({code})",
                source="checkin",
                ip_address=_client_ip(request),
            )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="frontdesk.walk_in",
        entity_ref=code,
        metadata={"guestName": body.guestName.strip(), "room": room_num, "nights": body.nights},
        ip_address=_client_ip(request),
    )
    await session.commit()
    await cache_set_json(
        f"room_status:version:{prop_id}",
        {"ts": datetime.now(timezone.utc).isoformat(), "room": room_num, "status": "Occupied"},
        ttl_seconds=3600,
    )
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    return {"id": code, "guestName": body.guestName.strip(), "room": room_num, "queue": "in-house"}


# ---------------------------------------------------------------------------
# Housekeeping Board (Live Sync back to Rooms & Front Desk)
# ---------------------------------------------------------------------------
@app.get("/api/v1/housekeeping")
async def list_housekeeping(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12c_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT code, room, room_type, task_type, subtitle, priority,
                       assigned_staff, status, category,
                       COALESCE(completion_photo_url, '') AS completion_photo_url
                FROM ops.housekeeping_tasks
                WHERE organization_id = :org AND property_id = :pid
                ORDER BY created_at DESC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()
    return [
        {
            "id": r["code"],
            "room": r["room"],
            "roomType": r["room_type"],
            "taskType": r["task_type"],
            "subtitle": r["subtitle"],
            "priority": r["priority"],
            "assignedStaff": r["assigned_staff"],
            "status": r["status"],
            "category": r["category"],
            "completionPhotoUrl": r["completion_photo_url"] or "",
        }
        for r in rows
    ]


@app.post("/api/v1/housekeeping", status_code=status.HTTP_201_CREATED)
async def create_housekeeping_task(
    body: CreateHousekeepingRequest,
    ctx: TenantContext = Depends(require_permission("operations:housekeeping")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx)
    hk_seq = (await session.execute(text("SELECT nextval('ops.housekeeping_code_seq')"))).scalar()
    code = f"HK-{hk_seq}"
    st = "Cleaning" if body.assignedStaff else "Dirty"
    await session.execute(
        text(
            """
            INSERT INTO ops.housekeeping_tasks (
                organization_id, property_id, code, room, room_type,
                task_type, subtitle, priority, assigned_staff, status, category
            )
            VALUES (
                :org, :prop, :code, :rm, :rt, :tt,
                'Scheduled today', :pr, :asg, :st, 'cleaning'
            )
            """
        ),
        {
            "org": ctx.organization_id,
            "prop": prop_id,
            "code": code,
            "rm": body.room,
            "rt": body.roomType,
            "tt": body.taskType,
            "pr": body.priority,
            "asg": body.assignedStaff,
            "st": st,
        },
    )
    await session.execute(
        text(
            """
            UPDATE prop.rooms
            SET housekeeping = :st,
                operational_status = CASE WHEN occupancy NOT IN ('Occupied', 'Maintenance', 'Blocked', 'Out of Order') THEN :st ELSE operational_status END
            WHERE property_id = :pid AND room_number = :rm
            """
        ),
        {"st": st, "pid": prop_id, "rm": body.room},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="housekeeping.task_created",
        entity_ref=code,
        metadata={"room": body.room, "taskType": body.taskType, "priority": body.priority, "assignedStaff": body.assignedStaff},
    )
    await session.commit()
    await cache_set_json(
        f"room_status:version:{prop_id}",
        {"ts": datetime.now(timezone.utc).isoformat(), "room": body.room, "status": st},
        ttl_seconds=3600,
    )
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    return {
        "id": code,
        "room": body.room,
        "roomType": body.roomType,
        "taskType": body.taskType,
        "subtitle": "Scheduled today",
        "priority": body.priority,
        "assignedStaff": body.assignedStaff,
        "status": st,
        "category": "cleaning",
    }


@app.post("/api/v1/housekeeping/{code}/assign")
async def assign_housekeeping_task(
    code: str,
    body: AssignTaskRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("operations:housekeeping")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase17_r2_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text(
                """
                UPDATE ops.housekeeping_tasks
                SET assigned_staff = :staff, status = 'Cleaning'
                WHERE organization_id = :org AND code = :code
                RETURNING property_id, room
                """
            ),
            {"staff": body.staffName, "org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if row:
        rm_prev = (
            await session.execute(
                text(
                    "SELECT id, occupancy, housekeeping, operational_status FROM prop.rooms "
                    "WHERE property_id = :pid AND room_number = :rm AND is_active = TRUE FOR UPDATE"
                ),
                {"pid": str(row["property_id"]), "rm": row["room"]},
            )
        ).mappings().first()
        if rm_prev:
            prev_op = derive_effective_operational_status(
                rm_prev["occupancy"], rm_prev["housekeeping"], rm_prev["operational_status"]
            )
            await session.execute(
                text(
                    """
                    UPDATE prop.rooms
                    SET housekeeping = 'Cleaning',
                        operational_status = CASE WHEN occupancy NOT IN ('Occupied', 'Maintenance', 'Blocked', 'Out of Order') THEN 'Cleaning' ELSE operational_status END
                    WHERE id = :rid
                    """
                ),
                {"rid": str(rm_prev["id"])},
            )
            if prev_op not in ("Occupied", "Maintenance", "Blocked") and prev_op != "Cleaning":
                await record_room_status_change(
                    session,
                    organization_id=ctx.organization_id,
                    property_id=row["property_id"],
                    room_id=rm_prev["id"],
                    room_number=row["room"],
                    actor_id=ctx.user_id,
                    actor_email=ctx.email,
                    actor_name=ctx.full_name,
                    actor_role=ctx.role,
                    previous_state=prev_op,
                    new_state="Cleaning",
                    reason=f"Housekeeping task {code} assigned to {body.staffName}",
                    source="housekeeping",
                    ip_address=_client_ip(request),
                )
        await cache_set_json(
            f"room_status:version:{row['property_id']}",
            {"ts": datetime.now(timezone.utc).isoformat(), "room": row["room"], "status": "Cleaning"},
            ttl_seconds=3600,
        )
        await record_audit_log(
            session,
            organization_id=ctx.organization_id,
            actor_id=ctx.user_id,
            actor_email=ctx.email,
            actor_role=ctx.role,
            property_id=str(row["property_id"]),
            action="housekeeping.task_assigned",
            entity_ref=code,
            metadata={"room": row["room"], "assignedStaff": body.staffName},
            ip_address=_client_ip(request),
        )
    await session.commit()
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    return {"id": code, "assignedStaff": body.staffName, "status": "Cleaning"}


class AmenityUsageInput(BaseModel):
    itemName: str = Field(min_length=1, max_length=120)
    qtyUsed: int = Field(ge=1, le=50, default=1)
    chargedToFolio: bool = False


class CompleteHousekeepingRequest(BaseModel):
    photoBase64: str | None = Field(default=None, max_length=1_200_000)
    amenitiesUsed: list[AmenityUsageInput] = Field(default_factory=list)


@app.post("/api/v1/housekeeping/{code}/complete")
async def complete_housekeeping_task(
    code: str,
    request: Request,
    body: CompleteHousekeepingRequest | None = Body(default=None),
    ctx: TenantContext = Depends(require_permission("operations:housekeeping")),
    session: AsyncSession = Depends(get_db_session),
):
    """Completing housekeeping moves unit to Inspected (Cleaning -> Inspected) awaiting authorized release to Available."""
    await ensure_phase12c_schema(session)
    await ensure_phase17_r2_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    photo_url = (body.photoBase64 or "").strip() if body else ""
    row = (
        await session.execute(
            text(
                """
                UPDATE ops.housekeeping_tasks
                SET status = 'Inspected',
                    category = 'inspections',
                    completion_photo_url = CASE WHEN :photo <> '' THEN :photo ELSE completion_photo_url END
                WHERE organization_id = :org AND code = :code
                RETURNING property_id, room
                """
            ),
            {"org": ctx.organization_id, "code": code, "photo": photo_url},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Housekeeping task not found")

    amenities_logged = 0
    if body and body.amenitiesUsed:
        for am in body.amenitiesUsed:
            await session.execute(
                text(
                    """
                    INSERT INTO ops.room_amenity_logs (
                        organization_id, property_id, room_number, housekeeping_task_code,
                        item_name, qty_used, charged_to_folio, logged_by
                    )
                    VALUES (:org, :pid, :rm, :hkc, :iname, :qty, :chg, :by)
                    """
                ),
                {
                    "org": ctx.organization_id,
                    "pid": str(row["property_id"]),
                    "rm": row["room"],
                    "hkc": code,
                    "iname": am.itemName.strip(),
                    "qty": am.qtyUsed,
                    "chg": am.chargedToFolio,
                    "by": ctx.email,
                },
            )
            amenities_logged += 1

    rm_prev = (
        await session.execute(
            text(
                "SELECT id, occupancy, housekeeping, operational_status FROM prop.rooms "
                "WHERE property_id = :pid AND room_number = :rm AND is_active = TRUE FOR UPDATE"
            ),
            {"pid": str(row["property_id"]), "rm": row["room"]},
        )
    ).mappings().first()
    if rm_prev:
        prev_op = derive_effective_operational_status(
            rm_prev["occupancy"], rm_prev["housekeeping"], rm_prev["operational_status"]
        )
        await session.execute(
            text(
                """
                UPDATE prop.rooms
                SET housekeeping = 'Inspected',
                    operational_status = CASE WHEN occupancy NOT IN ('Occupied', 'Maintenance', 'Blocked', 'Out of Order') THEN 'Inspected' ELSE operational_status END,
                    occupancy = CASE WHEN occupancy IN ('Maintenance', 'Blocked', 'Out of Order') THEN 'Available' ELSE occupancy END
                WHERE id = :rid
                """
            ),
            {"rid": str(rm_prev["id"])},
        )
        if prev_op != "Inspected":
            await record_room_status_change(
                session,
                organization_id=ctx.organization_id,
                property_id=row["property_id"],
                room_id=rm_prev["id"],
                room_number=row["room"],
                actor_id=ctx.user_id,
                actor_email=ctx.email,
                actor_name=ctx.full_name,
                actor_role=ctx.role,
                previous_state=prev_op,
                new_state="Inspected",
                reason=f"Housekeeping inspection completed ({code})",
                source="housekeeping",
                ip_address=_client_ip(request),
            )
    await session.execute(
        text(
            """
            UPDATE ops.front_desk_items SET readiness = 'Inspected'
            WHERE property_id = :pid AND room = :rm AND queue = 'arrivals'
            """
        ),
        {"pid": str(row["property_id"]), "rm": row["room"]},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(row["property_id"]),
        action="housekeeping.task_completed",
        entity_ref=code,
        metadata={"room": row["room"], "amenitiesLogged": amenities_logged, "photoSaved": bool(photo_url)},
        ip_address=_client_ip(request),
    )
    await session.commit()
    await cache_set_json(
        f"room_status:version:{row['property_id']}",
        {"ts": datetime.now(timezone.utc).isoformat(), "room": row["room"], "status": "Inspected"},
        ttl_seconds=3600,
    )
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    return {
        "id": code,
        "room": row["room"],
        "status": "Inspected",
        "photoSaved": bool(photo_url),
        "amenitiesLogged": amenities_logged,
    }


@app.get("/api/v1/housekeeping/amenities")
async def list_housekeeping_amenities(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("operations:housekeeping")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12c_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT id, room_number, housekeeping_task_code, item_name, qty_used,
                       charged_to_folio, logged_by, created_at
                FROM ops.room_amenity_logs
                WHERE organization_id = :org AND property_id = :pid
                ORDER BY created_at DESC
                LIMIT 100
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "roomNumber": r["room_number"],
            "taskCode": r["housekeeping_task_code"],
            "itemName": r["item_name"],
            "qtyUsed": int(r["qty_used"]),
            "chargedToFolio": bool(r["charged_to_folio"]),
            "loggedBy": r["logged_by"],
            "createdAt": r["created_at"].isoformat() if r["created_at"] else "",
        }
        for r in rows
    ]


# ---------------------------------------------------------------------------
# Maintenance Work Orders + OOO Date Blocking + Room Repair History (R6)
# ---------------------------------------------------------------------------
async def _record_maintenance_event(
    session: AsyncSession,
    *,
    organization_id: str,
    property_id: str,
    ticket_id: str,
    ticket_code: str,
    room_number: str,
    event_type: str,
    ctx: TenantContext,
    from_status: str = "",
    to_status: str = "",
    assigned_to: str | None = None,
    notes: str = "",
) -> None:
    await session.execute(
        text(
            """
            INSERT INTO ops.maintenance_logs (
                organization_id, property_id, ticket_id, ticket_code, room_number,
                event_type, actor_id, actor_email, actor_name, actor_role,
                from_status, to_status, assigned_to, notes
            )
            VALUES (
                :org, :pid, :tid, :tcode, :rn,
                :etype, :aid, :aemail, :aname, :arole,
                :fst, :tst, :asg, :notes
            )
            """
        ),
        {
            "org": organization_id,
            "pid": property_id,
            "tid": ticket_id,
            "tcode": ticket_code,
            "rn": room_number,
            "etype": event_type,
            "aid": ctx.user_id,
            "aemail": ctx.email,
            "aname": ctx.full_name or ctx.email,
            "arole": ctx.role,
            "fst": from_status,
            "tst": to_status,
            "asg": assigned_to,
            "notes": (notes or "").strip(),
        },
    )


def _serialize_maintenance_ticket(r: dict) -> dict:
    return {
        "uuid": str(r["id"]),
        "id": r["code"],
        "roomNumber": r["room_number"],
        "title": r["title"],
        "description": r.get("description") or "",
        "category": r.get("category") or "General",
        "priority": r["priority"],
        "status": r["status"],
        "blocksRoom": bool(r["blocks_room"]),
        "oooStartDate": r["ooo_start_date"].isoformat() if r.get("ooo_start_date") else None,
        "oooEndDate": r["ooo_end_date"].isoformat() if r.get("ooo_end_date") else None,
        "reportedBy": r.get("reported_by") or "",
        "assignedTo": r.get("assigned_to"),
        "assignedBy": r.get("assigned_by") or "",
        "assignedAt": r["assigned_at"].isoformat() if r.get("assigned_at") else None,
        "startedAt": r["started_at"].isoformat() if r.get("started_at") else None,
        "resolvedBy": r.get("resolved_by") or "",
        "resolutionNotes": r.get("resolution_notes") or "",
        "estimatedCost": float(r.get("estimated_cost") or 0),
        "resolvedAt": r["resolved_at"].isoformat() if r.get("resolved_at") else None,
        "createdAt": r["created_at"].isoformat() if r.get("created_at") else None,
    }


@app.get("/api/v1/maintenance")
async def list_maintenance(
    property_id: str | None = Query(default=None),
    room_number: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase19_r6_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT id, code, room_number, title, description, category, priority, status,
                       blocks_room, ooo_start_date, ooo_end_date, reported_by,
                       assigned_to, assigned_by, assigned_at, started_at,
                       resolved_by, resolution_notes, estimated_cost, resolved_at, created_at
                FROM ops.maintenance_tickets
                WHERE organization_id = :org AND property_id = :pid
                  AND (:rn IS NULL OR LOWER(room_number) = LOWER(:rn))
                ORDER BY CASE WHEN status = 'Resolved' THEN 1 ELSE 0 END ASC, created_at DESC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "rn": room_number.strip() if room_number else None},
        )
    ).mappings().all()
    return [_serialize_maintenance_ticket(dict(r)) for r in rows]


@app.post("/api/v1/maintenance", status_code=status.HTTP_201_CREATED)
async def create_maintenance_ticket(
    body: CreateMaintenanceRequest,
    request: Request,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Create Maintenance Work Order, optionally assign immediately, and optionally place an ACID OOO date block."""
    await ensure_phase19_r6_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "maintenance_ooo")
    prop_id = await _resolve_property_id(session, ctx)

    rm = (
        await session.execute(
            text(
                """
                SELECT id, room_number, room_type, category FROM prop.rooms
                WHERE organization_id = :org AND property_id = :pid
                  AND (room_number = :rn OR room_key = :rn) AND is_active = TRUE
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "rn": body.roomNumber.strip()},
        )
    ).mappings().first()
    if not rm:
        raise HTTPException(status_code=404, detail=f"Room '{body.roomNumber}' not found in property")

    ooo_start = body.oooStartDate or date.today()
    ooo_end = body.oooEndDate or (ooo_start + timedelta(days=2))
    if body.blocksRoom and ooo_end <= ooo_start:
        raise HTTPException(status_code=422, detail="oooEndDate must be strictly after oooStartDate")

    # Guard: cannot place OOO block over an active reservation (including child beds of a dormitory hall) without moving guest first
    if body.blocksRoom:
        conflict = (
            await session.execute(
                text(
                    """
                    SELECT r.code, r.guest_name, r.dates_full FROM res.reservations r
                    WHERE r.property_id = :pid
                      AND r.booking_status NOT IN ('Cancelled', 'Checked Out', 'No-Show')
                      AND r.stay_range && daterange(:sd, :ed, '[)')
                      AND (
                          r.room_number = :rn
                          OR r.room_number IN (
                              SELECT b.room_number FROM prop.rooms b
                              WHERE b.parent_unit_id = :rm_id AND b.is_active = TRUE
                          )
                      )
                    LIMIT 1
                    """
                ),
                {"pid": prop_id, "rn": rm["room_number"], "rm_id": str(rm["id"]), "sd": ooo_start, "ed": ooo_end},
            )
        ).mappings().first()
        if conflict:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"Cannot block {rm['room_number']} OOO: active reservation {conflict['code']} "
                    f"({conflict['guest_name']}, {conflict['dates_full']}) overlaps. Move guest to another room first."
                ),
            )

    mt_seq = (await session.execute(text("SELECT nextval('ops.maintenance_code_seq')"))).scalar()
    mt_code = f"MT-{mt_seq}"
    mt_id = str(uuid4())
    assignee = (body.assignedTo or "").strip() or None
    initial_status = "In Progress" if assignee else "Open"
    now_ts = datetime.now(timezone.utc)

    await session.execute(
        text(
            """
            INSERT INTO ops.maintenance_tickets (
                id, organization_id, property_id, code, room_number, title, description,
                category, priority, status, blocks_room, ooo_start_date, ooo_end_date,
                reported_by, assigned_to, assigned_by, assigned_at, started_at, estimated_cost
            )
            VALUES (
                :id, :org, :pid, :code, :rn, :title, :desc,
                :cat, :prio, :st, :blk, :sd, :ed,
                :rep, :asg, :asg_by, :asg_at, :st_at, :ecost
            )
            """
        ),
        {
            "id": mt_id,
            "org": ctx.organization_id,
            "pid": prop_id,
            "code": mt_code,
            "rn": rm["room_number"],
            "title": body.title.strip(),
            "desc": body.description.strip(),
            "cat": (body.category or "General").strip()[:48],
            "prio": body.priority,
            "st": initial_status,
            "blk": body.blocksRoom,
            "sd": ooo_start if body.blocksRoom else None,
            "ed": ooo_end if body.blocksRoom else None,
            "rep": ctx.full_name or ctx.email,
            "asg": assignee,
            "asg_by": ctx.email if assignee else "",
            "asg_at": now_ts if assignee else None,
            "st_at": now_ts if assignee else None,
            "ecost": float(body.estimatedCost or 0),
        },
    )
    await _record_maintenance_event(
        session,
        organization_id=ctx.organization_id,
        property_id=prop_id,
        ticket_id=mt_id,
        ticket_code=mt_code,
        room_number=rm["room_number"],
        event_type="reported",
        ctx=ctx,
        from_status="",
        to_status="Open",
        notes=f"[{body.priority}] {body.title.strip()}" + (f" — {body.description.strip()}" if body.description.strip() else ""),
    )
    if assignee:
        await _record_maintenance_event(
            session,
            organization_id=ctx.organization_id,
            property_id=prop_id,
            ticket_id=mt_id,
            ticket_code=mt_code,
            room_number=rm["room_number"],
            event_type="assigned",
            ctx=ctx,
            from_status="Open",
            to_status="In Progress",
            assigned_to=assignee,
            notes=f"Assigned on fault creation to {assignee}",
        )

    if body.blocksRoom:
        await ensure_phase18_r4_schema(session)
        try:
            await session.execute(
                text(
                    """
                    INSERT INTO prop.room_blocks (
                        organization_id, property_id, room_id, room_number, block_type,
                        start_date, end_date, reason, maintenance_ticket_id,
                        created_by, created_by_email, created_by_name
                    )
                    VALUES (
                        :org, :pid, :rid, :rn, 'OOO',
                        :sd, :ed, :reason, :mt_id,
                        :by, :bemail, :bname
                    )
                    """
                ),
                {
                    "org": ctx.organization_id,
                    "pid": prop_id,
                    "rid": str(rm["id"]),
                    "rn": rm["room_number"],
                    "sd": ooo_start,
                    "ed": ooo_end,
                    "reason": f"{mt_code}: {body.title.strip()}",
                    "mt_id": mt_id,
                    "by": ctx.user_id,
                    "bemail": ctx.email,
                    "bname": ctx.full_name or ctx.email,
                },
            )
        except IntegrityError as exc:
            await session.rollback()
            raise HTTPException(
                status_code=409,
                detail=f"Room {rm['room_number']} already has an overlapping OOO/iCal block for those dates",
            ) from exc

        if ooo_start <= date.today() < ooo_end:
            await ensure_phase17_r2_schema(session)
            await session.execute(
                text(
                    """
                    UPDATE prop.rooms
                    SET occupancy = 'Blocked', housekeeping = 'Maintenance', operational_status = 'Blocked', occupant_or_note = :note
                    WHERE id = :rid
                    """
                ),
                {"note": f"{mt_code}: {body.title.strip()[:80]}", "rid": str(rm["id"])},
            )
            await record_room_status_change(
                session,
                organization_id=ctx.organization_id,
                property_id=prop_id,
                room_id=rm["id"],
                room_number=rm["room_number"],
                actor_id=ctx.user_id,
                actor_email=ctx.email,
                actor_name=ctx.full_name,
                actor_role=ctx.role,
                previous_state="Available",
                new_state="Blocked",
                reason=f"{mt_code}: {body.title.strip()}",
                source="maintenance",
                ip_address=_client_ip(request),
            )

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="maintenance.created",
        entity_ref=mt_code,
        metadata={
            "room": rm["room_number"],
            "blocksRoom": body.blocksRoom,
            "title": body.title.strip(),
            "category": body.category,
            "priority": body.priority,
            "assignedTo": assignee,
        },
        ip_address=_client_ip(request),
    )
    await session.commit()
    await cache_set_json(
        f"room_status:version:{prop_id}",
        {"ts": datetime.now(timezone.utc).isoformat(), "room": rm["room_number"], "status": "Blocked" if body.blocksRoom else "Maintenance"},
        ttl_seconds=3600,
    )
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    return {
        "uuid": mt_id,
        "id": mt_code,
        "roomNumber": rm["room_number"],
        "title": body.title.strip(),
        "category": (body.category or "General").strip()[:48],
        "priority": body.priority,
        "status": initial_status,
        "assignedTo": assignee,
        "blocksRoom": body.blocksRoom,
        "oooStartDate": ooo_start.isoformat() if body.blocksRoom else None,
        "oooEndDate": ooo_end.isoformat() if body.blocksRoom else None,
    }


@app.post("/api/v1/maintenance/{code}/assign")
async def assign_maintenance_ticket(
    code: str,
    body: AssignMaintenanceRequest,
    request: Request,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Assign or reassign a maintenance fault to a technician and move Open -> In Progress."""
    await ensure_phase19_r6_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prev = (
        await session.execute(
            text(
                """
                SELECT id, property_id, room_number, status, assigned_to, priority
                FROM ops.maintenance_tickets
                WHERE organization_id = :org AND code = :code
                FOR UPDATE
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not prev:
        raise HTTPException(status_code=404, detail="Maintenance ticket not found")
    if prev["status"] == "Resolved":
        raise HTTPException(status_code=409, detail="Cannot assign a resolved ticket; reopen it first.")

    assignee = body.assignedTo.strip()
    new_prio = body.priority or prev["priority"]
    await session.execute(
        text(
            """
            UPDATE ops.maintenance_tickets
            SET assigned_to = :asg,
                assigned_by = :asg_by,
                assigned_at = COALESCE(assigned_at, NOW()),
                started_at = COALESCE(started_at, NOW()),
                status = 'In Progress',
                priority = :prio
            WHERE id = :id
            """
        ),
        {"asg": assignee, "asg_by": ctx.email, "prio": new_prio, "id": str(prev["id"])},
    )
    prop_id = str(prev["property_id"])
    await _record_maintenance_event(
        session,
        organization_id=ctx.organization_id,
        property_id=prop_id,
        ticket_id=str(prev["id"]),
        ticket_code=code,
        room_number=prev["room_number"],
        event_type="assigned",
        ctx=ctx,
        from_status=prev["status"],
        to_status="In Progress",
        assigned_to=assignee,
        notes=body.notes.strip() or f"Assigned to {assignee}" + (f" (previously {prev['assigned_to']})" if prev["assigned_to"] else ""),
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="maintenance.assigned",
        entity_ref=code,
        metadata={"room": prev["room_number"], "assignedTo": assignee, "previousAssignee": prev["assigned_to"], "priority": new_prio},
        reason=body.notes.strip(),
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"id": code, "roomNumber": prev["room_number"], "assignedTo": assignee, "status": "In Progress", "priority": new_prio}


@app.patch("/api/v1/maintenance/{code}")
async def update_maintenance_ticket(
    code: str,
    body: UpdateMaintenanceRequest,
    request: Request,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Update fault details, priority, category, or estimated repair cost."""
    await ensure_phase19_r6_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prev = (
        await session.execute(
            text(
                """
                SELECT id, property_id, room_number, title, description, category, priority, status, assigned_to, estimated_cost
                FROM ops.maintenance_tickets
                WHERE organization_id = :org AND code = :code
                FOR UPDATE
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not prev:
        raise HTTPException(status_code=404, detail="Maintenance ticket not found")

    new_title = body.title.strip() if body.title is not None else prev["title"]
    new_desc = body.description.strip() if body.description is not None else prev["description"]
    new_cat = body.category.strip()[:48] if body.category is not None else prev["category"]
    new_prio = body.priority if body.priority is not None else prev["priority"]
    new_asg = (body.assignedTo.strip() or None) if body.assignedTo is not None else prev["assigned_to"]
    new_cost = float(body.estimatedCost) if body.estimatedCost is not None else float(prev["estimated_cost"] or 0)

    await session.execute(
        text(
            """
            UPDATE ops.maintenance_tickets
            SET title = :t, description = :d, category = :c, priority = :p,
                assigned_to = :a, estimated_cost = :ec
            WHERE id = :id
            """
        ),
        {"t": new_title, "d": new_desc, "c": new_cat, "p": new_prio, "a": new_asg, "ec": new_cost, "id": str(prev["id"])},
    )
    prop_id = str(prev["property_id"])
    await _record_maintenance_event(
        session,
        organization_id=ctx.organization_id,
        property_id=prop_id,
        ticket_id=str(prev["id"]),
        ticket_code=code,
        room_number=prev["room_number"],
        event_type="updated",
        ctx=ctx,
        from_status=prev["status"],
        to_status=prev["status"],
        assigned_to=new_asg,
        notes=body.notes.strip() or f"Updated ticket details (Priority: {new_prio}, Category: {new_cat})",
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="maintenance.updated",
        entity_ref=code,
        metadata={"room": prev["room_number"], "priority": new_prio, "category": new_cat, "estimatedCost": new_cost},
        reason=body.notes.strip(),
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"id": code, "status": prev["status"], "priority": new_prio, "category": new_cat, "estimatedCost": new_cost}


@app.post("/api/v1/maintenance/{code}/resolve")
async def resolve_maintenance_ticket(
    code: str,
    request: Request,
    body: ResolveMaintenanceRequest = Body(default_factory=ResolveMaintenanceRequest),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Resolve ticket, record closure notes, release OOO date block, and auto-create Post-Maintenance Housekeeping Inspect task."""
    await ensure_phase19_r6_schema(session)
    await ensure_phase18_r4_schema(session)
    await ensure_phase17_r2_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)

    notes = (body.resolutionNotes or "").strip() or "Repaired and ready for housekeeping inspection"
    resolver = (body.resolvedBy or "").strip() or ctx.full_name or ctx.email

    ticket = (
        await session.execute(
            text(
                """
                UPDATE ops.maintenance_tickets
                SET status = 'Resolved',
                    resolved_at = NOW(),
                    resolved_by = :rby,
                    resolution_notes = :rnotes,
                    estimated_cost = COALESCE(:acost, estimated_cost)
                WHERE organization_id = :org AND code = :code AND status <> 'Resolved'
                RETURNING id, property_id, room_number, title, blocks_room, status, assigned_to
                """
            ),
            {"org": ctx.organization_id, "code": code, "rby": resolver, "rnotes": notes, "acost": body.actualCost},
        )
    ).mappings().first()
    if not ticket:
        raise HTTPException(status_code=404, detail="Open maintenance ticket not found")

    prop_id = str(ticket["property_id"])
    rm_num = ticket["room_number"]

    # Release OOO block(s) linked to this ticket
    await session.execute(
        text(
            """
            UPDATE prop.room_blocks
            SET is_active = FALSE, released_at = NOW(), released_by = :uid,
                released_by_email = :uemail, release_reason = :rreason, updated_at = NOW()
            WHERE maintenance_ticket_id = :mt_id AND is_active = TRUE
            """
        ),
        {"mt_id": str(ticket["id"]), "uid": ctx.user_id, "uemail": ctx.email, "rreason": f"Maintenance resolved ({code}): {notes[:200]}"},
    )

    # Restore room from Blocked/Maintenance -> Dirty (pending post-maintenance inspection)
    rm_prev = (
        await session.execute(
            text(
                "SELECT id, room_type, occupancy, housekeeping, operational_status FROM prop.rooms "
                "WHERE property_id = :pid AND room_number = :rn AND is_active = TRUE FOR UPDATE"
            ),
            {"pid": prop_id, "rn": rm_num},
        )
    ).mappings().first()
    if rm_prev:
        prev_op = derive_effective_operational_status(
            rm_prev["occupancy"], rm_prev["housekeeping"], rm_prev["operational_status"]
        )
        await session.execute(
            text(
                """
                UPDATE prop.rooms
                SET occupancy = CASE WHEN occupancy IN ('Blocked', 'Out of Order', 'Maintenance') THEN 'Available' ELSE occupancy END,
                    operational_status = CASE WHEN operational_status IN ('Blocked', 'Out of Order', 'Maintenance') THEN 'Dirty' ELSE operational_status END,
                    housekeeping = 'Dirty',
                    occupant_or_note = 'Post-maintenance inspect'
                WHERE id = :rid
                """
            ),
            {"rid": str(rm_prev["id"])},
        )
        if prev_op != "Dirty":
            await record_room_status_change(
                session,
                organization_id=ctx.organization_id,
                property_id=prop_id,
                room_id=rm_prev["id"],
                room_number=rm_num,
                actor_id=ctx.user_id,
                actor_email=ctx.email,
                actor_name=ctx.full_name,
                actor_role=ctx.role,
                previous_state=prev_op,
                new_state="Dirty",
                reason=f"Maintenance resolved ({code}): {notes}",
                source="maintenance",
                ip_address=_client_ip(request),
            )
    await cache_set_json(
        f"room_status:version:{prop_id}",
        {"ts": datetime.now(timezone.utc).isoformat(), "room": rm_num, "status": "Dirty"},
        ttl_seconds=3600,
    )

    # Auto-create Housekeeping Inspection task
    hk_seq = (await session.execute(text("SELECT nextval('ops.housekeeping_code_seq')"))).scalar()
    hk_code = f"HK-{hk_seq}"
    await session.execute(
        text(
            """
            INSERT INTO ops.housekeeping_tasks (
                organization_id, property_id, code, room, room_type,
                task_type, subtitle, priority, assigned_staff, status, category
            )
            VALUES (
                :org, :pid, :hk_code, :rn, :rt,
                'Post-Maintenance Inspect', :sub, 'High', NULL, 'Dirty', 'inspections'
            )
            """
        ),
        {
            "org": ctx.organization_id,
            "pid": prop_id,
            "hk_code": hk_code,
            "rn": rm_num,
            "rt": rm_prev["room_type"] if rm_prev else "Room",
            "sub": f"Resolved {code}: {ticket['title'][:80]}",
        },
    )

    await _record_maintenance_event(
        session,
        organization_id=ctx.organization_id,
        property_id=prop_id,
        ticket_id=str(ticket["id"]),
        ticket_code=code,
        room_number=rm_num,
        event_type="resolved",
        ctx=ctx,
        from_status="In Progress" if ticket["assigned_to"] else "Open",
        to_status="Resolved",
        assigned_to=ticket["assigned_to"],
        notes=notes,
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="maintenance.resolved",
        entity_ref=code,
        metadata={"room": rm_num, "autoHousekeepingTask": hk_code, "resolvedBy": resolver},
        reason=notes,
        ip_address=_client_ip(request),
    )
    await session.commit()
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    return {"id": code, "status": "Resolved", "roomNumber": rm_num, "housekeepingTask": hk_code, "resolutionNotes": notes}


@app.post("/api/v1/maintenance/{code}/reopen")
async def reopen_maintenance_ticket(
    code: str,
    body: ReopenMaintenanceRequest,
    request: Request,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Reopen a previously resolved maintenance fault if issue recurs."""
    await ensure_phase19_r6_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prev = (
        await session.execute(
            text(
                """
                SELECT id, property_id, room_number, status, assigned_to
                FROM ops.maintenance_tickets
                WHERE organization_id = :org AND code = :code
                FOR UPDATE
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not prev:
        raise HTTPException(status_code=404, detail="Maintenance ticket not found")
    if prev["status"] != "Resolved":
        raise HTTPException(status_code=409, detail="Only Resolved tickets can be reopened")

    new_asg = (body.assignedTo.strip() if body.assignedTo else None) or prev["assigned_to"]
    new_st = "In Progress" if new_asg else "Open"
    await session.execute(
        text("UPDATE ops.maintenance_tickets SET status = :st, resolved_at = NULL, assigned_to = :asg WHERE id = :id"),
        {"st": new_st, "asg": new_asg, "id": str(prev["id"])},
    )
    prop_id = str(prev["property_id"])
    await _record_maintenance_event(
        session,
        organization_id=ctx.organization_id,
        property_id=prop_id,
        ticket_id=str(prev["id"]),
        ticket_code=code,
        room_number=prev["room_number"],
        event_type="reopened",
        ctx=ctx,
        from_status="Resolved",
        to_status=new_st,
        assigned_to=new_asg,
        notes=body.reason.strip(),
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="maintenance.reopened",
        entity_ref=code,
        metadata={"room": prev["room_number"], "assignedTo": new_asg},
        reason=body.reason.strip(),
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"id": code, "status": new_st, "assignedTo": new_asg}


@app.get("/api/v1/maintenance/{code}/history")
async def get_maintenance_ticket_history(
    code: str,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Return ticket details and chronological maintenance fault timeline."""
    await ensure_phase19_r6_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    t = (
        await session.execute(
            text(
                """
                SELECT id, code, room_number, title, description, category, priority, status,
                       blocks_room, ooo_start_date, ooo_end_date, reported_by,
                       assigned_to, assigned_by, assigned_at, started_at,
                       resolved_by, resolution_notes, estimated_cost, resolved_at, created_at
                FROM ops.maintenance_tickets
                WHERE organization_id = :org AND code = :code
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not t:
        raise HTTPException(status_code=404, detail="Maintenance ticket not found")

    events = (
        await session.execute(
            text(
                """
                SELECT id, event_type, actor_email, actor_name, actor_role,
                       from_status, to_status, assigned_to, notes, created_at
                FROM ops.maintenance_logs
                WHERE organization_id = :org AND ticket_code = :code
                ORDER BY created_at DESC
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().all()
    return {
        "ticket": _serialize_maintenance_ticket(dict(t)),
        "events": [
            {
                "id": str(e["id"]),
                "eventType": e["event_type"],
                "actorEmail": e["actor_email"],
                "actorName": e["actor_name"],
                "actorRole": e["actor_role"],
                "fromStatus": e["from_status"],
                "toStatus": e["to_status"],
                "assignedTo": e["assigned_to"],
                "notes": e["notes"],
                "createdAt": e["created_at"].isoformat() if e["created_at"] else None,
            }
            for e in events
        ],
    }


@app.get("/api/v1/maintenance/rooms/{room_number}/history")
async def get_room_maintenance_history(
    room_number: str,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Return full chronological maintenance & repair log for a specific room, villa, or dormitory unit."""
    await ensure_phase19_r6_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, property_id)
    rn = room_number.strip()

    tickets = (
        await session.execute(
            text(
                """
                SELECT id, code, room_number, title, description, category, priority, status,
                       blocks_room, ooo_start_date, ooo_end_date, reported_by,
                       assigned_to, assigned_by, assigned_at, started_at,
                       resolved_by, resolution_notes, estimated_cost, resolved_at, created_at
                FROM ops.maintenance_tickets
                WHERE organization_id = :org AND property_id = :pid AND LOWER(room_number) = LOWER(:rn)
                ORDER BY created_at DESC
                LIMIT 100
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "rn": rn},
        )
    ).mappings().all()

    events = (
        await session.execute(
            text(
                """
                SELECT id, ticket_code, event_type, actor_email, actor_name, actor_role,
                       from_status, to_status, assigned_to, notes, created_at
                FROM ops.maintenance_logs
                WHERE organization_id = :org AND property_id = :pid AND LOWER(room_number) = LOWER(:rn)
                ORDER BY created_at DESC
                LIMIT 150
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "rn": rn},
        )
    ).mappings().all()

    serialized = [_serialize_maintenance_ticket(dict(t)) for t in tickets]
    return {
        "roomNumber": rn,
        "summary": {
            "totalFaults": len(serialized),
            "openFaults": sum(1 for x in serialized if x["status"] != "Resolved"),
            "resolvedFaults": sum(1 for x in serialized if x["status"] == "Resolved"),
            "totalCost": round(sum(x["estimatedCost"] for x in serialized), 2),
        },
        "tickets": serialized,
        "events": [
            {
                "id": str(e["id"]),
                "ticketCode": e["ticket_code"],
                "eventType": e["event_type"],
                "actorEmail": e["actor_email"],
                "actorName": e["actor_name"],
                "actorRole": e["actor_role"],
                "fromStatus": e["from_status"],
                "toStatus": e["to_status"],
                "assignedTo": e["assigned_to"],
                "notes": e["notes"],
                "createdAt": e["created_at"].isoformat() if e["created_at"] else None,
            }
            for e in events
        ],
    }


# ---------------------------------------------------------------------------
# Phase 3: One-Click Idempotent Night Audit & Front-Desk Cash Shifts
# ---------------------------------------------------------------------------
class RunNightAuditRequest(BaseModel):
    businessDate: date | None = None
    noShowCodes: list[str] = Field(default_factory=list)
    chargeNoShowPenalty: bool = True
    postNightlyRoomCharges: bool = True


class OpenShiftRequest(BaseModel):
    openingCash: Decimal = Field(default=Decimal("0.00"), ge=Decimal("0"))


class CloseShiftRequest(BaseModel):
    actualCash: Decimal = Field(ge=Decimal("0"))
    handoverNotes: str = ""


@app.get("/api/v1/night-audit/preview")
async def night_audit_preview(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("operations:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    """Pre-flight checklist before closing the hotel business date."""
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "night_audit")
    prop_id = await _resolve_property_id(session, ctx, property_id)

    prop = (
        await session.execute(
            text(
                """
                SELECT id, name, currency_code, business_date, tax_rate_pct, tax_mode
                FROM prop.properties WHERE id = :pid
                """
            ),
            {"pid": prop_id},
        )
    ).mappings().first()
    bdate = prop["business_date"] or date.today()
    tax_pct = Decimal(str(prop["tax_rate_pct"] or 0))

    already_run = (
        (
            await session.execute(
                text("SELECT id FROM ops.night_audit_runs WHERE property_id = :pid AND business_date = :bd"),
                {"pid": prop_id, "bd": bdate},
            )
        ).first()
        is not None
        or bdate > date.today()
    )

    in_house = (
        await session.execute(
            text(
                """
                SELECT code, guest_name, room_number, room_type, nightly_rate, check_out_date
                FROM res.reservations
                WHERE organization_id = :org AND property_id = :pid AND booking_status = 'Checked In'
                ORDER BY room_number ASC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()

    pending_arrivals = (
        await session.execute(
            text(
                """
                SELECT code, guest_name, room_number, room_type, nightly_rate, check_in_date
                FROM res.reservations
                WHERE organization_id = :org AND property_id = :pid
                  AND booking_status = 'Confirmed' AND check_in_date <= :bd
                ORDER BY check_in_date ASC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "bd": bdate},
        )
    ).mappings().all()

    est_room_rev = Decimal("0.00")
    est_tax = Decimal("0.00")
    unsettled_deps = []
    for r in in_house:
        nr = to_money(r["nightly_rate"] or 0)
        est_room_rev += nr
        if tax_pct > 0:
            if (prop["tax_mode"] or "exclusive") == "inclusive":
                div = Decimal("1") + tax_pct / Decimal("100")
                est_tax += to_money(nr - to_money(nr / div))
            else:
                est_tax += to_money(nr * tax_pct / Decimal("100"))
        if r["check_out_date"] and r["check_out_date"] <= bdate:
            unsettled_deps.append(
                {
                    "code": r["code"],
                    "guestName": r["guest_name"],
                    "roomNumber": r["room_number"],
                    "checkOutDate": r["check_out_date"].isoformat(),
                }
            )

    history_rows = (
        await session.execute(
            text(
                """
                SELECT id, business_date, status, rooms_posted, room_revenue_posted,
                       tax_posted, no_shows_marked, unsettled_departures, flash_report,
                       run_by_email, completed_at
                FROM ops.night_audit_runs
                WHERE organization_id = :org AND property_id = :pid
                ORDER BY business_date DESC
                LIMIT 14
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()

    return {
        "propertyName": prop["name"],
        "currencyCode": prop["currency_code"] or "USD",
        "businessDate": bdate.isoformat(),
        "alreadyRunToday": already_run,
        "inHouseCount": len(in_house),
        "inHouseRooms": [
            {
                "code": r["code"],
                "guestName": r["guest_name"],
                "roomNumber": r["room_number"],
                "roomType": r["room_type"],
                "nightlyRate": float(r["nightly_rate"] or 0),
            }
            for r in in_house
        ],
        "pendingArrivals": [
            {
                "code": r["code"],
                "guestName": r["guest_name"],
                "roomNumber": r["room_number"],
                "nightlyRate": float(r["nightly_rate"] or 0),
                "checkInDate": r["check_in_date"].isoformat() if r["check_in_date"] else None,
            }
            for r in pending_arrivals
        ],
        "unsettledDepartures": unsettled_deps,
        "estimatedRoomRevenue": float(to_money(est_room_rev)),
        "estimatedTax": float(to_money(est_tax)),
        "history": [
            {
                "id": str(h["id"]),
                "businessDate": h["business_date"].isoformat(),
                "status": h["status"],
                "roomsPosted": h["rooms_posted"],
                "roomRevenuePosted": float(h["room_revenue_posted"]),
                "taxPosted": float(h["tax_posted"]),
                "noShowsMarked": h["no_shows_marked"],
                "unsettledDepartures": h["unsettled_departures"],
                "flashReport": h["flash_report"] or {},
                "runByEmail": h["run_by_email"],
                "completedAt": h["completed_at"].isoformat() if h["completed_at"] else None,
            }
            for h in history_rows
        ],
    }


@app.post("/api/v1/night-audit/run")
async def run_night_audit(
    request: Request,
    body: RunNightAuditRequest = Body(default_factory=RunNightAuditRequest),
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("operations:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    """Idempotent ACID Night Audit: locks business_date, posts nightly room+tax, marks No-Shows, advances date +1, saves Flash Report."""
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "night_audit")
    prop_id = await _resolve_property_id(session, ctx, property_id)

    prop = (
        await session.execute(
            text(
                """
                SELECT id, name, currency_code, business_date, tax_rate_pct, tax_mode
                FROM prop.properties WHERE id = :pid FOR UPDATE
                """
            ),
            {"pid": prop_id},
        )
    ).mappings().first()
    bdate = prop["business_date"] or date.today()
    if body.businessDate is not None and body.businessDate != bdate:
        await session.rollback()
        raise HTTPException(
            status_code=409,
            detail=f"Night Audit for {body.businessDate.isoformat()} has already been closed (current business date is {bdate.isoformat()}).",
        )
    if bdate > date.today():
        await session.rollback()
        raise HTTPException(
            status_code=409,
            detail=f"Night Audit has already closed today's business date. Property business date is now {bdate.isoformat()} and cannot be audited in advance.",
        )
    curr3 = (prop["currency_code"] or "USD")[:3]
    tax_pct = Decimal(str(prop["tax_rate_pct"] or 0))
    tax_mode = prop["tax_mode"] or "exclusive"
    run_id = str(uuid4())

    # 1. Insert lock row first — UNIQUE (property_id, business_date) guarantees ZERO duplicate postings!
    try:
        await session.execute(
            text(
                """
                INSERT INTO ops.night_audit_runs (
                    id, organization_id, property_id, business_date, status, run_by_email
                )
                VALUES (:id, :org, :pid, :bd, 'Running', :by)
                """
            ),
            {"id": run_id, "org": ctx.organization_id, "pid": prop_id, "bd": bdate, "by": ctx.email},
        )
    except IntegrityError as exc:
        await session.rollback()
        raise HTTPException(
            status_code=409,
            detail=f"Night Audit for {bdate.isoformat()} has already been completed and locked.",
        ) from exc

    # 2. Process selected No-Shows
    no_shows_marked = 0
    for code in body.noShowCodes:
        ns = (
            await session.execute(
                text(
                    """
                    UPDATE res.reservations
                    SET booking_status = 'No-Show', overview_status = 'No-Show'
                    WHERE organization_id = :org AND property_id = :pid
                      AND code = :code AND booking_status = 'Confirmed'
                    RETURNING nightly_rate, room_number
                    """
                ),
                {"org": ctx.organization_id, "pid": prop_id, "code": code},
            )
        ).mappings().first()
        if not ns:
            continue
        no_shows_marked += 1
        await session.execute(
            text("DELETE FROM ops.front_desk_items WHERE organization_id = :org AND code = :code"),
            {"org": ctx.organization_id, "code": code},
        )
        if ns.get("room_number"):
            await session.execute(
                text(
                    """
                    UPDATE prop.rooms
                    SET occupancy = CASE WHEN occupancy = 'Reserved' THEN 'Available' ELSE occupancy END
                    WHERE organization_id = :org AND property_id = :pid AND room_number = :rn
                    """
                ),
                {"org": ctx.organization_id, "pid": prop_id, "rn": ns["room_number"]},
            )
        if body.chargeNoShowPenalty:
            pen = to_money(ns["nightly_rate"] or 0)
            fol = (
                await session.execute(
                    text("SELECT id FROM bil.folios WHERE organization_id = :org AND reservation_id = :code LIMIT 1"),
                    {"org": ctx.organization_id, "code": code},
                )
            ).first()
            if fol and pen > 0:
                await session.execute(
                    text(
                        """
                        INSERT INTO bil.folio_items (
                            organization_id, folio_id, label, amount, currency,
                            is_credit, window_no, category, charge_date, posted_by, night_audit_run_id
                        )
                        VALUES (
                            :org, :fid, :lbl, :amt, :cur,
                            FALSE, 1, 'fee', :bd, :by, :rid
                        )
                        """
                    ),
                    {
                        "org": ctx.organization_id,
                        "fid": str(fol[0]),
                        "lbl": f"No-Show Penalty ({bdate.isoformat()})",
                        "amt": pen,
                        "cur": curr3,
                        "bd": bdate,
                        "by": ctx.email,
                        "rid": run_id,
                    },
                )

    # 3. Post tonight's room charge & tax to every In-House guest folio
    in_house = (
        await session.execute(
            text(
                """
                SELECT code, guest_name, room_number, nightly_rate, check_out_date
                FROM res.reservations
                WHERE organization_id = :org AND property_id = :pid AND booking_status = 'Checked In'
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()

    rooms_posted = 0
    room_rev_posted = Decimal("0.00")
    tax_posted = Decimal("0.00")
    unsettled_departures = 0

    for stay in in_house:
        if stay["check_out_date"] and stay["check_out_date"] <= bdate:
            unsettled_departures += 1
        if not body.postNightlyRoomCharges:
            continue
        nr = to_money(stay["nightly_rate"] or 0)
        line_tax = Decimal("0.00")
        if tax_pct > 0:
            if tax_mode == "inclusive":
                div = Decimal("1") + tax_pct / Decimal("100")
                line_tax = to_money(nr - to_money(nr / div))
                gross_line = nr
            else:
                line_tax = to_money(nr * tax_pct / Decimal("100"))
                gross_line = to_money(nr + line_tax)
        else:
            gross_line = nr

        fol = (
            await session.execute(
                text("SELECT id FROM bil.folios WHERE organization_id = :org AND reservation_id = :code LIMIT 1"),
                {"org": ctx.organization_id, "code": stay["code"]},
            )
        ).first()
        if fol:
            fid = str(fol[0])
            already_posted = False
            try:
                async with session.begin_nested():
                    dup_row = (
                        await session.execute(
                            text(
                                "SELECT 1 FROM bil.folio_items WHERE organization_id = :org AND folio_id = :fid AND is_voided = FALSE "
                                "AND source_ref IN (:sr1, :sr2) LIMIT 1"
                            ),
                            {"org": ctx.organization_id, "fid": fid, "sr1": f"room_stay:{stay['code']}", "sr2": f"night_audit_room:{stay['code']}:{bdate.isoformat()}"},
                        )
                    ).first()
                    already_posted = dup_row is not None
            except Exception:
                already_posted = False
            if already_posted:
                continue
            await session.execute(
                text(
                    """
                    INSERT INTO bil.folio_items (
                        organization_id, folio_id, label, amount, currency,
                        is_credit, window_no, category, charge_date, tax_amount, posted_by, night_audit_run_id
                    )
                    VALUES (
                        :org, :fid, :lbl, :amt, :cur,
                        FALSE, 1, 'room', :bd, :tax, :by, :rid
                    )
                    """
                ),
                {
                    "org": ctx.organization_id,
                    "fid": fid,
                    "lbl": f"Night Audit Room Charge ({bdate.isoformat()} · {stay['room_number']})",
                    "amt": gross_line,
                    "cur": curr3,
                    "bd": bdate,
                    "tax": line_tax,
                    "by": ctx.email,
                    "rid": run_id,
                },
            )
            await session.execute(
                text(
                    """
                    UPDATE bil.folios
                    SET total_amount = total_amount + :amt,
                        balance_amount = balance_amount + :amt,
                        status = CASE WHEN balance_amount + :amt > 0 THEN 'Open' ELSE status END
                    WHERE id = :fid
                    """
                ),
                {"amt": gross_line, "fid": fid},
            )
            await session.execute(
                text(
                    "UPDATE ops.front_desk_items SET balance = balance + :amt "
                    "WHERE organization_id = :org AND code = :code"
                ),
                {"amt": gross_line, "org": ctx.organization_id, "code": stay["code"]},
            )
        rooms_posted += 1
        room_rev_posted += nr
        tax_posted += line_tax

    # 4. Compute permanent Daily Manager Flash Report
    total_rooms = int(
        (
            await session.execute(
                text("SELECT COUNT(*) FROM prop.rooms WHERE property_id = :pid AND is_active = TRUE"),
                {"pid": prop_id},
            )
        ).scalar()
        or 0
    )
    occ_pct = round((len(in_house) / total_rooms) * 100, 1) if total_rooms > 0 else 0.0
    adr = float(to_money(room_rev_posted / Decimal(rooms_posted))) if rooms_posted > 0 else 0.0
    revpar = round(adr * (occ_pct / 100.0), 2)

    flash_report = {
        "businessDate": bdate.isoformat(),
        "nextBusinessDate": (bdate + timedelta(days=1)).isoformat(),
        "currencyCode": curr3,
        "totalRooms": total_rooms,
        "occupiedRooms": len(in_house),
        "occupancyPct": occ_pct,
        "adr": adr,
        "revpar": revpar,
        "roomsPosted": rooms_posted,
        "roomRevenuePosted": float(to_money(room_rev_posted)),
        "taxPosted": float(to_money(tax_posted)),
        "noShowsMarked": no_shows_marked,
        "unsettledDepartures": unsettled_departures,
    }

    await session.execute(
        text(
            """
            UPDATE ops.night_audit_runs
            SET status = 'Completed',
                rooms_posted = :rp,
                room_revenue_posted = :rev,
                tax_posted = :tax,
                no_shows_marked = :ns,
                unsettled_departures = :ud,
                flash_report = CAST(:fr AS jsonb),
                completed_at = NOW()
            WHERE id = :id
            """
        ),
        {
            "rp": rooms_posted,
            "rev": to_money(room_rev_posted),
            "tax": to_money(tax_posted),
            "ns": no_shows_marked,
            "ud": unsettled_departures,
            "fr": json.dumps(flash_report),
            "id": run_id,
        },
    )

    # 5. Advance hotel business date by +1 day
    next_bdate = bdate + timedelta(days=1)
    await session.execute(
        text("UPDATE prop.properties SET business_date = :nbd WHERE id = :pid"),
        {"nbd": next_bdate, "pid": prop_id},
    )

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="night_audit.completed",
        entity_ref=bdate.isoformat(),
        metadata=flash_report,
        ip_address=_client_ip(request),
    )
    await session.commit()
    await cache_delete_prefix(f"properties:{ctx.organization_id}")
    await cache_delete_prefix(f"analytics:{ctx.organization_id}:")

    return {
        "id": run_id,
        "status": "Completed",
        "businessDate": bdate.isoformat(),
        "nextBusinessDate": next_bdate.isoformat(),
        "flashReport": flash_report,
    }


@app.get("/api/v1/shifts")
async def list_cash_shifts(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT id, code, staff_email, staff_name, status, opening_cash,
                       cash_collected, card_pos_collected, bank_transfer_collected,
                       expected_cash, actual_cash, variance, handover_notes,
                       opened_at, closed_at
                FROM ops.cash_shifts
                WHERE organization_id = :org AND property_id = :pid
                ORDER BY opened_at DESC
                LIMIT 20
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()
    return [
        {
            "uuid": str(r["id"]),
            "id": r["code"],
            "staffEmail": r["staff_email"],
            "staffName": r["staff_name"],
            "status": r["status"],
            "openingCash": float(r["opening_cash"]),
            "cashCollected": float(r["cash_collected"]),
            "cardPosCollected": float(r["card_pos_collected"]),
            "bankTransferCollected": float(r["bank_transfer_collected"]),
            "expectedCash": float(r["expected_cash"]),
            "actualCash": float(r["actual_cash"]) if r["actual_cash"] is not None else None,
            "variance": float(r["variance"]) if r["variance"] is not None else None,
            "handoverNotes": r["handover_notes"] or "",
            "openedAt": r["opened_at"].isoformat() if r["opened_at"] else None,
            "closedAt": r["closed_at"].isoformat() if r["closed_at"] else None,
        }
        for r in rows
    ]


@app.post("/api/v1/shifts/open", status_code=status.HTTP_201_CREATED)
async def open_cash_shift(
    body: OpenShiftRequest,
    request: Request,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "night_audit")
    prop_id = await _resolve_property_id(session, ctx, property_id)

    existing_open = (
        await session.execute(
            text("SELECT code FROM ops.cash_shifts WHERE property_id = :pid AND status = 'Open' LIMIT 1"),
            {"pid": prop_id},
        )
    ).first()
    if existing_open:
        raise HTTPException(
            status_code=409,
            detail=f"Shift {existing_open[0]} is already open for this property. Close it before opening a new shift.",
        )

    seq = (await session.execute(text("SELECT nextval('ops.shift_code_seq')"))).scalar()
    code = f"SHF-{seq}"
    opening = to_money(body.openingCash)
    await session.execute(
        text(
            """
            INSERT INTO ops.cash_shifts (
                organization_id, property_id, code, staff_id, staff_email, staff_name,
                status, opening_cash, expected_cash
            )
            VALUES (:org, :pid, :code, :uid, :email, :name, 'Open', :oc, :oc)
            """
        ),
        {
            "org": ctx.organization_id,
            "pid": prop_id,
            "code": code,
            "uid": ctx.user_id,
            "email": ctx.email,
            "name": ctx.full_name or ctx.email,
            "oc": opening,
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="shift.opened",
        entity_ref=code,
        metadata={"openingCash": float(opening)},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"id": code, "status": "Open", "openingCash": float(opening), "expectedCash": float(opening)}


@app.post("/api/v1/shifts/{code}/close")
async def close_cash_shift(
    code: str,
    body: CloseShiftRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    shift = (
        await session.execute(
            text(
                """
                SELECT id, property_id, opening_cash, cash_collected, card_pos_collected,
                       bank_transfer_collected, expected_cash
                FROM ops.cash_shifts
                WHERE organization_id = :org AND code = :code AND status = 'Open'
                FOR UPDATE
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not shift:
        raise HTTPException(status_code=404, detail="Open shift not found")

    expected = to_money(shift["expected_cash"])
    actual = to_money(body.actualCash)
    variance = to_money(actual - expected)

    await session.execute(
        text(
            """
            UPDATE ops.cash_shifts
            SET status = 'Closed',
                actual_cash = :ac,
                variance = :var,
                handover_notes = :notes,
                closed_at = NOW()
            WHERE id = :id
            """
        ),
        {"ac": actual, "var": variance, "notes": body.handoverNotes.strip(), "id": str(shift["id"])},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(shift["property_id"]),
        action="shift.closed",
        entity_ref=code,
        metadata={
            "expectedCash": float(expected),
            "actualCash": float(actual),
            "variance": float(variance),
            "cardPosCollected": float(shift["card_pos_collected"]),
            "bankTransferCollected": float(shift["bank_transfer_collected"]),
        },
        reason=body.handoverNotes.strip(),
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {
        "id": code,
        "status": "Closed",
        "expectedCash": float(expected),
        "actualCash": float(actual),
        "variance": float(variance),
        "cashCollected": float(shift["cash_collected"]),
        "cardPosCollected": float(shift["card_pos_collected"]),
        "bankTransferCollected": float(shift["bank_transfer_collected"]),
    }


# ---------------------------------------------------------------------------
# Phase 7 Sprint D: In-Room QR Digital Concierge & Upsell Menu
# ---------------------------------------------------------------------------
class ConciergeItemCreate(BaseModel):
    name: str = Field(min_length=2, max_length=140)
    description: str = Field(default="", max_length=400)
    category: str = Field(default="upsell")  # upsell | housekeeping | front_desk | transport
    price: Decimal = Field(default=Decimal("0.00"), ge=Decimal("0"))
    requiresPartner: bool = Field(default=False)
    partnerCategory: str = Field(default="", max_length=32)


class PublicConciergeRequestCreate(BaseModel):
    guestLastName: str = Field(min_length=2, max_length=80)
    itemId: str
    quantity: int = Field(default=1, ge=1, le=20)
    notes: str = Field(default="", max_length=400)
    termsAccepted: bool = Field(default=True)


class ConciergeRequestAction(BaseModel):
    status: str = Field(default="Completed")  # In Progress | Completed | Declined
    postToFolio: bool = Field(default=False)


class PartnerCreateRequest(BaseModel):
    name: str = Field(min_length=2, max_length=140)
    serviceCategory: str = Field(default="transfer", max_length=32)  # transfer | tour | laundry | wellness | other
    whatsappPhone: str = Field(min_length=6, max_length=40)
    vehiclePlate: str = Field(default="", max_length=40)
    photoDataUrl: str = Field(default="", max_length=500_000)
    defaultGuestPrice: Decimal = Field(default=Decimal("0.00"), ge=Decimal("0"))
    partnerPayoutCost: Decimal = Field(default=Decimal("0.00"), ge=Decimal("0"))
    notes: str = Field(default="", max_length=400)


class PartnerUpdateRequest(BaseModel):
    name: str | None = Field(default=None, min_length=2, max_length=140)
    serviceCategory: str | None = Field(default=None, max_length=32)
    whatsappPhone: str | None = Field(default=None, min_length=6, max_length=40)
    vehiclePlate: str | None = Field(default=None, max_length=40)
    photoDataUrl: str | None = Field(default=None, max_length=500_000)
    defaultGuestPrice: Decimal | None = Field(default=None, ge=Decimal("0"))
    partnerPayoutCost: Decimal | None = Field(default=None, ge=Decimal("0"))
    notes: str | None = Field(default=None, max_length=400)
    isActive: bool | None = None


class PartnerJobTransitionRequest(BaseModel):
    action: str  # relayed | confirmed | done | cancelled | reassign
    partnerId: str | None = None
    notes: str = Field(default="", max_length=400)


class PublicPartnerJobRateRequest(BaseModel):
    rating: int = Field(ge=1, le=5)
    feedback: str = Field(default="", max_length=400)


class PushTokenRegisterRequest(BaseModel):
    expoPushToken: str = Field(min_length=10, max_length=255)
    platform: str = Field(default="mobile", max_length=24)


class SettlePayoutRequest(BaseModel):
    paymentMethod: str = Field(default="Cash / Bank Transfer", max_length=48)
    referenceNo: str = Field(default="", max_length=120)
    notes: str = Field(default="", max_length=400)


async def _send_expo_push_to_property(
    session: AsyncSession,
    org_id: str,
    prop_id: str,
    title: str,
    body_text: str,
    payload_data: dict | None = None,
) -> None:
    """Best-effort free Expo Push Notification dispatch to registered staff devices ($0/mo)."""
    try:
        rows = (
            await session.execute(
                text(
                    """
                    SELECT DISTINCT expo_push_token
                    FROM ops.device_push_tokens
                    WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                    LIMIT 25
                    """
                ),
                {"org": org_id, "pid": prop_id},
            )
        ).all()
        tokens = [r[0] for r in rows if r[0] and str(r[0]).startswith("ExponentPushToken[")]
        if not tokens:
            return
        messages = [
            {
                "to": tok,
                "sound": "default",
                "title": title,
                "body": body_text,
                "data": payload_data or {},
            }
            for tok in tokens
        ]
        async with httpx.AsyncClient(timeout=4.0) as client:
            await client.post("https://exp.host/--/api/v2/push/send", json=messages)
    except Exception as exc:
        logger.debug("Expo push skipped: %s", exc)


PARTNER_TERMS_COPY = (
    "Arranged with our hotel's trusted local partner. "
    "For your safety, verify the driver's name, plate, and 4-digit pickup code before boarding. "
    "Charges post directly to your hotel folio."
)


def _normalize_partner_category(raw: str, item_cat: str = "") -> str:
    val = (raw or "").strip().lower()
    if val in ("transfer", "tour", "laundry", "wellness", "other"):
        return val
    if (item_cat or "").strip().lower() == "transport":
        return "transfer"
    return "other"


async def _recalculate_folio_totals(session: AsyncSession, org_id: str, folio_id: str, res_code: str = "") -> Decimal:
    sums = (
        await session.execute(
            text(
                """
                SELECT
                    COALESCE(SUM(amount) FILTER (WHERE is_credit = FALSE AND is_voided = FALSE), 0) AS charges,
                    COALESCE(SUM(amount) FILTER (WHERE is_credit = TRUE AND is_voided = FALSE), 0) AS credits
                FROM bil.folio_items
                WHERE folio_id = :fid
                """
            ),
            {"fid": folio_id},
        )
    ).mappings().first()
    tot_c = to_money(sums["charges"] or 0)
    tot_cr = to_money(sums["credits"] or 0)
    bal = max(Decimal("0.00"), tot_c - tot_cr)
    f_status = "Settled" if bal <= Decimal("0.00") else ("Partial" if tot_cr > Decimal("0.00") else "Open")
    await session.execute(
        text("UPDATE bil.folios SET total_amount = :tot, balance_amount = :bal, status = :st WHERE id = :fid"),
        {"tot": tot_c, "bal": bal, "st": f_status, "fid": folio_id},
    )
    if res_code:
        await session.execute(
            text("UPDATE ops.front_desk_items SET balance = :bal WHERE organization_id = :org AND code = :rc"),
            {"bal": bal, "org": org_id, "rc": res_code},
        )
    return bal


async def _pick_best_partner(
    session: AsyncSession,
    org_id: str,
    prop_id: str,
    service_category: str,
    exclude_partner_id: str | None = None,
) -> dict | None:
    params: dict = {"org": org_id, "pid": prop_id, "cat": service_category}
    excl_sql = ""
    if exclude_partner_id:
        excl_sql = "AND CAST(id AS text) <> :excl"
        params["excl"] = exclude_partner_id
    row = (
        await session.execute(
            text(
                f"""
                SELECT id, name, service_category, whatsapp_phone, vehicle_plate, photo_data_url,
                       default_guest_price, partner_payout_cost, rating_avg, rating_count, sort_priority
                FROM ops.partners
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                  AND service_category = :cat {excl_sql}
                ORDER BY sort_priority DESC, rating_avg DESC, created_at ASC
                LIMIT 1
                """
            ),
            params,
        )
    ).mappings().first()
    if not row and service_category != "other":
        # Fallback: check any active partner in property if exact category wasn't found
        params2: dict = {"org": org_id, "pid": prop_id}
        excl2 = ""
        if exclude_partner_id:
            excl2 = "AND CAST(id AS text) <> :excl"
            params2["excl"] = exclude_partner_id
        row = (
            await session.execute(
                text(
                    f"""
                    SELECT id, name, service_category, whatsapp_phone, vehicle_plate, photo_data_url,
                           default_guest_price, partner_payout_cost, rating_avg, rating_count, sort_priority
                    FROM ops.partners
                    WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE {excl2}
                    ORDER BY CASE WHEN service_category = 'transfer' THEN 0 ELSE 1 END,
                             sort_priority DESC, rating_avg DESC, created_at ASC
                    LIMIT 1
                    """
                ),
                params2,
            )
        ).mappings().first()
    return dict(row) if row else None


async def _ensure_default_concierge_items(session: AsyncSession, org_id: str, prop_id: str) -> None:
    cnt = int(
        (
            await session.execute(
                text(
                    "SELECT COUNT(*) FROM ops.concierge_items "
                    "WHERE organization_id = :org AND property_id = :pid"
                ),
                {"org": org_id, "pid": prop_id},
            )
        ).scalar()
        or 0
    )
    if cnt > 0:
        return
    defaults = [
        ("Late Check-Out (2:00 PM)", "Relax longer in your room subject to availability.", "upsell", Decimal("25.00"), 1),
        ("Breakfast in Room", "Freshly prepared morning breakfast delivered to your door.", "upsell", Decimal("18.00"), 2),
        ("Airport Transfer / Private Car", "Chauffeur pickup or local tuk-tuk arranged by reception.", "transport", Decimal("35.00"), 3),
        ("Extra Towels & Pillows", "Complimentary fresh bath towels or extra pillows.", "housekeeping", Decimal("0.00"), 4),
        ("Room Cleaning / Fresh Linen", "Request immediate housekeeping service.", "housekeeping", Decimal("0.00"), 5),
        ("Laundry Pickup", "Same-day wash & press pickup from your room.", "upsell", Decimal("12.00"), 6),
    ]
    for name, desc, cat, price, order in defaults:
        await session.execute(
            text(
                """
                INSERT INTO ops.concierge_items (
                    organization_id, property_id, name, description, category, price, is_active, sort_order
                )
                VALUES (:org, :pid, :nm, :desc, :cat, :pr, TRUE, :ord)
                """
            ),
            {"org": org_id, "pid": prop_id, "nm": name, "desc": desc, "cat": cat, "pr": price, "ord": order},
        )
    await session.commit()


@app.get("/api/v1/concierge/menu")
async def list_concierge_menu(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase7_schema(session)
    await ensure_phase8_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "qr_concierge")
    prop_id = await _resolve_property_id(session, ctx, property_id)
    await _ensure_default_concierge_items(session, ctx.organization_id, prop_id)
    await set_tenant_rls_context(session, ctx.organization_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT id, name, description, category, price, is_active, sort_order,
                       COALESCE(requires_partner, FALSE) AS requires_partner,
                       COALESCE(partner_category, '') AS partner_category
                FROM ops.concierge_items
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                ORDER BY sort_order ASC, created_at ASC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "name": r["name"],
            "description": r["description"] or "",
            "category": r["category"],
            "price": float(r["price"] or 0),
            "isActive": bool(r["is_active"]),
            "requiresPartner": bool(r["requires_partner"]),
            "partnerCategory": r["partner_category"] or "",
        }
        for r in rows
    ]


@app.post("/api/v1/concierge/menu", status_code=status.HTTP_201_CREATED)
async def create_concierge_item(
    body: ConciergeItemCreate,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("property:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase7_schema(session)
    await ensure_phase8_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "qr_concierge")
    prop_id = await _resolve_property_id(session, ctx, property_id)
    item_id = str(uuid4())
    cat_val = body.category.strip().lower()
    req_partner = bool(body.requiresPartner or cat_val == "transport")
    p_cat = _normalize_partner_category(body.partnerCategory, cat_val) if req_partner else ""
    await session.execute(
        text(
            """
            INSERT INTO ops.concierge_items (
                id, organization_id, property_id, name, description, category, price,
                requires_partner, partner_category, is_active, sort_order
            )
            VALUES (:id, :org, :pid, :nm, :desc, :cat, :pr, :rp, :pcat, TRUE, 20)
            """
        ),
        {
            "id": item_id,
            "org": ctx.organization_id,
            "pid": prop_id,
            "nm": body.name.strip(),
            "desc": body.description.strip(),
            "cat": cat_val,
            "pr": to_money(body.price),
            "rp": req_partner,
            "pcat": p_cat,
        },
    )
    await session.commit()
    return {
        "id": item_id,
        "name": body.name.strip(),
        "description": body.description.strip(),
        "category": cat_val,
        "price": float(to_money(body.price)),
        "requiresPartner": req_partner,
        "partnerCategory": p_cat,
        "isActive": True,
    }


@app.delete("/api/v1/concierge/menu/{item_id}")
async def delete_concierge_item(
    item_id: str,
    ctx: TenantContext = Depends(require_permission("property:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase7_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "qr_concierge")
    await session.execute(
        text("UPDATE ops.concierge_items SET is_active = FALSE WHERE id = :id AND organization_id = :org"),
        {"id": item_id, "org": ctx.organization_id},
    )
    await session.commit()
    return {"deleted": True, "id": item_id}


@app.get("/api/v1/concierge/requests")
async def list_concierge_requests(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase7_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "qr_concierge")
    prop_id = await _resolve_property_id(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT id, reservation_code, room_number, guest_name, item_name, category,
                       quantity, unit_price, total_price, notes, status, posted_to_folio,
                       handled_by, created_at
                FROM ops.concierge_requests
                WHERE organization_id = :org AND property_id = :pid
                ORDER BY CASE WHEN status = 'Pending' THEN 0 WHEN status = 'In Progress' THEN 1 ELSE 2 END,
                         created_at DESC
                LIMIT 50
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "reservationCode": r["reservation_code"] or "",
            "roomNumber": r["room_number"],
            "guestName": r["guest_name"],
            "itemName": r["item_name"],
            "category": r["category"],
            "quantity": int(r["quantity"] or 1),
            "unitPrice": float(r["unit_price"] or 0),
            "totalPrice": float(r["total_price"] or 0),
            "notes": r["notes"] or "",
            "status": r["status"],
            "postedToFolio": bool(r["posted_to_folio"]),
            "handledBy": r["handled_by"] or "",
            "createdAt": r["created_at"].isoformat() if r["created_at"] else "",
        }
        for r in rows
    ]


@app.post("/api/v1/concierge/requests/{req_id}/action")
async def action_concierge_request(
    req_id: str,
    body: ConciergeRequestAction,
    request: Request,
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    """Accept/Complete/Decline a guest QR request and optionally post paid upsell to Folio Window 2."""
    await ensure_phase7_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "qr_concierge")
    req_row = (
        await session.execute(
            text(
                """
                SELECT id, property_id, reservation_code, room_number, guest_name,
                       item_name, quantity, total_price, status, posted_to_folio
                FROM ops.concierge_requests
                WHERE id = :id AND organization_id = :org
                """
            ),
            {"id": req_id, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not req_row:
        raise HTTPException(status_code=404, detail="Concierge request not found")

    posted_now = bool(req_row["posted_to_folio"])
    folio_code: str | None = None
    total_amt = to_money(req_row["total_price"] or 0)

    if body.postToFolio and not posted_now and total_amt > Decimal("0") and req_row["reservation_code"]:
        folio = (
            await session.execute(
                text(
                    """
                    SELECT id, code, currency
                    FROM bil.folios
                    WHERE organization_id = :org AND reservation_id = :rc
                    ORDER BY created_at DESC LIMIT 1
                    """
                ),
                {"org": ctx.organization_id, "rc": req_row["reservation_code"]},
            )
        ).mappings().first()
        if folio:
            folio_id = str(folio["id"])
            folio_code = folio["code"]
            label = f"QR Concierge: {req_row['item_name']}" + (f" x{req_row['quantity']}" if int(req_row["quantity"] or 1) > 1 else "")
            await session.execute(
                text(
                    """
                    INSERT INTO bil.folio_items (
                        id, organization_id, folio_id, label, amount, currency,
                        is_credit, window_no, category, charge_date, tax_amount, posted_by
                    )
                    VALUES (
                        :id, :org, :fid, :lbl, :amt, :cur,
                        FALSE, 2, 'upsell', CURRENT_DATE, 0, :by
                    )
                    """
                ),
                {
                    "id": str(uuid4()),
                    "org": ctx.organization_id,
                    "fid": folio_id,
                    "lbl": label,
                    "amt": total_amt,
                    "cur": folio["currency"] or "USD",
                    "by": ctx.email,
                },
            )
            # Recalculate folio totals cleanly
            sums = (
                await session.execute(
                    text(
                        """
                        SELECT
                            COALESCE(SUM(amount) FILTER (WHERE is_credit = FALSE AND is_voided = FALSE), 0) AS charges,
                            COALESCE(SUM(amount) FILTER (WHERE is_credit = TRUE AND is_voided = FALSE), 0) AS credits
                        FROM bil.folio_items
                        WHERE folio_id = :fid
                        """
                    ),
                    {"fid": folio_id},
                )
            ).mappings().first()
            tot_c = to_money(sums["charges"] or 0)
            tot_cr = to_money(sums["credits"] or 0)
            bal = max(Decimal("0.00"), tot_c - tot_cr)
            f_status = "Settled" if bal <= Decimal("0.00") else ("Partial" if tot_cr > Decimal("0.00") else "Open")
            await session.execute(
                text("UPDATE bil.folios SET total_amount = :tot, balance_amount = :bal, status = :st WHERE id = :fid"),
                {"tot": tot_c, "bal": bal, "st": f_status, "fid": folio_id},
            )
            await session.execute(
                text("UPDATE ops.front_desk_items SET balance = :bal WHERE organization_id = :org AND code = :rc"),
                {"bal": bal, "org": ctx.organization_id, "rc": req_row["reservation_code"]},
            )
            posted_now = True

    await session.execute(
        text(
            """
            UPDATE ops.concierge_requests
            SET status = :st, posted_to_folio = :pf, handled_by = :by, updated_at = NOW()
            WHERE id = :id
            """
        ),
        {"st": body.status, "pf": posted_now, "by": ctx.email, "id": req_id},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(req_row["property_id"]),
        action="concierge.request_updated",
        entity_ref=req_row["room_number"],
        metadata={"item": req_row["item_name"], "status": body.status, "postedToFolio": posted_now, "folioCode": folio_code},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"id": req_id, "status": body.status, "postedToFolio": posted_now, "folioCode": folio_code}


@app.get("/api/v1/public/room-menu/{slug}/{room_number}")
async def public_get_room_concierge_menu(
    slug: str,
    room_number: str,
    session: AsyncSession = Depends(get_db_session),
):
    """Public In-Room QR Digital Concierge landing payload (no login required)."""
    await ensure_phase7_schema(session)
    await ensure_phase8_schema(session)
    prop = (
        await session.execute(
            text(
                """
                SELECT id, organization_id, slug, name, city, country, currency_code, check_out_time
                FROM prop.properties
                WHERE slug = :slug
                LIMIT 1
                """
            ),
            {"slug": slug},
        )
    ).mappings().first()
    if not prop:
        raise HTTPException(status_code=404, detail="Property not found")

    org_id = str(prop["organization_id"])
    prop_id = str(prop["id"])
    ent = await get_org_entitlements(session, org_id)
    if ent["status"] == "Suspended" or not ent["features"].get("qr_concierge", False):
        raise HTTPException(status_code=402, detail="In-Room QR Concierge is not enabled on this property's plan.")

    await set_tenant_rls_context(session, org_id)
    await _ensure_default_concierge_items(session, org_id, prop_id)
    await set_tenant_rls_context(session, org_id)

    items = (
        await session.execute(
            text(
                """
                SELECT id, name, description, category, price,
                       COALESCE(requires_partner, FALSE) AS requires_partner,
                       COALESCE(partner_category, '') AS partner_category
                FROM ops.concierge_items
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                ORDER BY sort_order ASC, created_at ASC
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()

    return {
        "propertyName": prop["name"],
        "propertySlug": prop["slug"],
        "city": prop["city"] or "",
        "country": prop["country"] or "",
        "currencyCode": prop["currency_code"] or "USD",
        "checkOutTime": prop["check_out_time"] or "11:00",
        "roomNumber": room_number,
        "partnerTerms": PARTNER_TERMS_COPY,
        "items": [
            {
                "id": str(i["id"]),
                "name": i["name"],
                "description": i["description"] or "",
                "category": i["category"],
                "price": float(i["price"] or 0),
                "requiresPartner": bool(i["requires_partner"] or i["category"] == "transport"),
                "partnerCategory": i["partner_category"] or ("transfer" if i["category"] == "transport" else ""),
            }
            for i in items
        ],
    }


@app.post("/api/v1/public/room-menu/{slug}/{room_number}/request", status_code=status.HTTP_201_CREATED)
async def public_submit_room_concierge_request(
    slug: str,
    room_number: str,
    body: PublicConciergeRequestCreate,
    request: Request,
    session: AsyncSession = Depends(get_db_session),
):
    """Verified In-Room QR guest request (checks active Checked-In stay + guest last name to prevent spoofing)."""
    await ensure_phase7_schema(session)
    await ensure_phase8_schema(session)
    rl = await check_rate_limit(f"rl:qrmenu:{_client_ip(request)}", limit=25, window_seconds=60)
    if not rl.allowed:
        raise HTTPException(status_code=429, detail="Too many requests. Please wait a moment.")

    prop = (
        await session.execute(
            text("SELECT id, organization_id, slug, name, currency_code FROM prop.properties WHERE slug = :slug LIMIT 1"),
            {"slug": slug},
        )
    ).mappings().first()
    if not prop:
        raise HTTPException(status_code=404, detail="Property not found")

    org_id = str(prop["organization_id"])
    prop_id = str(prop["id"])
    await require_feature(session, org_id, "qr_concierge")
    await set_tenant_rls_context(session, org_id)

    # Verify an active Checked-In stay exists in this room AND guest last name matches
    norm_rm = room_number.strip().lower()
    active_stay = (
        await session.execute(
            text(
                """
                SELECT id, code, guest_name, room_number, room_type
                FROM res.reservations
                WHERE organization_id = :org AND property_id = :pid
                  AND booking_status = 'Checked In'
                  AND (LOWER(room_number) = :rm OR LOWER(REPLACE(room_number, ' ', '')) = LOWER(REPLACE(:rm, ' ', '')))
                ORDER BY checked_in_at DESC NULLS LAST, created_at DESC
                LIMIT 1
                """
            ),
            {"org": org_id, "pid": prop_id, "rm": norm_rm},
        )
    ).mappings().first()
    if not active_stay:
        raise HTTPException(
            status_code=403,
            detail="This room does not currently have an active checked-in stay. Please contact Reception.",
        )

    entered_last = body.guestLastName.strip().lower()
    guest_tokens = [t.lower() for t in (active_stay["guest_name"] or "").replace(",", " ").split() if t]
    if not guest_tokens or (entered_last not in guest_tokens and entered_last not in (active_stay["guest_name"] or "").lower()):
        raise HTTPException(
            status_code=403,
            detail="Guest last name does not match the registered occupant of this room.",
        )

    item = (
        await session.execute(
            text(
                """
                SELECT id, name, category, price,
                       COALESCE(requires_partner, FALSE) AS requires_partner,
                       COALESCE(partner_category, '') AS partner_category
                FROM ops.concierge_items
                WHERE id = :iid AND organization_id = :org AND property_id = :pid AND is_active = TRUE
                """
            ),
            {"iid": body.itemId, "org": org_id, "pid": prop_id},
        )
    ).mappings().first()
    if not item:
        raise HTTPException(status_code=404, detail="Menu item not found")

    unit_price = to_money(item["price"] or 0)
    total_price = to_money(unit_price * body.quantity)
    req_id = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO ops.concierge_requests (
                id, organization_id, property_id, reservation_id, reservation_code,
                room_number, guest_name, item_id, item_name, category,
                quantity, unit_price, total_price, notes, status
            )
            VALUES (
                :id, :org, :pid, :rid, :rc,
                :rm, :gn, :iid, :inm, :cat,
                :qty, :up, :tp, :notes, 'Pending'
            )
            """
        ),
        {
            "id": req_id,
            "org": org_id,
            "pid": prop_id,
            "rid": str(active_stay["id"]),
            "rc": active_stay["code"],
            "rm": active_stay["room_number"],
            "gn": active_stay["guest_name"],
            "iid": str(item["id"]),
            "inm": item["name"],
            "cat": item["category"],
            "qty": body.quantity,
            "up": unit_price,
            "tp": total_price,
            "notes": body.notes.strip(),
        },
    )

    # Auto-queue Housekeeping task if category == 'housekeeping'
    hk_code: str | None = None
    if item["category"] == "housekeeping":
        try:
            async with session.begin_nested():
                seq = (await session.execute(text("SELECT nextval('ops.housekeeping_code_seq')"))).scalar()
                hk_code = f"HK-{seq}"
                await session.execute(
                    text(
                        """
                        INSERT INTO ops.housekeeping_tasks (
                            organization_id, property_id, code, room, room_type, task_type, subtitle,
                            priority, assigned_staff, status, category
                        )
                        VALUES (
                            :org, :pid, :code, :rm, :rt, :tt, :sub,
                            'High', NULL, 'Dirty', 'cleaning'
                        )
                        """
                    ),
                    {
                        "org": org_id,
                        "pid": prop_id,
                        "code": hk_code,
                        "rm": active_stay["room_number"],
                        "rt": active_stay["room_type"] or "Standard Room",
                        "tt": f"QR Guest: {item['name']}",
                        "sub": f"{active_stay['guest_name']} · {body.notes.strip() or 'Requested via in-room QR'}",
                    },
                )
        except Exception:
            hk_code = None

    # Auto-create Trusted Partner Job if item requires_partner (or transport) and an active partner exists
    partner_job_payload: dict | None = None
    is_partner_item = bool(item["requires_partner"] or item["category"] == "transport")
    if is_partner_item:
        p_cat = _normalize_partner_category(item["partner_category"], item["category"])
        partner = await _pick_best_partner(session, org_id, prop_id, p_cat)
        if partner:
            job_id = str(uuid4())
            pickup_code = f"{secrets.randbelow(9000) + 1000}"
            magic_token = secrets.token_urlsafe(24)
            guest_price = to_money(
                partner["default_guest_price"] if float(partner["default_guest_price"] or 0) > 0 else total_price
            )
            partner_cost = to_money(partner["partner_payout_cost"] or 0)
            hotel_margin = to_money(guest_price - partner_cost)
            curr = prop["currency_code"] or "USD"

            folio_id_val: str | None = None
            folio_code_val = ""
            folio_item_id_val: str | None = None
            if guest_price > Decimal("0") and active_stay["code"]:
                folio = (
                    await session.execute(
                        text(
                            """
                            SELECT id, code, currency
                            FROM bil.folios
                            WHERE organization_id = :org AND reservation_id = :rc
                            ORDER BY created_at DESC LIMIT 1
                            """
                        ),
                        {"org": org_id, "rc": active_stay["code"]},
                    )
                ).mappings().first()
                if folio:
                    folio_id_val = str(folio["id"])
                    folio_code_val = folio["code"]
                    folio_item_id_val = str(uuid4())
                    await session.execute(
                        text(
                            """
                            INSERT INTO bil.folio_items (
                                id, organization_id, folio_id, label, amount, currency,
                                is_credit, window_no, category, charge_date, tax_amount, posted_by
                            )
                            VALUES (
                                :id, :org, :fid, :lbl, :amt, :cur,
                                FALSE, 2, 'partner_service', CURRENT_DATE, 0, 'QR Partner Rail'
                            )
                            """
                        ),
                        {
                            "id": folio_item_id_val,
                            "org": org_id,
                            "fid": folio_id_val,
                            "lbl": f"[Pending] {item['name']} · {partner['name']} (Code {pickup_code})",
                            "amt": guest_price,
                            "cur": folio["currency"] or curr,
                        },
                    )
                    await _recalculate_folio_totals(session, org_id, folio_id_val, active_stay["code"])

            await session.execute(
                text(
                    """
                    INSERT INTO ops.partner_jobs (
                        id, organization_id, property_id, reservation_id, reservation_code,
                        room_number, guest_name, concierge_request_id, concierge_item_id,
                        partner_id, partner_name, partner_phone, vehicle_plate, partner_photo,
                        service_category, item_name, pickup_code, pickup_details,
                        guest_price, partner_cost, hotel_margin, currency,
                        status, folio_id, folio_code, folio_item_id, magic_token
                    )
                    VALUES (
                        :id, :org, :pid, :rid, :rc,
                        :rm, :gn, :crid, :ciid,
                        :part_id, :pname, :pphone, :plate, :photo,
                        :cat, :inm, :code, :det,
                        :gp, :pc, :hm, :cur,
                        'requested', :fid, :fcode, :fiid, :mtok
                    )
                    """
                ),
                {
                    "id": job_id,
                    "org": org_id,
                    "pid": prop_id,
                    "rid": str(active_stay["id"]),
                    "rc": active_stay["code"],
                    "rm": active_stay["room_number"],
                    "gn": active_stay["guest_name"],
                    "crid": req_id,
                    "ciid": str(item["id"]),
                    "part_id": str(partner["id"]),
                    "pname": partner["name"],
                    "pphone": partner["whatsapp_phone"],
                    "plate": partner["vehicle_plate"] or "",
                    "photo": partner["photo_data_url"] or "",
                    "cat": partner["service_category"] or p_cat,
                    "inm": item["name"],
                    "code": pickup_code,
                    "det": body.notes.strip(),
                    "gp": guest_price,
                    "pc": partner_cost,
                    "hm": hotel_margin,
                    "cur": curr,
                    "fid": folio_id_val,
                    "fcode": folio_code_val,
                    "fiid": folio_item_id_val,
                    "mtok": magic_token,
                },
            )
            await cache_set_json(f"partner_job:sla:{job_id}", {"active": True}, ttl_seconds=600)
            partner_job_payload = {
                "id": job_id,
                "partnerName": partner["name"],
                "partnerPhoto": partner["photo_data_url"] or "",
                "vehiclePlate": partner["vehicle_plate"] or "",
                "serviceCategory": partner["service_category"] or p_cat,
                "pickupCode": pickup_code,
                "magicToken": magic_token,
                "driverLink": f"https://vorwik.com/driver/{magic_token}",
                "guestPrice": float(guest_price),
                "currencyCode": curr,
                "status": "requested",
                "folioCode": folio_code_val,
                "terms": PARTNER_TERMS_COPY,
            }

    await session.commit()
    if partner_job_payload:
        await _send_expo_push_to_property(
            session,
            org_id,
            prop_id,
            f"Partner Pickup · {active_stay['room_number']}",
            f"{active_stay['guest_name']} requested {item['name']} (Partner: {partner_job_payload['partnerName']}, Code {partner_job_payload['pickupCode']}).",
            {"type": "partner_job", "jobId": partner_job_payload["id"]},
        )
    else:
        await _send_expo_push_to_property(
            session,
            org_id,
            prop_id,
            f"QR Concierge · {active_stay['room_number']}",
            f"{active_stay['guest_name']} requested {item['name']}.",
            {"type": "concierge_request", "requestId": req_id},
        )
    return {
        "id": req_id,
        "status": "Pending",
        "roomNumber": active_stay["room_number"],
        "itemName": item["name"],
        "quantity": body.quantity,
        "totalPrice": float(partner_job_payload["guestPrice"] if partner_job_payload else total_price),
        "currencyCode": prop["currency_code"] or "USD",
        "autoHousekeepingTask": hk_code,
        "partnerJob": partner_job_payload,
        "message": (
            f"Confirmed with {partner_job_payload['partnerName']}! Show pickup code {partner_job_payload['pickupCode']}."
            if partner_job_payload
            else f"Request sent to {prop['name']} team! Our staff will attend to {active_stay['room_number']} shortly."
        ),
    }


# ---------------------------------------------------------------------------
# Phase 8: Local Partner Rail v2 (Trusted Partners, WhatsApp Relay, 10m SLA & Rating)
# ---------------------------------------------------------------------------
def _serialize_partner(r: dict) -> dict:
    gp = float(r["default_guest_price"] or 0)
    pc = float(r["partner_payout_cost"] or 0)
    return {
        "id": str(r["id"]),
        "name": r["name"],
        "serviceCategory": r["service_category"],
        "whatsappPhone": r["whatsapp_phone"],
        "vehiclePlate": r["vehicle_plate"] or "",
        "photoDataUrl": r["photo_data_url"] or "",
        "defaultGuestPrice": gp,
        "partnerPayoutCost": pc,
        "hotelMargin": round(gp - pc, 2),
        "notes": r["notes"] or "",
        "ratingAvg": float(r["rating_avg"] or 5.0),
        "ratingCount": int(r["rating_count"] or 0),
        "sortPriority": int(r["sort_priority"] or 100),
        "isActive": bool(r["is_active"]),
    }


@app.get("/api/v1/partners")
async def list_partners(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase7_schema(session)
    await ensure_phase8_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "qr_concierge")
    prop_id = await _resolve_property_id(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT id, name, service_category, whatsapp_phone, vehicle_plate, photo_data_url,
                       default_guest_price, partner_payout_cost, notes, rating_avg, rating_count,
                       sort_priority, is_active
                FROM ops.partners
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                ORDER BY sort_priority DESC, rating_avg DESC, created_at ASC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()
    return [_serialize_partner(dict(r)) for r in rows]


@app.post("/api/v1/partners", status_code=status.HTTP_201_CREATED)
async def create_partner(
    body: PartnerCreateRequest,
    request: Request,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("property:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase7_schema(session)
    await ensure_phase8_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "qr_concierge")
    prop_id = await _resolve_property_id(session, ctx, property_id)

    cat = _normalize_partner_category(body.serviceCategory)
    pid = str(uuid4())
    row = (
        await session.execute(
            text(
                """
                INSERT INTO ops.partners (
                    id, organization_id, property_id, name, service_category, whatsapp_phone,
                    vehicle_plate, photo_data_url, default_guest_price, partner_payout_cost, notes
                )
                VALUES (:id, :org, :pid, :nm, :cat, :ph, :pl, :img, :gp, :pc, :nt)
                RETURNING id, name, service_category, whatsapp_phone, vehicle_plate, photo_data_url,
                          default_guest_price, partner_payout_cost, notes, rating_avg, rating_count,
                          sort_priority, is_active
                """
            ),
            {
                "id": pid,
                "org": ctx.organization_id,
                "pid": prop_id,
                "nm": body.name.strip(),
                "cat": cat,
                "ph": body.whatsappPhone.strip(),
                "pl": body.vehiclePlate.strip().upper(),
                "img": body.photoDataUrl.strip(),
                "gp": to_money(body.defaultGuestPrice),
                "pc": to_money(body.partnerPayoutCost),
                "nt": body.notes.strip(),
            },
        )
    ).mappings().first()
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="partner.created",
        entity_ref=body.name.strip(),
        metadata={"category": cat, "guestPrice": float(body.defaultGuestPrice), "payoutCost": float(body.partnerPayoutCost)},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return _serialize_partner(dict(row))


@app.patch("/api/v1/partners/{partner_id}")
async def update_partner(
    partner_id: str,
    body: PartnerUpdateRequest,
    ctx: TenantContext = Depends(require_permission("property:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase7_schema(session)
    await ensure_phase8_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "qr_concierge")

    row = (
        await session.execute(
            text(
                """
                UPDATE ops.partners
                SET name = COALESCE(:nm, name),
                    service_category = COALESCE(:cat, service_category),
                    whatsapp_phone = COALESCE(:ph, whatsapp_phone),
                    vehicle_plate = COALESCE(:pl, vehicle_plate),
                    photo_data_url = COALESCE(:img, photo_data_url),
                    default_guest_price = COALESCE(:gp, default_guest_price),
                    partner_payout_cost = COALESCE(:pc, partner_payout_cost),
                    notes = COALESCE(:nt, notes),
                    is_active = COALESCE(:act, is_active),
                    updated_at = NOW()
                WHERE id = :id AND organization_id = :org
                RETURNING id, name, service_category, whatsapp_phone, vehicle_plate, photo_data_url,
                          default_guest_price, partner_payout_cost, notes, rating_avg, rating_count,
                          sort_priority, is_active
                """
            ),
            {
                "nm": body.name.strip() if body.name is not None else None,
                "cat": _normalize_partner_category(body.serviceCategory) if body.serviceCategory is not None else None,
                "ph": body.whatsappPhone.strip() if body.whatsappPhone is not None else None,
                "pl": body.vehiclePlate.strip().upper() if body.vehiclePlate is not None else None,
                "img": body.photoDataUrl.strip() if body.photoDataUrl is not None else None,
                "gp": to_money(body.defaultGuestPrice) if body.defaultGuestPrice is not None else None,
                "pc": to_money(body.partnerPayoutCost) if body.partnerPayoutCost is not None else None,
                "nt": body.notes.strip() if body.notes is not None else None,
                "act": body.isActive,
                "id": partner_id,
                "org": ctx.organization_id,
            },
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Partner not found")
    await session.commit()
    return _serialize_partner(dict(row))


@app.delete("/api/v1/partners/{partner_id}")
async def delete_partner(
    partner_id: str,
    ctx: TenantContext = Depends(require_permission("property:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase7_schema(session)
    await ensure_phase8_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "qr_concierge")
    res = (
        await session.execute(
            text("UPDATE ops.partners SET is_active = FALSE, updated_at = NOW() WHERE id = :id AND organization_id = :org RETURNING id"),
            {"id": partner_id, "org": ctx.organization_id},
        )
    ).first()
    if not res:
        raise HTTPException(status_code=404, detail="Partner not found")
    await session.commit()
    return {"deleted": True, "id": partner_id}


@app.get("/api/v1/partner-jobs")
async def list_partner_jobs(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase7_schema(session)
    await ensure_phase8_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "qr_concierge")
    prop_id = await _resolve_property_id(session, ctx, property_id)

    rows = (
        await session.execute(
            text(
                """
                SELECT id, reservation_code, room_number, guest_name, partner_id, partner_name,
                       partner_phone, vehicle_plate, partner_photo, service_category, item_name,
                       pickup_code, pickup_details, guest_price, partner_cost, hotel_margin,
                       currency, status, folio_code, payout_settled, guest_rating, guest_feedback,
                       COALESCE(magic_token, '') AS magic_token,
                       handled_by, relayed_at, confirmed_at, completed_at, created_at
                FROM ops.partner_jobs
                WHERE organization_id = :org AND property_id = :pid
                ORDER BY CASE status
                           WHEN 'requested' THEN 0
                           WHEN 'relayed' THEN 1
                           WHEN 'confirmed' THEN 2
                           WHEN 'done' THEN 3
                           ELSE 4
                         END,
                         created_at DESC
                LIMIT 60
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()

    now = datetime.now(timezone.utc)
    result = []
    for r in rows:
        jid = str(r["id"])
        st_val = r["status"]
        escalated = False
        suggested_next: dict | None = None
        if st_val in ("requested", "relayed"):
            sla_cached = await cache_get_json(f"partner_job:sla:{jid}")
            age_secs = (now - r["created_at"]).total_seconds() if r["created_at"] else 0
            if sla_cached is None or age_secs >= 600:
                escalated = True
                nxt = await _pick_best_partner(
                    session,
                    ctx.organization_id,
                    prop_id,
                    r["service_category"],
                    exclude_partner_id=str(r["partner_id"]) if r["partner_id"] else None,
                )
                if nxt:
                    suggested_next = {
                        "id": str(nxt["id"]),
                        "name": nxt["name"],
                        "whatsappPhone": nxt["whatsapp_phone"],
                        "vehiclePlate": nxt["vehicle_plate"] or "",
                    }
        result.append(
            {
                "id": jid,
                "reservationCode": r["reservation_code"] or "",
                "roomNumber": r["room_number"] or "",
                "guestName": r["guest_name"],
                "partnerId": str(r["partner_id"]) if r["partner_id"] else None,
                "partnerName": r["partner_name"] or "",
                "partnerPhone": r["partner_phone"] or "",
                "vehiclePlate": r["vehicle_plate"] or "",
                "partnerPhoto": r["partner_photo"] or "",
                "serviceCategory": r["service_category"],
                "itemName": r["item_name"],
                "pickupCode": r["pickup_code"],
                "pickupDetails": r["pickup_details"] or "",
                "guestPrice": float(r["guest_price"] or 0),
                "partnerCost": float(r["partner_cost"] or 0),
                "hotelMargin": float(r["hotel_margin"] or 0),
                "currencyCode": r["currency"] or "USD",
                "status": st_val,
                "folioCode": r["folio_code"] or "",
                "magicToken": r["magic_token"] or "",
                "driverLink": f"https://vorwik.com/driver/{r['magic_token']}" if r["magic_token"] else "",
                "payoutSettled": bool(r["payout_settled"]),
                "guestRating": r["guest_rating"],
                "guestFeedback": r["guest_feedback"] or "",
                "handledBy": r["handled_by"] or "",
                "escalated": escalated,
                "suggestedNextPartner": suggested_next,
                "createdAt": r["created_at"].isoformat() if r["created_at"] else "",
            }
        )
    return result


@app.post("/api/v1/partner-jobs/{job_id}/transition")
async def transition_partner_job(
    job_id: str,
    body: PartnerJobTransitionRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    """Move a partner job through requested -> relayed -> confirmed -> done/cancelled (or reassign)."""
    await ensure_phase7_schema(session)
    await ensure_phase8_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "qr_concierge")

    action = body.action.strip().lower()
    if action not in ("relayed", "confirmed", "done", "cancelled", "reassign"):
        raise HTTPException(status_code=422, detail="action must be relayed, confirmed, done, cancelled, or reassign")

    job = (
        await session.execute(
            text(
                """
                SELECT id, property_id, reservation_code, room_number, guest_name,
                       partner_id, partner_name, service_category, item_name, pickup_code,
                       guest_price, currency, status, folio_id, folio_code, folio_item_id
                FROM ops.partner_jobs
                WHERE id = :id AND organization_id = :org
                """
            ),
            {"id": job_id, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not job:
        raise HTTPException(status_code=404, detail="Partner job not found")

    prop_id = str(job["property_id"])
    folio_id_val = str(job["folio_id"]) if job["folio_id"] else None
    folio_item_id_val = str(job["folio_item_id"]) if job["folio_item_id"] else None

    if action == "reassign":
        new_p = None
        if body.partnerId:
            new_p = (
                await session.execute(
                    text(
                        """
                        SELECT id, name, service_category, whatsapp_phone, vehicle_plate, photo_data_url,
                               default_guest_price, partner_payout_cost
                        FROM ops.partners
                        WHERE id = :pid AND organization_id = :org AND is_active = TRUE
                        """
                    ),
                    {"pid": body.partnerId, "org": ctx.organization_id},
                )
            ).mappings().first()
        else:
            new_p = await _pick_best_partner(
                session,
                ctx.organization_id,
                prop_id,
                job["service_category"],
                exclude_partner_id=str(job["partner_id"]) if job["partner_id"] else None,
            )
        if not new_p:
            raise HTTPException(status_code=404, detail="No alternate active partner available for reassignment")

        new_code = f"{secrets.randbelow(9000) + 1000}"
        new_magic = secrets.token_urlsafe(24)
        await session.execute(
            text(
                """
                UPDATE ops.partner_jobs
                SET partner_id = :pid, partner_name = :pn, partner_phone = :ph,
                    vehicle_plate = :pl, partner_photo = :img, pickup_code = :code,
                    magic_token = :mtok, status = 'requested', handled_by = :by, updated_at = NOW()
                WHERE id = :id
                """
            ),
            {
                "pid": str(new_p["id"]),
                "pn": new_p["name"],
                "ph": new_p["whatsapp_phone"],
                "pl": new_p["vehicle_plate"] or "",
                "img": new_p["photo_data_url"] or "",
                "code": new_code,
                "mtok": new_magic,
                "by": ctx.email,
                "id": job_id,
            },
        )
        if folio_item_id_val:
            await session.execute(
                text("UPDATE bil.folio_items SET label = :lbl WHERE id = :fiid"),
                {"lbl": f"[Pending] {job['item_name']} · {new_p['name']} (Code {new_code})", "fiid": folio_item_id_val},
            )
        await cache_set_json(f"partner_job:sla:{job_id}", {"active": True}, ttl_seconds=600)
        await session.commit()
        return {
            "id": job_id,
            "status": "requested",
            "partnerName": new_p["name"],
            "pickupCode": new_code,
            "magicToken": new_magic,
            "driverLink": f"https://vorwik.com/driver/{new_magic}",
        }

    # Ensure folio item exists on confirm/done if guestPrice > 0
    if action in ("confirmed", "done") and not folio_item_id_val and float(job["guest_price"] or 0) > 0 and job["reservation_code"]:
        folio = (
            await session.execute(
                text(
                    "SELECT id, code, currency FROM bil.folios WHERE organization_id = :org AND reservation_id = :rc ORDER BY created_at DESC LIMIT 1"
                ),
                {"org": ctx.organization_id, "rc": job["reservation_code"]},
            )
        ).mappings().first()
        if folio:
            folio_id_val = str(folio["id"])
            folio_item_id_val = str(uuid4())
            await session.execute(
                text(
                    """
                    INSERT INTO bil.folio_items (
                        id, organization_id, folio_id, label, amount, currency,
                        is_credit, window_no, category, charge_date, tax_amount, posted_by
                    )
                    VALUES (:id, :org, :fid, :lbl, :amt, :cur, FALSE, 2, 'partner_service', CURRENT_DATE, 0, :by)
                    """
                ),
                {
                    "id": folio_item_id_val,
                    "org": ctx.organization_id,
                    "fid": folio_id_val,
                    "lbl": f"{job['item_name']} · {job['partner_name']} (Code {job['pickup_code']})",
                    "amt": to_money(job["guest_price"]),
                    "cur": folio["currency"] or job["currency"] or "USD",
                    "by": ctx.email,
                },
            )
            await session.execute(
                text("UPDATE ops.partner_jobs SET folio_id = :fid, folio_code = :fc, folio_item_id = :fiid WHERE id = :id"),
                {"fid": folio_id_val, "fc": folio["code"], "fiid": folio_item_id_val, "id": job_id},
            )
            await _recalculate_folio_totals(session, ctx.organization_id, folio_id_val, job["reservation_code"])

    if action == "done" and folio_item_id_val:
        await session.execute(
            text("UPDATE bil.folio_items SET label = :lbl WHERE id = :fiid"),
            {"lbl": f"{job['item_name']} · {job['partner_name']} (Code {job['pickup_code']})", "fiid": folio_item_id_val},
        )
        if folio_id_val:
            await _recalculate_folio_totals(session, ctx.organization_id, folio_id_val, job["reservation_code"])

    if action == "cancelled" and folio_item_id_val:
        await session.execute(
            text("UPDATE bil.folio_items SET is_voided = TRUE, void_reason = 'Partner job cancelled' WHERE id = :fiid"),
            {"fiid": folio_item_id_val},
        )
        if folio_id_val:
            await _recalculate_folio_totals(session, ctx.organization_id, folio_id_val, job["reservation_code"])

    ts_col = {
        "relayed": "relayed_at = COALESCE(relayed_at, NOW())",
        "confirmed": "confirmed_at = COALESCE(confirmed_at, NOW())",
        "done": "completed_at = COALESCE(completed_at, NOW())",
        "cancelled": "cancelled_at = COALESCE(cancelled_at, NOW())",
    }[action]

    await session.execute(
        text(
            f"""
            UPDATE ops.partner_jobs
            SET status = :st, handled_by = :by, {ts_col}, updated_at = NOW()
            WHERE id = :id
            """
        ),
        {"st": action, "by": ctx.email, "id": job_id},
    )
    if action == "relayed":
        await cache_set_json(f"partner_job:sla:{job_id}", {"active": True}, ttl_seconds=600)

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action=f"partner_job.{action}",
        entity_ref=job["pickup_code"],
        metadata={"partner": job["partner_name"], "room": job["room_number"], "item": job["item_name"]},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"id": job_id, "status": action, "folioCode": job["folio_code"] or ""}


@app.post("/api/v1/public/partner-jobs/{job_id}/rate")
async def public_rate_partner_job(
    job_id: str,
    body: PublicPartnerJobRateRequest,
    request: Request,
    session: AsyncSession = Depends(get_db_session),
):
    """1-tap post-ride guest feedback; bad ratings automatically lower partner priority."""
    await ensure_phase7_schema(session)
    await ensure_phase8_schema(session)
    rl = await check_rate_limit(f"rl:ratepartner:{_client_ip(request)}", limit=20, window_seconds=60)
    if not rl.allowed:
        raise HTTPException(status_code=429, detail="Too many rating requests.")

    job = (
        await session.execute(
            text("SELECT id, organization_id, partner_id, status FROM ops.partner_jobs WHERE id = :id"),
            {"id": job_id},
        )
    ).mappings().first()
    if not job:
        raise HTTPException(status_code=404, detail="Partner job not found")

    org_id = str(job["organization_id"])
    await set_tenant_rls_context(session, org_id)

    await session.execute(
        text(
            """
            UPDATE ops.partner_jobs
            SET guest_rating = :rt, guest_feedback = :fb, rated_at = NOW(), updated_at = NOW()
            WHERE id = :id
            """
        ),
        {"rt": body.rating, "fb": body.feedback.strip(), "id": job_id},
    )

    new_avg = float(body.rating)
    if job["partner_id"]:
        agg = (
            await session.execute(
                text(
                    """
                    SELECT COUNT(*) AS cnt, COALESCE(AVG(guest_rating), 5.0) AS avg_r
                    FROM ops.partner_jobs
                    WHERE partner_id = :pid AND guest_rating IS NOT NULL
                    """
                ),
                {"pid": str(job["partner_id"])},
            )
        ).mappings().first()
        cnt = int(agg["cnt"] or 1)
        new_avg = round(float(agg["avg_r"] or body.rating), 2)
        # Adjust sort_priority dynamically: 5* adds +10, <=2* drops -35 so low-rated drivers move down
        delta = 10 if body.rating >= 5 else (0 if body.rating >= 3 else -35)
        await session.execute(
            text(
                """
                UPDATE ops.partners
                SET rating_avg = :avg, rating_count = :cnt,
                    sort_priority = GREATEST(0, LEAST(200, sort_priority + :delta)),
                    updated_at = NOW()
                WHERE id = :pid
                """
            ),
            {"avg": Decimal(str(new_avg)), "cnt": cnt, "delta": delta, "pid": str(job["partner_id"])},
        )

    await session.commit()
    return {"rated": True, "jobId": job_id, "rating": body.rating, "partnerRatingAvg": new_avg}


# ---------------------------------------------------------------------------
# Phase 2 Partner Rail: Weekly Payout Sheet -> P&L + Free Expo Staff Push
# ---------------------------------------------------------------------------
@app.get("/api/v1/partners/payout-summary")
async def get_partners_payout_summary(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("audit:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """Aggregate completed, unsettled partner jobs per partner for 1-click WhatsApp payout & P&L settlement."""
    await ensure_phase7_schema(session)
    await ensure_phase8_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "qr_concierge")
    prop_id = await _resolve_property_id(session, ctx, property_id)

    prop = (
        await session.execute(
            text("SELECT name, currency_code FROM prop.properties WHERE id = :pid"),
            {"pid": prop_id},
        )
    ).mappings().first()
    curr = (prop["currency_code"] if prop else None) or "USD"

    rows = (
        await session.execute(
            text(
                """
                SELECT j.id, j.partner_id, j.partner_name, j.partner_phone, j.service_category,
                       j.item_name, j.room_number, j.guest_name, j.pickup_code,
                       j.guest_price, j.partner_cost, j.hotel_margin, j.completed_at, j.created_at
                FROM ops.partner_jobs j
                WHERE j.organization_id = :org AND j.property_id = :pid
                  AND j.status = 'done' AND j.payout_settled = FALSE
                ORDER BY j.partner_name ASC, j.completed_at DESC NULLS LAST, j.created_at DESC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()

    grouped: dict[str, dict] = {}
    for r in rows:
        pid = str(r["partner_id"] or r["partner_name"])
        if pid not in grouped:
            grouped[pid] = {
                "partnerId": str(r["partner_id"]) if r["partner_id"] else "",
                "partnerName": r["partner_name"] or "Partner",
                "partnerPhone": r["partner_phone"] or "",
                "serviceCategory": r["service_category"],
                "currencyCode": curr,
                "jobCount": 0,
                "totalGuestPaid": 0.0,
                "totalPartnerOwed": 0.0,
                "totalHotelMargin": 0.0,
                "jobs": [],
            }
        g = grouped[pid]
        gp = float(r["guest_price"] or 0)
        pc = float(r["partner_cost"] or 0)
        hm = float(r["hotel_margin"] or 0)
        g["jobCount"] += 1
        g["totalGuestPaid"] = round(g["totalGuestPaid"] + gp, 2)
        g["totalPartnerOwed"] = round(g["totalPartnerOwed"] + pc, 2)
        g["totalHotelMargin"] = round(g["totalHotelMargin"] + hm, 2)
        g["jobs"].append(
            {
                "id": str(r["id"]),
                "itemName": r["item_name"],
                "roomNumber": r["room_number"],
                "guestName": r["guest_name"],
                "pickupCode": r["pickup_code"],
                "guestPrice": gp,
                "partnerCost": pc,
                "hotelMargin": hm,
                "completedAt": (r["completed_at"] or r["created_at"]).isoformat() if (r["completed_at"] or r["created_at"]) else "",
            }
        )

    partners_out = []
    for g in grouped.values():
        amt_str = f"{curr} {g['totalPartnerOwed']:,.0f}"
        g["whatsappSummaryText"] = (
            f"Weekly Payout — {prop['name'] if prop else 'Hotel'}\n"
            f"Hi {g['partnerName']}, you completed {g['jobCount']} job{'s' if g['jobCount'] == 1 else ''} "
            f"for a total payout of {amt_str}. Please confirm once received!"
        )
        partners_out.append(g)

    return {
        "currencyCode": curr,
        "totalPartnersPending": len(partners_out),
        "totalPartnerOwed": round(sum(p["totalPartnerOwed"] for p in partners_out), 2),
        "totalHotelMargin": round(sum(p["totalHotelMargin"] for p in partners_out), 2),
        "partners": partners_out,
    }


@app.post("/api/v1/partners/{partner_id}/settle-payout")
async def settle_partner_payout(
    partner_id: str,
    body: SettlePayoutRequest,
    request: Request,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("billing:refund")),
    session: AsyncSession = Depends(get_db_session),
):
    """Settle all completed unpaid jobs for a partner and auto-post a Paid expense into Hotel P&L (bil.expenses)."""
    await ensure_phase7_schema(session)
    await ensure_phase8_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "qr_concierge")
    prop_id = await _resolve_property_id(session, ctx, property_id)

    prop = (
        await session.execute(
            text("SELECT currency_code FROM prop.properties WHERE id = :pid"),
            {"pid": prop_id},
        )
    ).mappings().first()
    curr = (prop["currency_code"] if prop else None) or "USD"

    rows = (
        await session.execute(
            text(
                """
                SELECT id, partner_name, partner_cost, hotel_margin
                FROM ops.partner_jobs
                WHERE organization_id = :org AND property_id = :pid
                  AND partner_id = :part_id
                  AND status = 'done' AND payout_settled = FALSE
                FOR UPDATE
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "part_id": partner_id},
        )
    ).mappings().all()

    if not rows:
        return {
            "settledCount": 0,
            "totalPartnerPaid": 0.0,
            "totalHotelMargin": 0.0,
            "expenseCode": None,
            "message": "No unsettled completed jobs found for this partner.",
        }

    job_ids = [str(r["id"]) for r in rows]
    partner_name = rows[0]["partner_name"] or "Trusted Partner"
    total_owed = to_money(sum(Decimal(str(r["partner_cost"] or 0)) for r in rows))
    total_margin = to_money(sum(Decimal(str(r["hotel_margin"] or 0)) for r in rows))

    bdate = date.today()
    bmonth = bdate.strftime("%Y-%m")
    exp_id = str(uuid4())
    exp_code = f"EXP-{bmonth.replace('-', '')}-{exp_id[:4].upper()}"
    batch_ref = f"PAYOUT-{bdate.strftime('%Y%m%d')}-{exp_id[:4].upper()}"

    await session.execute(
        text(
            """
            UPDATE ops.partner_jobs
            SET payout_settled = TRUE, payout_batch_ref = :bref, settled_at = NOW(), updated_at = NOW()
            WHERE id = ANY(CAST(:jids AS uuid[])) AND organization_id = :org
            """
        ),
        {"bref": batch_ref, "jids": job_ids, "org": ctx.organization_id},
    )

    await session.execute(
        text(
            """
            INSERT INTO bil.expenses (
                id, organization_id, property_id, code, category, vendor, description,
                bill_month, bill_date, amount, currency, status, payment_method,
                reference_no, paid_at, recorded_by
            )
            VALUES (
                :id, :org, :pid, :code, 'Partner Payouts', :ven, :desc,
                :bm, :bd, :amt, :cur, 'Paid', :pm,
                :ref, NOW(), :by
            )
            """
        ),
        {
            "id": exp_id,
            "org": ctx.organization_id,
            "pid": prop_id,
            "code": exp_code,
            "ven": partner_name,
            "desc": f"Weekly Partner Payout ({len(job_ids)} job(s) · Batch {batch_ref})"
            + (f" · {body.notes.strip()}" if body.notes.strip() else ""),
            "bm": bmonth,
            "bd": bdate,
            "amt": total_owed,
            "cur": curr,
            "pm": body.paymentMethod.strip() or "Cash / Bank Transfer",
            "ref": body.referenceNo.strip() or batch_ref,
            "by": ctx.email,
        },
    )

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="partner.payout_settled",
        entity_ref=batch_ref,
        metadata={
            "partnerId": partner_id,
            "partnerName": partner_name,
            "jobs": len(job_ids),
            "paidAmount": float(total_owed),
            "hotelMargin": float(total_margin),
            "expenseCode": exp_code,
        },
        ip_address=_client_ip(request),
    )
    await session.commit()
    await cache_delete_prefix(f"analytics:{ctx.organization_id}:")
    return {
        "settledCount": len(job_ids),
        "batchRef": batch_ref,
        "expenseCode": exp_code,
        "totalPartnerPaid": float(total_owed),
        "totalHotelMargin": float(total_margin),
        "currencyCode": curr,
    }


@app.post("/api/v1/push-tokens", status_code=status.HTTP_201_CREATED)
async def register_staff_push_token(
    body: PushTokenRegisterRequest,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Register a staff device's Expo Push Token for free real-time partner & concierge alerts."""
    await ensure_phase7_schema(session)
    await ensure_phase8_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, property_id)

    await session.execute(
        text(
            """
            INSERT INTO ops.device_push_tokens (
                organization_id, property_id, user_id, role, expo_push_token, platform, is_active, updated_at
            )
            VALUES (:org, :pid, :uid, :role, :tok, :plat, TRUE, NOW())
            ON CONFLICT (user_id, expo_push_token) DO UPDATE SET
                property_id = EXCLUDED.property_id,
                role = EXCLUDED.role,
                is_active = TRUE,
                updated_at = NOW()
            """
        ),
        {
            "org": ctx.organization_id,
            "pid": prop_id,
            "uid": ctx.user_id,
            "role": ctx.role,
            "tok": body.expoPushToken.strip(),
            "plat": body.platform.strip().lower()[:24],
        },
    )
    await session.commit()
    return {"registered": True}


# ---------------------------------------------------------------------------
# Phase 3 Partner Rail: Zero-Login Signed Driver Magic Link
# ---------------------------------------------------------------------------
class DriverMagicRespondRequest(BaseModel):
    action: str  # accept | done


@app.get("/api/v1/public/driver-job/{magic_token}")
async def public_get_driver_magic_job(
    magic_token: str,
    session: AsyncSession = Depends(get_db_session),
):
    """Zero-login driver job view (only shows safe pickup details & 4-digit code; zero guest PII)."""
    await ensure_phase7_schema(session)
    await ensure_phase8_schema(session)

    row = (
        await session.execute(
            text(
                """
                SELECT j.id, j.room_number, j.guest_name, j.partner_name, j.vehicle_plate,
                       j.service_category, j.item_name, j.pickup_code, j.pickup_details,
                       j.status, j.created_at,
                       p.name AS hotel_name, COALESCE(p.city, '') AS hotel_city,
                       COALESCE(p.map_url, '') AS hotel_map_url
                FROM ops.partner_jobs j
                JOIN prop.properties p ON p.id = j.property_id
                WHERE j.magic_token = :tok
                LIMIT 1
                """
            ),
            {"tok": magic_token.strip()},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Job link is invalid or expired")
    if row["status"] == "cancelled":
        raise HTTPException(status_code=410, detail="This job was cancelled by the hotel")

    return {
        "id": str(row["id"]),
        "hotelName": row["hotel_name"],
        "hotelCity": row["hotel_city"],
        "hotelMapUrl": row["hotel_map_url"],
        "roomNumber": row["room_number"],
        "guestName": row["guest_name"],
        "partnerName": row["partner_name"],
        "vehiclePlate": row["vehicle_plate"] or "",
        "serviceCategory": row["service_category"],
        "itemName": row["item_name"],
        "pickupCode": row["pickup_code"],
        "pickupDetails": row["pickup_details"] or "",
        "status": row["status"],
        "createdAt": row["created_at"].isoformat() if row["created_at"] else "",
    }


@app.post("/api/v1/public/driver-job/{magic_token}/respond")
async def public_driver_magic_respond(
    magic_token: str,
    body: DriverMagicRespondRequest,
    request: Request,
    session: AsyncSession = Depends(get_db_session),
):
    """Zero-login driver 1-tap Accept / Mark Completed endpoint (syncs Front Desk & Folio W2)."""
    await ensure_phase7_schema(session)
    await ensure_phase8_schema(session)
    rl = await check_rate_limit(f"rl:driver:{_client_ip(request)}", limit=30, window_seconds=60)
    if not rl.allowed:
        raise HTTPException(status_code=429, detail="Too many requests.")

    act = body.action.strip().lower()
    if act not in ("accept", "done"):
        raise HTTPException(status_code=422, detail="action must be 'accept' or 'done'")

    job = (
        await session.execute(
            text(
                """
                SELECT id, organization_id, property_id, reservation_code, room_number,
                       partner_name, item_name, pickup_code, guest_price, currency,
                       status, folio_id, folio_code, folio_item_id
                FROM ops.partner_jobs
                WHERE magic_token = :tok
                LIMIT 1
                """
            ),
            {"tok": magic_token.strip()},
        )
    ).mappings().first()
    if not job:
        raise HTTPException(status_code=404, detail="Job link is invalid or expired")
    if job["status"] == "cancelled":
        raise HTTPException(status_code=410, detail="This job was cancelled by the hotel")
    if job["status"] == "done" and act == "accept":
        raise HTTPException(status_code=409, detail="Job is already completed")

    org_id = str(job["organization_id"])
    prop_id = str(job["property_id"])
    job_id = str(job["id"])
    await set_tenant_rls_context(session, org_id)

    folio_id_val = str(job["folio_id"]) if job["folio_id"] else None
    folio_item_id_val = str(job["folio_item_id"]) if job["folio_item_id"] else None

    if act == "accept":
        await session.execute(
            text(
                """
                UPDATE ops.partner_jobs
                SET status = 'confirmed',
                    confirmed_at = COALESCE(confirmed_at, NOW()),
                    handled_by = COALESCE(NULLIF(handled_by, ''), 'Partner Magic Link'),
                    updated_at = NOW()
                WHERE id = :id
                """
            ),
            {"id": job_id},
        )
        new_status = "confirmed"
        audit_act = "partner_job.driver_accepted"
    else:
        if folio_item_id_val:
            await session.execute(
                text("UPDATE bil.folio_items SET label = :lbl WHERE id = :fiid"),
                {"lbl": f"{job['item_name']} · {job['partner_name']} (Code {job['pickup_code']})", "fiid": folio_item_id_val},
            )
            if folio_id_val:
                await _recalculate_folio_totals(session, org_id, folio_id_val, job["reservation_code"])
        await session.execute(
            text(
                """
                UPDATE ops.partner_jobs
                SET status = 'done',
                    confirmed_at = COALESCE(confirmed_at, NOW()),
                    completed_at = COALESCE(completed_at, NOW()),
                    handled_by = COALESCE(NULLIF(handled_by, ''), 'Partner Magic Link'),
                    updated_at = NOW()
                WHERE id = :id
                """
            ),
            {"id": job_id},
        )
        new_status = "done"
        audit_act = "partner_job.driver_completed"

    await record_audit_log(
        session,
        organization_id=org_id,
        actor_id=None,
        actor_email=f"partner:{job['partner_name']}",
        actor_role="Partner",
        property_id=prop_id,
        action=audit_act,
        entity_ref=job["pickup_code"],
        metadata={"partner": job["partner_name"], "room": job["room_number"], "item": job["item_name"]},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"id": job_id, "status": new_status, "pickupCode": job["pickup_code"]}
