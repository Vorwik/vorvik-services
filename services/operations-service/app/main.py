from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from datetime import date, timedelta
from uuid import UUID, uuid4

from fastapi import Body, Depends, FastAPI, HTTPException, Query, Request, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.cache import cache_delete_prefix
from vorvik_shared.database import AsyncSessionLocal, get_db_session, set_tenant_rls_context
from vorvik_shared.domain import write_outbox_event
from vorvik_shared.events import claim_event_once, run_event_consumer
from vorvik_shared.observability import setup_observability
from vorvik_shared.phase2_schema import ensure_phase2_schema
from vorvik_shared.security import TenantContext, require_auth, require_permission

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


app = FastAPI(title="VORWIK Operations Service (Front Desk, Housekeeping & Maintenance)", version="2.0.0", lifespan=lifespan)
setup_observability(app, "operations-service")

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
    overrideDirtyRoom: bool = False
    overrideDnr: bool = False
    overrideReason: str = ""


class CheckOutRequest(BaseModel):
    allowUnsettled: bool = False
    reason: str = ""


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
    blocksRoom: bool = False
    oooStartDate: date | None = None
    oooEndDate: date | None = None
    assignedTo: str | None = None


class ResolveMaintenanceRequest(BaseModel):
    resolutionNotes: str = ""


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
                       res.email, res.phone, res.check_in_date, res.check_out_date,
                       res.guest_id_type, res.guest_id_number, res.guest_nationality, res.guest_address,
                       COALESCE(g.vip_flag, FALSE) AS vip_flag,
                       COALESCE(g.do_not_rent, FALSE) AS do_not_rent,
                       COALESCE(g.dnr_reason, '') AS dnr_reason
                FROM ops.front_desk_items f
                LEFT JOIN prop.rooms r
                  ON r.property_id = f.property_id AND r.room_number = f.room AND r.is_active = TRUE
                LEFT JOIN res.reservations res
                  ON res.organization_id = f.organization_id AND res.code = f.code
                LEFT JOIN gst.guests g
                  ON g.organization_id = f.organization_id AND LOWER(g.email) = LOWER(res.email)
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
            "email": r["email"] or "",
            "phone": r["phone"] or "",
            "checkInDate": r["check_in_date"].isoformat() if r["check_in_date"] else None,
            "checkOutDate": r["check_out_date"].isoformat() if r["check_out_date"] else None,
            "guestIdType": r["guest_id_type"] or "",
            "guestIdNumber": r["guest_id_number"] or "",
            "guestNationality": r["guest_nationality"] or "",
            "guestAddress": r["guest_address"] or "",
            "vipFlag": bool(r["vip_flag"]),
            "doNotRent": bool(r["do_not_rent"]),
            "dnrReason": r["dnr_reason"] or "",
        }
        for r in rows
    ]


@app.post("/api/v1/front-desk/{code}/check-in")
async def check_in(
    code: str,
    request: Request,
    body: CheckInRequest = Body(default_factory=CheckInRequest),
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    """Commercial Check-In: enforces Dirty-Room Gate, OOO Block, DNR Check, and Legal ID/Passport capture."""
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text(
                """
                SELECT f.id, f.property_id, f.guest_name, f.room, f.readiness,
                       r.id AS room_uuid, r.housekeeping AS live_hk, r.occupancy AS live_occ,
                       res.email AS res_email
                FROM ops.front_desk_items f
                LEFT JOIN prop.rooms r
                  ON r.property_id = f.property_id AND r.room_number = f.room AND r.is_active = TRUE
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

    if not row["room"]:
        raise HTTPException(status_code=409, detail="Assign a physical room before check-in")

    if row["live_occ"] == "Out of Order":
        raise HTTPException(
            status_code=409,
            detail=f"Room {row['room']} is Out of Order (Maintenance). Move guest to an available room first.",
        )

    effective_hk = row["live_hk"] or row["readiness"]
    if effective_hk not in ("Inspected", "Clean"):
        if not body.overrideDirtyRoom:
            raise HTTPException(
                status_code=409,
                detail=f"Dirty-Room Gate: {row['room']} is currently '{effective_hk}'. Housekeeping must inspect it first (or Manager override required).",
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
            metadata={"room": row["room"], "roomState": effective_hk},
            reason=body.overrideReason.strip(),
            ip_address=_client_ip(request),
        )

    # Check Do-Not-Rent (DNR) flag on Guest CRM
    if row["res_email"]:
        dnr = (
            await session.execute(
                text(
                    """
                    SELECT do_not_rent, dnr_reason FROM gst.guests
                    WHERE organization_id = :org AND LOWER(email) = LOWER(:em)
                    LIMIT 1
                    """
                ),
                {"org": ctx.organization_id, "em": row["res_email"]},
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

    # 4. Sync physical Room occupancy
    if row["room_uuid"]:
        await session.execute(
            text(
                """
                UPDATE prop.rooms
                SET occupancy = 'Occupied', occupant_or_note = :gn
                WHERE id = :rid
                """
            ),
            {"gn": row["guest_name"], "rid": str(row["room_uuid"])},
        )

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(row["property_id"]),
        action="guest.checked_in",
        entity_ref=code,
        metadata={"room": row["room"], "idCaptured": bool(body.guestIdNumber.strip())},
        ip_address=_client_ip(request),
    )
    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=row["property_id"],
        aggregate_type="front_desk",
        aggregate_id=UUID(str(row["id"])),
        event_type="guest.checked_in",
        payload={"code": code, "room": row["room"]},
    )
    await session.commit()
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    return {
        "id": code,
        "queue": "in-house",
        "readiness": "Occupied",
        "room": row["room"],
        "idCaptured": bool(body.guestIdNumber.strip()),
    }


@app.post("/api/v1/front-desk/{code}/check-out")
async def check_out(
    code: str,
    request: Request,
    body: CheckOutRequest = Body(default_factory=CheckOutRequest),
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    """Commercial Checkout: checks folio balance, updates room to Dirty, and auto-creates High-Priority Housekeeping Turnover."""
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text(
                """
                SELECT id, property_id, guest_name, room, room_type, balance FROM ops.front_desk_items
                WHERE organization_id = :org AND code = :code
                FOR UPDATE
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Stay not found")

    if float(row["balance"] or 0) > 0 and not body.allowUnsettled:
        raise HTTPException(
            status_code=409,
            detail=f"Folio has unpaid balance ({float(row['balance']):.2f}). Settle payment first or authorize City Ledger checkout.",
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
        await session.execute(
            text(
                """
                UPDATE prop.rooms
                SET occupancy = 'Available', housekeeping = 'Dirty', occupant_or_note = ''
                WHERE property_id = :pid AND room_number = :rm
                """
            ),
            {"pid": str(row["property_id"]), "rm": row["room"]},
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

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(row["property_id"]),
        action="guest.checked_out",
        entity_ref=code,
        metadata={"room": row["room"], "autoHousekeepingTask": hk_task_code, "unsettledOverride": body.allowUnsettled},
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
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    return {"id": code, "status": "checked_out", "housekeepingTask": hk_task_code}


@app.post("/api/v1/front-desk/{code}/assign-room")
async def assign_room(
    code: str,
    body: AssignRoomRequest,
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    fd = (
        await session.execute(
            text("SELECT property_id FROM ops.front_desk_items WHERE organization_id = :org AND code = :code"),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not fd:
        raise HTTPException(status_code=404, detail="Arrival not found")

    rm = (
        await session.execute(
            text(
                """
                SELECT room_number, housekeeping FROM prop.rooms
                WHERE property_id = :pid AND (room_number = :rm OR room_key = :rm) AND is_active = TRUE
                """
            ),
            {"pid": str(fd["property_id"]), "rm": body.room},
        )
    ).mappings().first()
    real_num = rm["room_number"] if rm else body.room
    real_hk = rm["housekeeping"] if rm else "Inspected"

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
    await session.commit()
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
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx)
    seq_val = (await session.execute(text("SELECT nextval('res.reservation_code_seq')"))).scalar()
    code = f"VRV-{seq_val}"

    rm = (
        await session.execute(
            text(
                """
                SELECT room_number, room_type, housekeeping, occupancy FROM prop.rooms
                WHERE property_id = :pid AND (room_number = :rm OR room_key = :rm) AND is_active = TRUE
                """
            ),
            {"pid": prop_id, "rm": body.room},
        )
    ).mappings().first()
    if rm and rm["occupancy"] == "Out of Order":
        raise HTTPException(status_code=409, detail=f"Room {rm['room_number']} is Out of Order")

    room_num = rm["room_number"] if rm else body.room
    room_type = rm["room_type"] if rm else "Standard Room"
    ci = date.today()
    co = ci + timedelta(days=body.nights)

    await session.execute(
        text(
            """
            INSERT INTO ops.front_desk_items (
                organization_id, property_id, code, guest_name, meta,
                room, room_type, readiness, eta_or_time, balance, queue
            )
            VALUES (
                :org, :prop, :code, :gn, :meta,
                :room, :rt, 'Occupied', :eta, 0, 'in-house'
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
        },
    )
    if rm:
        await session.execute(
            text("UPDATE prop.rooms SET occupancy = 'Occupied', occupant_or_note = :gn WHERE property_id = :pid AND room_number = :rm"),
            {"gn": body.guestName.strip(), "pid": prop_id, "rm": room_num},
        )
    await session.commit()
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
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT code, room, room_type, task_type, subtitle, priority,
                       assigned_staff, status, category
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
        text("UPDATE prop.rooms SET housekeeping = :st WHERE property_id = :pid AND room_number = :rm"),
        {"st": st, "pid": prop_id, "rm": body.room},
    )
    await session.commit()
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
    ctx: TenantContext = Depends(require_permission("operations:housekeeping")),
    session: AsyncSession = Depends(get_db_session),
):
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
        await session.execute(
            text("UPDATE prop.rooms SET housekeeping = 'Cleaning' WHERE property_id = :pid AND room_number = :rm"),
            {"pid": str(row["property_id"]), "rm": row["room"]},
        )
    await session.commit()
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    return {"id": code, "assignedStaff": body.staffName, "status": "Cleaning"}


@app.post("/api/v1/housekeeping/{code}/complete")
async def complete_housekeeping_task(
    code: str,
    ctx: TenantContext = Depends(require_permission("operations:housekeeping")),
    session: AsyncSession = Depends(get_db_session),
):
    """Completing housekeeping marks the physical room Inspected & unlocks Front Desk check-in immediately."""
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text(
                """
                UPDATE ops.housekeeping_tasks
                SET status = 'Inspected', category = 'inspections'
                WHERE organization_id = :org AND code = :code
                RETURNING property_id, room
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Housekeeping task not found")

    await session.execute(
        text("UPDATE prop.rooms SET housekeeping = 'Inspected' WHERE property_id = :pid AND room_number = :rm"),
        {"pid": str(row["property_id"]), "rm": row["room"]},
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
    await session.commit()
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    return {"id": code, "room": row["room"], "status": "Inspected"}


# ---------------------------------------------------------------------------
# Maintenance Work Orders + OOO Date Blocking
# ---------------------------------------------------------------------------
@app.get("/api/v1/maintenance")
async def list_maintenance(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT id, code, room_number, title, description, priority, status,
                       blocks_room, ooo_start_date, ooo_end_date, reported_by,
                       assigned_to, resolved_at, created_at
                FROM ops.maintenance_tickets
                WHERE organization_id = :org AND property_id = :pid
                ORDER BY CASE WHEN status = 'Resolved' THEN 1 ELSE 0 END ASC, created_at DESC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()
    return [
        {
            "uuid": str(r["id"]),
            "id": r["code"],
            "roomNumber": r["room_number"],
            "title": r["title"],
            "description": r["description"],
            "priority": r["priority"],
            "status": r["status"],
            "blocksRoom": bool(r["blocks_room"]),
            "oooStartDate": r["ooo_start_date"].isoformat() if r["ooo_start_date"] else None,
            "oooEndDate": r["ooo_end_date"].isoformat() if r["ooo_end_date"] else None,
            "reportedBy": r["reported_by"],
            "assignedTo": r["assigned_to"],
            "resolvedAt": r["resolved_at"].isoformat() if r["resolved_at"] else None,
            "createdAt": r["created_at"].isoformat() if r["created_at"] else None,
        }
        for r in rows
    ]


@app.post("/api/v1/maintenance", status_code=status.HTTP_201_CREATED)
async def create_maintenance_ticket(
    body: CreateMaintenanceRequest,
    request: Request,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Create Maintenance Work Order and optionally place an ACID Out-of-Order (OOO) date block on the Tape Chart."""
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx)

    rm = (
        await session.execute(
            text(
                """
                SELECT id, room_number, room_type FROM prop.rooms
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

    # Guard: cannot place OOO block over an active reservation without moving guest first
    if body.blocksRoom:
        conflict = (
            await session.execute(
                text(
                    """
                    SELECT code, guest_name, dates_full FROM res.reservations
                    WHERE property_id = :pid AND room_number = :rn
                      AND booking_status NOT IN ('Cancelled', 'Checked Out')
                      AND stay_range && daterange(:sd, :ed, '[)')
                    LIMIT 1
                    """
                ),
                {"pid": prop_id, "rn": rm["room_number"], "sd": ooo_start, "ed": ooo_end},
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

    await session.execute(
        text(
            """
            INSERT INTO ops.maintenance_tickets (
                id, organization_id, property_id, code, room_number, title, description,
                priority, status, blocks_room, ooo_start_date, ooo_end_date,
                reported_by, assigned_to
            )
            VALUES (
                :id, :org, :pid, :code, :rn, :title, :desc,
                :prio, 'Open', :blk, :sd, :ed,
                :rep, :asg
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
            "prio": body.priority,
            "blk": body.blocksRoom,
            "sd": ooo_start if body.blocksRoom else None,
            "ed": ooo_end if body.blocksRoom else None,
            "rep": ctx.full_name or ctx.email,
            "asg": body.assignedTo,
        },
    )

    if body.blocksRoom:
        try:
            await session.execute(
                text(
                    """
                    INSERT INTO prop.room_blocks (
                        organization_id, property_id, room_id, room_number, block_type,
                        start_date, end_date, reason, maintenance_ticket_id, created_by
                    )
                    VALUES (
                        :org, :pid, :rid, :rn, 'OOO',
                        :sd, :ed, :reason, :mt_id, :by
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
                },
            )
        except IntegrityError as exc:
            await session.rollback()
            raise HTTPException(
                status_code=409,
                detail=f"Room {rm['room_number']} already has an overlapping OOO/iCal block for those dates",
            ) from exc

        if ooo_start <= date.today() < ooo_end:
            await session.execute(
                text(
                    """
                    UPDATE prop.rooms
                    SET occupancy = 'Out of Order', housekeeping = 'Maintenance', occupant_or_note = :note
                    WHERE id = :rid
                    """
                ),
                {"note": f"{mt_code}: {body.title.strip()[:80]}", "rid": str(rm["id"])},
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
        metadata={"room": rm["room_number"], "blocksRoom": body.blocksRoom, "title": body.title.strip()},
        ip_address=_client_ip(request),
    )
    await session.commit()
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    return {
        "uuid": mt_id,
        "id": mt_code,
        "roomNumber": rm["room_number"],
        "title": body.title.strip(),
        "priority": body.priority,
        "status": "Open",
        "blocksRoom": body.blocksRoom,
        "oooStartDate": ooo_start.isoformat() if body.blocksRoom else None,
        "oooEndDate": ooo_end.isoformat() if body.blocksRoom else None,
    }


@app.post("/api/v1/maintenance/{code}/resolve")
async def resolve_maintenance_ticket(
    code: str,
    request: Request,
    body: ResolveMaintenanceRequest = Body(default_factory=ResolveMaintenanceRequest),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Resolve ticket, release OOO date block, and auto-create a Post-Maintenance Housekeeping Inspection task."""
    await set_tenant_rls_context(session, ctx.organization_id)
    ticket = (
        await session.execute(
            text(
                """
                UPDATE ops.maintenance_tickets
                SET status = 'Resolved', resolved_at = NOW()
                WHERE organization_id = :org AND code = :code AND status <> 'Resolved'
                RETURNING id, property_id, room_number, title, blocks_room
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not ticket:
        raise HTTPException(status_code=404, detail="Open maintenance ticket not found")

    prop_id = str(ticket["property_id"])
    rm_num = ticket["room_number"]

    # Release OOO block(s) linked to this ticket
    await session.execute(
        text("UPDATE prop.room_blocks SET is_active = FALSE WHERE maintenance_ticket_id = :mt_id"),
        {"mt_id": str(ticket["id"])},
    )

    # Restore room from Out of Order -> Available (Dirty, pending post-maintenance inspection)
    rm_row = (
        await session.execute(
            text(
                """
                UPDATE prop.rooms
                SET occupancy = CASE WHEN occupancy = 'Out of Order' THEN 'Available' ELSE occupancy END,
                    housekeeping = 'Dirty',
                    occupant_or_note = 'Post-maintenance inspect'
                WHERE property_id = :pid AND room_number = :rn
                RETURNING room_type
                """
            ),
            {"pid": prop_id, "rn": rm_num},
        )
    ).mappings().first()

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
            "rt": rm_row["room_type"] if rm_row else "Room",
            "sub": f"Resolved {code}: {ticket['title'][:80]}",
        },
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
        metadata={"room": rm_num, "autoHousekeepingTask": hk_code},
        reason=body.resolutionNotes,
        ip_address=_client_ip(request),
    )
    await session.commit()
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    return {"id": code, "status": "Resolved", "roomNumber": rm_num, "housekeepingTask": hk_code}
