from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from uuid import UUID, uuid4

from fastapi import Depends, FastAPI, HTTPException, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.database import AsyncSessionLocal, get_db_session, set_tenant_rls_context
from vorvik_shared.domain import write_outbox_event
from vorvik_shared.events import claim_event_once, run_event_consumer
from vorvik_shared.observability import setup_observability
from vorvik_shared.security import TenantContext, require_auth

logger = logging.getLogger("vorvik.operations")

DEFAULT_ORG_ID = "11111111-1111-1111-1111-111111111111"
ALDER_PROP_ID = "22222222-2222-2222-2222-222222222221"


async def init_operations_schema() -> None:
    async with AsyncSessionLocal() as session:
        for ddl in [
            """
            CREATE TABLE IF NOT EXISTS ops.room_assignments (
                id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                organization_id UUID NOT NULL,
                property_id     UUID NOT NULL,
                room_number     VARCHAR(32) NOT NULL,
                reservation_code VARCHAR(32) NOT NULL,
                stay_range      DATERANGE NOT NULL,
                status          VARCHAR(24) NOT NULL DEFAULT 'assigned',
                assigned_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                EXCLUDE USING gist (
                    property_id WITH =,
                    room_number WITH =,
                    stay_range WITH &&
                ) WHERE (status IN ('assigned', 'checked_in'))
            )
            """,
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
        fd_cnt = (await session.execute(text("SELECT COUNT(*) FROM ops.front_desk_items"))).scalar() or 0
        if fd_cnt == 0:
            fd_seeds = [
                ("VRV-8841", "Marcus Vance", "Booking.com · 2 Nights", "RM 208", "Deluxe King", "Inspected", "14:00", 270, "arrivals"),
                ("VRV-8845", "Amina Okafor", "Direct · 4 Nights", None, "Deluxe King", "Unassigned", "15:30", 0, "arrivals"),
                ("VRV-8848", "Lukas Weber", "Corporate · 1 Night", "RM 114", "Standard Queen", "Cleaning", "16:00", 220, "arrivals"),
                ("VRV-8839", "Henrik Lindqvist", "Corporate · 2 Nights", "RM 312", "Superior Twin", "Occupied", "11:00", 364.5, "departures"),
                ("VRV-8827", "Isabelle Moreau", "Direct · 3 Nights", "RM 204", "Deluxe King", "Occupied", "12:00", 0, "departures"),
                ("VRV-8842", "Claire Beaumont", "Direct · 3 Nights", "Suite 401", "Harbor Suite", "Occupied", "Dec 04", 0, "in-house"),
            ]
            for s in fd_seeds:
                await session.execute(
                    text(
                        """
                        INSERT INTO ops.front_desk_items (
                            organization_id, property_id, code, guest_name, meta,
                            room, room_type, readiness, eta_or_time, balance, queue
                        )
                        VALUES (:org, :prop, :c, :gn, :m, :rm, :rt, :rd, :eta, :bal, :q)
                        """
                    ),
                    {
                        "org": DEFAULT_ORG_ID, "prop": ALDER_PROP_ID, "c": s[0], "gn": s[1],
                        "m": s[2], "rm": s[3], "rt": s[4], "rd": s[5], "eta": s[6], "bal": s[7], "q": s[8],
                    },
                )

        hk_cnt = (await session.execute(text("SELECT COUNT(*) FROM ops.housekeeping_tasks"))).scalar() or 0
        if hk_cnt == 0:
            hk_seeds = [
                ("HK-101", "RM 114", "Standard Queen", "Checkout Turnover", "Next arrival 16:00", "High", "Elena R.", "Cleaning", "cleaning"),
                ("HK-102", "RM 304", "Deluxe King", "Checkout Turnover", "Floor 3", "Normal", None, "Dirty", "cleaning"),
                ("HK-103", "RM 215", "Superior Twin", "HVAC Thermostatic Fault", "Ticket #MT-109", "Urgent", "Marco T.", "Maintenance", "maintenance"),
                ("HK-104", "RM 408", "Junior Suite", "Supervisor Inspection", "VIP arrival 17:00", "High", "Sofia L.", "Awaiting Inspection", "inspections"),
            ]
            for s in hk_seeds:
                await session.execute(
                    text(
                        """
                        INSERT INTO ops.housekeeping_tasks (
                            organization_id, property_id, code, room, room_type,
                            task_type, subtitle, priority, assigned_staff, status, category
                        )
                        VALUES (:org, :prop, :c, :rm, :rt, :tt, :sub, :pr, :asg, :st, :cat)
                        """
                    ),
                    {
                        "org": DEFAULT_ORG_ID, "prop": ALDER_PROP_ID, "c": s[0], "rm": s[1],
                        "rt": s[2], "tt": s[3], "sub": s[4], "pr": s[5], "asg": s[6], "st": s[7], "cat": s[8],
                    },
                )
        await session.commit()


async def _handle_operations_event(event: dict) -> None:
    """Kafka consumer: auto-enqueue arrivals on reservation.created & clean up on cancellation."""
    etype = event.get("event_type")
    payload = event.get("payload") or {}
    res_code = str(payload.get("code") or "")
    if not res_code:
        return

    org_id = str(event.get("organization_id") or DEFAULT_ORG_ID)
    prop_id = str(event.get("property_id") or ALDER_PROP_ID)

    if etype == "reservation.created":
        guest_name = str(payload.get("guest_name") or "Hotel Guest")
        room = payload.get("room_number") or "RM 304"
        room_type = str(payload.get("room_type") or "Deluxe King")
        nights = int(payload.get("nights") or 1)
        channel = str(payload.get("channel") or "Direct")
        balance = float(payload.get("total_amount") or 0)

        async with AsyncSessionLocal() as session:
            event_id = str(event.get("event_id") or "")
            if event_id and not await claim_event_once(
                session, event_id, "vorvik-operations-consumer"
            ):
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
                    "gn": guest_name,
                    "meta": f"{channel} · {nights} Nights",
                    "rm": room,
                    "rt": room_type,
                    "bal": balance,
                },
            )
            await session.commit()
            logger.info("Auto-enqueued arrival %s on Front Desk via Kafka", res_code)
    elif etype == "reservation.cancelled":
        async with AsyncSessionLocal() as session:
            event_id = str(event.get("event_id") or "")
            if event_id and not await claim_event_once(
                session, event_id, "vorvik-operations-consumer"
            ):
                return
            await session.execute(
                text(
                    "DELETE FROM ops.front_desk_items WHERE organization_id = :org AND code = :code"
                ),
                {"org": org_id, "code": res_code},
            )
            await session.commit()
            logger.info("Removed cancelled reservation %s from Front Desk via Kafka", res_code)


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


app = FastAPI(title="VORWIK Operations Service (Front Desk & Housekeeping)", version="1.0.0", lifespan=lifespan)
setup_observability(app, "operations-service")


class AssignRoomRequest(BaseModel):
    room: str


class WalkInRequest(BaseModel):
    guestName: str = Field(min_length=2)
    room: str


class CreateHousekeepingRequest(BaseModel):
    room: str
    roomType: str = "Deluxe King"
    taskType: str = "Checkout Turnover"
    priority: str = "High"
    assignedStaff: str | None = None


class AssignTaskRequest(BaseModel):
    staffName: str = "Sofia L."


@app.get("/health")
async def health():
    return {"service": "operations-service", "status": "ok"}


@app.get("/api/v1/front-desk")
async def list_front_desk(
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT code, guest_name, meta, room, room_type, readiness, eta_or_time, balance, queue
                FROM ops.front_desk_items
                WHERE organization_id = :org_id
                ORDER BY created_at ASC
                """
            ),
            {"org_id": ctx.organization_id},
        )
    ).mappings().all()
    return [
        {
            "id": r["code"],
            "guestName": r["guest_name"],
            "meta": r["meta"],
            "room": r["room"],
            "roomType": r["room_type"],
            "readiness": r["readiness"],
            "etaOrTime": r["eta_or_time"],
            "balance": float(r["balance"]),
            "queue": r["queue"],
        }
        for r in rows
    ]


@app.post("/api/v1/front-desk/{code}/check-in")
async def check_in(
    code: str,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text(
                """
                SELECT id, property_id, room, readiness FROM ops.front_desk_items
                WHERE organization_id = :org AND code = :code
                FOR UPDATE
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Arrival not found")
    if not row["room"] or row["readiness"] != "Inspected":
        raise HTTPException(status_code=409, detail="Room must be assigned and Inspected before check-in (FD-05)")

    await session.execute(
        text("UPDATE ops.front_desk_items SET queue = 'in-house', readiness = 'Occupied' WHERE id = :id"),
        {"id": str(row["id"])},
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
    return {"id": code, "queue": "in-house", "readiness": "Occupied"}


@app.post("/api/v1/front-desk/{code}/check-out")
async def check_out(
    code: str,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Checkout validates record, ends stay, and auto-creates a Dirty housekeeping task (QA §2.7)."""
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text(
                """
                SELECT id, property_id, room, room_type, balance FROM ops.front_desk_items
                WHERE organization_id = :org AND code = :code
                FOR UPDATE
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Stay not found")

    await session.execute(text("DELETE FROM ops.front_desk_items WHERE id = :id"), {"id": str(row["id"])})

    if row["room"]:
        hk_count = (await session.execute(text("SELECT COUNT(*) FROM ops.housekeeping_tasks"))).scalar() or 0
        await session.execute(
            text(
                """
                INSERT INTO ops.housekeeping_tasks (
                    organization_id, property_id, code, room, room_type,
                    task_type, subtitle, priority, assigned_staff, status, category
                )
                VALUES (
                    :org, :prop, :code, :rm, :rt, 'Checkout Turnover',
                    'Triggered by checkout', 'High', NULL, 'Dirty', 'cleaning'
                )
                """
            ),
            {
                "org": ctx.organization_id,
                "prop": str(row["property_id"]),
                "code": f"HK-{110 + hk_count}",
                "rm": row["room"],
                "rt": row["room_type"],
            },
        )

    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=row["property_id"],
        aggregate_type="front_desk",
        aggregate_id=UUID(str(row["id"])),
        event_type="guest.checked_out",
        payload={"code": code, "room": row["room"]},
    )
    await session.commit()
    return {"id": code, "status": "checked_out"}


@app.post("/api/v1/front-desk/{code}/assign-room")
async def assign_room(
    code: str,
    body: AssignRoomRequest,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await session.execute(
        text(
            """
            UPDATE ops.front_desk_items
            SET room = :room, readiness = 'Inspected'
            WHERE organization_id = :org AND code = :code
            """
        ),
        {"room": body.room, "org": ctx.organization_id, "code": code},
    )
    await session.commit()
    return {"id": code, "room": body.room, "readiness": "Inspected"}


@app.post("/api/v1/front-desk/{code}/payment")
async def record_desk_payment(
    code: str,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await session.execute(
        text(
            """
            UPDATE ops.front_desk_items SET balance = 0
            WHERE organization_id = :org AND code = :code
            """
        ),
        {"org": ctx.organization_id, "code": code},
    )
    await session.commit()
    return {"id": code, "balance": 0.0}


@app.post("/api/v1/front-desk/walk-in", status_code=status.HTTP_201_CREATED)
async def create_walk_in(
    body: WalkInRequest,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    count = (await session.execute(text("SELECT COUNT(*) FROM ops.front_desk_items"))).scalar() or 0
    code = f"VRV-{8855 + count}"
    await session.execute(
        text(
            """
            INSERT INTO ops.front_desk_items (
                organization_id, property_id, code, guest_name, meta,
                room, room_type, readiness, eta_or_time, balance, queue
            )
            VALUES (
                :org, :prop, :code, :gn, 'Walk-In · 1 Night',
                :room, 'Deluxe King', 'Occupied', 'Dec 02', 0, 'in-house'
            )
            """
        ),
        {
            "org": ctx.organization_id,
            "prop": ctx.active_property_id or ALDER_PROP_ID,
            "code": code,
            "gn": body.guestName.strip(),
            "room": body.room,
        },
    )
    await session.commit()
    return {"id": code, "guestName": body.guestName.strip(), "room": body.room, "queue": "in-house"}


@app.get("/api/v1/housekeeping")
async def list_housekeeping(
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT code, room, room_type, task_type, subtitle, priority, assigned_staff, status, category
                FROM ops.housekeeping_tasks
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
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    count = (await session.execute(text("SELECT COUNT(*) FROM ops.housekeeping_tasks"))).scalar() or 0
    code = f"HK-{110 + count}"
    task_id = str(uuid4())
    is_maint = "maint" in body.taskType.lower()
    st = "Maintenance" if is_maint else "Dirty"
    cat = "maintenance" if is_maint else "cleaning"

    await session.execute(
        text(
            """
            INSERT INTO ops.housekeeping_tasks (
                id, organization_id, property_id, code, room, room_type,
                task_type, subtitle, priority, assigned_staff, status, category
            )
            VALUES (
                :id, :org, :prop, :code, :rm, :rt, :tt, 'Scheduled today',
                :pr, :asg, :st, :cat
            )
            """
        ),
        {
            "id": task_id,
            "org": ctx.organization_id,
            "prop": ctx.active_property_id or ALDER_PROP_ID,
            "code": code,
            "rm": body.room,
            "rt": body.roomType,
            "tt": body.taskType,
            "pr": body.priority,
            "asg": body.assignedStaff,
            "st": st,
            "cat": cat,
        },
    )
    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=ctx.active_property_id or ALDER_PROP_ID,
        aggregate_type="housekeeping",
        aggregate_id=UUID(task_id),
        event_type="housekeeping.task_created",
        payload={"code": code, "room": body.room, "priority": body.priority},
    )
    await session.commit()
    return {
        "id": code,
        "room": body.room,
        "roomType": body.roomType,
        "taskType": body.taskType,
        "subtitle": "Scheduled today",
        "priority": body.priority,
        "assignedStaff": body.assignedStaff,
        "status": st,
        "category": cat,
    }


@app.post("/api/v1/housekeeping/{code}/assign")
async def assign_housekeeping_task(
    code: str,
    body: AssignTaskRequest,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await session.execute(
        text(
            """
            UPDATE ops.housekeeping_tasks
            SET assigned_staff = :staff, status = 'Cleaning'
            WHERE organization_id = :org AND code = :code
            """
        ),
        {"staff": body.staffName, "org": ctx.organization_id, "code": code},
    )
    await session.commit()
    return {"id": code, "assignedStaff": body.staffName, "status": "Cleaning"}


@app.post("/api/v1/housekeeping/{code}/complete")
async def complete_housekeeping_task(
    code: str,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await session.execute(
        text(
            """
            UPDATE ops.housekeeping_tasks
            SET status = 'Inspected', category = 'inspections'
            WHERE organization_id = :org AND code = :code
            """
        ),
        {"org": ctx.organization_id, "code": code},
    )
    await session.commit()
    return {"id": code, "status": "Inspected"}
