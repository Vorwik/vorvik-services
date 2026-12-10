"""Phase 11B Router (hosted in operations-service): Shift Logbook, Guest Traces, Lost & Found, Loan Items."""

from __future__ import annotations

import secrets
from datetime import date, datetime, timedelta, timezone
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.database import get_db_session, set_tenant_rls_context
from vorvik_shared.phase11_schema import ensure_phase11_schema
from vorvik_shared.phase12a_schema import ensure_phase12a_schema
from vorvik_shared.security import TenantContext, require_permission

router = APIRouter(tags=["front-desk-ops"])


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    return forwarded or (request.client.host if request.client else "unknown")


class LogbookCreateRequest(BaseModel):
    propertyId: str | None = None
    shiftName: str = Field(default="Morning", max_length=24)
    category: str = Field(default="Handover", max_length=32)
    roomNumber: str = Field(default="", max_length=32)
    message: str = Field(min_length=2, max_length=2000)
    pinned: bool = False


class TraceCreateRequest(BaseModel):
    propertyId: str | None = None
    reservationCode: str = Field(default="", max_length=40)
    roomNumber: str = Field(default="", max_length=32)
    guestName: str = Field(default="", max_length=160)
    department: str = Field(default="Front Desk", max_length=32)
    title: str = Field(min_length=2, max_length=200)
    notes: str = Field(default="", max_length=1000)
    dueAt: str | None = None


class TraceUpdateRequest(BaseModel):
    status: str | None = Field(default=None, pattern="^(open|snoozed|done)$")
    snoozeMinutes: int | None = Field(default=None, ge=5, le=1440)
    notes: str | None = None


class LostFoundCreateRequest(BaseModel):
    propertyId: str | None = None
    itemName: str = Field(min_length=2, max_length=180)
    description: str = Field(default="", max_length=1000)
    locationFound: str = Field(default="", max_length=120)
    roomNumber: str = Field(default="", max_length=32)
    guestName: str = Field(default="", max_length=160)
    foundBy: str = Field(default="", max_length=160)


class LostFoundUpdateRequest(BaseModel):
    status: str = Field(pattern="^(stored|claimed|disposed)$")
    claimedBy: str = Field(default="", max_length=160)
    notes: str | None = None


class LoanItemCreateRequest(BaseModel):
    propertyId: str | None = None
    itemName: str = Field(min_length=2, max_length=160)
    quantity: int = Field(default=1, ge=1, le=50)
    roomNumber: str = Field(min_length=1, max_length=32)
    reservationCode: str = Field(default="", max_length=40)
    guestName: str = Field(default="", max_length=160)
    depositAmount: float = Field(default=0.0, ge=0)
    notes: str = Field(default="", max_length=500)


class LoanItemUpdateRequest(BaseModel):
    status: str = Field(pattern="^(lent|returned|lost)$")
    notes: str | None = None


async def _resolve_org_property(
    session: AsyncSession, org_id: str, property_id: str | None
) -> dict[str, Any]:
    if property_id:
        row = (
            await session.execute(
                text("SELECT id, name, slug FROM prop.properties WHERE organization_id = :org AND id = :pid"),
                {"org": org_id, "pid": property_id},
            )
        ).mappings().first()
    else:
        row = (
            await session.execute(
                text("SELECT id, name, slug FROM prop.properties WHERE organization_id = :org ORDER BY created_at ASC LIMIT 1"),
                {"org": org_id},
            )
        ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Property not found.")
    return dict(row)


# ---------------------------------------------------------------------------
# 1. SHIFT HANDOVER LOGBOOK
# ---------------------------------------------------------------------------


@router.get("/api/v1/front-desk/logbook")
async def list_shift_logbook(
    property_id: str | None = Query(default=None),
    limit: int = Query(default=60, ge=1, le=200),
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase11_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_org_property(session, str(ctx.organization_id), property_id)

    rows = (
        await session.execute(
            text(
                """
                SELECT * FROM ops.shift_logbook
                WHERE organization_id = :org AND property_id = :pid
                ORDER BY pinned DESC, created_at DESC
                LIMIT :lim
                """
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"]), "lim": limit},
        )
    ).mappings().all()

    return [
        {
            "id": str(r["id"]),
            "shiftDate": r["shift_date"].isoformat() if r["shift_date"] else None,
            "shiftName": r["shift_name"],
            "category": r["category"],
            "roomNumber": r["room_number"],
            "message": r["message"],
            "pinned": bool(r["pinned"]),
            "createdBy": r["created_by"],
            "acknowledgedBy": r["acknowledged_by"],
            "acknowledgedAt": r["acknowledged_at"].isoformat() if r["acknowledged_at"] else None,
            "createdAt": r["created_at"].isoformat() if r["created_at"] else None,
        }
        for r in rows
    ]


@router.post("/api/v1/front-desk/logbook", status_code=status.HTTP_201_CREATED)
async def create_shift_logbook_entry(
    body: LogbookCreateRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase11_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_org_property(session, str(ctx.organization_id), body.propertyId)

    eid = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO ops.shift_logbook (
                id, organization_id, property_id, shift_date, shift_name,
                category, room_number, message, pinned, created_by
            )
            VALUES (:id, :org, :pid, :sdate, :sn, :cat, :rm, :msg, :pin, :cby)
            """
        ),
        {
            "id": eid,
            "org": str(ctx.organization_id),
            "pid": str(prop["id"]),
            "sdate": date.today(),
            "sn": body.shiftName.strip(),
            "cat": body.category.strip(),
            "rm": body.roomNumber.strip(),
            "msg": body.message.strip(),
            "pin": body.pinned,
            "cby": ctx.email,
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop["id"],
        action="frontdesk.logbook_created",
        entity_ref=f"shift_logbook:{eid}",
        ip_address=_client_ip(request),
        metadata={"shift": body.shiftName, "category": body.category, "room": body.roomNumber},
    )
    await session.commit()
    return {"id": eid, "shiftName": body.shiftName, "category": body.category}


@router.patch("/api/v1/front-desk/logbook/{entry_id}/ack")
async def acknowledge_logbook_entry(
    entry_id: str,
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase11_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    res = await session.execute(
        text(
            """
            UPDATE ops.shift_logbook
            SET acknowledged_by = :aby, acknowledged_at = NOW()
            WHERE id = :eid AND organization_id = :org
            """
        ),
        {"aby": ctx.email, "eid": entry_id, "org": str(ctx.organization_id)},
    )
    if (res.rowcount or 0) == 0:
        raise HTTPException(status_code=404, detail="Logbook entry not found.")
    await session.commit()
    return {"id": entry_id, "acknowledgedBy": ctx.email}


# ---------------------------------------------------------------------------
# 2. GUEST TRACES & REMINDERS
# ---------------------------------------------------------------------------


@router.get("/api/v1/front-desk/traces")
async def list_guest_traces(
    property_id: str | None = Query(default=None),
    status_filter: str | None = Query(default=None, alias="status"),
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase11_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_org_property(session, str(ctx.organization_id), property_id)

    params: dict[str, Any] = {"org": str(ctx.organization_id), "pid": str(prop["id"])}
    st_sql = ""
    if status_filter and status_filter.lower() in ("open", "snoozed", "done"):
        st_sql = "AND status = :st"
        params["st"] = status_filter.lower()

    rows = (
        await session.execute(
            text(
                f"""
                SELECT * FROM ops.guest_traces
                WHERE organization_id = :org AND property_id = :pid {st_sql}
                ORDER BY CASE status WHEN 'open' THEN 1 WHEN 'snoozed' THEN 2 ELSE 3 END, due_at ASC
                LIMIT 100
                """
            ),
            params,
        )
    ).mappings().all()

    return [
        {
            "id": str(r["id"]),
            "reservationCode": r["reservation_code"],
            "roomNumber": r["room_number"],
            "guestName": r["guest_name"],
            "department": r["department"],
            "title": r["title"],
            "notes": r["notes"],
            "dueAt": r["due_at"].isoformat() if r["due_at"] else None,
            "status": r["status"],
            "createdBy": r["created_by"],
            "completedBy": r["completed_by"],
            "completedAt": r["completed_at"].isoformat() if r["completed_at"] else None,
        }
        for r in rows
    ]


@router.post("/api/v1/front-desk/traces", status_code=status.HTTP_201_CREATED)
async def create_guest_trace(
    body: TraceCreateRequest,
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase11_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_org_property(session, str(ctx.organization_id), body.propertyId)

    due_dt = datetime.now(timezone.utc) + timedelta(hours=1)
    if body.dueAt:
        try:
            due_dt = datetime.fromisoformat(body.dueAt.replace("Z", "+00:00"))
        except ValueError:
            pass

    tid = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO ops.guest_traces (
                id, organization_id, property_id, reservation_code, room_number,
                guest_name, department, title, notes, due_at, status, created_by
            )
            VALUES (:id, :org, :pid, :rc, :rm, :gn, :dept, :title, :notes, :due, 'open', :cby)
            """
        ),
        {
            "id": tid,
            "org": str(ctx.organization_id),
            "pid": str(prop["id"]),
            "rc": body.reservationCode.strip(),
            "rm": body.roomNumber.strip(),
            "gn": body.guestName.strip(),
            "dept": body.department.strip(),
            "title": body.title.strip(),
            "notes": body.notes.strip(),
            "due": due_dt,
            "cby": ctx.email,
        },
    )
    await session.commit()
    return {"id": tid, "title": body.title.strip(), "status": "open", "dueAt": due_dt.isoformat()}


@router.patch("/api/v1/front-desk/traces/{trace_id}")
async def update_guest_trace(
    trace_id: str,
    body: TraceUpdateRequest,
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase11_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)

    row = (
        await session.execute(
            text("SELECT id, status, due_at, notes FROM ops.guest_traces WHERE id = :tid AND organization_id = :org"),
            {"tid": trace_id, "org": str(ctx.organization_id)},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Guest trace not found.")

    new_status = body.status or row["status"]
    new_due = row["due_at"]
    if body.snoozeMinutes:
        new_due = datetime.now(timezone.utc) + timedelta(minutes=body.snoozeMinutes)
        new_status = "snoozed"
    new_notes = body.notes.strip() if body.notes is not None else row["notes"]
    comp_by = ctx.email if new_status == "done" else ""
    comp_at = datetime.now(timezone.utc) if new_status == "done" else None

    await session.execute(
        text(
            """
            UPDATE ops.guest_traces
            SET status = :st, due_at = :due, notes = :notes,
                completed_by = CASE WHEN :cby <> '' THEN :cby ELSE completed_by END,
                completed_at = COALESCE(:cat, completed_at),
                updated_at = NOW()
            WHERE id = :tid AND organization_id = :org
            """
        ),
        {
            "st": new_status,
            "due": new_due,
            "notes": new_notes,
            "cby": comp_by,
            "cat": comp_at,
            "tid": trace_id,
            "org": str(ctx.organization_id),
        },
    )
    await session.commit()
    return {"id": trace_id, "status": new_status, "dueAt": new_due.isoformat() if new_due else None}


# ---------------------------------------------------------------------------
# 3. LOST & FOUND REGISTRY
# ---------------------------------------------------------------------------


@router.get("/api/v1/front-desk/lost-found")
async def list_lost_and_found(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase11_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_org_property(session, str(ctx.organization_id), property_id)

    rows = (
        await session.execute(
            text(
                """
                SELECT * FROM ops.lost_and_found
                WHERE organization_id = :org AND property_id = :pid
                ORDER BY CASE status WHEN 'stored' THEN 1 WHEN 'claimed' THEN 2 ELSE 3 END, created_at DESC
                LIMIT 100
                """
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()

    return [
        {
            "id": str(r["id"]),
            "itemCode": r["item_code"],
            "itemName": r["item_name"],
            "description": r["description"],
            "locationFound": r["location_found"],
            "roomNumber": r["room_number"],
            "guestName": r["guest_name"],
            "foundBy": r["found_by"],
            "status": r["status"],
            "claimedBy": r["claimed_by"],
            "claimedAt": r["claimed_at"].isoformat() if r["claimed_at"] else None,
            "notes": r["notes"],
            "createdAt": r["created_at"].isoformat() if r["created_at"] else None,
        }
        for r in rows
    ]


@router.post("/api/v1/front-desk/lost-found", status_code=status.HTTP_201_CREATED)
async def create_lost_and_found(
    body: LostFoundCreateRequest,
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase11_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_org_property(session, str(ctx.organization_id), body.propertyId)

    lid = str(uuid4())
    code = f"LF-{secrets.token_hex(3).upper()}"
    await session.execute(
        text(
            """
            INSERT INTO ops.lost_and_found (
                id, organization_id, property_id, item_code, item_name, description,
                location_found, room_number, guest_name, found_by, status
            )
            VALUES (:id, :org, :pid, :code, :name, :desc, :loc, :rm, :gn, :fb, 'stored')
            """
        ),
        {
            "id": lid,
            "org": str(ctx.organization_id),
            "pid": str(prop["id"]),
            "code": code,
            "name": body.itemName.strip(),
            "desc": body.description.strip(),
            "loc": body.locationFound.strip(),
            "rm": body.roomNumber.strip(),
            "gn": body.guestName.strip(),
            "fb": body.foundBy.strip() or ctx.email,
        },
    )
    await session.commit()
    return {"id": lid, "itemCode": code, "status": "stored"}


@router.patch("/api/v1/front-desk/lost-found/{item_id}")
async def update_lost_and_found(
    item_id: str,
    body: LostFoundUpdateRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase11_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)

    claimed_at = datetime.now(timezone.utc) if body.status == "claimed" else None
    res = await session.execute(
        text(
            """
            UPDATE ops.lost_and_found
            SET status = :st,
                claimed_by = CASE WHEN :cb <> '' THEN :cb ELSE claimed_by END,
                claimed_at = COALESCE(:cat, claimed_at),
                notes = COALESCE(:notes, notes),
                updated_at = NOW()
            WHERE id = :iid AND organization_id = :org
            """
        ),
        {
            "st": body.status,
            "cb": body.claimedBy.strip(),
            "cat": claimed_at,
            "notes": body.notes.strip() if body.notes is not None else None,
            "iid": item_id,
            "org": str(ctx.organization_id),
        },
    )
    if (res.rowcount or 0) == 0:
        raise HTTPException(status_code=404, detail="Lost & found item not found.")
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        action="frontdesk.lost_found_updated",
        entity_ref=f"lost_and_found:{item_id}",
        ip_address=_client_ip(request),
        metadata={"status": body.status, "claimedBy": body.claimedBy},
    )
    await session.commit()
    return {"id": item_id, "status": body.status, "claimedBy": body.claimedBy.strip()}


# ---------------------------------------------------------------------------
# 4. GUEST LOAN ITEMS (Umbrellas, Baby Cots, Adapters, Irons + Checkout Warning)
# ---------------------------------------------------------------------------


@router.get("/api/v1/front-desk/loan-items")
async def list_loan_items(
    property_id: str | None = Query(default=None),
    status_filter: str | None = Query(default=None, alias="status"),
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase11_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_org_property(session, str(ctx.organization_id), property_id)

    params: dict[str, Any] = {"org": str(ctx.organization_id), "pid": str(prop["id"])}
    st_sql = ""
    if status_filter and status_filter.lower() in ("lent", "returned", "lost"):
        st_sql = "AND status = :st"
        params["st"] = status_filter.lower()

    rows = (
        await session.execute(
            text(
                f"""
                SELECT * FROM ops.loan_items
                WHERE organization_id = :org AND property_id = :pid {st_sql}
                ORDER BY CASE status WHEN 'lent' THEN 1 WHEN 'lost' THEN 2 ELSE 3 END, created_at DESC
                LIMIT 100
                """
            ),
            params,
        )
    ).mappings().all()

    return [
        {
            "id": str(r["id"]),
            "itemName": r["item_name"],
            "quantity": int(r["quantity"]),
            "roomNumber": r["room_number"],
            "reservationCode": r["reservation_code"],
            "guestName": r["guest_name"],
            "depositAmount": float(r["deposit_amount"]),
            "status": r["status"],
            "lentBy": r["lent_by"],
            "returnedBy": r["returned_by"],
            "returnedAt": r["returned_at"].isoformat() if r["returned_at"] else None,
            "notes": r["notes"],
            "createdAt": r["created_at"].isoformat() if r["created_at"] else None,
        }
        for r in rows
    ]


@router.post("/api/v1/front-desk/loan-items", status_code=status.HTTP_201_CREATED)
async def create_loan_item(
    body: LoanItemCreateRequest,
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase11_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_org_property(session, str(ctx.organization_id), body.propertyId)

    lid = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO ops.loan_items (
                id, organization_id, property_id, item_name, quantity,
                room_number, reservation_code, guest_name, deposit_amount,
                status, lent_by, notes
            )
            VALUES (:id, :org, :pid, :name, :qty, :rm, :rc, :gn, :dep, 'lent', :lby, :notes)
            """
        ),
        {
            "id": lid,
            "org": str(ctx.organization_id),
            "pid": str(prop["id"]),
            "name": body.itemName.strip(),
            "qty": body.quantity,
            "rm": body.roomNumber.strip(),
            "rc": body.reservationCode.strip(),
            "gn": body.guestName.strip(),
            "dep": round(body.depositAmount, 2),
            "lby": ctx.email,
            "notes": body.notes.strip(),
        },
    )
    await session.commit()
    return {"id": lid, "itemName": body.itemName.strip(), "roomNumber": body.roomNumber.strip(), "status": "lent"}


@router.patch("/api/v1/front-desk/loan-items/{item_id}")
async def update_loan_item(
    item_id: str,
    body: LoanItemUpdateRequest,
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase11_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)

    ret_at = datetime.now(timezone.utc) if body.status == "returned" else None
    ret_by = ctx.email if body.status == "returned" else ""
    res = await session.execute(
        text(
            """
            UPDATE ops.loan_items
            SET status = :st,
                returned_by = CASE WHEN :rby <> '' THEN :rby ELSE returned_by END,
                returned_at = COALESCE(:rat, returned_at),
                notes = COALESCE(:notes, notes),
                updated_at = NOW()
            WHERE id = :iid AND organization_id = :org
            """
        ),
        {
            "st": body.status,
            "rby": ret_by,
            "rat": ret_at,
            "notes": body.notes.strip() if body.notes is not None else None,
            "iid": item_id,
            "org": str(ctx.organization_id),
        },
    )
    if (res.rowcount or 0) == 0:
        raise HTTPException(status_code=404, detail="Loan item not found.")
    await session.commit()
    return {"id": item_id, "status": body.status}


# ---------------------------------------------------------------------------
# Phase 12A: 1-Click No-Show Handling (releases room & posts optional policy fee)
# ---------------------------------------------------------------------------
class NoShowRequest(BaseModel):
    feeAmount: float = Field(default=0.0, ge=0.0)
    reason: str = Field(default="Guest did not arrive by cutoff", min_length=2, max_length=300)


@router.post("/api/v1/front-desk/{code}/no-show")
async def mark_reservation_no_show(
    code: str,
    body: NoShowRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    """Mark a Confirmed arrival as No-Show, release the room, and optionally post a No-Show fee to its folio."""
    await ensure_phase12a_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    res_code = code.strip()

    row = (
        await session.execute(
            text(
                """
                SELECT id, property_id, guest_name, room_number, booking_status, currency
                FROM res.reservations
                WHERE organization_id = :org AND code = :code
                """
            ),
            {"org": org_id, "code": res_code},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Reservation not found.")
    if row["booking_status"] != "Confirmed":
        raise HTTPException(
            status_code=409,
            detail=f"Only 'Confirmed' bookings can be marked No-Show (currently '{row['booking_status']}').",
        )

    fee = round(float(body.feeAmount or 0.0), 2)
    await session.execute(
        text(
            """
            UPDATE res.reservations
            SET booking_status = 'No-Show',
                overview_status = 'No-Show',
                no_show_fee = :fee,
                cancellation_reason = :rsn
            WHERE id = :id AND organization_id = :org
            """
        ),
        {"fee": fee, "rsn": body.reason.strip(), "id": str(row["id"]), "org": org_id},
    )

    # Remove or mark from Front Desk Arrivals queue & free Reserved room back to Available
    await session.execute(
        text("DELETE FROM ops.front_desk_items WHERE organization_id = :org AND code = :code"),
        {"org": org_id, "code": res_code},
    )
    if row["room_number"]:
        await session.execute(
            text(
                "UPDATE prop.rooms SET occupancy = 'Available' "
                "WHERE organization_id = :org AND property_id = :pid AND room_number = :rm AND occupancy = 'Reserved'"
            ),
            {"org": org_id, "pid": str(row["property_id"]), "rm": row["room_number"]},
        )

    # Optionally post No-Show policy fee into folio Window 1 (and void unpaid room charges or leave as fee)
    if fee > 0:
        folio = (
            await session.execute(
                text(
                    """
                    SELECT f.id,
                           COALESCE(
                               (SELECT SUM(p.amount) FROM bil.payments p
                                WHERE p.organization_id = :org AND p.folio_id = f.id AND p.status = 'Captured'),
                               0
                           ) AS paid_amount
                    FROM bil.folios f
                    WHERE f.organization_id = :org AND f.reservation_id = :code
                    LIMIT 1
                    """
                ),
                {"org": org_id, "code": res_code},
            )
        ).mappings().first()
        if folio:
            await session.execute(
                text(
                    "UPDATE bil.folio_items SET is_voided = TRUE WHERE organization_id = :org AND folio_id = :fid AND is_credit = FALSE"
                ),
                {"org": org_id, "fid": str(folio["id"])},
            )
            await session.execute(
                text(
                    """
                    INSERT INTO bil.folio_items (
                        id, organization_id, folio_id, label, category, window_no,
                        amount, currency, is_credit, charge_date, tax_amount, posted_by
                    )
                    VALUES (
                        :fiid, :org, :fid, :lbl, 'fee', 1,
                        :amt, :curr, FALSE, :cdate, 0, :pby
                    )
                    """
                ),
                {
                    "fiid": str(uuid4()),
                    "org": org_id,
                    "fid": str(folio["id"]),
                    "lbl": f"No-Show Policy Fee ({body.reason.strip()[:80]})",
                    "amt": fee,
                    "curr": (row["currency"] or "USD")[:3],
                    "cdate": date.today(),
                    "pby": ctx.email,
                },
            )
            paid = float(folio["paid_amount"] or 0)
            bal = round(max(0.0, fee - paid), 2)
            fst = "Settled" if bal == 0 else ("Partial" if paid > 0 else "Open")
            await session.execute(
                text("UPDATE bil.folios SET total_amount = :tot, balance_amount = :bal, status = :fst WHERE id = :fid"),
                {"tot": fee, "bal": bal, "fst": fst, "fid": str(folio["id"])},
            )

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(row["property_id"]),
        action="reservation.no_show",
        entity_ref=f"reservation:{res_code}",
        reason=body.reason.strip(),
        ip_address=_client_ip(request),
        metadata={"roomNumber": row["room_number"], "noShowFee": fee},
    )
    await session.commit()
    return {
        "code": res_code,
        "status": "No-Show",
        "bookingStatus": "No-Show",
        "roomReleased": row["room_number"],
        "noShowFee": fee,
    }
