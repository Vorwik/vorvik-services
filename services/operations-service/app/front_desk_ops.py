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
from vorvik_shared.phase20_r7_schema import ensure_phase20_r7_schema
from vorvik_shared.security import (
    TenantContext,
    require_auth,
    require_permission,
    resolve_org_property_scoped,
)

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


LF_STATUS_PATTERN = "^(stored|contacted|claimed|shipped|donated|disposed)$"
LF_VALUABLE_CATEGORIES = {
    "Electronics",
    "Documents / ID",
    "Jewelry / Valuables",
    "Cash / Cards",
}


class LostFoundCreateRequest(BaseModel):
    propertyId: str | None = None
    itemName: str = Field(min_length=2, max_length=180)
    category: str = Field(default="Other", max_length=64)
    isValuable: bool = False
    description: str = Field(default="", max_length=1500)
    locationFound: str = Field(default="", max_length=120)
    storageLocation: str = Field(default="", max_length=120)
    roomNumber: str = Field(default="", max_length=32)
    reservationCode: str = Field(default="", max_length=40)
    guestName: str = Field(default="", max_length=160)
    guestEmail: str = Field(default="", max_length=160)
    guestPhone: str = Field(default="", max_length=48)
    foundBy: str = Field(default="", max_length=160)
    foundAt: str | None = None
    retentionDays: int | None = Field(default=None, ge=7, le=730)
    notes: str = Field(default="", max_length=1500)
    photoUrl: str = Field(default="", max_length=1_800_000)


class LostFoundUpdateRequest(BaseModel):
    status: str | None = Field(default=None, pattern=LF_STATUS_PATTERN)
    category: str | None = Field(default=None, max_length=64)
    isValuable: bool | None = None
    storageLocation: str | None = Field(default=None, max_length=120)
    guestName: str | None = Field(default=None, max_length=160)
    guestEmail: str | None = Field(default=None, max_length=160)
    guestPhone: str | None = Field(default=None, max_length=48)
    reservationCode: str | None = Field(default=None, max_length=40)
    claimedBy: str = Field(default="", max_length=160)
    notes: str | None = Field(default=None, max_length=1500)
    photoUrl: str | None = Field(default=None, max_length=1_800_000)


class LostFoundNotifyRequest(BaseModel):
    channel: str = Field(default="Email", pattern="^(Email|WhatsApp|Phone)$")
    guestEmail: str = Field(default="", max_length=160)
    guestPhone: str = Field(default="", max_length=48)
    message: str = Field(default="", max_length=1000)


class LostFoundClaimRequest(BaseModel):
    handoverMethod: str = Field(default="In-Person Pickup", pattern="^(In-Person Pickup|Courier / Postal)$")
    claimedBy: str = Field(min_length=2, max_length=160)
    claimantIdType: str = Field(default="", max_length=32)
    claimantIdNumber: str = Field(default="", max_length=80)
    trackingNumber: str = Field(default="", max_length=120)
    shippingAddress: str = Field(default="", max_length=500)
    notes: str = Field(default="", max_length=1000)


class LostFoundDisposeRequest(BaseModel):
    disposition: str = Field(default="disposed", pattern="^(donated|disposed)$")
    reason: str = Field(min_length=3, max_length=500)
    notes: str = Field(default="", max_length=1000)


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
    session: AsyncSession, ctx: TenantContext, property_id: str | None
) -> dict[str, Any]:
    return await resolve_org_property_scoped(session, ctx, property_id, columns="id, name, slug")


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
    prop = await _resolve_org_property(session, ctx, property_id)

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
    prop = await _resolve_org_property(session, ctx, body.propertyId)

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
    prop = await _resolve_org_property(session, ctx, property_id)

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
    prop = await _resolve_org_property(session, ctx, body.propertyId)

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
# 3. LOST & FOUND REGISTRY (R7: Enterprise Custody, Vault, Claim/Ship & Disposal)
# ---------------------------------------------------------------------------


def _require_lf_access(ctx: TenantContext) -> None:
    """Allow Front Desk, Housekeeping, Maintenance, and Operations Managers to work with Lost & Found."""
    if not any(
        ctx.has_permission(p)
        for p in ("operations:front_desk", "operations:housekeeping", "rooms:manage")
    ):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Missing permission for Lost & Found register",
        )


async def _ensure_lf_schemas(session: AsyncSession) -> None:
    await ensure_phase11_schema(session)
    await ensure_phase20_r7_schema(session)


def _sanitize_photo_url(raw: str) -> str:
    val = (raw or "").strip()
    if not val:
        return ""
    if val.startswith(("https://", "http://")):
        return val[:1000]
    if val.startswith("data:image/") and ";base64," in val[:48]:
        mime_head = val[11 : val.index(";base64,")].lower()
        if mime_head not in {"png", "jpeg", "jpg", "webp", "gif"}:
            raise HTTPException(status_code=400, detail="Unsupported image format. Use PNG, JPG, WEBP, or GIF.")
        if len(val) > 1_800_000:
            raise HTTPException(status_code=413, detail="Photo too large. Maximum size is ~1.3 MB.")
        return val
    raise HTTPException(status_code=400, detail="Invalid photo URL or image data URI.")


def _serialize_lf_row(r: Any) -> dict[str, Any]:
    today = date.today()
    ret_until = r.get("retention_until")
    st = r["status"]
    is_active = st in {"stored", "contacted"}
    days_left = (ret_until - today).days if ret_until else None
    is_overdue = bool(is_active and ret_until is not None and ret_until < today)
    found_at_val = r.get("found_at") or r.get("created_at")
    return {
        "id": str(r["id"]),
        "itemCode": r["item_code"],
        "itemName": r["item_name"],
        "category": r.get("category") or "Other",
        "isValuable": bool(r.get("is_valuable", False)),
        "description": r["description"] or "",
        "locationFound": r["location_found"] or "",
        "storageLocation": r.get("storage_location") or "Front Desk Lost & Found Cabinet",
        "roomNumber": r["room_number"] or "",
        "reservationCode": r.get("reservation_code") or "",
        "guestName": r["guest_name"] or "",
        "guestEmail": r.get("guest_email") or "",
        "guestPhone": r.get("guest_phone") or "",
        "foundBy": r["found_by"] or "",
        "foundAt": found_at_val.isoformat() if found_at_val else None,
        "retentionUntil": ret_until.isoformat() if ret_until else None,
        "daysUntilExpiry": days_left,
        "isRetentionOverdue": is_overdue,
        "status": st,
        "contactedAt": r["contacted_at"].isoformat() if r.get("contacted_at") else None,
        "contactedBy": r.get("contacted_by") or "",
        "claimedBy": r["claimed_by"] or "",
        "claimedAt": r["claimed_at"].isoformat() if r.get("claimed_at") else None,
        "claimantIdType": r.get("claimant_id_type") or "",
        "claimantIdNumber": r.get("claimant_id_number") or "",
        "handoverMethod": r.get("handover_method") or "",
        "trackingNumber": r.get("tracking_number") or "",
        "shippingAddress": r.get("shipping_address") or "",
        "handoverBy": r.get("handover_by") or "",
        "disposedBy": r.get("disposed_by") or "",
        "disposedAt": r["disposed_at"].isoformat() if r.get("disposed_at") else None,
        "disposalReason": r.get("disposal_reason") or "",
        "photoUrl": r.get("photo_url") or "",
        "notes": r["notes"] or "",
        "createdAt": r["created_at"].isoformat() if r.get("created_at") else None,
        "updatedAt": r["updated_at"].isoformat() if r.get("updated_at") else None,
    }


async def _record_lf_event(
    session: AsyncSession,
    *,
    org_id: str,
    property_id: str,
    item_id: str,
    item_code: str,
    event_type: str,
    from_status: str,
    to_status: str,
    ctx: TenantContext,
    notes: str = "",
) -> None:
    await session.execute(
        text(
            """
            INSERT INTO ops.lost_and_found_events (
                id, organization_id, property_id, item_id, item_code,
                event_type, from_status, to_status,
                actor_id, actor_email, actor_name, actor_role, notes
            )
            VALUES (
                :eid, :org, :pid, :iid, :code,
                :evt, :fst, :tst,
                :aid, :aemail, :aname, :arole, :notes
            )
            """
        ),
        {
            "eid": str(uuid4()),
            "org": org_id,
            "pid": property_id,
            "iid": item_id,
            "code": item_code,
            "evt": event_type,
            "fst": from_status,
            "tst": to_status,
            "aid": ctx.user_id,
            "aemail": ctx.email,
            "aname": ctx.full_name or ctx.email,
            "arole": ctx.role,
            "notes": notes[:1000],
        },
    )


async def _auto_match_guest_stay(
    session: AsyncSession,
    *,
    org_id: str,
    property_id: str,
    room_number: str,
    reservation_code: str,
) -> dict[str, str]:
    """Match the most relevant active or recently checked-out reservation for a room/code."""
    rm = (room_number or "").strip()
    rc = (reservation_code or "").strip()
    if rc:
        row = (
            await session.execute(
                text(
                    """
                    SELECT code, guest_name, email, phone, room_number
                    FROM res.reservations
                    WHERE organization_id = :org AND property_id = :pid AND code = :rc
                    LIMIT 1
                    """
                ),
                {"org": org_id, "pid": property_id, "rc": rc},
            )
        ).mappings().first()
        if row:
            return {
                "reservationCode": row["code"] or rc,
                "guestName": row["guest_name"] or "",
                "guestEmail": row["email"] or "",
                "guestPhone": row["phone"] or "",
                "roomNumber": rm or (row["room_number"] or ""),
            }
    if rm:
        row = (
            await session.execute(
                text(
                    """
                    SELECT code, guest_name, email, phone
                    FROM res.reservations
                    WHERE organization_id = :org
                      AND property_id = :pid
                      AND room_number = :rm
                      AND booking_status NOT IN ('Cancelled', 'No-Show')
                    ORDER BY
                      CASE booking_status
                        WHEN 'Checked In' THEN 1
                        WHEN 'Checked Out' THEN 2
                        ELSE 3
                      END,
                      check_out_date DESC,
                      created_at DESC
                    LIMIT 1
                    """
                ),
                {"org": org_id, "pid": property_id, "rm": rm},
            )
        ).mappings().first()
        if row:
            return {
                "reservationCode": row["code"] or "",
                "guestName": row["guest_name"] or "",
                "guestEmail": row["email"] or "",
                "guestPhone": row["phone"] or "",
                "roomNumber": rm,
            }
    return {
        "reservationCode": rc,
        "guestName": "",
        "guestEmail": "",
        "guestPhone": "",
        "roomNumber": rm,
    }


@router.get("/api/v1/front-desk/lost-found/summary")
async def get_lost_and_found_summary(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    _require_lf_access(ctx)
    await _ensure_lf_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_org_property(session, ctx, property_id)

    rows = (
        await session.execute(
            text(
                """
                SELECT status, is_valuable, retention_until
                FROM ops.lost_and_found
                WHERE organization_id = :org AND property_id = :pid
                """
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()

    today = date.today()
    counts = {
        "total": len(rows),
        "stored": 0,
        "contacted": 0,
        "activeCustody": 0,
        "claimed": 0,
        "shipped": 0,
        "donated": 0,
        "disposed": 0,
        "valuablesInCustody": 0,
        "overdueRetention": 0,
    }
    for r in rows:
        st = r["status"]
        if st in counts:
            counts[st] += 1
        if st in {"stored", "contacted"}:
            counts["activeCustody"] += 1
            if r.get("is_valuable"):
                counts["valuablesInCustody"] += 1
            if r.get("retention_until") is not None and r["retention_until"] < today:
                counts["overdueRetention"] += 1
    return counts


@router.get("/api/v1/front-desk/lost-found")
async def list_lost_and_found(
    property_id: str | None = Query(default=None),
    status_filter: str | None = Query(default=None, alias="status"),
    category: str | None = Query(default=None),
    search: str | None = Query(default=None),
    valuable_only: bool = Query(default=False),
    retention_due: bool = Query(default=False),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    _require_lf_access(ctx)
    await _ensure_lf_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_org_property(session, ctx, property_id)

    rows = (
        await session.execute(
            text(
                """
                SELECT * FROM ops.lost_and_found
                WHERE organization_id = :org AND property_id = :pid
                ORDER BY
                    CASE status
                        WHEN 'stored' THEN 1
                        WHEN 'contacted' THEN 2
                        WHEN 'claimed' THEN 3
                        WHEN 'shipped' THEN 4
                        WHEN 'donated' THEN 5
                        ELSE 6
                    END,
                    created_at DESC
                LIMIT 200
                """
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()

    items = [_serialize_lf_row(r) for r in rows]

    st_q = (status_filter or "").strip().lower()
    if st_q and st_q != "all":
        if st_q == "active":
            items = [i for i in items if i["status"] in {"stored", "contacted"}]
        else:
            items = [i for i in items if i["status"] == st_q]

    cat_q = (category or "").strip()
    if cat_q and cat_q.lower() != "all":
        items = [i for i in items if i["category"].lower() == cat_q.lower()]

    if valuable_only:
        items = [i for i in items if i["isValuable"]]

    if retention_due:
        items = [i for i in items if i["isRetentionOverdue"]]

    q = (search or "").strip().lower()
    if q:
        items = [
            i
            for i in items
            if q in i["itemCode"].lower()
            or q in i["itemName"].lower()
            or q in i["guestName"].lower()
            or q in i["roomNumber"].lower()
            or q in i["reservationCode"].lower()
            or q in i["storageLocation"].lower()
            or q in i["locationFound"].lower()
            or q in i["description"].lower()
        ]

    return items


@router.post("/api/v1/front-desk/lost-found", status_code=status.HTTP_201_CREATED)
async def create_lost_and_found(
    body: LostFoundCreateRequest,
    request: Request,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    _require_lf_access(ctx)
    await _ensure_lf_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_org_property(session, ctx, body.propertyId)
    org_id = str(ctx.organization_id)
    pid = str(prop["id"])

    photo_url = _sanitize_photo_url(body.photoUrl)
    category = body.category.strip() or "Other"
    is_valuable = bool(body.isValuable or category in LF_VALUABLE_CATEGORIES)
    storage_loc = (
        body.storageLocation.strip()
        or ("Front Desk Safety Vault" if is_valuable else "Front Desk Lost & Found Cabinet")
    )

    matched = await _auto_match_guest_stay(
        session,
        org_id=org_id,
        property_id=pid,
        room_number=body.roomNumber,
        reservation_code=body.reservationCode,
    )
    guest_name = body.guestName.strip() or matched["guestName"]
    guest_email = body.guestEmail.strip() or matched["guestEmail"]
    guest_phone = body.guestPhone.strip() or matched["guestPhone"]
    res_code = body.reservationCode.strip() or matched["reservationCode"]
    room_no = body.roomNumber.strip() or matched["roomNumber"]

    ret_days = body.retentionDays if body.retentionDays is not None else (180 if is_valuable else 90)
    retention_until = date.today() + timedelta(days=ret_days)

    found_at = datetime.now(timezone.utc)
    if body.foundAt:
        try:
            parsed = datetime.fromisoformat(body.foundAt.replace("Z", "+00:00"))
            found_at = parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
        except ValueError:
            found_at = datetime.now(timezone.utc)

    lid = str(uuid4())
    code = f"LF-{secrets.token_hex(3).upper()}"
    await session.execute(
        text(
            """
            INSERT INTO ops.lost_and_found (
                id, organization_id, property_id, item_code, item_name,
                category, is_valuable, description, location_found, storage_location,
                room_number, reservation_code, guest_name, guest_email, guest_phone,
                found_by, found_at, retention_until, photo_url, notes, status
            )
            VALUES (
                :id, :org, :pid, :code, :name,
                :cat, :val, :desc, :loc, :sloc,
                :rm, :rcode, :gn, :ge, :gp,
                :fb, :fat, :ret, :photo, :notes, 'stored'
            )
            """
        ),
        {
            "id": lid,
            "org": org_id,
            "pid": pid,
            "code": code,
            "name": body.itemName.strip(),
            "cat": category,
            "val": is_valuable,
            "desc": body.description.strip(),
            "loc": body.locationFound.strip() or (f"Room {room_no}" if room_no else "Public Area"),
            "sloc": storage_loc,
            "rm": room_no,
            "rcode": res_code,
            "gn": guest_name,
            "ge": guest_email,
            "gp": guest_phone,
            "fb": body.foundBy.strip() or ctx.full_name or ctx.email,
            "fat": found_at,
            "ret": retention_until,
            "photo": photo_url,
            "notes": body.notes.strip(),
        },
    )

    match_note = f"Auto-matched stay {res_code} ({guest_name})" if res_code and not body.guestName.strip() else ""
    await _record_lf_event(
        session,
        org_id=org_id,
        property_id=pid,
        item_id=lid,
        item_code=code,
        event_type="logged",
        from_status="",
        to_status="stored",
        ctx=ctx,
        notes=f"Stored at {storage_loc}. {match_note}".strip(),
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=pid,
        action="frontdesk.lost_found_logged",
        entity_ref=f"lost_and_found:{code}",
        ip_address=_client_ip(request),
        metadata={
            "itemCode": code,
            "itemName": body.itemName.strip(),
            "category": category,
            "isValuable": is_valuable,
            "storageLocation": storage_loc,
            "roomNumber": room_no,
            "reservationCode": res_code,
        },
    )
    await session.commit()
    return {
        "id": lid,
        "itemCode": code,
        "itemName": body.itemName.strip(),
        "category": category,
        "isValuable": is_valuable,
        "storageLocation": storage_loc,
        "roomNumber": room_no,
        "reservationCode": res_code,
        "guestName": guest_name,
        "guestEmail": guest_email,
        "guestPhone": guest_phone,
        "retentionUntil": retention_until.isoformat(),
        "status": "stored",
    }


@router.get("/api/v1/front-desk/lost-found/{item_id}/history")
async def get_lost_and_found_history(
    item_id: str,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    _require_lf_access(ctx)
    await _ensure_lf_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)

    item = (
        await session.execute(
            text(
                "SELECT id, item_code, property_id FROM ops.lost_and_found WHERE id = :iid AND organization_id = :org"
            ),
            {"iid": item_id, "org": org_id},
        )
    ).mappings().first()
    if not item:
        raise HTTPException(status_code=404, detail="Lost & found item not found.")

    rows = (
        await session.execute(
            text(
                """
                SELECT * FROM ops.lost_and_found_events
                WHERE organization_id = :org AND item_id = :iid
                ORDER BY created_at DESC
                """
            ),
            {"org": org_id, "iid": item_id},
        )
    ).mappings().all()

    return {
        "itemId": str(item["id"]),
        "itemCode": item["item_code"],
        "events": [
            {
                "id": str(r["id"]),
                "eventType": r["event_type"],
                "fromStatus": r["from_status"],
                "toStatus": r["to_status"],
                "actorEmail": r["actor_email"],
                "actorName": r["actor_name"],
                "actorRole": r["actor_role"],
                "notes": r["notes"],
                "createdAt": r["created_at"].isoformat() if r["created_at"] else None,
            }
            for r in rows
        ],
    }


@router.post("/api/v1/front-desk/lost-found/{item_id}/notify-guest")
async def notify_lost_and_found_guest(
    item_id: str,
    body: LostFoundNotifyRequest,
    request: Request,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    _require_lf_access(ctx)
    await _ensure_lf_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)

    row = (
        await session.execute(
            text("SELECT * FROM ops.lost_and_found WHERE id = :iid AND organization_id = :org"),
            {"iid": item_id, "org": org_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Lost & found item not found.")
    if row["status"] in {"claimed", "shipped", "donated", "disposed"}:
        raise HTTPException(
            status_code=409,
            detail=f"Cannot notify guest for closed item in '{row['status']}' status.",
        )

    email = body.guestEmail.strip() or (row.get("guest_email") or "")
    phone = body.guestPhone.strip() or (row.get("guest_phone") or "")
    prev_status = row["status"]
    new_status = "contacted"

    await session.execute(
        text(
            """
            UPDATE ops.lost_and_found
            SET status = :st,
                guest_email = CASE WHEN :ge <> '' THEN :ge ELSE guest_email END,
                guest_phone = CASE WHEN :gp <> '' THEN :gp ELSE guest_phone END,
                contacted_at = NOW(),
                contacted_by = :cby,
                updated_at = NOW()
            WHERE id = :iid AND organization_id = :org
            """
        ),
        {
            "st": new_status,
            "ge": email,
            "gp": phone,
            "cby": ctx.full_name or ctx.email,
            "iid": item_id,
            "org": org_id,
        },
    )
    msg_note = f"Via {body.channel}" + (f" ({email or phone})" if (email or phone) else "")
    if body.message.strip():
        msg_note += f": {body.message.strip()}"
    await _record_lf_event(
        session,
        org_id=org_id,
        property_id=str(row["property_id"]),
        item_id=item_id,
        item_code=row["item_code"],
        event_type="guest_notified",
        from_status=prev_status,
        to_status=new_status,
        ctx=ctx,
        notes=msg_note,
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(row["property_id"]),
        action="frontdesk.lost_found_notified",
        entity_ref=f"lost_and_found:{row['item_code']}",
        ip_address=_client_ip(request),
        metadata={"channel": body.channel, "email": email, "phone": phone},
    )
    await session.commit()
    return {
        "id": item_id,
        "itemCode": row["item_code"],
        "status": new_status,
        "contactedBy": ctx.full_name or ctx.email,
        "channel": body.channel,
    }


@router.post("/api/v1/front-desk/lost-found/{item_id}/claim")
async def claim_or_ship_lost_and_found(
    item_id: str,
    body: LostFoundClaimRequest,
    request: Request,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    _require_lf_access(ctx)
    await _ensure_lf_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)

    row = (
        await session.execute(
            text("SELECT * FROM ops.lost_and_found WHERE id = :iid AND organization_id = :org"),
            {"iid": item_id, "org": org_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Lost & found item not found.")
    if row["status"] not in {"stored", "contacted"}:
        raise HTTPException(
            status_code=409,
            detail=f"Item is already '{row['status']}' and cannot be handed over again.",
        )

    is_courier = body.handoverMethod == "Courier / Postal"
    if is_courier and not (body.trackingNumber.strip() or body.shippingAddress.strip()):
        raise HTTPException(
            status_code=400,
            detail="Courier dispatch requires a tracking number or shipping address.",
        )

    new_status = "shipped" if is_courier else "claimed"
    prev_status = row["status"]
    handover_actor = ctx.full_name or ctx.email
    await session.execute(
        text(
            """
            UPDATE ops.lost_and_found
            SET status = :st,
                claimed_by = :cb,
                claimed_at = NOW(),
                claimant_id_type = :idt,
                claimant_id_number = :idn,
                handover_method = :hm,
                tracking_number = :trk,
                shipping_address = :addr,
                handover_by = :hby,
                notes = CASE WHEN :notes <> '' THEN :notes ELSE notes END,
                updated_at = NOW()
            WHERE id = :iid AND organization_id = :org
            """
        ),
        {
            "st": new_status,
            "cb": body.claimedBy.strip(),
            "idt": body.claimantIdType.strip(),
            "idn": body.claimantIdNumber.strip(),
            "hm": body.handoverMethod,
            "trk": body.trackingNumber.strip(),
            "addr": body.shippingAddress.strip(),
            "hby": handover_actor,
            "notes": body.notes.strip(),
            "iid": item_id,
            "org": org_id,
        },
    )

    detail_parts = [f"{body.handoverMethod} to {body.claimedBy.strip()}"]
    if body.claimantIdNumber.strip():
        id_lbl = body.claimantIdType.strip() or "ID"
        detail_parts.append(f"{id_lbl}: {body.claimantIdNumber.strip()}")
    if body.trackingNumber.strip():
        detail_parts.append(f"Tracking: {body.trackingNumber.strip()}")
    if body.notes.strip():
        detail_parts.append(body.notes.strip())

    await _record_lf_event(
        session,
        org_id=org_id,
        property_id=str(row["property_id"]),
        item_id=item_id,
        item_code=row["item_code"],
        event_type=new_status,
        from_status=prev_status,
        to_status=new_status,
        ctx=ctx,
        notes=" | ".join(detail_parts),
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(row["property_id"]),
        action=f"frontdesk.lost_found_{new_status}",
        entity_ref=f"lost_and_found:{row['item_code']}",
        ip_address=_client_ip(request),
        metadata={
            "handoverMethod": body.handoverMethod,
            "claimedBy": body.claimedBy.strip(),
            "idVerified": bool(body.claimantIdNumber.strip()),
            "trackingNumber": body.trackingNumber.strip(),
        },
    )
    await session.commit()
    return {
        "id": item_id,
        "itemCode": row["item_code"],
        "status": new_status,
        "claimedBy": body.claimedBy.strip(),
        "handoverMethod": body.handoverMethod,
        "trackingNumber": body.trackingNumber.strip(),
        "handoverBy": handover_actor,
    }


@router.post("/api/v1/front-desk/lost-found/{item_id}/dispose")
async def dispose_lost_and_found(
    item_id: str,
    body: LostFoundDisposeRequest,
    request: Request,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    _require_lf_access(ctx)
    await _ensure_lf_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)

    row = (
        await session.execute(
            text("SELECT * FROM ops.lost_and_found WHERE id = :iid AND organization_id = :org"),
            {"iid": item_id, "org": org_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Lost & found item not found.")
    if row["status"] in {"claimed", "shipped"}:
        raise HTTPException(
            status_code=409,
            detail=f"Cannot dispose an item that was already '{row['status']}'.",
        )

    prev_status = row["status"]
    new_status = body.disposition
    actor_disp = ctx.full_name or ctx.email
    await session.execute(
        text(
            """
            UPDATE ops.lost_and_found
            SET status = :st,
                disposed_by = :dby,
                disposed_at = NOW(),
                disposal_reason = :rsn,
                notes = CASE WHEN :notes <> '' THEN :notes ELSE notes END,
                updated_at = NOW()
            WHERE id = :iid AND organization_id = :org
            """
        ),
        {
            "st": new_status,
            "dby": actor_disp,
            "rsn": body.reason.strip(),
            "notes": body.notes.strip(),
            "iid": item_id,
            "org": org_id,
        },
    )
    await _record_lf_event(
        session,
        org_id=org_id,
        property_id=str(row["property_id"]),
        item_id=item_id,
        item_code=row["item_code"],
        event_type=new_status,
        from_status=prev_status,
        to_status=new_status,
        ctx=ctx,
        notes=body.reason.strip(),
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(row["property_id"]),
        action=f"frontdesk.lost_found_{new_status}",
        entity_ref=f"lost_and_found:{row['item_code']}",
        reason=body.reason.strip(),
        ip_address=_client_ip(request),
        metadata={"disposition": new_status},
    )
    await session.commit()
    return {
        "id": item_id,
        "itemCode": row["item_code"],
        "status": new_status,
        "disposedBy": actor_disp,
        "disposalReason": body.reason.strip(),
    }


@router.patch("/api/v1/front-desk/lost-found/{item_id}")
async def update_lost_and_found(
    item_id: str,
    body: LostFoundUpdateRequest,
    request: Request,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    _require_lf_access(ctx)
    await _ensure_lf_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)

    row = (
        await session.execute(
            text("SELECT * FROM ops.lost_and_found WHERE id = :iid AND organization_id = :org"),
            {"iid": item_id, "org": org_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Lost & found item not found.")

    prev_status = row["status"]
    new_status = body.status or prev_status
    photo_url = _sanitize_photo_url(body.photoUrl) if body.photoUrl is not None else None
    claimed_at = datetime.now(timezone.utc) if new_status in {"claimed", "shipped"} else None
    disposed_at = datetime.now(timezone.utc) if new_status in {"disposed", "donated"} else None

    await session.execute(
        text(
            """
            UPDATE ops.lost_and_found
            SET status = :st,
                category = COALESCE(:cat, category),
                is_valuable = COALESCE(:val, is_valuable),
                storage_location = COALESCE(:sloc, storage_location),
                guest_name = COALESCE(:gn, guest_name),
                guest_email = COALESCE(:ge, guest_email),
                guest_phone = COALESCE(:gp, guest_phone),
                reservation_code = COALESCE(:rcode, reservation_code),
                claimed_by = CASE WHEN :cb <> '' THEN :cb ELSE claimed_by END,
                claimed_at = COALESCE(:cat_ts, claimed_at),
                disposed_at = COALESCE(:dat_ts, disposed_at),
                photo_url = COALESCE(:photo, photo_url),
                notes = COALESCE(:notes, notes),
                updated_at = NOW()
            WHERE id = :iid AND organization_id = :org
            """
        ),
        {
            "st": new_status,
            "cat": body.category.strip() if body.category is not None else None,
            "val": body.isValuable,
            "sloc": body.storageLocation.strip() if body.storageLocation is not None else None,
            "gn": body.guestName.strip() if body.guestName is not None else None,
            "ge": body.guestEmail.strip() if body.guestEmail is not None else None,
            "gp": body.guestPhone.strip() if body.guestPhone is not None else None,
            "rcode": body.reservationCode.strip() if body.reservationCode is not None else None,
            "cb": body.claimedBy.strip(),
            "cat_ts": claimed_at,
            "dat_ts": disposed_at,
            "photo": photo_url,
            "notes": body.notes.strip() if body.notes is not None else None,
            "iid": item_id,
            "org": org_id,
        },
    )

    change_note = body.notes.strip() if body.notes else ""
    if body.storageLocation and body.storageLocation.strip() != row.get("storage_location"):
        loc_note = f"Moved to {body.storageLocation.strip()}"
        change_note = f"{loc_note}. {change_note}".strip() if change_note else loc_note

    await _record_lf_event(
        session,
        org_id=org_id,
        property_id=str(row["property_id"]),
        item_id=item_id,
        item_code=row["item_code"],
        event_type="status_changed" if new_status != prev_status else "edited",
        from_status=prev_status,
        to_status=new_status,
        ctx=ctx,
        notes=change_note or f"Updated by {ctx.email}",
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(row["property_id"]),
        action="frontdesk.lost_found_updated",
        entity_ref=f"lost_and_found:{row['item_code']}",
        ip_address=_client_ip(request),
        metadata={"status": new_status, "claimedBy": body.claimedBy},
    )
    await session.commit()
    return {
        "id": item_id,
        "itemCode": row["item_code"],
        "status": new_status,
        "claimedBy": body.claimedBy.strip(),
    }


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
    prop = await _resolve_org_property(session, ctx, property_id)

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
    prop = await _resolve_org_property(session, ctx, body.propertyId)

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
                "UPDATE prop.rooms SET occupancy = 'Available', operational_status = 'Available' "
                "WHERE organization_id = :org AND property_id = :pid AND room_number = :rm "
                "AND (occupancy = 'Reserved' OR operational_status = 'Reserved')"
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
