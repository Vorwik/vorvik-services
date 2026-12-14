"""Phase 11C Router (hosted in reservation-service): Day-Use Rooms, Group Check-In & Reservation Reinstate."""

from __future__ import annotations

import secrets
from datetime import date, timedelta
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.database import get_db_session, set_tenant_rls_context
from vorvik_shared.phase11cd_schema import ensure_phase11cd_schema
from vorvik_shared.phase12c_schema import ensure_phase12c_schema
from vorvik_shared.security import TenantContext, require_permission

router = APIRouter(tags=["group-dayuse"])


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    return forwarded or (request.client.host if request.client else "unknown")


class DayUseCreateRequest(BaseModel):
    propertyId: str | None = None
    guestName: str = Field(min_length=2, max_length=160)
    email: str = Field(default="dayuse@guest.local", max_length=255)
    phone: str = Field(default="", max_length=64)
    roomNumber: str = Field(min_length=1, max_length=32)
    roomType: str = Field(default="Standard", max_length=80)
    useDate: str = Field(default_factory=lambda: date.today().isoformat())
    startTime: str = Field(default="10:00", max_length=10)
    endTime: str = Field(default="17:00", max_length=10)
    rate: float = Field(ge=0)
    guestsLabel: str = Field(default="2 Adults", max_length=64)


class GroupRoomEntry(BaseModel):
    guestName: str = Field(min_length=2, max_length=160)
    roomNumber: str = Field(min_length=1, max_length=32)
    roomType: str = Field(default="Deluxe", max_length=80)
    nightlyRate: float = Field(ge=0)


class GroupBookingCreateRequest(BaseModel):
    propertyId: str | None = None
    groupName: str = Field(min_length=2, max_length=160)
    leadEmail: str = Field(default="group@guest.local", max_length=255)
    leadPhone: str = Field(default="", max_length=64)
    checkInDate: str
    checkOutDate: str
    rooms: list[GroupRoomEntry] = Field(min_length=1, max_length=40)


class ReinstateRequest(BaseModel):
    reason: str = Field(min_length=4, max_length=500)


async def _resolve_org_property(
    session: AsyncSession, org_id: str, property_id: str | None
) -> dict[str, Any]:
    if property_id:
        row = (
            await session.execute(
                text("SELECT id, name, currency_code FROM prop.properties WHERE organization_id = :org AND id = :pid"),
                {"org": org_id, "pid": property_id},
            )
        ).mappings().first()
    else:
        row = (
            await session.execute(
                text("SELECT id, name, currency_code FROM prop.properties WHERE organization_id = :org ORDER BY created_at ASC LIMIT 1"),
                {"org": org_id},
            )
        ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Property not found.")
    return dict(row)


async def _find_conflicting_rooms(
    session: AsyncSession,
    org_id: str,
    prop_id: str,
    room_numbers: list[str],
    check_in: date,
    check_out: date,
) -> list[str]:
    """Return room numbers that are occupied, reserved, blocked, or Out-of-Order for [check_in, check_out)."""
    cleaned = [r.strip() for r in room_numbers if r.strip()]
    if not cleaned:
        return []
    conflicts: set[str] = set()

    res_rows = (
        await session.execute(
            text(
                """
                SELECT DISTINCT room_number FROM res.reservations
                WHERE property_id = :pid
                  AND room_number = ANY(:rooms)
                  AND booking_status NOT IN ('Cancelled', 'Checked Out', 'No-Show')
                  AND stay_range && daterange(:ci, :co, '[)')
                UNION
                SELECT DISTINCT room_number FROM prop.room_blocks
                WHERE property_id = :pid
                  AND room_number = ANY(:rooms)
                  AND is_active = TRUE
                  AND block_range && daterange(:ci, :co, '[)')
                """
            ),
            {"pid": prop_id, "rooms": cleaned, "ci": check_in, "co": check_out},
        )
    ).all()
    for row in res_rows:
        if row[0]:
            conflicts.add(str(row[0]))

    today = date.today()
    includes_today = check_in <= today < check_out
    room_status_rows = (
        await session.execute(
            text(
                """
                SELECT room_number, occupancy FROM prop.rooms
                WHERE organization_id = :org AND property_id = :pid
                  AND room_number = ANY(:rooms) AND is_active = TRUE
                """
            ),
            {"org": org_id, "pid": prop_id, "rooms": cleaned},
        )
    ).mappings().all()
    for rm in room_status_rows:
        occ = str(rm["occupancy"] or "")
        if occ == "Out of Order" or (includes_today and occ == "Occupied"):
            conflicts.add(str(rm["room_number"]))

    return sorted(conflicts)


@router.post("/api/v1/reservations/day-use", status_code=status.HTTP_201_CREATED)
async def create_day_use_reservation(
    body: DayUseCreateRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Create a same-day Day-Use room booking (e.g. 10:00-17:00) without blocking overnight inventory."""
    await ensure_phase11cd_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_org_property(session, str(ctx.organization_id), body.propertyId)

    try:
        ud = date.fromisoformat(body.useDate[:10])
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid useDate format (YYYY-MM-DD).")

    # Serialize concurrent bookings on this room before conflict check
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtext(:lkey))"),
        {"lkey": f"res:{prop['id']}:{body.roomNumber.strip()}"},
    )
    conflicts = await _find_conflicting_rooms(
        session, str(ctx.organization_id), str(prop["id"]), [body.roomNumber], ud, ud + timedelta(days=1)
    )
    if conflicts:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Room {', '.join(conflicts)} is already occupied, reserved, or out of order on {ud.isoformat()}.",
        )

    rid = str(uuid4())
    code = f"DAY-{secrets.token_hex(3).upper()}"
    dshort = f"{ud.strftime('%b %d')} ({body.startTime}-{body.endTime})"
    dfull = f"{ud.isoformat()} {body.startTime}-{body.endTime}"
    curr = str(prop["currency_code"] or "USD")[:3]

    try:
        await session.execute(
            text(
                """
                INSERT INTO res.reservations (
                    id, organization_id, property_id, code, guest_name, guests_label,
                    email, phone, room_number, room_type, check_in_date, check_out_date,
                    dates_short, dates_full, nights, nightly_rate, tax_amount, paid_amount,
                    total_amount, currency, channel, payment_status, booking_status, overview_status,
                    stay_type, day_use_start_time, day_use_end_time
                )
                VALUES (
                    :id, :org, :pid, :code, :gn, :gl,
                    :em, :ph, :rm, :rt, :ud, :ud_next,
                    :ds, :df, 1, :rate, 0, 0,
                    :rate, :curr, 'Day-Use', 'Pending', 'Confirmed', 'Arriving',
                    'day_use', :st, :et
                )
                """
            ),
            {
                "id": rid,
                "org": str(ctx.organization_id),
                "pid": str(prop["id"]),
                "code": code,
                "gn": body.guestName.strip(),
                "gl": body.guestsLabel.strip(),
                "em": body.email.strip(),
                "ph": body.phone.strip(),
                "rm": body.roomNumber.strip(),
                "rt": body.roomType.strip(),
                "ud": ud,
                "ud_next": ud + timedelta(days=1),
                "ds": dshort[:32],
                "df": dfull[:32],
                "rate": round(body.rate, 2),
                "curr": curr,
                "st": body.startTime.strip(),
                "et": body.endTime.strip(),
            },
        )
    except (IntegrityError, DBAPIError) as exc:
        await session.rollback()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Room {body.roomNumber.strip()} is already booked for {ud.isoformat()}.",
        ) from exc
    # Auto-create open folio in bil.folios + itemized Room Charge line so it appears in Window 1 & Legal Tax PDF
    folio_id = str(uuid4())
    folio_code = f"FOL-{code.replace('DAY-', 'D')}"
    await session.execute(
        text(
            """
            INSERT INTO bil.folios (
                id, organization_id, property_id, code, reservation_id,
                guest_name, room_label, stay_dates, currency, total_amount, balance_amount, status
            )
            VALUES (:id, :org, :pid, :code, :res, :gn, :rl, :sd, :curr, :tot, :tot, 'Open')
            ON CONFLICT (code) DO NOTHING
            """
        ),
        {
            "id": folio_id,
            "org": str(ctx.organization_id),
            "pid": str(prop["id"]),
            "code": folio_code,
            "res": code,
            "gn": body.guestName.strip(),
            "rl": f"Room {body.roomNumber.strip()}",
            "sd": dshort[:64],
            "curr": curr,
            "tot": round(body.rate, 2),
        },
    )
    if round(body.rate, 2) > 0:
        await session.execute(
            text(
                """
                INSERT INTO bil.folio_items (
                    organization_id, folio_id, label, amount, currency, is_credit
                )
                VALUES (:org, :fid, :lbl, :amt, :cur, FALSE)
                """
            ),
            {
                "org": str(ctx.organization_id),
                "fid": folio_id,
                "lbl": f"Day-Use Room {body.roomNumber.strip()} ({body.startTime}-{body.endTime})",
                "amt": round(body.rate, 2),
                "cur": curr,
            },
        )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop["id"],
        action="reservation.day_use_created",
        entity_ref=f"reservation:{code}",
        ip_address=_client_ip(request),
        metadata={"room": body.roomNumber, "date": ud.isoformat(), "window": f"{body.startTime}-{body.endTime}"},
    )
    await session.commit()
    return {
        "id": rid,
        "code": code,
        "stayType": "day_use",
        "roomNumber": body.roomNumber.strip(),
        "useDate": ud.isoformat(),
        "startTime": body.startTime,
        "endTime": body.endTime,
        "rate": round(body.rate, 2),
        "status": "Confirmed",
    }


@router.post("/api/v1/reservations/group", status_code=status.HTTP_201_CREATED)
async def create_group_booking(
    body: GroupBookingCreateRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Create linked multi-room reservations under a shared group_code for 1-click Group Check-In."""
    await ensure_phase11cd_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_org_property(session, str(ctx.organization_id), body.propertyId)

    try:
        ci = date.fromisoformat(body.checkInDate[:10])
        co = date.fromisoformat(body.checkOutDate[:10])
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid check-in or check-out date.")
    if co <= ci:
        raise HTTPException(status_code=400, detail="Check-out date must be after check-in date.")

    requested_nums = [rm.roomNumber.strip() for rm in body.rooms]
    if len(set(requested_nums)) != len(requested_nums):
        raise HTTPException(status_code=400, detail="Duplicate room numbers in group booking request.")

    # Lock all requested rooms in deterministic sorted order to prevent deadlocks
    for rn in sorted(requested_nums):
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtext(:lkey))"),
            {"lkey": f"res:{prop['id']}:{rn}"},
        )
    conflicts = await _find_conflicting_rooms(
        session, str(ctx.organization_id), str(prop["id"]), requested_nums, ci, co
    )
    if conflicts:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Room(s) {', '.join(conflicts)} are already occupied, reserved, or blocked for {ci.isoformat()} to {co.isoformat()}.",
        )
    nights = max(1, (co - ci).days)
    group_code = f"GRP-{secrets.token_hex(2).upper()}"
    dshort = f"{ci.strftime('%b %d')} – {co.strftime('%b %d')}"
    dfull = f"{ci.isoformat()} to {co.isoformat()}"
    curr = str(prop["currency_code"] or "USD")[:3]

    created_codes: list[str] = []
    for rm in body.rooms:
        rid = str(uuid4())
        code = f"VRV-{secrets.token_hex(3).upper()}"
        try:
            await session.execute(
                text(
                    """
                    INSERT INTO res.reservations (
                        id, organization_id, property_id, code, guest_name, guests_label,
                        email, phone, room_number, room_type, check_in_date, check_out_date,
                        dates_short, dates_full, nights, nightly_rate, tax_amount, paid_amount,
                        total_amount, currency, channel, payment_status, booking_status, overview_status,
                        stay_type, group_code
                    )
                    VALUES (
                        :id, :org, :pid, :code, :gn, :gl,
                        :em, :ph, :rm, :rt, :ci, :co,
                        :ds, :df, :n, :rate, 0, 0,
                        :tot, :curr, 'Group', 'Pending', 'Confirmed', 'Arriving',
                        'overnight', :gc
                    )
                    """
                ),
                {
                    "id": rid,
                    "org": str(ctx.organization_id),
                    "pid": str(prop["id"]),
                    "code": code,
                    "gn": f"{rm.guestName.strip()} ({body.groupName.strip()})"[:155],
                    "gl": f"Group · {body.groupName.strip()}"[:60],
                    "em": body.leadEmail.strip(),
                    "ph": body.leadPhone.strip(),
                    "rm": rm.roomNumber.strip(),
                    "rt": rm.roomType.strip(),
                    "ci": ci,
                    "co": co,
                    "ds": dshort[:32],
                    "df": dfull[:32],
                    "n": nights,
                    "rate": round(rm.nightlyRate, 2),
                    "tot": round(rm.nightlyRate * nights, 2),
                    "curr": curr,
                    "gc": group_code,
                },
            )
        except (IntegrityError, DBAPIError) as exc:
            await session.rollback()
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Room {rm.roomNumber.strip()} is already booked for {ci.isoformat()} to {co.isoformat()}.",
            ) from exc
        # Auto-create open folio in bil.folios + itemized Room Charge line for each group room
        f_id = str(uuid4())
        f_code = f"FOL-{code.replace('VRV-', '')}"
        room_tot = round(rm.nightlyRate * nights, 2)
        await session.execute(
            text(
                """
                INSERT INTO bil.folios (
                    id, organization_id, property_id, code, reservation_id,
                    guest_name, room_label, stay_dates, currency, total_amount, balance_amount, status
                )
                VALUES (:id, :org, :pid, :code, :res, :gn, :rl, :sd, :curr, :tot, :tot, 'Open')
                ON CONFLICT (code) DO NOTHING
                """
            ),
            {
                "id": f_id,
                "org": str(ctx.organization_id),
                "pid": str(prop["id"]),
                "code": f_code,
                "res": code,
                "gn": f"{rm.guestName.strip()} ({body.groupName.strip()})"[:155],
                "rl": f"Room {rm.roomNumber.strip()}",
                "sd": dshort[:64],
                "curr": curr,
                "tot": room_tot,
            },
        )
        if room_tot > 0:
            await session.execute(
                text(
                    """
                    INSERT INTO bil.folio_items (
                        organization_id, folio_id, label, amount, currency, is_credit
                    )
                    VALUES (:org, :fid, :lbl, :amt, :cur, FALSE)
                    """
                ),
                {
                    "org": str(ctx.organization_id),
                    "fid": f_id,
                    "lbl": f"Room Charge — {rm.roomType.strip()} ({nights} nt × {curr} {rm.nightlyRate:.2f})",
                    "amt": room_tot,
                    "cur": curr,
                },
            )
        created_codes.append(code)

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop["id"],
        action="reservation.group_created",
        entity_ref=f"group:{group_code}",
        ip_address=_client_ip(request),
        metadata={"groupName": body.groupName, "roomsCount": len(created_codes), "codes": created_codes},
    )
    await session.commit()
    return {
        "groupCode": group_code,
        "groupName": body.groupName.strip(),
        "roomsCount": len(created_codes),
        "reservationCodes": created_codes,
    }


@router.get("/api/v1/reservations/groups")
async def list_group_bookings(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("reservations:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase11cd_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_org_property(session, str(ctx.organization_id), property_id)

    rows = (
        await session.execute(
            text(
                """
                SELECT
                    group_code,
                    MIN(guests_label) AS group_label,
                    MIN(check_in_date) AS check_in,
                    MAX(check_out_date) AS check_out,
                    COUNT(*) AS rooms_count,
                    COUNT(*) FILTER (WHERE booking_status = 'Checked In') AS checked_in_count,
                    COUNT(*) FILTER (WHERE booking_status = 'Confirmed') AS pending_count,
                    COALESCE(SUM(nightly_rate * nights), 0) AS total_amount,
                    ARRAY_AGG(room_number ORDER BY room_number) AS room_numbers,
                    ARRAY_AGG(code ORDER BY code) AS res_codes
                FROM res.reservations
                WHERE organization_id = :org AND property_id = :pid AND group_code <> ''
                GROUP BY group_code
                ORDER BY MIN(check_in_date) DESC
                LIMIT 50
                """
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()

    return [
        {
            "groupCode": r["group_code"],
            "groupName": (str(r["group_label"] or "").replace("Group · ", "").strip() or r["group_code"]),
            "checkInDate": r["check_in"].isoformat() if r["check_in"] else None,
            "checkOutDate": r["check_out"].isoformat() if r["check_out"] else None,
            "roomsCount": int(r["rooms_count"]),
            "checkedInCount": int(r["checked_in_count"]),
            "pendingCount": int(r["pending_count"]),
            "totalAmount": round(float(r["total_amount"] or 0), 2),
            "roomNumbers": list(r["room_numbers"] or []),
            "reservationCodes": list(r["res_codes"] or []),
        }
        for r in rows
    ]


@router.get("/api/v1/reservations/groups/{group_code}")
async def get_group_booking_detail(
    group_code: str,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("reservations:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """Return full room-by-room breakdown for a multi-room group block."""
    await ensure_phase11cd_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)

    gc = group_code.strip().upper()
    params: dict[str, Any] = {"org": str(ctx.organization_id), "gc": gc}
    prop_clause = ""
    if property_id:
        prop_clause = "AND property_id = :pid"
        params["pid"] = property_id

    rows = (
        await session.execute(
            text(
                f"""
                SELECT
                    id, code, guest_name, guests_label, email, phone,
                    room_number, room_type, check_in_date, check_out_date,
                    nights, nightly_rate, tax_amount, paid_amount, total_amount,
                    currency, payment_status, booking_status
                FROM res.reservations
                WHERE organization_id = :org AND group_code = :gc {prop_clause}
                ORDER BY room_number ASC, code ASC
                """
            ),
            params,
        )
    ).mappings().all()

    if not rows:
        raise HTTPException(status_code=404, detail="Group booking not found.")

    rooms_detail = []
    total_amt = 0.0
    total_paid = 0.0
    checked_in = 0
    pending = 0
    for r in rows:
        tot = float(r["total_amount"] or (float(r["nightly_rate"] or 0) * int(r["nights"] or 1)))
        paid = float(r["paid_amount"] or 0)
        total_amt += tot
        total_paid += paid
        if r["booking_status"] == "Checked In":
            checked_in += 1
        elif r["booking_status"] == "Confirmed":
            pending += 1
        rooms_detail.append(
            {
                "id": str(r["id"]),
                "code": r["code"],
                "guestName": r["guest_name"],
                "email": r["email"] or "",
                "phone": r["phone"] or "",
                "roomNumber": r["room_number"],
                "roomType": r["room_type"] or "Standard",
                "checkInDate": r["check_in_date"].isoformat() if r["check_in_date"] else None,
                "checkOutDate": r["check_out_date"].isoformat() if r["check_out_date"] else None,
                "nights": int(r["nights"] or 1),
                "nightlyRate": round(float(r["nightly_rate"] or 0), 2),
                "totalAmount": round(tot, 2),
                "paidAmount": round(paid, 2),
                "balanceDue": round(max(0.0, tot - paid), 2),
                "currency": r["currency"] or "USD",
                "paymentStatus": r["payment_status"] or "Pending",
                "bookingStatus": r["booking_status"] or "Confirmed",
            }
        )

    first = rows[0]
    group_name = str(first["guests_label"] or "").replace("Group · ", "").strip() or gc
    return {
        "groupCode": gc,
        "groupName": group_name,
        "checkInDate": min((r["checkInDate"] for r in rooms_detail if r["checkInDate"]), default=None),
        "checkOutDate": max((r["checkOutDate"] for r in rooms_detail if r["checkOutDate"]), default=None),
        "nights": int(first["nights"] or 1),
        "currency": first["currency"] or "USD",
        "roomsCount": len(rooms_detail),
        "checkedInCount": checked_in,
        "pendingCount": pending,
        "totalAmount": round(total_amt, 2),
        "paidAmount": round(total_paid, 2),
        "balanceDue": round(max(0.0, total_amt - total_paid), 2),
        "rooms": rooms_detail,
    }


@router.post("/api/v1/reservations/groups/{group_code}/checkin")
async def bulk_group_checkin(
    group_code: str,
    request: Request,
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """1-click bulk check-in for all Confirmed rooms in a group block."""
    await ensure_phase11cd_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)

    res = await session.execute(
        text(
            """
            UPDATE res.reservations
            SET booking_status = 'Checked In', overview_status = 'In-House'
            WHERE organization_id = :org AND group_code = :gc AND booking_status = 'Confirmed'
            """
        ),
        {"org": str(ctx.organization_id), "gc": group_code.strip().upper()},
    )
    count = res.rowcount or 0
    if count == 0:
        raise HTTPException(status_code=404, detail="No pending Confirmed reservations found for this group.")

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        action="reservation.group_checked_in",
        entity_ref=f"group:{group_code.strip().upper()}",
        ip_address=_client_ip(request),
        metadata={"checkedInRooms": count},
    )
    await session.commit()
    return {"groupCode": group_code.strip().upper(), "checkedInCount": count}


@router.post("/api/v1/reservations/{code}/reinstate")
async def reinstate_reservation(
    code: str,
    body: ReinstateRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Revert Checked In (accidental check-in) or reinstate Cancelled/Checked-Out booking back to Confirmed (audited)."""
    await ensure_phase11cd_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)

    row = (
        await session.execute(
            text(
                "SELECT id, booking_status, property_id, room_number, check_in_date, check_out_date "
                "FROM res.reservations WHERE organization_id = :org AND code = :code FOR UPDATE"
            ),
            {"org": str(ctx.organization_id), "code": code.strip()},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Reservation not found.")

    prev_status = row["booking_status"]
    if row["property_id"] and row["room_number"] and row["check_in_date"] and row["check_out_date"]:
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtext(:lkey))"),
            {"lkey": f"res:{row['property_id']}:{row['room_number']}"},
        )
        if prev_status in ("Cancelled", "Checked Out", "No-Show"):
            blk_hit = (
                await session.execute(
                    text(
                        """
                        SELECT block_type, start_date, end_date, reason
                        FROM prop.room_blocks
                        WHERE property_id = :pid AND room_number = :rn AND is_active = TRUE
                          AND block_range && daterange(:ci, :co, '[)')
                        LIMIT 1
                        """
                    ),
                    {
                        "pid": str(row["property_id"]),
                        "rn": row["room_number"],
                        "ci": row["check_in_date"],
                        "co": row["check_out_date"],
                    },
                )
            ).mappings().first()
            if blk_hit:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=(
                        f"Cannot reinstate {code.strip()}: room {row['room_number']} is blocked ({blk_hit['block_type']}) "
                        f"from {blk_hit['start_date']} to {blk_hit['end_date']}: {blk_hit['reason']}"
                    ),
                )

    try:
        await session.execute(
            text(
                "UPDATE res.reservations SET booking_status = 'Confirmed', overview_status = 'Arriving' "
                "WHERE id = :id AND organization_id = :org"
            ),
            {"id": str(row["id"]), "org": str(ctx.organization_id)},
        )
    except (IntegrityError, DBAPIError) as exc:
        await session.rollback()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Cannot reinstate {code.strip()}: room {row['room_number']} already has an overlapping booking.",
        ) from exc

    # If reverting an accidental check-in, release the physical room's Occupied status back to Reserved
    if prev_status == "Checked In" and row["room_number"]:
        other_inhouse = (
            await session.execute(
                text(
                    "SELECT COUNT(*) FROM res.reservations "
                    "WHERE organization_id = :org AND property_id = :pid "
                    "AND room_number = :rm AND booking_status = 'Checked In' AND id <> :id"
                ),
                {
                    "org": str(ctx.organization_id),
                    "pid": str(row["property_id"]),
                    "rm": row["room_number"],
                    "id": str(row["id"]),
                },
            )
        ).scalar() or 0
        if other_inhouse == 0:
            await session.execute(
                text(
                    "UPDATE prop.rooms SET occupancy = 'Reserved' "
                    "WHERE organization_id = :org AND property_id = :pid "
                    "AND room_number = :rm AND occupancy = 'Occupied'"
                ),
                {
                    "org": str(ctx.organization_id),
                    "pid": str(row["property_id"]),
                    "rm": row["room_number"],
                },
            )

    action_name = "reservation.checkin_reverted" if prev_status == "Checked In" else "reservation.reinstated"
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=row["property_id"],
        action=action_name,
        entity_ref=f"reservation:{code.strip()}",
        reason=body.reason.strip(),
        ip_address=_client_ip(request),
        metadata={"previousStatus": prev_status, "newStatus": "Confirmed", "roomNumber": row["room_number"]},
    )
    await session.commit()
    return {"code": code.strip(), "previousStatus": prev_status, "status": "Confirmed"}


# ---------------------------------------------------------------------------
# Phase 12C: Accompanying Guests & Companion Passport/ID Records
# ---------------------------------------------------------------------------
class CompanionCreateRequest(BaseModel):
    fullName: str = Field(min_length=2, max_length=160)
    idType: str = Field(default="Passport", max_length=32)
    idNumber: str = Field(default="", max_length=80)
    nationality: str = Field(default="", max_length=80)
    relationship: str = Field(default="Companion", max_length=64)


@router.get("/api/v1/reservations/{code}/companions")
async def list_accompanying_guests(
    code: str,
    ctx: TenantContext = Depends(require_permission("reservations:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12c_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT id, full_name, id_type, id_number, nationality, relationship, created_at
                FROM ops.accompanying_guests
                WHERE organization_id = :org AND reservation_code = :code
                ORDER BY created_at ASC
                """
            ),
            {"org": str(ctx.organization_id), "code": code.strip()},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "fullName": r["full_name"],
            "idType": r["id_type"],
            "idNumber": r["id_number"],
            "nationality": r["nationality"],
            "relationship": r["relationship"],
        }
        for r in rows
    ]


@router.post("/api/v1/reservations/{code}/companions", status_code=status.HTTP_201_CREATED)
async def add_accompanying_guest(
    code: str,
    body: CompanionCreateRequest,
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12c_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    res_row = (
        await session.execute(
            text("SELECT property_id FROM res.reservations WHERE organization_id = :org AND code = :code"),
            {"org": str(ctx.organization_id), "code": code.strip()},
        )
    ).first()
    if not res_row:
        raise HTTPException(status_code=404, detail="Reservation not found")

    cid = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO ops.accompanying_guests (
                id, organization_id, property_id, reservation_code,
                full_name, id_type, id_number, nationality, relationship
            )
            VALUES (:id, :org, :pid, :rc, :fn, :idt, :idn, :nat, :rel)
            """
        ),
        {
            "id": cid,
            "org": str(ctx.organization_id),
            "pid": str(res_row[0]),
            "rc": code.strip(),
            "fn": body.fullName.strip(),
            "idt": body.idType.strip() or "Passport",
            "idn": body.idNumber.strip(),
            "nat": body.nationality.strip(),
            "rel": body.relationship.strip() or "Companion",
        },
    )
    await session.commit()
    return {
        "id": cid,
        "fullName": body.fullName.strip(),
        "idType": body.idType.strip() or "Passport",
        "idNumber": body.idNumber.strip(),
        "nationality": body.nationality.strip(),
        "relationship": body.relationship.strip() or "Companion",
    }


@router.delete("/api/v1/reservations/{code}/companions/{companion_id}")
async def delete_accompanying_guest(
    code: str,
    companion_id: str,
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12c_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    res = await session.execute(
        text(
            "DELETE FROM ops.accompanying_guests "
            "WHERE organization_id = :org AND reservation_code = :code AND id = :cid"
        ),
        {"org": str(ctx.organization_id), "code": code.strip(), "cid": companion_id},
    )
    if (res.rowcount or 0) == 0:
        raise HTTPException(status_code=404, detail="Companion guest not found")
    await session.commit()
    return {"status": "deleted", "id": companion_id}
