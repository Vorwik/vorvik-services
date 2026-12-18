"""Dormitory Hall <-> Individual Bed hierarchical locking & date-range availability helpers."""

from __future__ import annotations

from datetime import date
from typing import Iterable

from fastapi import HTTPException, status
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

VALID_OPERATIONAL_STATUSES = (
    "Available",
    "Occupied",
    "Reserved",
    "Cleaning",
    "Maintenance",
    "Out of Order",
)

RESTRICTING_OPERATIONAL_STATUSES = {"Out of Order", "Maintenance"}


def operational_status_to_flags(status_value: str) -> tuple[str, str, str]:
    """Normalize any operational status into (operational_status, occupancy, housekeeping)."""
    raw = (status_value or "Available").strip()
    lowered = raw.lower()
    if lowered in ("available", "ready", "inspected"):
        return ("Available", "Available", "Inspected")
    if lowered in ("occupied", "in-house", "in_house"):
        return ("Occupied", "Occupied", "Clean")
    if lowered in ("reserved", "booked"):
        return ("Reserved", "Reserved", "Inspected")
    if lowered in ("cleaning", "housekeeping", "cleaning / housekeeping", "dirty"):
        return ("Cleaning", "Available", "Cleaning")
    if lowered in ("maintenance", "under maintenance"):
        return ("Maintenance", "Maintenance", "Maintenance")
    if lowered in ("out of order", "out_of_order", "ooo"):
        return ("Out of Order", "Out of Order", "Maintenance")
    raise HTTPException(
        status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
        detail=(
            f"Unsupported operational status '{raw}'. Allowed values: "
            + ", ".join(VALID_OPERATIONAL_STATUSES)
        ),
    )


def derive_effective_operational_status(
    occupancy: str | None,
    housekeeping: str | None,
    operational_status: str | None = None,
) -> str:
    """Resolve authoritative unit operational condition."""
    occ = (occupancy or "").strip()
    hk = (housekeeping or "").strip()
    op = (operational_status or "").strip()
    if occ == "Out of Order" or op == "Out of Order":
        return "Out of Order"
    if occ == "Maintenance" or op == "Maintenance" or hk == "Maintenance":
        return "Maintenance"
    if occ == "Occupied":
        return "Occupied"
    if op == "Reserved" or occ == "Reserved":
        return "Reserved"
    if hk in ("Cleaning", "Dirty") or op == "Cleaning":
        return "Cleaning"
    return "Available"


def apply_parent_hall_operational_restriction(
    unit_op_status: str,
    parent_hall_op_status: str | None,
) -> str:
    """Propagate parent Dormitory Hall OOO / Maintenance restrictions down to child beds."""
    if parent_hall_op_status == "Out of Order":
        return "Out of Order"
    if parent_hall_op_status == "Maintenance" and unit_op_status != "Out of Order":
        return "Maintenance"
    return unit_op_status


async def acquire_unit_reservation_lock(
    session: AsyncSession,
    property_id: str,
    room_number: str,
) -> dict | None:
    """
    Acquire canonical PostgreSQL advisory locks preventing Dormitory Hall <-> Bed races.
    Locking order: parent dormitory hall lock FIRST, then specific unit lock.
    """
    unit = (
        await session.execute(
            text(
                """
                SELECT r.id, r.room_number, r.category, r.parent_unit_id,
                       r.occupancy, r.housekeeping, r.operational_status,
                       h.id AS parent_hall_uuid,
                       h.room_number AS parent_hall_room_number,
                       h.unit_name AS parent_hall_name,
                       h.occupancy AS parent_hall_occupancy,
                       h.housekeeping AS parent_hall_housekeeping,
                       h.operational_status AS parent_hall_op_status
                FROM prop.rooms r
                LEFT JOIN prop.rooms h ON h.id = r.parent_unit_id
                WHERE r.property_id = :pid
                  AND (r.room_number = :rn OR r.room_key = :rn)
                  AND r.is_active = TRUE
                LIMIT 1
                """
            ),
            {"pid": property_id, "rn": room_number},
        )
    ).mappings().first()

    if not unit:
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtext(:lkey))"),
            {"lkey": f"res:{property_id}:{room_number}"},
        )
        return None

    dorm_root_uuid = unit["parent_unit_id"] or unit["id"]
    if unit["category"] in ("dormitory_hall", "dormitory_bed"):
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtext(:dkey))"),
            {"dkey": f"dorm:{property_id}:{dorm_root_uuid}"},
        )
        if unit["parent_hall_room_number"]:
            await session.execute(
                text("SELECT pg_advisory_xact_lock(hashtext(:hkey))"),
                {"hkey": f"res:{property_id}:{unit['parent_hall_room_number']}"},
            )

    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtext(:lkey))"),
        {"lkey": f"res:{property_id}:{unit['room_number']}"},
    )
    return dict(unit)


async def validate_unit_and_hierarchy_availability(
    session: AsyncSession,
    property_id: str,
    room_number: str,
    check_in: date,
    check_out: date,
    *,
    exclude_reservation_id: str | None = None,
) -> dict | None:
    """
    Lock unit & dormitory hierarchy and raise 409 Conflict if any operational restriction,
    date block, direct reservation overlap, or Dormitory Hall <-> Bed exclusivity conflict exists.
    """
    unit = await acquire_unit_reservation_lock(session, property_id, room_number)
    canonical_rn = unit["room_number"] if unit else room_number

    # Check direct unit operational condition
    if unit:
        unit_status = derive_effective_operational_status(
            unit["occupancy"], unit["housekeeping"], unit["operational_status"]
        )
        if unit_status in RESTRICTING_OPERATIONAL_STATUSES:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"{canonical_rn} is currently marked {unit_status} and cannot accept reservations.",
            )

        # If booking a bed, a hall-level OOO/Maintenance condition or hall date block restricts all its beds
        if unit["category"] == "dormitory_bed" and unit["parent_unit_id"]:
            hall_status = derive_effective_operational_status(
                unit["parent_hall_occupancy"],
                unit["parent_hall_housekeeping"],
                unit["parent_hall_op_status"],
            )
            hall_label = unit["parent_hall_name"] or unit["parent_hall_room_number"] or "Dormitory Hall"
            if hall_status in RESTRICTING_OPERATIONAL_STATUSES:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=f"Cannot book bed {canonical_rn}: parent {hall_label} is currently {hall_status}.",
                )

    # Check scheduled blocks (unit itself OR parent dormitory hall OR child beds when booking whole hall)
    block_targets = [canonical_rn]
    if unit and unit["category"] == "dormitory_bed" and unit["parent_hall_room_number"]:
        block_targets.append(unit["parent_hall_room_number"])

    block_hit = (
        await session.execute(
            text(
                """
                SELECT room_number, block_type, start_date, end_date, reason
                FROM prop.room_blocks
                WHERE property_id = :pid
                  AND room_number = ANY(:targets)
                  AND is_active = TRUE
                  AND block_range && daterange(:ci, :co, '[)')
                LIMIT 1
                """
            ),
            {"pid": property_id, "targets": block_targets, "ci": check_in, "co": check_out},
        )
    ).mappings().first()
    if block_hit:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=(
                f"{canonical_rn} is unavailable because {block_hit['room_number']} is blocked "
                f"({block_hit['block_type']}) from {block_hit['start_date']} to {block_hit['end_date']}: {block_hit['reason']}"
            ),
        )

    excl_clause = "AND id <> CAST(:excl_id AS uuid)" if exclude_reservation_id else ""
    params: dict = {
        "pid": property_id,
        "rn": canonical_rn,
        "ci": check_in,
        "co": check_out,
    }
    if exclude_reservation_id:
        params["excl_id"] = exclude_reservation_id

    # Direct unit reservation overlap
    direct_overlap = (
        await session.execute(
            text(
                f"""
                SELECT code FROM res.reservations
                WHERE property_id = :pid
                  AND room_number = :rn
                  AND booking_status NOT IN ('Cancelled', 'Checked Out', 'No-Show')
                  AND stay_range && daterange(:ci, :co, '[)')
                  {excl_clause}
                LIMIT 1
                """
            ),
            params,
        )
    ).first()
    if direct_overlap:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"{canonical_rn} is already booked ({direct_overlap[0]}) for overlapping dates.",
        )

    if unit and unit["category"] == "dormitory_bed" and unit["parent_hall_room_number"]:
        hall_params = {
            "pid": property_id,
            "hall_rn": unit["parent_hall_room_number"],
            "ci": check_in,
            "co": check_out,
        }
        if exclude_reservation_id:
            hall_params["excl_id"] = exclude_reservation_id
        hall_res = (
            await session.execute(
                text(
                    f"""
                    SELECT code FROM res.reservations
                    WHERE property_id = :pid
                      AND room_number = :hall_rn
                      AND booking_status NOT IN ('Cancelled', 'Checked Out', 'No-Show')
                      AND stay_range && daterange(:ci, :co, '[)')
                      {excl_clause}
                    LIMIT 1
                    """
                ),
                hall_params,
            )
        ).first()
        if hall_res:
            hall_label = unit["parent_hall_name"] or unit["parent_hall_room_number"]
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=(
                    f"Cannot reserve bed {canonical_rn}: parent hall {hall_label} "
                    f"has an exclusive whole-hall reservation ({hall_res[0]}) for overlapping dates."
                ),
            )

    if unit and unit["category"] == "dormitory_hall":
        # Check child beds operational restriction, date block, or reservation overlap
        bed_res = (
            await session.execute(
                text(
                    f"""
                    SELECT r.code, r.room_number
                    FROM res.reservations r
                    JOIN prop.rooms b
                      ON b.property_id = r.property_id
                     AND b.room_number = r.room_number
                    WHERE b.parent_unit_id = :hall_id
                      AND b.is_active = TRUE
                      AND r.booking_status NOT IN ('Cancelled', 'Checked Out', 'No-Show')
                      AND r.stay_range && daterange(:ci, :co, '[)')
                      {excl_clause.replace('id <>', 'r.id <>')}
                    LIMIT 1
                    """
                ),
                {
                    "hall_id": str(unit["id"]),
                    "ci": check_in,
                    "co": check_out,
                    **({"excl_id": exclude_reservation_id} if exclude_reservation_id else {}),
                },
            )
        ).mappings().first()
        if bed_res:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=(
                    f"Cannot reserve whole hall {canonical_rn}: individual bed {bed_res['room_number']} "
                    f"is already booked ({bed_res['code']}) for overlapping dates."
                ),
            )

        bed_block = (
            await session.execute(
                text(
                    """
                    SELECT b.room_number, blk.reason
                    FROM prop.room_blocks blk
                    JOIN prop.rooms b
                      ON b.property_id = blk.property_id
                     AND b.room_number = blk.room_number
                    WHERE b.parent_unit_id = :hall_id
                      AND b.is_active = TRUE
                      AND blk.is_active = TRUE
                      AND blk.block_range && daterange(:ci, :co, '[)')
                    LIMIT 1
                    """
                ),
                {"hall_id": str(unit["id"]), "ci": check_in, "co": check_out},
            )
        ).mappings().first()
        if bed_block:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=(
                    f"Cannot reserve whole hall {canonical_rn}: bed {bed_block['room_number']} "
                    f"has a maintenance/OOO block ({bed_block['reason']})."
                ),
            )

        if check_in <= date.today() < check_out:
            occ_bed = (
                await session.execute(
                    text(
                        """
                        SELECT room_number, occupancy
                        FROM prop.rooms
                        WHERE parent_unit_id = :hall_id
                          AND is_active = TRUE
                          AND occupancy IN ('Occupied', 'Out of Order', 'Maintenance')
                        LIMIT 1
                        """
                    ),
                    {"hall_id": str(unit["id"])},
                )
            ).mappings().first()
            if occ_bed:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=(
                        f"Cannot reserve whole hall {canonical_rn}: bed {occ_bed['room_number']} "
                        f"is currently {occ_bed['occupancy']}."
                    ),
                )

    return unit


def expand_unavailable_dormitory_units(
    units: Iterable[dict],
    directly_blocked_or_reserved: Iterable[str],
    check_in: date,
    check_out: date,
) -> set[str]:
    """
    Propagate unavailability symmetrically for availability search / tape-chart / public engine:
    - If a dormitory_hall is unavailable/OOO/Maintenance/reserved -> all its child dormitory_beds are unavailable.
    - If ANY child dormitory_bed is unavailable/OOO/Maintenance/reserved -> parent dormitory_hall is unavailable
      (while leaving sibling operational unbooked beds available!).
    """
    unit_list = list(units)
    unavailable = set(directly_blocked_or_reserved)
    today = date.today()
    includes_today = check_in <= today < check_out

    by_id: dict[str, dict] = {str(u["id"]): u for u in unit_list}
    beds_by_hall: dict[str, list[dict]] = {}

    for u in unit_list:
        uid = str(u["id"])
        rn = str(u["room_number"])
        op = derive_effective_operational_status(
            u.get("occupancy"), u.get("housekeeping"), u.get("operational_status")
        )
        if op in RESTRICTING_OPERATIONAL_STATUSES or (includes_today and op == "Occupied"):
            unavailable.add(rn)
        if u.get("category") == "dormitory_bed" and u.get("parent_unit_id"):
            beds_by_hall.setdefault(str(u["parent_unit_id"]), []).append(u)

    # Hall restricted or booked -> blocks every child bed
    for hall_id, hall in by_id.items():
        if hall.get("category") != "dormitory_hall":
            continue
        hall_rn = str(hall["room_number"])
        if hall_rn in unavailable:
            for bed in beds_by_hall.get(hall_id, []):
                unavailable.add(str(bed["room_number"]))

    # Any child bed booked / OOO / Maintenance / occupied -> blocks whole-hall booking only (NOT sibling beds)
    for hall_id, beds in beds_by_hall.items():
        hall = by_id.get(hall_id)
        if not hall:
            continue
        if any(str(b["room_number"]) in unavailable for b in beds):
            unavailable.add(str(hall["room_number"]))

    return unavailable
