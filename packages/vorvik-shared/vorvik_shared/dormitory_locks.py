"""R2 Live Room Status Workflow, Transition Validation, Dormitory Hierarchy Locks & Audit Helpers."""

from __future__ import annotations

from datetime import date
from typing import Any, Iterable
from uuid import UUID

from fastapi import HTTPException, status
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log

# Canonical 8 operational room statuses (RFQ R2 Section 1)
VALID_OPERATIONAL_STATUSES = (
    "Available",
    "Reserved",
    "Occupied",
    "Dirty",
    "Cleaning",
    "Inspected",
    "Maintenance",
    "Blocked",
)

RESTRICTING_OPERATIONAL_STATUSES = {"Maintenance", "Blocked", "Out of Order"}

VALID_ROOM_BLOCK_TYPES = ("MAINTENANCE", "OWNER", "OOO")


def normalize_room_block_type(raw: str) -> str:
    """Normalize room block purpose into canonical R4 DB code ('MAINTENANCE', 'OWNER', or 'OOO')."""
    val = (raw or "MAINTENANCE").strip().lower()
    if val in ("owner", "owner use", "owner_use", "owner-use", "personal"):
        return "OWNER"
    if val in ("maintenance", "maint", "repair"):
        return "MAINTENANCE"
    if val in ("ooo", "out of order", "out_of_order", "blocked"):
        return "OOO"
    raise HTTPException(
        status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
        detail=f"Unsupported blockType '{raw}'. Allowed values: MAINTENANCE, OWNER, OOO.",
    )

STANDARD_ALLOWED_TRANSITIONS: dict[str, tuple[str, ...]] = {
    "Available": ("Reserved", "Occupied", "Dirty", "Cleaning", "Inspected", "Maintenance", "Blocked"),
    "Reserved": ("Available", "Occupied", "Dirty", "Maintenance", "Blocked"),
    "Occupied": ("Dirty", "Maintenance", "Blocked"),  # Occupied -> Available is strictly blocked!
    "Dirty": ("Cleaning", "Inspected", "Maintenance", "Blocked"),
    "Cleaning": ("Dirty", "Inspected", "Maintenance", "Blocked"),
    "Inspected": ("Available", "Reserved", "Occupied", "Dirty", "Cleaning", "Maintenance", "Blocked"),
    "Maintenance": ("Dirty", "Cleaning", "Inspected", "Blocked"),
    "Blocked": ("Available", "Dirty", "Cleaning", "Inspected", "Maintenance"),
}


def operational_status_to_flags(status_value: str) -> tuple[str, str, str]:
    """Normalize any R2 operational status (and legacy aliases) into (operational_status, occupancy, housekeeping)."""
    raw = (status_value or "Available").strip()
    lowered = raw.lower()
    if lowered in ("available", "ready"):
        return ("Available", "Available", "Inspected")
    if lowered in ("reserved", "booked"):
        return ("Reserved", "Reserved", "Inspected")
    if lowered in ("occupied", "in-house", "in_house"):
        return ("Occupied", "Occupied", "Clean")
    if lowered in ("dirty", "checkout"):
        return ("Dirty", "Available", "Dirty")
    if lowered in ("cleaning", "housekeeping", "cleaning / housekeeping"):
        return ("Cleaning", "Available", "Cleaning")
    if lowered in ("inspected",):
        return ("Inspected", "Available", "Inspected")
    if lowered in ("maintenance", "under maintenance"):
        return ("Maintenance", "Maintenance", "Maintenance")
    if lowered in ("blocked", "out of order", "out_of_order", "ooo"):
        return ("Blocked", "Blocked", "Maintenance")
    raise HTTPException(
        status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
        detail=(
            f"Unsupported room status '{raw}'. Allowed values: "
            + ", ".join(VALID_OPERATIONAL_STATUSES)
        ),
    )


def derive_effective_operational_status(
    occupancy: str | None,
    housekeeping: str | None,
    operational_status: str | None = None,
) -> str:
    """Resolve authoritative unit operational condition across all 8 canonical R2 statuses."""
    occ = (occupancy or "").strip()
    hk = (housekeeping or "").strip()
    op = (operational_status or "").strip()
    if occ in ("Blocked", "Out of Order") or op in ("Blocked", "Out of Order"):
        return "Blocked"
    if occ == "Maintenance" or op == "Maintenance" or hk == "Maintenance":
        return "Maintenance"
    if occ == "Occupied" or op == "Occupied":
        return "Occupied"
    if op == "Reserved" or occ == "Reserved":
        return "Reserved"
    if op == "Dirty" or hk == "Dirty":
        return "Dirty"
    if op == "Cleaning" or hk == "Cleaning":
        return "Cleaning"
    if op == "Inspected":
        return "Inspected"
    return "Available"


def apply_parent_hall_operational_restriction(
    unit_op_status: str,
    parent_hall_op_status: str | None,
) -> str:
    """Propagate parent Dormitory Hall Blocked / Maintenance restrictions down to child beds."""
    if parent_hall_op_status in ("Blocked", "Out of Order"):
        return "Blocked"
    if parent_hall_op_status == "Maintenance" and unit_op_status not in ("Blocked", "Out of Order"):
        return "Maintenance"
    return unit_op_status


def _has_any_permission(ctx: Any, perms: tuple[str, ...]) -> bool:
    if hasattr(ctx, "has_permission"):
        return any(ctx.has_permission(p) for p in perms)
    user_perms = set(getattr(ctx, "permissions", ()) or ())
    return "*" in user_perms or any(p in user_perms for p in perms)


def validate_room_status_transition(
    ctx: Any,
    previous_status: str,
    next_status: str,
    reason: str = "",
    *,
    category: str = "standard_room",
    unit_label: str = "Room",
    parent_hall_status: str | None = None,
    parent_hall_label: str | None = None,
) -> bool:
    """
    Validate status transition rules and RBAC permissions (backend enforcement).
    Returns True if the transition required a supervisor override.
    """
    prev = derive_effective_operational_status(None, None, previous_status) if previous_status not in VALID_OPERATIONAL_STATUSES else previous_status
    nxt, _, _ = operational_status_to_flags(next_status)
    clean_reason = (reason or "").strip()

    # 1. Parent dormitory hall restriction check on child beds
    if category == "dormitory_bed" and parent_hall_status in ("Blocked", "Maintenance", "Out of Order"):
        if nxt not in ("Blocked", "Maintenance"):
            hall_name = parent_hall_label or "parent dormitory hall"
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Cannot mark {unit_label} as {nxt} while {hall_name} is {parent_hall_status}. Return the hall to service first.",
            )

    if prev == nxt:
        return False

    # 2. Hard invariant: an Occupied room cannot be marked Available (or Reserved/Inspected/Cleaning) directly
    if prev == "Occupied":
        if nxt in ("Available", "Reserved", "Inspected", "Cleaning"):
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=(
                    f"{unit_label} is currently Occupied. An occupied room must not be marked {nxt} "
                    "directly — complete Guest Check-Out first."
                ),
            )
        if nxt == "Dirty":
            if not _has_any_permission(ctx, ("rooms:manage", "operations:manage", "operations:front_desk")):
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail="Front Desk or Management permission is required to check out / mark an Occupied unit Dirty.",
                )
            return False
        # Occupied -> Maintenance / Blocked (maintenance emergency) requires supervisor override + written reason
        if not _has_any_permission(ctx, ("rooms:manage", "operations:manage", "frontdesk:override_dirty")):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Supervisor permission is required to place an Occupied room into Maintenance or Blocked.",
            )
        if not clean_reason:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail="A written reason is required to place an Occupied unit into Maintenance or Blocked.",
            )
        return True

    # 3. Role-specific transition authorization
    can_manage = _has_any_permission(ctx, ("rooms:manage", "operations:manage"))
    can_front_desk = can_manage or _has_any_permission(ctx, ("operations:front_desk",))
    can_housekeeping = can_manage or _has_any_permission(ctx, ("operations:housekeeping",))
    can_override = can_manage or _has_any_permission(ctx, ("frontdesk:override_dirty",))

    # Release Inspected -> Available restricted to authorized Front Desk / Manager / Supervisor
    if prev == "Inspected" and nxt == "Available":
        if not can_front_desk:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Only authorized Front Desk or Management personnel can release an Inspected room to Available.",
            )
        return False

    # Reserved transitions (Front Desk / Reservations / Management)
    if nxt == "Reserved" or prev == "Reserved":
        if nxt in ("Blocked", "Maintenance") and prev == "Reserved":
            if not can_override:
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail="Supervisor permission is required to restrict a Reserved room.",
                )
            if not clean_reason:
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                    detail="Provide a reason when restricting a Reserved room.",
                )
            return True
        if not (can_front_desk or _has_any_permission(ctx, ("reservations:write",))):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Reservation or Front Desk permission is required to update Reserved status.",
            )
        return False

    # Blocked transitions
    if nxt == "Blocked" or prev == "Blocked":
        if not can_front_desk:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Only Front Desk or Management personnel can block or unblock rooms.",
            )
        return False

    # Maintenance transitions
    if nxt == "Maintenance":
        if not (can_housekeeping or can_front_desk):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Insufficient permission to place a room under Maintenance.",
            )
        return False

    if prev == "Maintenance":
        if nxt in ("Dirty", "Cleaning", "Inspected"):
            if not can_housekeeping:
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail="Housekeeping, Maintenance, or Management permission is required to clear Maintenance.",
                )
            return False
        # Maintenance -> Available (skipping Inspected) is a supervisor override
        if nxt == "Available":
            if not can_override:
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail="Cannot skip inspection from Maintenance directly to Available; move to Inspected first or use supervisor override.",
                )
            if not clean_reason:
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                    detail="A written override reason is required to release Maintenance directly to Available.",
                )
            return True

    # Standard housekeeping transitions: Dirty -> Cleaning -> Inspected (and flagging Dirty/Cleaning)
    if nxt in ("Dirty", "Cleaning", "Inspected"):
        if not can_housekeeping:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Housekeeping or Management permission is required to set status to {nxt}.",
            )
        if nxt == "Inspected" and prev == "Dirty" and not clean_reason and not can_override:
            # Allow Housekeeping to inspect directly if they pass a note, or warn if completely skipped?
            # Actually Housekeeping can mark Dirty -> Cleaning -> Inspected or inspect with reason.
            pass
        return False

    # Supervisor shortcut overrides (e.g. Dirty -> Available, Cleaning -> Available)
    if nxt == "Available" and prev in ("Dirty", "Cleaning"):
        if not can_override:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Cannot release {prev} room directly to Available. Complete Cleaning → Inspected first (or Manager override required).",
            )
        if not clean_reason:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=f"A written override reason is required to move a {prev} room directly to Available.",
            )
        return True

    if nxt not in STANDARD_ALLOWED_TRANSITIONS.get(prev, ()):
        if not can_override:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Transition {prev} → {nxt} is not permitted for your role.",
            )
        if not clean_reason:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=f"Provide a written reason for supervisor override {prev} → {nxt}.",
            )
        return True

    return False


async def record_room_status_change(
    session: AsyncSession,
    *,
    organization_id: str | UUID,
    property_id: str | UUID | None,
    room_id: str | UUID,
    room_number: str,
    actor_id: str | UUID | None,
    actor_email: str = "",
    actor_name: str = "",
    actor_role: str = "",
    previous_state: str,
    new_state: str,
    reason: str = "",
    source: str = "manual",
    ip_address: str = "",
) -> None:
    """Persist R2 room status audit entry across prop.room_status_history and iam.audit_logs."""
    await session.execute(
        text(
            """
            INSERT INTO prop.room_status_history (
                organization_id, property_id, room_id, actor_id,
                actor_email, actor_name, actor_role,
                previous_state, new_state, reason, source
            )
            VALUES (
                :org, :pid, :rid, :actor,
                :aemail, :aname, :arole,
                :prev_s, :new_s, :reason, :src
            )
            """
        ),
        {
            "org": str(organization_id),
            "pid": str(property_id) if property_id else None,
            "rid": str(room_id),
            "actor": str(actor_id) if actor_id else None,
            "aemail": actor_email or "",
            "aname": actor_name or actor_email or "",
            "arole": actor_role or "",
            "prev_s": previous_state,
            "new_s": new_state,
            "reason": (reason or "").strip(),
            "src": source or "manual",
        },
    )
    await record_audit_log(
        session,
        organization_id=str(organization_id),
        actor_id=str(actor_id) if actor_id else None,
        actor_email=actor_email,
        actor_role=actor_role,
        property_id=str(property_id) if property_id else None,
        action="room.status_changed",
        entity_ref=room_number,
        metadata={
            "roomId": str(room_id),
            "previousStatus": previous_state,
            "newStatus": new_state,
            "source": source,
        },
        reason=(reason or "").strip(),
        ip_address=ip_address,
    )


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

        # If booking a bed, a hall-level Blocked/Maintenance condition or hall date block restricts all its beds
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
                    f"Bed {canonical_rn} is unavailable: exclusive whole-hall booking "
                    f"{hall_res[0]} covers {hall_label} for overlapping dates."
                ),
            )

    # Booking whole dormitory hall -> reject if ANY child bed has overlapping reservation or block
    if unit and unit["category"] == "dormitory_hall":
        bed_res_params = {"hall_id": str(unit["id"]), "ci": check_in, "co": check_out}
        if exclude_reservation_id:
            bed_res_params["excl_id"] = exclude_reservation_id
        bed_res = (
            await session.execute(
                text(
                    f"""
                    SELECT r.code, r.room_number
                    FROM res.reservations r
                    JOIN prop.rooms b ON b.property_id = r.property_id AND b.room_number = r.room_number
                    WHERE b.parent_unit_id = :hall_id
                      AND b.is_active = TRUE
                      AND r.booking_status NOT IN ('Cancelled', 'Checked Out', 'No-Show')
                      AND r.stay_range && daterange(:ci, :co, '[)')
                      {excl_clause}
                    LIMIT 1
                    """
                ),
                bed_res_params,
            )
        ).mappings().first()
        if bed_res:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=(
                    f"Cannot book entire {canonical_rn}: individual bed {bed_res['room_number']} "
                    f"already has reservation {bed_res['code']} during these dates."
                ),
            )

        bed_block = (
            await session.execute(
                text(
                    """
                    SELECT b.room_number, blk.reason
                    FROM prop.room_blocks blk
                    JOIN prop.rooms b ON b.property_id = blk.property_id AND b.room_number = blk.room_number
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
                detail=f"Cannot book entire {canonical_rn}: bed {bed_block['room_number']} is blocked ({bed_block['reason']}).",
            )

        restricted_bed = (
            await session.execute(
                text(
                    """
                    SELECT room_number, occupancy, operational_status
                    FROM prop.rooms
                    WHERE parent_unit_id = :hall_id AND is_active = TRUE
                      AND (
                          occupancy IN ('Occupied', 'Out of Order', 'Maintenance', 'Blocked')
                          OR operational_status IN ('Occupied', 'Out of Order', 'Maintenance', 'Blocked')
                      )
                    LIMIT 1
                    """
                ),
                {"hall_id": str(unit["id"])},
            )
        ).mappings().first()
        if restricted_bed and check_in <= date.today():
            st = restricted_bed["operational_status"] or restricted_bed["occupancy"]
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Cannot reserve whole hall {canonical_rn} starting today: bed {restricted_bed['room_number']} is currently {st}.",
            )

    return unit


def expand_unavailable_dormitory_units(
    units: Iterable[dict],
    directly_blocked_or_booked: Iterable[str],
    check_in: date,
    check_out: date,
) -> set[str]:
    """
    Given active room/dorm/bed dicts (`id`, `room_number`, `category`, `parent_unit_id`, `occupancy`,
    `housekeeping`, `operational_status`) and directly unavailable unit numbers for `[check_in, check_out)`,
    compute the full set of unit numbers that cannot be reserved for that date window.
    """
    unavailable = set(directly_blocked_or_booked)
    by_id: dict[str, dict] = {}
    children_by_hall: dict[str, list[dict]] = {}
    today = date.today()

    for u in units:
        uid = str(u["id"])
        by_id[uid] = u
        if u.get("category") == "dormitory_bed" and u.get("parent_unit_id"):
            children_by_hall.setdefault(str(u["parent_unit_id"]), []).append(u)

        op = derive_effective_operational_status(
            u.get("occupancy"), u.get("housekeeping"), u.get("operational_status")
        )
        if op in RESTRICTING_OPERATIONAL_STATUSES:
            unavailable.add(u["room_number"])

    # If whole hall is unavailable (reserved, blocked, or Maintenance/Blocked), all its beds are unavailable
    for uid, u in by_id.items():
        if u.get("category") == "dormitory_hall" and u["room_number"] in unavailable:
            for child in children_by_hall.get(uid, []):
                unavailable.add(child["room_number"])

    # If any child bed is booked/blocked (or Occupied when check_in <= today), the entire hall cannot be exclusively booked
    for hall_id, children in children_by_hall.items():
        hall = by_id.get(hall_id)
        if not hall:
            continue
        for child in children:
            child_op = derive_effective_operational_status(
                child.get("occupancy"), child.get("housekeeping"), child.get("operational_status")
            )
            if child["room_number"] in unavailable or (child_op == "Occupied" and check_in <= today):
                unavailable.add(hall["room_number"])
                break

    return unavailable


async def validate_and_lock_room_block_window(
    session: AsyncSession,
    property_id: str,
    room_number: str,
    start_date: date,
    end_date: date,
    reason: str,
    *,
    exclude_block_id: str | None = None,
) -> dict:
    """
    Validate reason/dates, lock unit & dormitory hierarchy, and prevent overlaps with active reservations
    or existing active room blocks (across individual units, Dormitory Halls, and Dormitory Beds).
    """
    clean_reason = (reason or "").strip()
    if len(clean_reason) < 2:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="A written reason (minimum 2 characters) is required when blocking a room.",
        )
    if end_date <= start_date:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="endDate must be strictly after startDate.",
        )

    unit = await acquire_unit_reservation_lock(session, property_id, room_number)
    if not unit:
        raise HTTPException(status_code=404, detail=f"Accommodation unit '{room_number}' not found in property.")

    canonical_rn = unit["room_number"]

    # 1. Check active reservations on unit itself, parent hall (if bed), or any child beds (if hall)
    res_targets = [canonical_rn]
    if unit["category"] == "dormitory_bed" and unit.get("parent_hall_room_number"):
        res_targets.append(unit["parent_hall_room_number"])

    direct_res = (
        await session.execute(
            text(
                """
                SELECT r.code, r.guest_name, r.room_number, r.dates_full
                FROM res.reservations r
                WHERE r.property_id = :pid
                  AND r.booking_status NOT IN ('Cancelled', 'Checked Out', 'No-Show')
                  AND r.stay_range && daterange(:sd, :ed, '[)')
                  AND (
                      r.room_number = ANY(:targets)
                      OR (
                          :is_hall = TRUE AND r.room_number IN (
                              SELECT b.room_number FROM prop.rooms b
                              WHERE b.parent_unit_id = :unit_id AND b.is_active = TRUE
                          )
                      )
                  )
                LIMIT 1
                """
            ),
            {
                "pid": property_id,
                "targets": res_targets,
                "is_hall": unit["category"] == "dormitory_hall",
                "unit_id": str(unit["id"]),
                "sd": start_date,
                "ed": end_date,
            },
        )
    ).mappings().first()
    if direct_res:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=(
                f"Cannot block {canonical_rn} ({start_date} → {end_date}): "
                f"active reservation {direct_res['code']} ({direct_res['guest_name']} in {direct_res['room_number']}, "
                f"{direct_res['dates_full']}) overlaps. Move or cancel reservation first."
            ),
        )

    # 2. Check active overlapping blocks on unit itself, parent hall (if bed), or child beds (if hall)
    excl_blk_clause = "AND blk.id <> CAST(:excl_blk AS uuid)" if exclude_block_id else ""
    blk_params: dict[str, Any] = {
        "pid": property_id,
        "targets": res_targets,
        "is_hall": unit["category"] == "dormitory_hall",
        "unit_id": str(unit["id"]),
        "sd": start_date,
        "ed": end_date,
    }
    if exclude_block_id:
        blk_params["excl_blk"] = exclude_block_id

    blk_overlap = (
        await session.execute(
            text(
                f"""
                SELECT blk.id, blk.room_number, blk.block_type, blk.start_date, blk.end_date, blk.reason
                FROM prop.room_blocks blk
                WHERE blk.property_id = :pid
                  AND blk.is_active = TRUE
                  AND blk.block_range && daterange(:sd, :ed, '[)')
                  {excl_blk_clause}
                  AND (
                      blk.room_number = ANY(:targets)
                      OR (
                          :is_hall = TRUE AND blk.room_number IN (
                              SELECT b.room_number FROM prop.rooms b
                              WHERE b.parent_unit_id = :unit_id AND b.is_active = TRUE
                          )
                      )
                  )
                LIMIT 1
                """
            ),
            blk_params,
        )
    ).mappings().first()
    if blk_overlap:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=(
                f"{canonical_rn} already has an overlapping {blk_overlap['block_type']} block "
                f"on {blk_overlap['room_number']} ({blk_overlap['start_date']} → {blk_overlap['end_date']}): "
                f"{blk_overlap['reason']}"
            ),
        )

    return unit
