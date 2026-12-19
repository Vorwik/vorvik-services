"""Phase 11C + Phase 24 (B5) Router (hosted in reservation-service):
- Same-day Day-Use Rooms
- Enterprise Master Group & Bulk Bookings (Standard Rooms, Whole Dormitory Halls, Dorm Beds & Villas)
- Master Folio Routing (Consolidated / Split / Hybrid), Editable Rooming Lists, Bulk Check-In / Check-Out / Cancel & Master Settlement
- Reservation Reinstate & Accompanying Guests
"""

from __future__ import annotations

import json
import secrets
from datetime import date, timedelta
from decimal import Decimal
from typing import Any, Literal
from uuid import uuid4

from fastapi import APIRouter, Body, Depends, HTTPException, Query, Request, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.database import get_db_session, set_tenant_rls_context
from vorvik_shared.dormitory_locks import (
    RESTRICTING_OPERATIONAL_STATUSES,
    acquire_unit_reservation_lock,
    derive_effective_operational_status,
    expand_unavailable_dormitory_units,
    validate_unit_and_hierarchy_availability,
)
from vorvik_shared.phase11cd_schema import ensure_phase11cd_schema
from vorvik_shared.phase12a_schema import ensure_phase12a_schema
from vorvik_shared.phase12c_schema import ensure_phase12c_schema
from vorvik_shared.phase16_r1_schema import ensure_phase16_r1_schema
from vorvik_shared.phase23_b4_schema import ensure_phase23_b4_schema
from vorvik_shared.phase24_b5_schema import ensure_phase24_b5_schema
from vorvik_shared.pricing import PackageRule, PromoRule, RatePlanRule, calculate_stay_quote
from vorvik_shared.security import TenantContext, require_permission, resolve_org_property_scoped

router = APIRouter(tags=["group-dayuse"])


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    return forwarded or (request.client.host if request.client else "unknown")


def _d(val: Any, default: str = "0.00") -> Decimal:
    return Decimal(str(val if val is not None else default)).quantize(Decimal("0.01"))


# ---------------------------------------------------------------------------
# Request Schemas
# ---------------------------------------------------------------------------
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
    email: str = Field(default="", max_length=255)
    phone: str = Field(default="", max_length=64)
    roomNumber: str = Field(min_length=1, max_length=32)
    roomType: str = Field(default="Deluxe", max_length=80)
    nightlyRate: float = Field(default=0.0, ge=0)
    adults: int = Field(default=2, ge=1, le=30)
    children: int = Field(default=0, ge=0, le=30)
    specialRequests: str = Field(default="", max_length=400)


class GroupBookingCreateRequest(BaseModel):
    propertyId: str | None = None
    groupName: str = Field(min_length=2, max_length=160)
    eventType: str = Field(default="Event", max_length=48)
    companyName: str = Field(default="", max_length=160)
    leadGuestName: str = Field(default="", max_length=160)
    leadEmail: str = Field(default="group@guest.local", max_length=255)
    leadPhone: str = Field(default="", max_length=64)
    checkInDate: str
    checkOutDate: str
    cutoffDate: str | None = None
    status: Literal["Confirmed", "Tentative"] = "Confirmed"
    billingMode: Literal["master_consolidated", "split_per_room", "hybrid_master_rooms"] = "master_consolidated"
    rateMode: Literal["custom", "dynamic"] = "custom"
    packageCode: str = Field(default="", max_length=32)
    promoCode: str = Field(default="", max_length=32)
    groupDiscountPct: float = Field(default=0.0, ge=0.0, le=90.0)
    notes: str = Field(default="", max_length=1000)
    rooms: list[GroupRoomEntry] = Field(min_length=1, max_length=80)


class GroupMasterPatchRequest(BaseModel):
    groupName: str | None = Field(default=None, min_length=2, max_length=160)
    eventType: str | None = Field(default=None, max_length=48)
    companyName: str | None = Field(default=None, max_length=160)
    leadGuestName: str | None = Field(default=None, max_length=160)
    leadEmail: str | None = Field(default=None, max_length=255)
    leadPhone: str | None = Field(default=None, max_length=64)
    cutoffDate: str | None = None
    status: Literal["Confirmed", "Tentative"] | None = None
    notes: str | None = Field(default=None, max_length=1000)


class GroupRoomingItemPatch(BaseModel):
    code: str = Field(min_length=3, max_length=32)
    guestName: str = Field(min_length=2, max_length=160)
    email: str = Field(default="", max_length=255)
    phone: str = Field(default="", max_length=64)
    adults: int = Field(default=2, ge=1, le=30)
    children: int = Field(default=0, ge=0, le=30)
    specialRequests: str = Field(default="", max_length=400)


class GroupRoomingPatchRequest(BaseModel):
    updates: list[GroupRoomingItemPatch] = Field(min_length=1, max_length=80)


class GroupAddRoomsRequest(BaseModel):
    rooms: list[GroupRoomEntry] = Field(min_length=1, max_length=50)


class GroupCheckInRequest(BaseModel):
    reservationCodes: list[str] = Field(default_factory=list)


class GroupCheckOutRequest(BaseModel):
    force: bool = False
    reason: str = Field(default="", max_length=400)


class GroupCancelRequest(BaseModel):
    targetStatus: Literal["Cancelled", "No-Show"] = "Cancelled"
    reason: str = Field(min_length=4, max_length=500)


class GroupPaymentRequest(BaseModel):
    amount: float = Field(gt=0)
    method: str = Field(default="Bank Transfer", max_length=64)
    referenceNo: str = Field(default="", max_length=120)
    notes: str = Field(default="", max_length=400)


class ReinstateRequest(BaseModel):
    reason: str = Field(min_length=4, max_length=500)


async def _resolve_org_property(
    session: AsyncSession, ctx: TenantContext, property_id: str | None
) -> dict[str, Any]:
    return await resolve_org_property_scoped(
        session,
        ctx,
        property_id,
        columns="id, name, currency_code, tax_mode, tax_rate_pct, service_charge_pct",
    )


async def _find_conflicting_rooms(
    session: AsyncSession,
    org_id: str,
    prop_id: str,
    room_numbers: list[str],
    check_in: date,
    check_out: date,
) -> list[str]:
    """Return unit numbers that are occupied, reserved, blocked, Out-of-Order, or locked by Dormitory Hall <-> Bed rules."""
    cleaned = [r.strip() for r in room_numbers if r.strip()]
    if not cleaned:
        return []

    res_rows = (
        await session.execute(
            text(
                """
                SELECT DISTINCT room_number FROM res.reservations
                WHERE property_id = :pid
                  AND booking_status NOT IN ('Cancelled', 'Checked Out', 'No-Show')
                  AND stay_range && daterange(:ci, :co, '[)')
                UNION
                SELECT DISTINCT room_number FROM prop.room_blocks
                WHERE property_id = :pid
                  AND is_active = TRUE
                  AND block_range && daterange(:ci, :co, '[)')
                """
            ),
            {"pid": prop_id, "ci": check_in, "co": check_out},
        )
    ).all()
    direct_blocked = {str(r[0]) for r in res_rows if r[0]}

    room_rows = (
        await session.execute(
            text(
                """
                SELECT id, room_number, category, parent_unit_id, occupancy, housekeeping, operational_status
                FROM prop.rooms
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()

    expanded = expand_unavailable_dormitory_units(room_rows, direct_blocked, check_in, check_out)
    return sorted(set(cleaned) & expanded)


async def _load_group_pricing_inputs(
    session: AsyncSession,
    org_id: str,
    prop_id: str,
    check_in: date,
    check_out: date,
    package_code: str,
    promo_code: str,
) -> tuple[list[RatePlanRule], PromoRule | None, PackageRule | None, dict[str, dict[str, Any]]]:
    """Load property room-type catalog, B4 rate plans, optional package & promo code."""
    rm_rt_rows = (
        await session.execute(
            text(
                """
                SELECT r.id AS room_uuid, r.room_number, r.room_key, r.room_type, r.room_type_id,
                       r.category, r.parent_unit_id, r.unit_name,
                       r.base_rate_override,
                       rt.base_rate AS rt_base_rate,
                       COALESCE(rt.min_rate_floor, 0) AS min_rate_floor,
                       COALESCE(rt.max_rate_ceiling, 100000) AS max_rate_ceiling,
                       COALESCE(rt.base_occupancy, 2) AS base_occupancy,
                       COALESCE(rt.extra_adult_rate, 0) AS extra_adult_rate,
                       COALESCE(rt.extra_child_rate, 0) AS extra_child_rate
                FROM prop.rooms r
                LEFT JOIN prop.room_types rt ON rt.id = r.room_type_id
                WHERE r.organization_id = :org AND r.property_id = :pid AND r.is_active = TRUE
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()

    unit_catalog: dict[str, dict[str, Any]] = {}
    for rm in rm_rt_rows:
        unit_catalog[str(rm["room_number"])] = dict(rm)
        if rm.get("room_key"):
            unit_catalog[str(rm["room_key"])] = dict(rm)

    rp_rows = (
        await session.execute(
            text(
                """
                SELECT id, room_type_id, name, start_date, end_date, days_of_week,
                       modifier_type, modifier_value, min_nights,
                       max_nights, priority,
                       COALESCE(rule_type, 'season') AS rule_type,
                       advance_min_days, advance_max_days,
                       COALESCE(is_stackable, FALSE) AS is_stackable
                FROM prop.rate_plans
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                ORDER BY priority DESC
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()

    rate_plans = [
        RatePlanRule(
            id=str(rp["id"]),
            name=rp["name"],
            room_type_id=str(rp["room_type_id"]) if rp.get("room_type_id") else None,
            start_date=rp["start_date"],
            end_date=rp["end_date"],
            days_of_week=list(rp["days_of_week"] or []),
            modifier_type=rp["modifier_type"],
            modifier_value=Decimal(str(rp["modifier_value"])),
            min_nights=int(rp.get("min_nights") or 1),
            max_nights=int(rp["max_nights"]) if rp.get("max_nights") is not None else None,
            priority=int(rp.get("priority") or 10),
            rule_type=rp.get("rule_type") or "season",
            advance_min_days=int(rp["advance_min_days"]) if rp.get("advance_min_days") is not None else None,
            advance_max_days=int(rp["advance_max_days"]) if rp.get("advance_max_days") is not None else None,
            is_stackable=bool(rp.get("is_stackable", False)),
        )
        for rp in rp_rows
    ]

    promo_rule: PromoRule | None = None
    pc_clean = (promo_code or "").strip().upper()
    if pc_clean:
        pr = (
            await session.execute(
                text(
                    """
                    SELECT code, discount_type, discount_value, valid_from, valid_to,
                           max_uses, current_uses, is_active,
                           COALESCE(min_nights, 1) AS min_nights,
                           COALESCE(min_subtotal, 0) AS min_subtotal
                    FROM prop.promo_codes
                    WHERE organization_id = :org AND property_id = :pid AND UPPER(code) = :c
                    LIMIT 1
                    """
                ),
                {"org": org_id, "pid": prop_id, "c": pc_clean},
            )
        ).mappings().first()
        if pr and pr["is_active"]:
            promo_rule = PromoRule(
                code=pr["code"],
                discount_type=pr["discount_type"],
                discount_value=Decimal(str(pr["discount_value"])),
                valid_from=pr["valid_from"],
                valid_to=pr["valid_to"],
                max_uses=pr["max_uses"],
                current_uses=int(pr["current_uses"] or 0),
                is_active=bool(pr["is_active"]),
                min_nights=int(pr.get("min_nights") or 1),
                min_subtotal=Decimal(str(pr.get("min_subtotal") or 0)),
            )

    pkg_rule: PackageRule | None = None
    pkg_clean = (package_code or "").strip().upper()
    if pkg_clean:
        pk = (
            await session.execute(
                text(
                    """
                    SELECT code, name, pricing_mode, adult_price, child_price, flat_price,
                           discount_pct, min_nights, valid_from, valid_to, room_type_id
                    FROM prop.packages
                    WHERE organization_id = :org AND property_id = :pid
                      AND UPPER(code) = :c AND is_active = TRUE
                    LIMIT 1
                    """
                ),
                {"org": org_id, "pid": prop_id, "c": pkg_clean},
            )
        ).mappings().first()
        if pk:
            pkg_rule = PackageRule(
                code=pk["code"],
                name=pk["name"],
                pricing_mode=pk["pricing_mode"] or "per_person_per_night",
                adult_price=Decimal(str(pk["adult_price"] or 0)),
                child_price=Decimal(str(pk["child_price"] or 0)),
                flat_price=Decimal(str(pk["flat_price"] or 0)),
                discount_pct=Decimal(str(pk["discount_pct"] or 0)),
                min_nights=int(pk["min_nights"] or 1),
                valid_from=pk["valid_from"],
                valid_to=pk["valid_to"],
                room_type_id=str(pk["room_type_id"]) if pk["room_type_id"] else None,
            )

    return rate_plans, promo_rule, pkg_rule, unit_catalog


async def _create_group_unit_reservation(
    session: AsyncSession,
    *,
    org_id: str,
    prop: dict[str, Any],
    group_id: str,
    group_code: str,
    group_name: str,
    lead_email: str,
    lead_phone: str,
    check_in: date,
    check_out: date,
    nights: int,
    billing_mode: str,
    master_folio_id: str | None,
    master_folio_code: str,
    rate_mode: str,
    group_discount_pct: float,
    pkg_rule: PackageRule | None,
    promo_rule: PromoRule | None,
    rate_plans: list[RatePlanRule],
    unit_catalog: dict[str, dict[str, Any]],
    rm: GroupRoomEntry,
    actor_email: str,
) -> dict[str, Any]:
    """Create one child reservation inside a Master Group and route folio charges per billingMode."""
    prop_id = str(prop["id"])
    curr = str(prop.get("currency_code") or "USD")[:3]
    dshort = f"{check_in.strftime('%b %d')} – {check_out.strftime('%b %d')}"
    dfull = f"{check_in.isoformat()} to {check_out.isoformat()}"

    rm_num = rm.roomNumber.strip()
    meta = unit_catalog.get(rm_num, {})
    resolved_rm_num = str(meta.get("room_number") or rm_num)
    resolved_rt_id = str(meta["room_type_id"]) if meta.get("room_type_id") else None
    resolved_rt_name = str(meta.get("room_type") or rm.roomType or "Deluxe Room")
    resolved_cat = str(meta.get("category") or "standard_room")

    unit_base_rate = _d(rm.nightlyRate) if rm.nightlyRate > 0 else _d(
        meta.get("base_rate_override") if meta.get("base_rate_override") is not None else meta.get("rt_base_rate") or 120
    )
    disc_factor = Decimal("1.00") - (Decimal(str(group_discount_pct or 0)) / Decimal("100"))
    date_overrides: dict[date, Decimal] | None = None
    if rate_mode == "custom" or rm.nightlyRate > 0:
        discounted_rate = (unit_base_rate * disc_factor).quantize(Decimal("0.01"))
        date_overrides = {check_in + timedelta(days=i): discounted_rate for i in range(nights)}
        quote_plans: list[RatePlanRule] = []
    else:
        discounted_rate = (unit_base_rate * disc_factor).quantize(Decimal("0.01"))
        if group_discount_pct > 0:
            date_overrides = None
        quote_plans = rate_plans
        unit_base_rate = discounted_rate

    quote = calculate_stay_quote(
        base_rate=unit_base_rate,
        check_in=check_in,
        check_out=check_out,
        room_type_id=resolved_rt_id,
        rate_plans=quote_plans,
        promo=promo_rule,
        tax_rate_pct=Decimal(str(prop.get("tax_rate_pct") or 0)),
        service_charge_pct=Decimal(str(prop.get("service_charge_pct") or 0)),
        tax_mode=str(prop.get("tax_mode") or "exclusive"),
        date_overrides=date_overrides,
        rate_floor=Decimal(str(meta.get("min_rate_floor") or 0)),
        rate_ceiling=Decimal(str(meta.get("max_rate_ceiling") or 100000)),
        adults=rm.adults,
        children=rm.children,
        base_occupancy=int(meta.get("base_occupancy") or 2),
        extra_adult_rate=Decimal(str(meta.get("extra_adult_rate") or 0)),
        extra_child_rate=Decimal(str(meta.get("extra_child_rate") or 0)),
        package=pkg_rule,
    )

    avg_nightly = (quote.room_only_subtotal / Decimal(nights)).quantize(Decimal("0.01"))
    rid = str(uuid4())
    code = f"VRV-{secrets.token_hex(3).upper()}"
    guest_clean = rm.guestName.strip()
    display_guest = f"{guest_clean} ({group_name.strip()})"[:155]
    unit_email = (rm.email or lead_email or "group@guest.local").strip()
    unit_phone = (rm.phone or lead_phone or "").strip()
    guests_lbl = f"Group · {group_name.strip()}"[:60]

    try:
        await session.execute(
            text(
                """
                INSERT INTO res.reservations (
                    id, organization_id, property_id, room_type_id, code, guest_name, guests_label,
                    adults, children, email, phone, room_number, room_type, check_in_date, check_out_date,
                    dates_short, dates_full, nights, nightly_rate, subtotal_amount,
                    discount_amount, promo_code, service_charge_amount, tax_amount,
                    total_amount, paid_amount, currency, special_requests,
                    channel, payment_status, booking_status, overview_status,
                    stay_type, group_code, group_id,
                    package_code, package_amount, occupancy_surcharge_amount
                )
                VALUES (
                    :id, :org, :pid, :rt_id, :code, :gn, :gl,
                    :ad, :ch_cnt, :em, :ph, :rm, :rt, :ci, :co,
                    :ds, :df, :n, :rate, :sub,
                    :disc, :promo, :svc, :tx,
                    :tot, 0, :curr, :req,
                    'Group', :pay_status, 'Confirmed', 'Arriving',
                    'overnight', :gc, :gid,
                    :pkg_c, :pkg_a, :occ_a
                )
                """
            ),
            {
                "id": rid,
                "org": org_id,
                "pid": prop_id,
                "rt_id": resolved_rt_id,
                "code": code,
                "gn": display_guest,
                "gl": guests_lbl,
                "ad": rm.adults,
                "ch_cnt": rm.children,
                "em": unit_email,
                "ph": unit_phone,
                "rm": resolved_rm_num,
                "rt": resolved_rt_name,
                "ci": check_in,
                "co": check_out,
                "ds": dshort[:32],
                "df": dfull[:32],
                "n": nights,
                "rate": avg_nightly,
                "sub": quote.room_subtotal,
                "disc": quote.discount_amount,
                "promo": quote.promo_applied,
                "svc": quote.service_charge_amount,
                "tx": quote.tax_amount,
                "tot": quote.total_amount,
                "curr": curr,
                "req": rm.specialRequests.strip(),
                "pay_status": "Master Billed" if billing_mode in ("master_consolidated", "hybrid_master_rooms") else "Pending",
                "gc": group_code,
                "gid": group_id,
                "pkg_c": pkg_rule.code if pkg_rule else "",
                "pkg_a": quote.package_total,
                "occ_a": quote.occupancy_surcharge_total,
            },
        )
    except (IntegrityError, DBAPIError) as exc:
        await session.rollback()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Unit {resolved_rm_num} is already booked or blocked for {check_in.isoformat()} to {check_out.isoformat()}.",
        ) from exc

    # Front Desk Arrivals sync
    await session.execute(
        text(
            """
            INSERT INTO ops.front_desk_items (
                organization_id, property_id, code, guest_name, meta,
                room, room_type, readiness, eta_or_time, balance, queue
            )
            VALUES (
                :org, :pid, :code, :gn, :meta,
                :rm, :rt, 'Inspected', :eta, :bal, 'arrivals'
            )
            ON CONFLICT (code) DO NOTHING
            """
        ),
        {
            "org": org_id,
            "pid": prop_id,
            "code": code,
            "gn": display_guest,
            "meta": f"Group {group_code} · {nights} Nights",
            "rm": resolved_rm_num,
            "rt": resolved_rt_name,
            "eta": check_in.strftime("%b %d"),
            "bal": Decimal("0.00") if billing_mode == "master_consolidated" else quote.total_amount,
        },
    )

    # Folio routing per Competitor Billing Mode (Master Consolidated / Split / Hybrid)
    cat_tag = " [Whole Dorm Hall]" if resolved_cat == "dormitory_hall" else ""
    charge_lines: list[tuple[str, Decimal, bool, str]] = [
        (f"{resolved_rm_num}{cat_tag} · {resolved_rt_name} ({nights} nt) — {guest_clean}", quote.room_only_subtotal, False, "room")
    ]
    if quote.occupancy_surcharge_total > 0:
        charge_lines.append((f"{resolved_rm_num} Extra Occupancy ({rm.adults}A/{rm.children}C)", quote.occupancy_surcharge_total, False, "room"))
    if quote.package_total > 0:
        pkg_nm = quote.package_applied or pkg_rule.code if pkg_rule else "Package"
        charge_lines.append((f"{resolved_rm_num} Package: {pkg_nm}", quote.package_total, False, "package"))
    if quote.discount_amount > 0:
        charge_lines.append((f"{resolved_rm_num} Promo Discount ({quote.promo_applied})", -quote.discount_amount, True, "discount"))
    if quote.service_charge_amount > 0:
        charge_lines.append((f"{resolved_rm_num} Service Charge", quote.service_charge_amount, False, "tax"))
    if quote.tax_amount > 0:
        charge_lines.append((f"{resolved_rm_num} Tax ({quote.tax_mode})", quote.tax_amount, False, "tax"))

    assigned_folio_code = master_folio_code
    if billing_mode in ("master_consolidated", "hybrid_master_rooms") and master_folio_id:
        for lbl, amt, is_cred, cat in charge_lines:
            await session.execute(
                text(
                    """
                    INSERT INTO bil.folio_items (
                        organization_id, folio_id, label, amount, currency, is_credit, category, posted_by
                    )
                    VALUES (:org, :fid, :lbl, :amt, :cur, :cred, :cat, :by)
                    """
                ),
                {"org": org_id, "fid": master_folio_id, "lbl": lbl[:250], "amt": amt, "cur": curr, "cred": is_cred, "cat": cat, "by": actor_email},
            )
        await session.execute(
            text(
                """
                UPDATE bil.folios
                SET total_amount = total_amount + :tot,
                    balance_amount = balance_amount + :tot
                WHERE id = :fid AND organization_id = :org
                """
            ),
            {"fid": master_folio_id, "org": org_id, "tot": quote.total_amount},
        )

    if billing_mode in ("split_per_room", "hybrid_master_rooms"):
        sub_f_id = str(uuid4())
        sub_f_code = f"FOL-{code.replace('VRV-', '')}"
        sub_tot = quote.total_amount if billing_mode == "split_per_room" else Decimal("0.00")
        await session.execute(
            text(
                """
                INSERT INTO bil.folios (
                    id, organization_id, property_id, code, reservation_id,
                    guest_name, room_label, stay_dates, currency, total_amount, balance_amount,
                    status, group_code, is_master_folio
                )
                VALUES (
                    :id, :org, :pid, :code, :res,
                    :gn, :rl, :sd, :curr, :tot, :tot,
                    'Open', :gc, FALSE
                )
                ON CONFLICT (code) DO NOTHING
                """
            ),
            {
                "id": sub_f_id,
                "org": org_id,
                "pid": prop_id,
                "code": sub_f_code,
                "res": code,
                "gn": display_guest,
                "rl": f"{resolved_rm_num}{cat_tag}",
                "sd": dshort[:64],
                "curr": curr,
                "tot": sub_tot,
                "gc": group_code,
            },
        )
        if billing_mode == "split_per_room":
            assigned_folio_code = sub_f_code
            for lbl, amt, is_cred, cat in charge_lines:
                await session.execute(
                    text(
                        """
                        INSERT INTO bil.folio_items (
                            organization_id, folio_id, label, amount, currency, is_credit, category, posted_by
                        )
                        VALUES (:org, :fid, :lbl, :amt, :cur, :cred, :cat, :by)
                        """
                    ),
                    {"org": org_id, "fid": sub_f_id, "lbl": lbl[:250], "amt": amt, "cur": curr, "cred": is_cred, "cat": cat, "by": actor_email},
                )
        else:
            assigned_folio_code = f"{master_folio_code} / Inc:{sub_f_code}"

    return {
        "id": rid,
        "code": code,
        "roomNumber": resolved_rm_num,
        "roomType": resolved_rt_name,
        "category": resolved_cat,
        "totalAmount": float(quote.total_amount),
        "folioCode": assigned_folio_code,
    }


def _derive_group_master_status(
    raw_status: str, checked_in: int, checked_out: int, pending: int, cancelled: int, total: int
) -> str:
    if total == 0:
        return raw_status or "Confirmed"
    active = total - cancelled
    if active == 0:
        return "Cancelled" if raw_status != "No-Show" else "No-Show"
    if checked_out == active:
        return "Checked Out"
    if checked_in == active:
        return "Checked In"
    if checked_in > 0 and pending > 0:
        return "Partially Checked In"
    if checked_out > 0:
        return "Partially Checked Out"
    return "Tentative" if raw_status == "Tentative" else "Confirmed"


# ---------------------------------------------------------------------------
# Day-Use Route
# ---------------------------------------------------------------------------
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
    prop = await _resolve_org_property(session, ctx, body.propertyId)

    try:
        ud = date.fromisoformat(body.useDate[:10])
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid useDate format (YYYY-MM-DD).")

    await ensure_phase16_r1_schema(session)
    await validate_unit_and_hierarchy_availability(
        session, str(prop["id"]), body.roomNumber.strip(), ud, ud + timedelta(days=1)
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


# ---------------------------------------------------------------------------
# B5 Enterprise Group & Bulk Bookings Routes
# ---------------------------------------------------------------------------
@router.post("/api/v1/reservations/group", status_code=status.HTTP_201_CREATED)
async def create_group_booking(
    body: GroupBookingCreateRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Create a Master Group Booking with linked multi-room / Dormitory Hall / Villa reservations & Master Folio."""
    await ensure_phase11cd_schema(session)
    await ensure_phase16_r1_schema(session)
    await ensure_phase23_b4_schema(session)
    await ensure_phase24_b5_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_org_property(session, ctx, body.propertyId)
    org_id = str(ctx.organization_id)
    prop_id = str(prop["id"])

    try:
        ci = date.fromisoformat(body.checkInDate[:10])
        co = date.fromisoformat(body.checkOutDate[:10])
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid check-in or check-out date.")
    if co <= ci:
        raise HTTPException(status_code=400, detail="Check-out date must be after check-in date.")

    cutoff_dt: date | None = None
    if body.cutoffDate:
        try:
            cutoff_dt = date.fromisoformat(body.cutoffDate[:10])
        except ValueError:
            raise HTTPException(status_code=400, detail="Invalid cutoffDate format (YYYY-MM-DD).")

    requested_nums = [rm.roomNumber.strip() for rm in body.rooms]
    if len(set(requested_nums)) != len(requested_nums):
        raise HTTPException(status_code=400, detail="Duplicate room/unit numbers in group booking request.")

    # Serialize locks across all units + check Dormitory Hall <-> Bed conflicts
    for rn in sorted(requested_nums):
        await acquire_unit_reservation_lock(session, prop_id, rn)
    conflicts = await _find_conflicting_rooms(session, org_id, prop_id, requested_nums, ci, co)
    if conflicts:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Unit(s) {', '.join(conflicts)} are already occupied, reserved, OOO/blocked, or conflict with a Dormitory Hall/Bed for {ci.isoformat()} to {co.isoformat()}.",
        )

    nights = max(1, (co - ci).days)
    group_id = str(uuid4())
    group_code = f"GRP-{secrets.token_hex(2).upper()}"
    curr = str(prop.get("currency_code") or "USD")[:3]
    dshort = f"{ci.strftime('%b %d')} – {co.strftime('%b %d')}"

    rate_plans, promo_rule, pkg_rule, unit_catalog = await _load_group_pricing_inputs(
        session, org_id, prop_id, ci, co, body.packageCode, body.promoCode
    )

    master_folio_id: str | None = None
    master_folio_code = ""
    if body.billingMode in ("master_consolidated", "hybrid_master_rooms"):
        master_folio_id = str(uuid4())
        master_folio_code = f"FOL-{group_code}"
        await session.execute(
            text(
                """
                INSERT INTO bil.folios (
                    id, organization_id, property_id, code, reservation_id,
                    guest_name, room_label, stay_dates, currency,
                    total_amount, balance_amount, status, group_code, is_master_folio
                )
                VALUES (
                    :id, :org, :pid, :code, :res,
                    :gn, :rl, :sd, :curr,
                    0.00, 0.00, 'Open', :gc, TRUE
                )
                ON CONFLICT (code) DO NOTHING
                """
            ),
            {
                "id": master_folio_id,
                "org": org_id,
                "pid": prop_id,
                "code": master_folio_code,
                "res": group_code,
                "gn": f"GROUP MASTER: {body.groupName.strip()}"[:155],
                "rl": f"Master ({len(body.rooms)} units)",
                "sd": dshort[:64],
                "curr": curr,
                "gc": group_code,
            },
        )

    lead_name = body.leadGuestName.strip() or body.rooms[0].guestName.strip()
    await session.execute(
        text(
            """
            INSERT INTO res.group_bookings (
                id, organization_id, property_id, group_code, group_name, event_type,
                company_name, lead_guest_name, lead_email, lead_phone,
                check_in_date, check_out_date, cutoff_date, status, billing_mode,
                master_folio_id, master_folio_code, package_code, promo_code,
                group_discount_pct, rate_mode, notes, created_by
            )
            VALUES (
                :id, :org, :pid, :gc, :gn, :ev,
                :co_name, :lead_gn, :lead_em, :lead_ph,
                :ci, :co, :cutoff, :st, :bmode,
                :mfid, :mfcode, :pkg, :promo,
                :gdisc, :rmode, :notes, :by
            )
            """
        ),
        {
            "id": group_id,
            "org": org_id,
            "pid": prop_id,
            "gc": group_code,
            "gn": body.groupName.strip(),
            "ev": body.eventType.strip() or "Event",
            "co_name": body.companyName.strip(),
            "lead_gn": lead_name,
            "lead_em": body.leadEmail.strip(),
            "lead_ph": body.leadPhone.strip(),
            "ci": ci,
            "co": co,
            "cutoff": cutoff_dt,
            "st": body.status,
            "bmode": body.billingMode,
            "mfid": master_folio_id,
            "mfcode": master_folio_code,
            "pkg": pkg_rule.code if pkg_rule else "",
            "promo": promo_rule.code if promo_rule else "",
            "gdisc": round(body.groupDiscountPct, 2),
            "rmode": body.rateMode,
            "notes": body.notes.strip(),
            "by": ctx.email,
        },
    )

    created_units: list[dict[str, Any]] = []
    grand_total = Decimal("0.00")
    for rm in body.rooms:
        res_info = await _create_group_unit_reservation(
            session,
            org_id=org_id,
            prop=prop,
            group_id=group_id,
            group_code=group_code,
            group_name=body.groupName.strip(),
            lead_email=body.leadEmail.strip(),
            lead_phone=body.leadPhone.strip(),
            check_in=ci,
            check_out=co,
            nights=nights,
            billing_mode=body.billingMode,
            master_folio_id=master_folio_id,
            master_folio_code=master_folio_code,
            rate_mode=body.rateMode,
            group_discount_pct=body.groupDiscountPct,
            pkg_rule=pkg_rule,
            promo_rule=promo_rule,
            rate_plans=rate_plans,
            unit_catalog=unit_catalog,
            rm=rm,
            actor_email=ctx.email,
        )
        created_units.append(res_info)
        grand_total += _d(res_info["totalAmount"])

    if promo_rule:
        await session.execute(
            text(
                "UPDATE prop.promo_codes SET current_uses = current_uses + 1 "
                "WHERE property_id = :pid AND code = :c"
            ),
            {"pid": prop_id, "c": promo_rule.code},
        )

    created_codes = [u["code"] for u in created_units]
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
        metadata={
            "groupName": body.groupName.strip(),
            "eventType": body.eventType,
            "billingMode": body.billingMode,
            "masterFolioCode": master_folio_code,
            "roomsCount": len(created_codes),
            "totalAmount": float(grand_total),
            "codes": created_codes,
        },
    )
    await session.commit()
    return {
        "groupId": group_id,
        "groupCode": group_code,
        "groupName": body.groupName.strip(),
        "eventType": body.eventType,
        "billingMode": body.billingMode,
        "masterFolioCode": master_folio_code,
        "status": body.status,
        "roomsCount": len(created_codes),
        "totalAmount": float(grand_total),
        "reservationCodes": created_codes,
        "units": created_units,
    }


@router.get("/api/v1/reservations/groups")
async def list_group_bookings(
    property_id: str | None = Query(default=None),
    status_filter: str | None = Query(default=None, alias="status"),
    search: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("reservations:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """List all Master Group & Bulk Bookings with real-time unit counts, dormitory flags & folio balances."""
    await ensure_phase11cd_schema(session)
    await ensure_phase24_b5_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_org_property(session, ctx, property_id)
    org_id = str(ctx.organization_id)
    prop_id = str(prop["id"])
    curr = str(prop.get("currency_code") or "USD")[:3]

    masters = (
        await session.execute(
            text(
                """
                SELECT id, group_code, group_name, event_type, company_name,
                       lead_guest_name, lead_email, lead_phone,
                       check_in_date, check_out_date, cutoff_date, status,
                       billing_mode, master_folio_id, master_folio_code,
                       package_code, promo_code, group_discount_pct, notes
                FROM res.group_bookings
                WHERE organization_id = :org AND property_id = :pid
                ORDER BY check_in_date DESC, created_at DESC
                LIMIT 100
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()
    master_by_code = {str(m["group_code"]): dict(m) for m in masters}

    res_rows = (
        await session.execute(
            text(
                """
                SELECT r.group_code, r.guests_label, r.code, r.room_number, r.room_type,
                       r.check_in_date, r.check_out_date, r.booking_status,
                       r.nightly_rate, r.nights, r.total_amount, r.paid_amount,
                       COALESCE(rm.category, 'standard_room') AS unit_category
                FROM res.reservations r
                LEFT JOIN prop.rooms rm
                  ON rm.organization_id = r.organization_id
                 AND rm.property_id = r.property_id
                 AND rm.room_number = r.room_number
                WHERE r.organization_id = :org AND r.property_id = :pid AND r.group_code <> ''
                ORDER BY r.check_in_date DESC, r.room_number ASC
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()

    folio_rows = (
        await session.execute(
            text(
                """
                SELECT group_code, is_master_folio, total_amount, balance_amount
                FROM bil.folios
                WHERE organization_id = :org AND property_id = :pid AND group_code <> ''
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()
    folio_agg: dict[str, dict[str, float]] = {}
    for fr in folio_rows:
        gc = str(fr["group_code"])
        bucket = folio_agg.setdefault(gc, {"masterTotal": 0.0, "masterBalance": 0.0, "splitTotal": 0.0, "splitBalance": 0.0})
        if fr["is_master_folio"]:
            bucket["masterTotal"] += float(fr["total_amount"] or 0)
            bucket["masterBalance"] += float(fr["balance_amount"] or 0)
        else:
            bucket["splitTotal"] += float(fr["total_amount"] or 0)
            bucket["splitBalance"] += float(fr["balance_amount"] or 0)

    by_gc: dict[str, list[dict[str, Any]]] = {}
    for r in res_rows:
        by_gc.setdefault(str(r["group_code"]), []).append(dict(r))

    all_codes = list(master_by_code.keys()) + [gc for gc in by_gc.keys() if gc not in master_by_code]
    out = []
    q = (search or "").strip().lower()
    st_filter = (status_filter or "").strip().lower()

    for gc in all_codes:
        m = master_by_code.get(gc, {})
        items = by_gc.get(gc, [])
        checked_in = sum(1 for i in items if i["booking_status"] == "Checked In")
        checked_out = sum(1 for i in items if i["booking_status"] == "Checked Out")
        pending = sum(1 for i in items if i["booking_status"] == "Confirmed")
        cancelled = sum(1 for i in items if i["booking_status"] in ("Cancelled", "No-Show"))
        active_items = [i for i in items if i["booking_status"] not in ("Cancelled", "No-Show")]
        dorm_halls = sum(1 for i in active_items if i.get("unit_category") == "dormitory_hall")

        fa = folio_agg.get(gc, {})
        res_total = sum(
            float(i["total_amount"] or (float(i["nightly_rate"] or 0) * int(i["nights"] or 1)))
            for i in active_items
        )
        res_paid = sum(float(i["paid_amount"] or 0) for i in items)
        bmode = m.get("billing_mode") or "split_per_room"
        if bmode in ("master_consolidated", "hybrid_master_rooms") and fa.get("masterTotal", 0) > 0:
            tot_amt = fa["masterTotal"]
            bal_due = max(0.0, fa["masterBalance"])
            paid_amt = max(res_paid, max(0.0, tot_amt - bal_due))
        else:
            tot_amt = res_total
            paid_amt = res_paid
            bal_due = max(0.0, tot_amt - paid_amt)

        first_lbl = str(items[0]["guests_label"]) if items else ""
        grp_name = m.get("group_name") or (first_lbl.replace("Group · ", "").strip() or gc)
        derived_status = _derive_group_master_status(
            str(m.get("status") or "Confirmed"), checked_in, checked_out, pending, cancelled, len(items)
        )
        ci_iso = (
            m["check_in_date"].isoformat()
            if m.get("check_in_date")
            else (min((i["check_in_date"].isoformat() for i in items if i.get("check_in_date")), default=None))
        )
        co_iso = (
            m["check_out_date"].isoformat()
            if m.get("check_out_date")
            else (max((i["check_out_date"].isoformat() for i in items if i.get("check_out_date")), default=None))
        )

        if st_filter and st_filter != "all" and derived_status.lower() != st_filter:
            continue
        room_nums = [str(i["room_number"]) for i in items]
        if q and not (
            q in gc.lower()
            or q in grp_name.lower()
            or q in str(m.get("company_name") or "").lower()
            or q in str(m.get("lead_guest_name") or "").lower()
            or any(q in rn.lower() for rn in room_nums)
        ):
            continue

        out.append(
            {
                "groupCode": gc,
                "groupName": grp_name,
                "eventType": m.get("event_type") or "Event",
                "companyName": m.get("company_name") or "",
                "leadGuestName": m.get("lead_guest_name") or "",
                "leadPhone": m.get("lead_phone") or "",
                "checkInDate": ci_iso,
                "checkOutDate": co_iso,
                "cutoffDate": m["cutoff_date"].isoformat() if m.get("cutoff_date") else None,
                "status": derived_status,
                "billingMode": bmode,
                "masterFolioCode": m.get("master_folio_code") or "",
                "packageCode": m.get("package_code") or "",
                "currency": curr,
                "roomsCount": len(items),
                "dormHallCount": dorm_halls,
                "checkedInCount": checked_in,
                "checkedOutCount": checked_out,
                "pendingCount": pending,
                "cancelledCount": cancelled,
                "totalAmount": round(tot_amt, 2),
                "paidAmount": round(paid_amt, 2),
                "balanceDue": round(bal_due, 2),
                "roomNumbers": room_nums,
                "reservationCodes": [str(i["code"]) for i in items],
            }
        )

    return out


@router.get("/api/v1/reservations/groups/{group_code}")
async def get_group_booking_detail(
    group_code: str,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("reservations:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """Return full Master Group workspace breakdown including Rooming List, Dormitory inventory & Folio summary."""
    await ensure_phase11cd_schema(session)
    await ensure_phase24_b5_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)

    gc = group_code.strip().upper()
    org_id = str(ctx.organization_id)

    master = (
        await session.execute(
            text(
                """
                SELECT id, property_id, group_code, group_name, event_type, company_name,
                       lead_guest_name, lead_email, lead_phone,
                       check_in_date, check_out_date, cutoff_date, status,
                       billing_mode, master_folio_id, master_folio_code,
                       package_code, promo_code, group_discount_pct, rate_mode, notes, status_reason
                FROM res.group_bookings
                WHERE organization_id = :org AND group_code = :gc
                LIMIT 1
                """
            ),
            {"org": org_id, "gc": gc},
        )
    ).mappings().first()

    params: dict[str, Any] = {"org": org_id, "gc": gc}
    prop_clause = ""
    if property_id:
        prop_clause = "AND r.property_id = :pid"
        params["pid"] = property_id

    rows = (
        await session.execute(
            text(
                f"""
                SELECT
                    r.id, r.property_id, r.code, r.guest_name, r.guests_label, r.email, r.phone,
                    r.room_number, r.room_type, r.check_in_date, r.check_out_date,
                    r.nights, r.nightly_rate, r.tax_amount, r.paid_amount, r.total_amount,
                    r.currency, r.payment_status, r.booking_status,
                    COALESCE(r.adults, 2) AS adults, COALESCE(r.children, 0) AS children,
                    COALESCE(r.special_requests, '') AS special_requests,
                    COALESCE(r.package_code, '') AS package_code,
                    COALESCE(r.package_amount, 0) AS package_amount,
                    COALESCE(rm.category, 'standard_room') AS unit_category,
                    COALESCE(rm.housekeeping, 'Inspected') AS room_housekeeping,
                    COALESCE(rm.occupancy, 'Available') AS room_occupancy,
                    COALESCE(rm.operational_status, 'Available') AS room_operational_status
                FROM res.reservations r
                LEFT JOIN prop.rooms rm
                  ON rm.organization_id = r.organization_id
                 AND rm.property_id = r.property_id
                 AND rm.room_number = r.room_number
                WHERE r.organization_id = :org AND r.group_code = :gc {prop_clause}
                ORDER BY r.room_number ASC, r.code ASC
                """
            ),
            params,
        )
    ).mappings().all()

    if not rows and not master:
        raise HTTPException(status_code=404, detail="Group booking not found.")

    folios = (
        await session.execute(
            text(
                """
                SELECT code, reservation_id, is_master_folio, total_amount, balance_amount, status
                FROM bil.folios
                WHERE organization_id = :org AND group_code = :gc
                """
            ),
            {"org": org_id, "gc": gc},
        )
    ).mappings().all()
    folio_by_res = {str(f["reservation_id"]): dict(f) for f in folios if not f["is_master_folio"]}
    master_folio = next((dict(f) for f in folios if f["is_master_folio"]), None)

    rooms_detail = []
    total_amt = 0.0
    total_paid = 0.0
    checked_in = 0
    checked_out = 0
    pending = 0
    cancelled = 0
    dorm_halls = 0
    dorm_beds = 0
    villas = 0

    for r in rows:
        tot = float(r["total_amount"] or (float(r["nightly_rate"] or 0) * int(r["nights"] or 1)))
        paid = float(r["paid_amount"] or 0)
        bstat = r["booking_status"] or "Confirmed"
        if bstat not in ("Cancelled", "No-Show"):
            total_amt += tot
            cat = r.get("unit_category") or "standard_room"
            if cat == "dormitory_hall":
                dorm_halls += 1
            elif cat == "dormitory_bed":
                dorm_beds += 1
            elif cat == "villa":
                villas += 1
        total_paid += paid
        if bstat == "Checked In":
            checked_in += 1
        elif bstat == "Checked Out":
            checked_out += 1
        elif bstat == "Confirmed":
            pending += 1
        elif bstat in ("Cancelled", "No-Show"):
            cancelled += 1

        sf = folio_by_res.get(str(r["code"]))
        rooms_detail.append(
            {
                "id": str(r["id"]),
                "code": r["code"],
                "guestName": r["guest_name"],
                "email": r["email"] or "",
                "phone": r["phone"] or "",
                "roomNumber": r["room_number"],
                "roomType": r["room_type"] or "Standard",
                "category": r.get("unit_category") or "standard_room",
                "adults": int(r.get("adults") or 2),
                "children": int(r.get("children") or 0),
                "specialRequests": r.get("special_requests") or "",
                "checkInDate": r["check_in_date"].isoformat() if r["check_in_date"] else None,
                "checkOutDate": r["check_out_date"].isoformat() if r["check_out_date"] else None,
                "nights": int(r["nights"] or 1),
                "nightlyRate": round(float(r["nightly_rate"] or 0), 2),
                "packageCode": r.get("package_code") or "",
                "packageAmount": round(float(r.get("package_amount") or 0), 2),
                "taxAmount": round(float(r.get("tax_amount") or 0), 2),
                "totalAmount": round(tot, 2),
                "paidAmount": round(paid, 2),
                "balanceDue": round(max(0.0, tot - paid), 2),
                "currency": r["currency"] or "USD",
                "paymentStatus": r["payment_status"] or "Pending",
                "bookingStatus": bstat,
                "folioCode": sf["code"] if sf else (master_folio["code"] if master_folio else ""),
                "roomOperationalStatus": derive_effective_operational_status(
                    r.get("room_occupancy") or "Available",
                    r.get("room_housekeeping") or "Inspected",
                    r.get("room_operational_status") or "Available",
                ),
            }
        )

    first = rows[0] if rows else {}
    group_name = (
        master["group_name"]
        if master
        else (str(first.get("guests_label") or "").replace("Group · ", "").strip() or gc)
    )
    bmode = master["billing_mode"] if master else "split_per_room"
    if master_folio:
        mf_tot = float(master_folio["total_amount"] or 0)
        mf_bal = float(master_folio["balance_amount"] or 0)
        # Keep reservation totals accurate if split/hybrid
        eff_total = max(total_amt, mf_tot) if bmode == "master_consolidated" else total_amt
        eff_paid = max(total_paid, max(0.0, mf_tot - mf_bal))
        eff_bal = max(0.0, mf_bal) if bmode in ("master_consolidated", "hybrid_master_rooms") else max(0.0, eff_total - eff_paid)
    else:
        eff_total = total_amt
        eff_paid = total_paid
        eff_bal = max(0.0, total_amt - total_paid)

    derived_status = _derive_group_master_status(
        str(master["status"] if master else "Confirmed"),
        checked_in,
        checked_out,
        pending,
        cancelled,
        len(rooms_detail),
    )

    return {
        "groupCode": gc,
        "groupName": group_name,
        "eventType": master["event_type"] if master else "Event",
        "companyName": master["company_name"] if master else "",
        "leadGuestName": master["lead_guest_name"] if master else (rooms_detail[0]["guestName"] if rooms_detail else ""),
        "leadEmail": master["lead_email"] if master else (first.get("email") or ""),
        "leadPhone": master["lead_phone"] if master else (first.get("phone") or ""),
        "checkInDate": (
            master["check_in_date"].isoformat()
            if master and master.get("check_in_date")
            else min((r["checkInDate"] for r in rooms_detail if r["checkInDate"]), default=None)
        ),
        "checkOutDate": (
            master["check_out_date"].isoformat()
            if master and master.get("check_out_date")
            else max((r["checkOutDate"] for r in rooms_detail if r["checkOutDate"]), default=None)
        ),
        "cutoffDate": master["cutoff_date"].isoformat() if master and master.get("cutoff_date") else None,
        "nights": int(first.get("nights") or 1),
        "currency": first.get("currency") or "USD",
        "status": derived_status,
        "billingMode": bmode,
        "masterFolioCode": (master["master_folio_code"] if master else "") or (master_folio["code"] if master_folio else ""),
        "packageCode": master["package_code"] if master else "",
        "promoCode": master["promo_code"] if master else "",
        "groupDiscountPct": float(master["group_discount_pct"] or 0) if master else 0.0,
        "notes": master["notes"] if master else "",
        "statusReason": master["status_reason"] if master else "",
        "roomsCount": len(rooms_detail),
        "dormHallCount": dorm_halls,
        "dormBedCount": dorm_beds,
        "villaCount": villas,
        "checkedInCount": checked_in,
        "checkedOutCount": checked_out,
        "pendingCount": pending,
        "cancelledCount": cancelled,
        "totalAmount": round(eff_total, 2),
        "paidAmount": round(eff_paid, 2),
        "balanceDue": round(eff_bal, 2),
        "rooms": rooms_detail,
    }


@router.patch("/api/v1/reservations/groups/{group_code}")
async def update_group_master(
    group_code: str,
    body: GroupMasterPatchRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Update Master Group Block metadata (Organizer, Event Type, Cutoff Date, Status, Notes)."""
    await ensure_phase24_b5_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    gc = group_code.strip().upper()

    cutoff_dt = None
    if body.cutoffDate:
        try:
            cutoff_dt = date.fromisoformat(body.cutoffDate[:10])
        except ValueError:
            raise HTTPException(status_code=400, detail="Invalid cutoffDate format")

    res = await session.execute(
        text(
            """
            UPDATE res.group_bookings
            SET group_name = COALESCE(:gn, group_name),
                event_type = COALESCE(:ev, event_type),
                company_name = COALESCE(:comp, company_name),
                lead_guest_name = COALESCE(:lgn, lead_guest_name),
                lead_email = COALESCE(:lem, lead_email),
                lead_phone = COALESCE(:lph, lead_phone),
                cutoff_date = COALESCE(:cutoff, cutoff_date),
                status = COALESCE(:st, status),
                notes = COALESCE(:notes, notes),
                updated_at = NOW()
            WHERE organization_id = :org AND group_code = :gc
            RETURNING id, property_id, group_name
            """
        ),
        {
            "org": str(ctx.organization_id),
            "gc": gc,
            "gn": body.groupName.strip() if body.groupName else None,
            "ev": body.eventType.strip() if body.eventType else None,
            "comp": body.companyName.strip() if body.companyName is not None else None,
            "lgn": body.leadGuestName.strip() if body.leadGuestName is not None else None,
            "lem": body.leadEmail.strip() if body.leadEmail is not None else None,
            "lph": body.leadPhone.strip() if body.leadPhone is not None else None,
            "cutoff": cutoff_dt,
            "st": body.status,
            "notes": body.notes.strip() if body.notes is not None else None,
        },
    )
    row = res.mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Master group booking not found.")

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=row["property_id"],
        action="reservation.group_updated",
        entity_ref=f"group:{gc}",
        ip_address=_client_ip(request),
        metadata={"groupName": row["group_name"]},
    )
    await session.commit()
    return {"groupCode": gc, "groupName": row["group_name"], "status": "updated"}


@router.patch("/api/v1/reservations/groups/{group_code}/rooming-list")
async def update_group_rooming_list(
    group_code: str,
    body: GroupRoomingPatchRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Batch-update rooming list guests (name, email, phone, adult/child count, notes) across a Master Group."""
    await ensure_phase11cd_schema(session)
    await ensure_phase23_b4_schema(session)
    await ensure_phase24_b5_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    gc = group_code.strip().upper()
    org_id = str(ctx.organization_id)

    grp = (
        await session.execute(
            text("SELECT property_id, group_name FROM res.group_bookings WHERE organization_id = :org AND group_code = :gc"),
            {"org": org_id, "gc": gc},
        )
    ).mappings().first()
    group_name = grp["group_name"] if grp else gc

    updated = 0
    for item in body.updates:
        display_guest = f"{item.guestName.strip()} ({group_name})"[:155]
        u_res = await session.execute(
            text(
                """
                UPDATE res.reservations
                SET guest_name = :gn,
                    email = COALESCE(NULLIF(:em, ''), email),
                    phone = COALESCE(NULLIF(:ph, ''), phone),
                    adults = :ad,
                    children = :ch_cnt,
                    special_requests = :req
                WHERE organization_id = :org AND group_code = :gc AND code = :code
                """
            ),
            {
                "org": org_id,
                "gc": gc,
                "code": item.code.strip(),
                "gn": display_guest,
                "em": item.email.strip(),
                "ph": item.phone.strip(),
                "ad": item.adults,
                "ch_cnt": item.children,
                "req": item.specialRequests.strip(),
            },
        )
        if (u_res.rowcount or 0) > 0:
            updated += 1
            await session.execute(
                text(
                    "UPDATE ops.front_desk_items SET guest_name = :gn "
                    "WHERE organization_id = :org AND code = :code"
                ),
                {"org": org_id, "code": item.code.strip(), "gn": display_guest},
            )

    if updated == 0:
        raise HTTPException(status_code=404, detail="No matching rooming list reservations found in this group.")

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=grp["property_id"] if grp else None,
        action="reservation.group_rooming_updated",
        entity_ref=f"group:{gc}",
        ip_address=_client_ip(request),
        metadata={"updatedCount": updated},
    )
    await session.commit()
    return {"groupCode": gc, "updatedCount": updated}


@router.post("/api/v1/reservations/groups/{group_code}/rooms", status_code=status.HTTP_201_CREATED)
async def add_rooms_to_group(
    group_code: str,
    body: GroupAddRoomsRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Add extra rooms, Whole Dormitory Halls, beds, or villas to an active Master Group Booking."""
    await ensure_phase11cd_schema(session)
    await ensure_phase16_r1_schema(session)
    await ensure_phase23_b4_schema(session)
    await ensure_phase24_b5_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    gc = group_code.strip().upper()
    org_id = str(ctx.organization_id)

    grp = (
        await session.execute(
            text(
                """
                SELECT id, property_id, group_name, lead_email, lead_phone,
                       check_in_date, check_out_date, status, billing_mode,
                       master_folio_id, master_folio_code, package_code, promo_code,
                       group_discount_pct, rate_mode
                FROM res.group_bookings
                WHERE organization_id = :org AND group_code = :gc
                """
            ),
            {"org": org_id, "gc": gc},
        )
    ).mappings().first()
    if not grp:
        raise HTTPException(status_code=404, detail="Master group booking not found.")
    if grp["status"] in ("Cancelled", "No-Show", "Checked Out"):
        raise HTTPException(status_code=409, detail=f"Cannot add units to a {grp['status']} group booking.")

    prop_id = str(grp["property_id"])
    prop = await _resolve_org_property(session, ctx, prop_id)
    ci, co = grp["check_in_date"], grp["check_out_date"]
    nights = max(1, (co - ci).days)

    requested_nums = [rm.roomNumber.strip() for rm in body.rooms]
    if len(set(requested_nums)) != len(requested_nums):
        raise HTTPException(status_code=400, detail="Duplicate room numbers in request.")

    for rn in sorted(requested_nums):
        await acquire_unit_reservation_lock(session, prop_id, rn)
    conflicts = await _find_conflicting_rooms(session, org_id, prop_id, requested_nums, ci, co)
    if conflicts:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Unit(s) {', '.join(conflicts)} are already booked, OOO/blocked, or conflict with a Dormitory Hall/Bed.",
        )

    rate_plans, promo_rule, pkg_rule, unit_catalog = await _load_group_pricing_inputs(
        session, org_id, prop_id, ci, co, grp["package_code"] or "", grp["promo_code"] or ""
    )

    added: list[dict[str, Any]] = []
    for rm in body.rooms:
        added.append(
            await _create_group_unit_reservation(
                session,
                org_id=org_id,
                prop=prop,
                group_id=str(grp["id"]),
                group_code=gc,
                group_name=grp["group_name"],
                lead_email=grp["lead_email"],
                lead_phone=grp["lead_phone"],
                check_in=ci,
                check_out=co,
                nights=nights,
                billing_mode=grp["billing_mode"],
                master_folio_id=str(grp["master_folio_id"]) if grp.get("master_folio_id") else None,
                master_folio_code=grp["master_folio_code"] or "",
                rate_mode=grp["rate_mode"] or "custom",
                group_discount_pct=float(grp["group_discount_pct"] or 0),
                pkg_rule=pkg_rule,
                promo_rule=promo_rule,
                rate_plans=rate_plans,
                unit_catalog=unit_catalog,
                rm=rm,
                actor_email=ctx.email,
            )
        )

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=grp["property_id"],
        action="reservation.group_units_added",
        entity_ref=f"group:{gc}",
        ip_address=_client_ip(request),
        metadata={"addedCount": len(added), "rooms": [a["roomNumber"] for a in added]},
    )
    await session.commit()
    return {"groupCode": gc, "addedCount": len(added), "units": added}


@router.delete("/api/v1/reservations/groups/{group_code}/rooms/{res_code}")
async def remove_room_from_group(
    group_code: str,
    res_code: str,
    request: Request,
    reason: str = Query(min_length=4, max_length=500),
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Cancel and remove a single unit from a Master Group with mandatory audit reason & Master Folio credit."""
    await ensure_phase11cd_schema(session)
    await ensure_phase24_b5_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    gc = group_code.strip().upper()
    org_id = str(ctx.organization_id)

    row = (
        await session.execute(
            text(
                """
                SELECT r.id, r.property_id, r.room_number, r.total_amount, r.currency, r.booking_status,
                       g.master_folio_id, g.billing_mode
                FROM res.reservations r
                LEFT JOIN res.group_bookings g
                  ON g.organization_id = r.organization_id AND g.group_code = r.group_code
                WHERE r.organization_id = :org AND r.group_code = :gc AND r.code = :rc
                FOR UPDATE OF r
                """
            ),
            {"org": org_id, "gc": gc, "rc": res_code.strip()},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Reservation not found in this group.")
    if row["booking_status"] == "Cancelled":
        raise HTTPException(status_code=409, detail="Unit reservation is already Cancelled.")

    await session.execute(
        text(
            "UPDATE res.reservations SET booking_status = 'Cancelled', overview_status = 'Cancelled', "
            "cancellation_reason = :rs WHERE id = :id AND organization_id = :org"
        ),
        {"id": str(row["id"]), "org": org_id, "rs": reason.strip()},
    )
    await session.execute(
        text(
            "UPDATE ops.front_desk_items SET queue = 'departed' "
            "WHERE organization_id = :org AND code = :rc"
        ),
        {"org": org_id, "rc": res_code.strip()},
    )
    if row["booking_status"] == "Checked In":
        await session.execute(
            text(
                "UPDATE prop.rooms SET occupancy = 'Available' "
                "WHERE organization_id = :org AND property_id = :pid AND room_number = :rm AND occupancy = 'Occupied'"
            ),
            {"org": org_id, "pid": str(row["property_id"]), "rm": row["room_number"]},
        )

    unit_amt = _d(row["total_amount"])
    if row.get("master_folio_id") and unit_amt > 0:
        await session.execute(
            text(
                """
                INSERT INTO bil.folio_items (
                    organization_id, folio_id, label, amount, currency, is_credit, category, posted_by
                )
                VALUES (:org, :fid, :lbl, :amt, :cur, TRUE, 'adjustment', :by)
                """
            ),
            {
                "org": org_id,
                "fid": str(row["master_folio_id"]),
                "lbl": f"Removal Credit: {row['room_number']} ({res_code.strip()}) — {reason.strip()}"[:250],
                "amt": -unit_amt,
                "cur": row["currency"] or "USD",
                "by": ctx.email,
            },
        )
        await session.execute(
            text(
                "UPDATE bil.folios SET total_amount = GREATEST(0, total_amount - :amt), "
                "balance_amount = GREATEST(0, balance_amount - :amt) WHERE id = :fid AND organization_id = :org"
            ),
            {"fid": str(row["master_folio_id"]), "org": org_id, "amt": unit_amt},
        )

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=row["property_id"],
        action="reservation.group_unit_removed",
        entity_ref=f"group:{gc}",
        reason=reason.strip(),
        ip_address=_client_ip(request),
        metadata={"code": res_code.strip(), "roomNumber": row["room_number"], "creditedAmount": float(unit_amt)},
    )
    await session.commit()
    return {"groupCode": gc, "code": res_code.strip(), "status": "Cancelled"}


@router.post("/api/v1/reservations/groups/{group_code}/checkin")
async def bulk_group_checkin(
    group_code: str,
    request: Request,
    body: GroupCheckInRequest | None = Body(default=None),
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """1-click bulk check-in for all (or selected) Confirmed units in a group block, syncing physical rooms & Dormitory child beds."""
    await ensure_phase11cd_schema(session)
    await ensure_phase16_r1_schema(session)
    await ensure_phase24_b5_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    gc = group_code.strip().upper()
    org_id = str(ctx.organization_id)

    target_codes = [c.strip() for c in (body.reservationCodes if body else []) if c.strip()]
    targets = (
        await session.execute(
            text(
                """
                SELECT r.id, r.property_id, r.code, r.room_number,
                       rm.id AS room_uuid, rm.category, rm.occupancy, rm.operational_status
                FROM res.reservations r
                LEFT JOIN prop.rooms rm
                  ON rm.organization_id = r.organization_id
                 AND rm.property_id = r.property_id
                 AND rm.room_number = r.room_number
                WHERE r.organization_id = :org AND r.group_code = :gc AND r.booking_status = 'Confirmed'
                """
            ),
            {"org": org_id, "gc": gc},
        )
    ).mappings().all()

    if target_codes:
        tset = set(target_codes)
        targets = [t for t in targets if t["code"] in tset]

    if not targets:
        raise HTTPException(status_code=404, detail="No pending Confirmed reservations found for this group.")

    # Guard: cannot check into OOO / Maintenance / Blocked rooms or halls
    restricted = [
        t["room_number"]
        for t in targets
        if (t.get("operational_status") in RESTRICTING_OPERATIONAL_STATUSES or t.get("occupancy") in RESTRICTING_OPERATIONAL_STATUSES)
    ]
    if restricted:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Cannot check in group units {', '.join(sorted(set(restricted)))} while under Maintenance/Blocked/OOO.",
        )

    prop_id = targets[0]["property_id"]
    checked_rooms: list[str] = []
    for t in targets:
        await session.execute(
            text(
                "UPDATE res.reservations SET booking_status = 'Checked In', overview_status = 'In-House' "
                "WHERE id = :id AND organization_id = :org"
            ),
            {"id": str(t["id"]), "org": org_id},
        )
        await session.execute(
            text(
                "UPDATE ops.front_desk_items SET queue = 'in_house' "
                "WHERE organization_id = :org AND code = :code"
            ),
            {"org": org_id, "code": t["code"]},
        )
        if t.get("room_uuid"):
            await session.execute(
                text(
                    "UPDATE prop.rooms SET occupancy = 'Occupied', operational_status = 'Occupied' "
                    "WHERE id = :rid AND organization_id = :org"
                ),
                {"rid": str(t["room_uuid"]), "org": org_id},
            )
            # If checking in a Whole Dormitory Hall, mark all child beds Occupied inside the hall
            if t.get("category") == "dormitory_hall":
                await session.execute(
                    text(
                        "UPDATE prop.rooms SET occupancy = 'Occupied', operational_status = 'Occupied' "
                        "WHERE parent_unit_id = :hid AND organization_id = :org AND is_active = TRUE"
                    ),
                    {"hid": str(t["room_uuid"]), "org": org_id},
                )
        checked_rooms.append(t["room_number"])

    # Update master group status cleanly
    remaining_pending = (
        await session.execute(
            text(
                "SELECT COUNT(*) FROM res.reservations "
                "WHERE organization_id = :org AND group_code = :gc AND booking_status = 'Confirmed'"
            ),
            {"org": org_id, "gc": gc},
        )
    ).scalar() or 0
    new_master_status = "Partially Checked In" if remaining_pending > 0 else "Checked In"
    await session.execute(
        text(
            "UPDATE res.group_bookings SET status = :st, updated_at = NOW() "
            "WHERE organization_id = :org AND group_code = :gc"
        ),
        {"st": new_master_status, "org": org_id, "gc": gc},
    )

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="reservation.group_checked_in",
        entity_ref=f"group:{gc}",
        ip_address=_client_ip(request),
        metadata={"checkedInRooms": len(targets), "roomNumbers": checked_rooms, "masterStatus": new_master_status},
    )
    await session.commit()
    return {"groupCode": gc, "checkedInCount": len(targets), "masterStatus": new_master_status}


@router.post("/api/v1/reservations/groups/{group_code}/checkout")
async def bulk_group_checkout(
    group_code: str,
    request: Request,
    body: GroupCheckOutRequest | None = Body(default=None),
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """1-click bulk check-out for all Checked-In units in a Master Group, enforcing balance check & R2 Dirty turnover."""
    await ensure_phase11cd_schema(session)
    await ensure_phase16_r1_schema(session)
    await ensure_phase24_b5_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    gc = group_code.strip().upper()
    org_id = str(ctx.organization_id)
    force = bool(body.force) if body else False
    reason = (body.reason if body else "").strip()

    targets = (
        await session.execute(
            text(
                """
                SELECT r.id, r.property_id, r.code, r.room_number,
                       rm.id AS room_uuid, rm.category
                FROM res.reservations r
                LEFT JOIN prop.rooms rm
                  ON rm.organization_id = r.organization_id
                 AND rm.property_id = r.property_id
                 AND rm.room_number = r.room_number
                WHERE r.organization_id = :org AND r.group_code = :gc AND r.booking_status = 'Checked In'
                """
            ),
            {"org": org_id, "gc": gc},
        )
    ).mappings().all()
    if not targets:
        raise HTTPException(status_code=404, detail="No Checked-In rooms found to check out for this group.")

    open_bal_row = (
        await session.execute(
            text(
                "SELECT COALESCE(SUM(balance_amount), 0) FROM bil.folios "
                "WHERE organization_id = :org AND group_code = :gc AND status = 'Open'"
            ),
            {"org": org_id, "gc": gc},
        )
    ).scalar() or Decimal("0.00")
    open_bal = _d(open_bal_row)
    if open_bal > Decimal("0.05") and not force:
        raise HTTPException(
            status_code=status.HTTP_402_PAYMENT_REQUIRED,
            detail=f"Group still has an unpaid balance of {open_bal:.2f}. Collect payment first or force checkout to City Ledger with an audit reason.",
        )
    if open_bal > Decimal("0.05") and force and len(reason) < 4:
        raise HTTPException(status_code=422, detail="Audit reason (min 4 chars) required to force check-out with unpaid balance.")

    prop_id = targets[0]["property_id"]
    for t in targets:
        await session.execute(
            text(
                "UPDATE res.reservations SET booking_status = 'Checked Out', overview_status = 'Checked Out' "
                "WHERE id = :id AND organization_id = :org"
            ),
            {"id": str(t["id"]), "org": org_id},
        )
        await session.execute(
            text(
                "UPDATE ops.front_desk_items SET queue = 'departed' "
                "WHERE organization_id = :org AND code = :code"
            ),
            {"org": org_id, "code": t["code"]},
        )
        if t.get("room_uuid"):
            await session.execute(
                text(
                    "UPDATE prop.rooms SET occupancy = 'Available', housekeeping = 'Dirty', operational_status = 'Dirty' "
                    "WHERE id = :rid AND organization_id = :org"
                ),
                {"rid": str(t["room_uuid"]), "org": org_id},
            )
            if t.get("category") == "dormitory_hall":
                await session.execute(
                    text(
                        "UPDATE prop.rooms SET occupancy = 'Available', housekeeping = 'Dirty', operational_status = 'Dirty' "
                        "WHERE parent_unit_id = :hid AND organization_id = :org AND is_active = TRUE"
                    ),
                    {"hid": str(t["room_uuid"]), "org": org_id},
                )

    await session.execute(
        text(
            "UPDATE res.group_bookings SET status = 'Checked Out', updated_at = NOW() "
            "WHERE organization_id = :org AND group_code = :gc"
        ),
        {"org": org_id, "gc": gc},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="reservation.group_checked_out",
        entity_ref=f"group:{gc}",
        reason=reason or "Standard group check-out",
        ip_address=_client_ip(request),
        metadata={"checkedOutRooms": len(targets), "outstandingBalance": float(open_bal), "forced": force},
    )
    await session.commit()
    return {"groupCode": gc, "checkedOutCount": len(targets), "masterStatus": "Checked Out"}


@router.post("/api/v1/reservations/groups/{group_code}/cancel")
async def cancel_group_booking(
    group_code: str,
    body: GroupCancelRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Cancel or Mark No-Show an entire Master Group Block with mandatory audit reason, releasing inventory."""
    await ensure_phase11cd_schema(session)
    await ensure_phase24_b5_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    gc = group_code.strip().upper()
    org_id = str(ctx.organization_id)

    active = (
        await session.execute(
            text(
                "SELECT id, property_id, code, room_number, booking_status "
                "FROM res.reservations WHERE organization_id = :org AND group_code = :gc "
                "AND booking_status IN ('Confirmed', 'Checked In')"
            ),
            {"org": org_id, "gc": gc},
        )
    ).mappings().all()

    for r in active:
        if body.targetStatus == "No-Show" and r["booking_status"] == "Checked In":
            raise HTTPException(status_code=409, detail=f"Cannot mark Checked-In room {r['room_number']} as No-Show.")
        await session.execute(
            text(
                "UPDATE res.reservations SET booking_status = :st, overview_status = :st, "
                "cancellation_reason = :rs WHERE id = :id AND organization_id = :org"
            ),
            {"st": body.targetStatus, "rs": body.reason.strip(), "id": str(r["id"]), "org": org_id},
        )
        await session.execute(
            text("UPDATE ops.front_desk_items SET queue = 'departed' WHERE organization_id = :org AND code = :code"),
            {"org": org_id, "code": r["code"]},
        )
        if r["booking_status"] == "Checked In":
            await session.execute(
                text(
                    "UPDATE prop.rooms SET occupancy = 'Available' "
                    "WHERE organization_id = :org AND property_id = :pid AND room_number = :rm AND occupancy = 'Occupied'"
                ),
                {"org": org_id, "pid": str(r["property_id"]), "rm": r["room_number"]},
            )

    await session.execute(
        text(
            "UPDATE res.group_bookings SET status = :st, status_reason = :rs, updated_at = NOW() "
            "WHERE organization_id = :org AND group_code = :gc"
        ),
        {"st": body.targetStatus, "rs": body.reason.strip(), "org": org_id, "gc": gc},
    )

    prop_id = active[0]["property_id"] if active else None
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action=f"reservation.group_{body.targetStatus.lower().replace('-', '_')}",
        entity_ref=f"group:{gc}",
        reason=body.reason.strip(),
        ip_address=_client_ip(request),
        metadata={"affectedRooms": len(active)},
    )
    await session.commit()
    return {"groupCode": gc, "status": body.targetStatus, "affectedRooms": len(active)}


@router.post("/api/v1/reservations/groups/{group_code}/pay")
async def record_group_payment(
    group_code: str,
    body: GroupPaymentRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Collect consolidated group deposit or settlement against the Group Master Folio (or linked sub-folios)."""
    await ensure_phase11cd_schema(session)
    await ensure_phase24_b5_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    gc = group_code.strip().upper()
    org_id = str(ctx.organization_id)
    pay_amt = _d(body.amount)

    folios = (
        await session.execute(
            text(
                """
                SELECT id, property_id, code, reservation_id, currency, balance_amount, is_master_folio
                FROM bil.folios
                WHERE organization_id = :org AND group_code = :gc AND status = 'Open'
                ORDER BY is_master_folio DESC, created_at ASC
                FOR UPDATE
                """
            ),
            {"org": org_id, "gc": gc},
        )
    ).mappings().all()
    if not folios:
        raise HTTPException(status_code=404, detail="No open folios found for this group.")

    master = next((f for f in folios if f["is_master_folio"]), None)
    target_folios = [master] if master else list(folios)
    remaining = pay_amt
    applied_total = Decimal("0.00")
    ref_suffix = f" · Ref: {body.referenceNo.strip()}" if body.referenceNo.strip() else ""
    lbl = f"Group Settlement ({body.method.strip()}{ref_suffix})"
    prop_id = target_folios[0]["property_id"]

    for idx, f in enumerate(target_folios):
        if remaining <= Decimal("0.00"):
            break
        cur_bal = _d(f["balance_amount"])
        # On Master Folio (single target), apply full payment even if overpayment deposit
        portion = remaining if (master or idx == len(target_folios) - 1) else min(remaining, max(Decimal("0.00"), cur_bal))
        if portion <= Decimal("0.00"):
            continue

        pay_id = str(uuid4())
        await session.execute(
            text(
                """
                INSERT INTO bil.payments (
                    id, organization_id, folio_id, amount, currency, method,
                    reference_no, received_by
                )
                VALUES (:id, :org, :fid, :amt, :cur, :method, :ref, :by)
                """
            ),
            {
                "id": pay_id,
                "org": org_id,
                "fid": str(f["id"]),
                "amt": portion,
                "cur": f["currency"] or "USD",
                "method": body.method.strip(),
                "ref": body.referenceNo.strip(),
                "by": ctx.email,
            },
        )
        await session.execute(
            text(
                """
                INSERT INTO bil.folio_items (
                    organization_id, folio_id, label, amount, currency,
                    is_credit, window_no, category, charge_date, posted_by
                )
                VALUES (:org, :fid, :lbl, :amt, :cur, TRUE, 1, 'payment', CURRENT_DATE, :by)
                """
            ),
            {
                "org": org_id,
                "fid": str(f["id"]),
                "lbl": lbl[:250],
                "amt": -portion,
                "cur": f["currency"] or "USD",
                "by": ctx.email,
            },
        )
        new_bal = (cur_bal - portion).quantize(Decimal("0.01"))
        new_st = "Settled" if new_bal <= Decimal("0.01") else "Open"
        await session.execute(
            text(
                "UPDATE bil.folios SET balance_amount = GREATEST(0, :bal), status = :st "
                "WHERE id = :fid AND organization_id = :org"
            ),
            {"bal": new_bal, "st": new_st, "fid": str(f["id"]), "org": org_id},
        )
        if not f["is_master_folio"]:
            await session.execute(
                text(
                    "UPDATE res.reservations SET paid_amount = paid_amount + :amt, "
                    "payment_status = CASE WHEN paid_amount + :amt >= total_amount THEN 'Paid' ELSE 'Partial' END "
                    "WHERE organization_id = :org AND code = :rc"
                ),
                {"amt": portion, "org": org_id, "rc": f["reservation_id"]},
            )
        remaining -= portion
        applied_total += portion

    if master:
        m_bal_after = max(Decimal("0.00"), _d(master["balance_amount"]) - applied_total)
        res_pay_st = "Paid" if m_bal_after <= Decimal("0.01") else "Partial"
        await session.execute(
            text(
                "UPDATE res.reservations SET payment_status = :pst "
                "WHERE organization_id = :org AND group_code = :gc AND booking_status NOT IN ('Cancelled', 'No-Show')"
            ),
            {"pst": res_pay_st, "org": org_id, "gc": gc},
        )

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="billing.group_payment_recorded",
        entity_ref=f"group:{gc}",
        reason=body.notes.strip() or f"Group settlement via {body.method}",
        ip_address=_client_ip(request),
        metadata={"amount": float(applied_total), "method": body.method, "reference": body.referenceNo},
    )
    await session.commit()
    return {"groupCode": gc, "paidAmount": float(applied_total), "method": body.method.strip()}


# ---------------------------------------------------------------------------
# Reinstate & Accompanying Guests (Preserved intact)
# ---------------------------------------------------------------------------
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
        await ensure_phase16_r1_schema(session)
        if prev_status in ("Cancelled", "Checked Out", "No-Show"):
            await validate_unit_and_hierarchy_availability(
                session,
                str(row["property_id"]),
                row["room_number"],
                row["check_in_date"],
                row["check_out_date"],
                exclude_reservation_id=str(row["id"]),
            )
        else:
            await acquire_unit_reservation_lock(session, str(row["property_id"]), row["room_number"])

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
