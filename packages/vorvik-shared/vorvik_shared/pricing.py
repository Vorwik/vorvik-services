"""Commercial Decimal-only hotel dynamic pricing & tax engine (zero floating-point drift)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal, ROUND_HALF_UP
from typing import Iterable


TWOPLACES = Decimal("0.01")


def money(value: Decimal | int | float | str) -> Decimal:
    return Decimal(str(value)).quantize(TWOPLACES, rounding=ROUND_HALF_UP)


@dataclass(frozen=True)
class RatePlanRule:
    id: str
    name: str
    room_type_id: str | None
    start_date: date
    end_date: date
    days_of_week: tuple[int, ...]  # 0=Mon .. 6=Sun
    modifier_type: str  # fixed | percent | delta
    modifier_value: Decimal
    min_nights: int = 1
    priority: int = 10
    is_active: bool = True
    rule_type: str = "season"  # season | holiday | weekend | weekday | special_offer
    advance_min_days: int | None = None
    advance_max_days: int | None = None
    max_nights: int | None = None
    is_stackable: bool = False


@dataclass(frozen=True)
class PromoRule:
    code: str
    discount_type: str  # percent | fixed
    discount_value: Decimal
    valid_from: date | None = None
    valid_to: date | None = None
    max_uses: int | None = None
    current_uses: int = 0
    is_active: bool = True
    min_nights: int = 1
    min_subtotal: Decimal = Decimal("0.00")


@dataclass(frozen=True)
class PackageRule:
    code: str
    name: str
    pricing_mode: str = "per_person_per_night"  # per_person_per_night | per_room_per_night | flat_per_stay
    adult_price: Decimal = Decimal("0.00")
    child_price: Decimal = Decimal("0.00")
    flat_price: Decimal = Decimal("0.00")
    discount_pct: Decimal = Decimal("0.00")
    meal_plan_code: str | None = None
    min_nights: int = 1
    valid_from: date | None = None
    valid_to: date | None = None
    room_type_id: str | None = None
    is_active: bool = True


@dataclass(frozen=True)
class NightQuote:
    stay_date: date
    base_rate: Decimal
    effective_rate: Decimal
    applied_plan: str | None
    room_rate: Decimal = Decimal("0.00")
    occupancy_surcharge: Decimal = Decimal("0.00")
    package_surcharge: Decimal = Decimal("0.00")
    offer_applied: str | None = None


@dataclass(frozen=True)
class StayQuote:
    nights: int
    nightly_breakdown: list[NightQuote]
    room_subtotal: Decimal
    discount_amount: Decimal
    promo_applied: str | None
    taxable_subtotal: Decimal
    service_charge_amount: Decimal
    tax_amount: Decimal
    total_amount: Decimal
    tax_mode: str
    room_only_subtotal: Decimal = Decimal("0.00")
    occupancy_surcharge_total: Decimal = Decimal("0.00")
    package_total: Decimal = Decimal("0.00")
    package_applied: str | None = None
    special_offer_discount_total: Decimal = Decimal("0.00")


def _apply_modifier(reference_rate: Decimal, modifier_type: str, modifier_value: Decimal) -> Decimal:
    mv = Decimal(str(modifier_value))
    if modifier_type == "fixed":
        out = money(mv)
    elif modifier_type == "percent":
        out = money(reference_rate * (Decimal("100") + mv) / Decimal("100"))
    elif modifier_type == "delta":
        out = money(reference_rate + mv)
    else:
        out = money(reference_rate)
    return max(out, Decimal("0.00"))


def calculate_stay_quote(
    *,
    base_rate: Decimal | str | float,
    check_in: date,
    check_out: date,
    room_type_id: str | None = None,
    rate_plans: Iterable[RatePlanRule] = (),
    promo: PromoRule | None = None,
    tax_rate_pct: Decimal | str | float = Decimal("0.00"),
    service_charge_pct: Decimal | str | float = Decimal("0.00"),
    tax_mode: str = "exclusive",
    booking_date: date | None = None,
    date_overrides: dict[date, Decimal] | None = None,
    rate_floor: Decimal | None = None,
    rate_ceiling: Decimal | None = None,
    meal_supplement_per_night: Decimal | str | float = Decimal("0.00"),
    meal_child_supplement_per_night: Decimal | str | float = Decimal("0.00"),
    multiply_meal_by_party: bool = False,
    corporate_discount_pct: Decimal | str | float = Decimal("0.00"),
    corporate_fixed_rate: Decimal | None = None,
    adults: int = 2,
    children: int = 0,
    base_occupancy: int = 2,
    extra_adult_rate: Decimal | str | float = Decimal("0.00"),
    extra_child_rate: Decimal | str | float = Decimal("0.00"),
    package: PackageRule | None = None,
) -> StayQuote:
    """Compute exact night-by-night pricing: seasonal/weekend rules, special offers, per-person occupancy, packages, promo & taxes."""
    if check_out <= check_in:
        raise ValueError("check_out must be strictly after check_in")

    base = money(base_rate)
    if base < Decimal("0.00"):
        raise ValueError("base_rate must be non-negative")

    nights = (check_out - check_in).days
    ref_day = booking_date or date.today()
    advance_days = (check_in - ref_day).days

    eligible_plans = [
        p
        for p in rate_plans
        if p.is_active
        and nights >= p.min_nights
        and (p.max_nights is None or nights <= p.max_nights)
        and (p.advance_min_days is None or advance_days >= p.advance_min_days)
        and (p.advance_max_days is None or advance_days <= p.advance_max_days)
        and (p.room_type_id is None or (room_type_id and str(p.room_type_id) == str(room_type_id)))
    ]
    base_plans = sorted(
        [p for p in eligible_plans if p.rule_type != "special_offer" and not p.is_stackable],
        key=lambda p: (1 if p.room_type_id else 0, p.priority),
        reverse=True,
    )
    offer_plans = sorted(
        [p for p in eligible_plans if p.rule_type == "special_offer" or p.is_stackable],
        key=lambda p: (1 if p.room_type_id else 0, p.priority),
        reverse=True,
    )

    pkg_active: PackageRule | None = None
    if package and package.is_active and nights >= package.min_nights:
        rt_ok = package.room_type_id is None or (room_type_id and str(package.room_type_id) == str(room_type_id))
        dates_ok = (package.valid_from is None or check_in >= package.valid_from) and (
            package.valid_to is None or check_in <= package.valid_to
        )
        if rt_ok and dates_ok:
            pkg_active = package

    eff_adults = max(1, int(adults or 1))
    eff_children = max(0, int(children or 0))
    eff_base_occ = max(1, int(base_occupancy or 1))
    extra_adults = max(0, eff_adults - eff_base_occ)
    occ_surcharge_night = money(
        Decimal(extra_adults) * money(extra_adult_rate) + Decimal(eff_children) * money(extra_child_rate)
    )

    meal_supp = money(meal_supplement_per_night)
    meal_child_supp = money(meal_child_supplement_per_night)
    corp_disc_pct = Decimal(str(corporate_discount_pct or 0))

    # Pre-split flat_per_stay packages cleanly so exact cent total is preserved
    flat_pkg_per_night = Decimal("0.00")
    flat_pkg_remainder = Decimal("0.00")
    if pkg_active and pkg_active.pricing_mode == "flat_per_stay":
        total_flat = money(pkg_active.flat_price)
        flat_pkg_per_night = money(total_flat / Decimal(nights))
        flat_pkg_remainder = money(total_flat - (flat_pkg_per_night * Decimal(nights)))

    breakdown: list[NightQuote] = []
    subtotal = Decimal("0.00")
    room_only_total = Decimal("0.00")
    occ_total = Decimal("0.00")
    pkg_total = Decimal("0.00")
    offer_discount_total = Decimal("0.00")

    for offset in range(nights):
        d = check_in + timedelta(days=offset)
        dow = d.weekday()

        matched: RatePlanRule | None = None
        for plan in base_plans:
            if plan.start_date <= d <= plan.end_date and dow in plan.days_of_week:
                matched = plan
                break

        room_rate = base
        plan_label = matched.name if matched else None
        if date_overrides and d in date_overrides and date_overrides[d] is not None:
            room_rate = money(date_overrides[d])
            plan_label = "Rate Calendar Override"
        elif corporate_fixed_rate is not None:
            room_rate = money(corporate_fixed_rate)
            plan_label = "Corporate Contract Rate"
        elif matched is not None:
            room_rate = _apply_modifier(base, matched.modifier_type, matched.modifier_value)

        # Stack matching Special Offer (Early Bird, Last Minute, Long Stay, etc.)
        matched_offer: RatePlanRule | None = None
        if corporate_fixed_rate is None:
            for offer in offer_plans:
                if offer.start_date <= d <= offer.end_date and dow in offer.days_of_week:
                    matched_offer = offer
                    break

        offer_label: str | None = None
        if matched_offer is not None:
            pre_offer = room_rate
            room_rate = _apply_modifier(pre_offer, matched_offer.modifier_type, matched_offer.modifier_value)
            offer_label = matched_offer.name
            if pre_offer > room_rate:
                offer_discount_total += money(pre_offer - room_rate)
            plan_label = f"{plan_label} + {offer_label}" if plan_label else offer_label

        # Package room-bundle discount if configured
        if pkg_active and pkg_active.discount_pct > Decimal("0") and corporate_fixed_rate is None:
            room_rate = money(
                room_rate * (Decimal("100") - min(Decimal(str(pkg_active.discount_pct)), Decimal("100"))) / Decimal("100")
            )

        if corp_disc_pct > Decimal("0") and corporate_fixed_rate is None:
            room_rate = money(room_rate * (Decimal("100") - min(corp_disc_pct, Decimal("100"))) / Decimal("100"))
            if not plan_label:
                plan_label = f"Corporate -{corp_disc_pct}%"

        if rate_floor is not None and room_rate < money(rate_floor):
            room_rate = money(rate_floor)
        if rate_ceiling is not None and room_rate > money(rate_ceiling):
            room_rate = money(rate_ceiling)

        # Per-night Package or Meal Plan surcharge
        pkg_night = Decimal("0.00")
        if pkg_active:
            if pkg_active.pricing_mode == "per_person_per_night":
                pkg_night = money(
                    Decimal(eff_adults) * money(pkg_active.adult_price)
                    + Decimal(eff_children) * money(pkg_active.child_price)
                )
            elif pkg_active.pricing_mode == "per_room_per_night":
                pkg_night = money(pkg_active.flat_price)
            elif pkg_active.pricing_mode == "flat_per_stay":
                pkg_night = flat_pkg_per_night + (flat_pkg_remainder if offset == 0 else Decimal("0.00"))
        elif meal_supp > Decimal("0.00") or meal_child_supp > Decimal("0.00"):
            if multiply_meal_by_party:
                pkg_night = money(Decimal(eff_adults) * meal_supp + Decimal(eff_children) * meal_child_supp)
            else:
                pkg_night = meal_supp

        effective = money(room_rate + occ_surcharge_night + pkg_night)
        breakdown.append(
            NightQuote(
                stay_date=d,
                base_rate=base,
                effective_rate=effective,
                applied_plan=plan_label,
                room_rate=room_rate,
                occupancy_surcharge=occ_surcharge_night,
                package_surcharge=pkg_night,
                offer_applied=offer_label,
            )
        )
        subtotal += effective
        room_only_total += room_rate
        occ_total += occ_surcharge_night
        pkg_total += pkg_night

    subtotal = money(subtotal)
    room_only_total = money(room_only_total)
    occ_total = money(occ_total)
    pkg_total = money(pkg_total)
    offer_discount_total = money(offer_discount_total)

    # Promo code validation & discount
    discount = Decimal("0.00")
    promo_applied: str | None = None
    if promo and promo.is_active:
        within_dates = (promo.valid_from is None or ref_day >= promo.valid_from) and (
            promo.valid_to is None or ref_day <= promo.valid_to
        )
        within_uses = promo.max_uses is None or promo.current_uses < promo.max_uses
        meets_nights = nights >= max(1, int(promo.min_nights or 1))
        meets_subtotal = subtotal >= money(promo.min_subtotal or 0)
        if within_dates and within_uses and meets_nights and meets_subtotal:
            dv = Decimal(str(promo.discount_value))
            if promo.discount_type == "percent":
                capped_pct = min(max(dv, Decimal("0")), Decimal("100"))
                discount = money(subtotal * capped_pct / Decimal("100"))
            elif promo.discount_type == "fixed":
                discount = money(min(max(dv, Decimal("0")), subtotal))
            promo_applied = promo.code.upper()

    after_discount = money(max(subtotal - discount, Decimal("0.00")))
    tax_pct = Decimal(str(tax_rate_pct))
    svc_pct = Decimal(str(service_charge_pct))
    mode = tax_mode.lower() if tax_mode in ("exclusive", "inclusive") else "exclusive"

    if mode == "inclusive":
        combined_divisor = Decimal("1") + (tax_pct + svc_pct) / Decimal("100")
        net_base = money(after_discount / combined_divisor) if combined_divisor > 0 else after_discount
        service_charge = money(net_base * svc_pct / Decimal("100"))
        tax_amount = money(after_discount - net_base - service_charge)
        total = after_discount
        taxable = net_base
    else:
        service_charge = money(after_discount * svc_pct / Decimal("100"))
        taxable = money(after_discount + service_charge)
        tax_amount = money(taxable * tax_pct / Decimal("100"))
        total = money(after_discount + service_charge + tax_amount)

    return StayQuote(
        nights=nights,
        nightly_breakdown=breakdown,
        room_subtotal=subtotal,
        discount_amount=discount,
        promo_applied=promo_applied,
        taxable_subtotal=taxable,
        service_charge_amount=service_charge,
        tax_amount=tax_amount,
        total_amount=total,
        tax_mode=mode,
        room_only_subtotal=room_only_total,
        occupancy_surcharge_total=occ_total,
        package_total=pkg_total,
        package_applied=pkg_active.name if pkg_active else None,
        special_offer_discount_total=offer_discount_total,
    )
