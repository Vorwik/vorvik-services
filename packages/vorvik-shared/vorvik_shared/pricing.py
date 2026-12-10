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


@dataclass(frozen=True)
class NightQuote:
    stay_date: date
    base_rate: Decimal
    effective_rate: Decimal
    applied_plan: str | None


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
    corporate_discount_pct: Decimal | str | float = Decimal("0.00"),
    corporate_fixed_rate: Decimal | None = None,
) -> StayQuote:
    """Compute exact night-by-night pricing, seasonal/weekend rate overrides, promo, and taxes."""
    if check_out <= check_in:
        raise ValueError("check_out must be strictly after check_in")

    base = money(base_rate)
    if base < Decimal("0.00"):
        raise ValueError("base_rate must be non-negative")

    nights = (check_out - check_in).days
    active_plans = sorted(
        [
            p
            for p in rate_plans
            if p.is_active
            and nights >= p.min_nights
            and (p.room_type_id is None or (room_type_id and str(p.room_type_id) == str(room_type_id)))
        ],
        key=lambda p: (1 if p.room_type_id else 0, p.priority),
        reverse=True,
    )

    breakdown: list[NightQuote] = []
    subtotal = Decimal("0.00")

    meal_supp = money(meal_supplement_per_night)
    corp_disc_pct = Decimal(str(corporate_discount_pct or 0))
    for offset in range(nights):
        d = check_in + timedelta(days=offset)
        dow = d.weekday()
        matched: RatePlanRule | None = None
        for plan in active_plans:
            if plan.start_date <= d <= plan.end_date and dow in plan.days_of_week:
                matched = plan
                break

        effective = base
        plan_label = matched.name if matched else None
        if date_overrides and d in date_overrides and date_overrides[d] is not None:
            effective = money(date_overrides[d])
            plan_label = "Rate Calendar Override"
        elif corporate_fixed_rate is not None:
            effective = money(corporate_fixed_rate)
            plan_label = "Corporate Contract Rate"
        elif matched is not None:
            mv = Decimal(str(matched.modifier_value))
            if matched.modifier_type == "fixed":
                effective = money(mv)
            elif matched.modifier_type == "percent":
                effective = money(base * (Decimal("100") + mv) / Decimal("100"))
            elif matched.modifier_type == "delta":
                effective = money(base + mv)
            if effective < Decimal("0.00"):
                effective = Decimal("0.00")

        if corp_disc_pct > Decimal("0") and corporate_fixed_rate is None:
            effective = money(effective * (Decimal("100") - min(corp_disc_pct, Decimal("100"))) / Decimal("100"))
            if not plan_label:
                plan_label = f"Corporate -{corp_disc_pct}%"

        if rate_floor is not None and effective < money(rate_floor):
            effective = money(rate_floor)
        if rate_ceiling is not None and effective > money(rate_ceiling):
            effective = money(rate_ceiling)

        if meal_supp > Decimal("0.00"):
            effective = money(effective + meal_supp)

        breakdown.append(
            NightQuote(
                stay_date=d,
                base_rate=base,
                effective_rate=effective,
                applied_plan=plan_label,
            )
        )
        subtotal += effective

    subtotal = money(subtotal)

    # Promo code validation & discount
    discount = Decimal("0.00")
    promo_applied: str | None = None
    ref_day = booking_date or date.today()
    if promo and promo.is_active:
        within_dates = (promo.valid_from is None or ref_day >= promo.valid_from) and (
            promo.valid_to is None or ref_day <= promo.valid_to
        )
        within_uses = promo.max_uses is None or promo.current_uses < promo.max_uses
        if within_dates and within_uses:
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
        # Extract service charge + tax out of gross total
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
    )
