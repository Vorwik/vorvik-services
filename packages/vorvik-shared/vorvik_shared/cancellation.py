"""VORWIK Commercial B8 Cancellation Policy Evaluation Engine (Cloudbeds / Mews / Opera Standard)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

CENT = Decimal("0.01")


def _money(val: Any, default: str = "0.00") -> Decimal:
    return Decimal(str(val if val is not None else default)).quantize(CENT, rounding=ROUND_HALF_UP)


@dataclass(frozen=True)
class CancellationTierRule:
    min_days_before: int
    max_days_before: int | None
    fee_type: str  # free | first_night | n_nights | percent_total | fixed | full_stay
    fee_value: Decimal = Decimal("0.00")
    label: str = ""


@dataclass(frozen=True)
class CancellationPolicySpec:
    id: str | None
    name: str
    description: str
    tiers: list[CancellationTierRule]
    no_show_fee_type: str = "first_night"
    no_show_fee_value: Decimal = Decimal("1.00")


@dataclass(frozen=True)
class CancellationEvaluation:
    days_before_arrival: int
    policy_name: str
    matched_rule_label: str
    fee_type: str
    penalty_fee: Decimal
    refund_amount: Decimal
    additional_charge_due: Decimal
    retained_paid_amount: Decimal
    explanation: str


def parse_policy_tiers(raw_tiers: list[dict[str, Any]] | None) -> list[CancellationTierRule]:
    parsed: list[CancellationTierRule] = []
    for t in raw_tiers or []:
        min_d = max(0, int(t.get("minDaysBefore") if "minDaysBefore" in t else t.get("min_days_before", 0)))
        raw_max = t.get("maxDaysBefore") if "maxDaysBefore" in t else t.get("max_days_before")
        max_d = int(raw_max) if raw_max is not None and str(raw_max).strip() != "" else None
        ft = str(t.get("feeType") or t.get("fee_type") or "free").strip().lower()
        fv = _money(t.get("feeValue") if "feeValue" in t else t.get("fee_value", 0))
        lbl = str(t.get("label") or "").strip()
        parsed.append(
            CancellationTierRule(
                min_days_before=min_d,
                max_days_before=max_d,
                fee_type=ft,
                fee_value=fv,
                label=lbl,
            )
        )
    # Sort highest min_days_before first so narrow upper thresholds resolve deterministically
    parsed.sort(key=lambda r: (r.min_days_before, -(r.max_days_before if r.max_days_before is not None else 99999)), reverse=True)
    return parsed


def _compute_fee_amount(
    fee_type: str,
    fee_value: Decimal,
    total_amount: Decimal,
    nightly_rate: Decimal,
    nights: int,
) -> tuple[Decimal, str]:
    ft = (fee_type or "free").lower()
    if ft == "free":
        return Decimal("0.00"), "Free Cancellation (0%)"
    if ft == "full_stay":
        return _money(total_amount), "Non-Refundable (100% of Stay)"
    if ft == "first_night":
        amt = min(total_amount, nightly_rate if nightly_rate > 0 else _money(total_amount / max(1, nights)))
        return _money(amt), "1 Night Penalty"
    if ft == "n_nights":
        n_cnt = max(Decimal("1"), fee_value)
        per_night = nightly_rate if nightly_rate > 0 else _money(total_amount / max(1, nights))
        amt = min(total_amount, _money(per_night * n_cnt))
        return amt, f"{int(n_cnt)} Night(s) Penalty"
    if ft == "percent_total":
        pct = max(Decimal("0"), min(Decimal("100"), fee_value))
        amt = min(total_amount, _money(total_amount * (pct / Decimal("100"))))
        return amt, f"{pct.normalize()}% of Booking Total"
    if ft == "fixed":
        amt = min(total_amount, max(Decimal("0.00"), _money(fee_value)))
        return amt, f"Fixed Fee ({amt:.2f})"
    return Decimal("0.00"), "Free Cancellation"


def evaluate_cancellation_policy(
    *,
    policy: CancellationPolicySpec | None,
    check_in_date: date,
    cancel_date: date | None = None,
    total_amount: Decimal | float | str,
    nightly_rate: Decimal | float | str,
    nights: int = 1,
    paid_amount: Decimal | float | str = 0,
    waive_fee: bool = False,
    override_fee: Decimal | float | str | None = None,
) -> CancellationEvaluation:
    """Evaluate exact cancellation penalty & automatic refund from days-before-arrival tiers."""
    eff_date = cancel_date or date.today()
    days_before = (check_in_date - eff_date).days
    tot = max(Decimal("0.00"), _money(total_amount))
    nr = max(Decimal("0.00"), _money(nightly_rate))
    paid = max(Decimal("0.00"), _money(paid_amount))
    stay_n = max(1, int(nights or 1))

    if waive_fee:
        return CancellationEvaluation(
            days_before_arrival=days_before,
            policy_name=policy.name if policy else "Standard Flexible",
            matched_rule_label="Fee Waived by Staff",
            fee_type="free",
            penalty_fee=Decimal("0.00"),
            refund_amount=paid,
            additional_charge_due=Decimal("0.00"),
            retained_paid_amount=Decimal("0.00"),
            explanation=f"Fee waived ({days_before} day(s) before check-in). Full refund of prepaid {paid:.2f}.",
        )

    if override_fee is not None:
        pen = min(tot, max(Decimal("0.00"), _money(override_fee)))
        ref = max(Decimal("0.00"), _money(paid - pen))
        due = max(Decimal("0.00"), _money(pen - paid))
        ret = min(paid, pen)
        return CancellationEvaluation(
            days_before_arrival=days_before,
            policy_name=policy.name if policy else "Manual Override",
            matched_rule_label=f"Manager Fee Override ({pen:.2f})",
            fee_type="fixed",
            penalty_fee=pen,
            refund_amount=ref,
            additional_charge_due=due,
            retained_paid_amount=ret,
            explanation=f"Override penalty {pen:.2f} applied ({days_before}d before arrival). Paid {paid:.2f} -> Refund {ref:.2f}, Due {due:.2f}.",
        )

    if not policy or not policy.tiers:
        return CancellationEvaluation(
            days_before_arrival=days_before,
            policy_name=policy.name if policy else "No Cancellation Policy (Free)",
            matched_rule_label="Free Cancellation",
            fee_type="free",
            penalty_fee=Decimal("0.00"),
            refund_amount=paid,
            additional_charge_due=Decimal("0.00"),
            retained_paid_amount=Decimal("0.00"),
            explanation=f"No penalty rule configured ({days_before} day(s) before check-in). Refund {paid:.2f}.",
        )

    # Match tier covering effective days_before (treat past check-in days_before < 0 as 0-day late cancel)
    eval_days = max(0, days_before)
    matched: CancellationTierRule | None = None
    for rule in policy.tiers:
        if eval_days >= rule.min_days_before and (rule.max_days_before is None or eval_days <= rule.max_days_before):
            matched = rule
            break

    # Fallback: if no bracket matched, select strict lowest-days tier (if late) or last rule
    if not matched:
        matched = policy.tiers[-1]

    pen, fee_desc = _compute_fee_amount(matched.fee_type, matched.fee_value, tot, nr, stay_n)
    ref = max(Decimal("0.00"), _money(paid - pen))
    due = max(Decimal("0.00"), _money(pen - paid))
    ret = min(paid, pen)

    range_lbl = (
        f">={matched.min_days_before}d"
        if matched.max_days_before is None
        else f"{matched.min_days_before}-{matched.max_days_before}d"
    )
    rule_label = matched.label or f"{range_lbl} before arrival: {fee_desc}"
    expl = (
        f"Cancelled {days_before} day(s) before check-in against '{policy.name}' "
        f"({rule_label}). Penalty: {pen:.2f}; Prepaid: {paid:.2f} -> "
        + (f"Auto-Refund: {ref:.2f}." if ref > 0 else f"Additional Fee Due: {due:.2f}." if due > 0 else "Settled cleanly (0.00 due).")
    )
    return CancellationEvaluation(
        days_before_arrival=days_before,
        policy_name=policy.name,
        matched_rule_label=rule_label,
        fee_type=matched.fee_type,
        penalty_fee=pen,
        refund_amount=ref,
        additional_charge_due=due,
        retained_paid_amount=ret,
        explanation=expl,
    )
