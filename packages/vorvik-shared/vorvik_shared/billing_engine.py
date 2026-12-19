"""
VORWIK Hospitality — Requirement 4.5 Authoritative Billing & Invoicing Domain Engine.

All calculations use Decimal + ROUND_HALF_UP arithmetic so line items, taxes,
discounts, split bills, advances, allocations, credit notes and corporate ageing
reconcile to the exact cent with zero binary floating-point drift.
"""

from __future__ import annotations

from datetime import date
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Sequence

MONEY_Q = Decimal("0.01")
RATE_Q = Decimal("0.0001")
ENGINE_VERSION = "vorvik-billing-4.5.1"


def d_money(value: Any) -> Decimal:
    return Decimal(str(value if value is not None else "0")).quantize(MONEY_Q, rounding=ROUND_HALF_UP)


def d_raw(value: Any) -> Decimal:
    return Decimal(str(value if value is not None else "0"))


def format_fiscal_doc_number(prefix: str, year: int, sequence_no: int) -> str:
    clean_prefix = "".join(ch for ch in (prefix or "INV").upper() if ch.isalnum() or ch == "-")[:16] or "INV"
    return f"{clean_prefix}-{int(year):04d}-{int(sequence_no):04d}"


def normalize_ageing_thresholds(raw: Sequence[int] | None = None) -> tuple[int, int, int]:
    if raw and len(raw) >= 3:
        vals = sorted(max(1, int(x)) for x in raw[:3])
        return vals[0], vals[1], vals[2]
    return (30, 60, 90)


def classify_ageing_bucket(days_overdue: int, thresholds: Sequence[int] | None = None) -> str:
    t1, t2, t3 = normalize_ageing_thresholds(thresholds)
    if days_overdue <= 0:
        return "Current"
    if days_overdue <= t1:
        return f"1-{t1} Days"
    if days_overdue <= t2:
        return f"{t1 + 1}-{t2} Days"
    if days_overdue <= t3:
        return f"{t2 + 1}-{t3} Days"
    return f"{t3}+ Days"


def _rule_applies_to_category(rule: dict[str, Any], category: str, service_date: date | None) -> bool:
    if not rule.get("is_active", True):
        return False
    eff_from = rule.get("effective_from")
    eff_to = rule.get("effective_to")
    check_date = service_date or date.today()
    if eff_from and isinstance(eff_from, date) and check_date < eff_from:
        return False
    if eff_to and isinstance(eff_to, date) and check_date > eff_to:
        return False
    cats = rule.get("applicable_categories") or ["all"]
    if isinstance(cats, str):
        cats = [c.strip() for c in cats.split(",") if c.strip()]
    cat_low = (category or "room").strip().lower()
    norm_cats = [str(c).strip().lower() for c in cats]
    if not norm_cats or "all" in norm_cats or "*" in norm_cats:
        return True
    return cat_low in norm_cats


def calculate_tax_breakdown(
    *,
    unit_price: Any,
    quantity: Any = 1,
    category: str = "room",
    tax_rules: Sequence[dict[str, Any]] = (),
    discount_amount: Any = 0,
    discount_before_tax: bool = True,
    service_date: date | None = None,
    tax_exempt: bool = False,
    fallback_tax_mode: str = "exclusive",
    fallback_tax_rate_pct: Any = 0,
    fallback_service_charge_pct: Any = 0,
) -> dict[str, Any]:
    """
    Centralized multi-tax & service-charge engine producing an immutable snapshot.

    Supports:
    - Property-configured rules (VAT, SSCL, Tourism Levy, Service Charge, custom fees)
    - Percentage or fixed-per-unit rules
    - Inclusive vs exclusive pricing (exact mathematical decomposition)
    - Ordered independent and compound/cascading rules (`compound_on_codes` or prior order)
    - Discounts applied before tax or after tax
    - Line exemptions (respecting each rule's `allow_exemption` flag)
    """
    qty = d_raw(quantity)
    if qty <= Decimal("0"):
        qty = Decimal("1")
    price = d_raw(unit_price)
    raw_subtotal = d_money(price * qty)
    disc_req = d_money(max(Decimal("0.00"), d_raw(discount_amount)))
    if disc_req > raw_subtotal:
        disc_req = raw_subtotal

    active_rules = [r for r in tax_rules if _rule_applies_to_category(r, category, service_date)]
    if not active_rules and (d_raw(fallback_service_charge_pct) > 0 or d_raw(fallback_tax_rate_pct) > 0):
        # Seamless fallback to legacy property flat fields when custom bil.tax_components are not yet configured
        synthetic: list[dict[str, Any]] = []
        if d_raw(fallback_service_charge_pct) > 0:
            synthetic.append(
                {
                    "code": "SVC",
                    "name": "Service Charge",
                    "rate_type": "percentage",
                    "rate_value": fallback_service_charge_pct,
                    "tax_mode": fallback_tax_mode or "exclusive",
                    "calc_order": 10,
                    "is_compound": False,
                    "compound_on_codes": [],
                    "allow_exemption": False,
                    "component_kind": "service_charge",
                    "is_active": True,
                }
            )
        if d_raw(fallback_tax_rate_pct) > 0:
            synthetic.append(
                {
                    "code": "TAX",
                    "name": "Property Tax / VAT",
                    "rate_type": "percentage",
                    "rate_value": fallback_tax_rate_pct,
                    "tax_mode": fallback_tax_mode or "exclusive",
                    "calc_order": 20,
                    "is_compound": bool(d_raw(fallback_service_charge_pct) > 0),
                    "compound_on_codes": ["SVC"] if d_raw(fallback_service_charge_pct) > 0 else [],
                    "allow_exemption": True,
                    "component_kind": "tax",
                    "is_active": True,
                }
            )
        active_rules = synthetic

    ordered_rules = sorted(active_rules, key=lambda r: (int(r.get("calc_order") or 100), str(r.get("code") or "")))
    applicable: list[dict[str, Any]] = []
    for r in ordered_rules:
        if tax_exempt and r.get("allow_exemption", True):
            continue
        applicable.append(r)

    base_before_tax = d_money(raw_subtotal - disc_req) if discount_before_tax else raw_subtotal

    # Separate inclusive vs exclusive rules cleanly.
    # For inclusive percentage rules, compute effective multiplier M over net base N such that
    # Gross_Inclusive = N * M + sum(fixed_inclusive), so N = (base - fixed_inclusive) / M.
    inc_rules = [r for r in applicable if (r.get("tax_mode") or "exclusive").lower() == "inclusive"]
    exc_rules = [r for r in applicable if (r.get("tax_mode") or "exclusive").lower() != "inclusive"]

    factor_by_code: dict[str, Decimal] = {}
    fixed_inc_total = Decimal("0.00")
    for r in inc_rules:
        code = str(r.get("code") or "").upper()
        rtype = (r.get("rate_type") or "percentage").lower()
        rval = d_raw(r.get("rate_value") or 0)
        if rtype == "fixed_per_unit":
            fixed_inc_total += d_money(rval * qty)
        else:
            pct = rval / Decimal("100")
            if r.get("is_compound"):
                targets = [str(c).upper() for c in (r.get("compound_on_codes") or [])]
                base_factor = Decimal("1") + sum((factor_by_code.get(t, Decimal("0")) for t in (targets or factor_by_code.keys())), Decimal("0"))
                factor_by_code[code] = pct * base_factor
            else:
                factor_by_code[code] = pct

    if inc_rules:
        total_inc_multiplier = Decimal("1") + sum(factor_by_code.values(), Decimal("0"))
        net_raw = max(Decimal("0.00"), (base_before_tax - fixed_inc_total) / total_inc_multiplier)
        net_amount = net_raw.quantize(MONEY_Q, rounding=ROUND_HALF_UP)
    else:
        net_amount = base_before_tax

    applied_components: list[dict[str, Any]] = []
    comp_amounts_by_code: dict[str, Decimal] = {}
    service_charge_total = Decimal("0.00")
    tax_total = Decimal("0.00")

    for r in applicable:
        code = str(r.get("code") or "").upper()
        name = str(r.get("name") or code)
        rtype = (r.get("rate_type") or "percentage").lower()
        rval = d_raw(r.get("rate_value") or 0)
        mode = (r.get("tax_mode") or "exclusive").lower()
        kind = (r.get("component_kind") or ("service_charge" if "SVC" in code or "SERVICE" in name.upper() else "tax")).lower()

        if rtype == "fixed_per_unit":
            taxable_base = qty
            comp_amt = d_money(rval * qty)
        else:
            if r.get("is_compound"):
                targets = [str(c).upper() for c in (r.get("compound_on_codes") or [])]
                if not targets:
                    targets = list(comp_amounts_by_code.keys())
                taxable_base = d_money(net_amount + sum((comp_amounts_by_code.get(t, Decimal("0.00")) for t in targets), Decimal("0.00")))
            else:
                taxable_base = net_amount
            comp_amt = d_money(taxable_base * rval / Decimal("100"))

        comp_amounts_by_code[code] = comp_amt
        if kind == "service_charge":
            service_charge_total = d_money(service_charge_total + comp_amt)
        else:
            tax_total = d_money(tax_total + comp_amt)

        applied_components.append(
            {
                "code": code,
                "name": name,
                "componentKind": kind,
                "rateType": rtype,
                "rateValue": float(rval),
                "taxMode": mode,
                "isCompound": bool(r.get("is_compound")),
                "compoundOnCodes": list(r.get("compound_on_codes") or []),
                "calcOrder": int(r.get("calc_order") or 100),
                "taxableBase": float(taxable_base),
                "amount": float(comp_amt),
            }
        )

    # Guarantee exact mathematical invariant for purely inclusive lines: net + all_inc_taxes == base_before_tax
    rounding_adj = Decimal("0.00")
    if inc_rules and not exc_rules:
        computed_sum = d_money(net_amount + service_charge_total + tax_total)
        diff = d_money(base_before_tax - computed_sum)
        if diff != Decimal("0.00"):
            net_amount = d_money(net_amount + diff)
            rounding_adj = diff

    after_tax_discount = Decimal("0.00") if discount_before_tax else disc_req
    gross_total = d_money(max(Decimal("0.00"), net_amount + service_charge_total + tax_total - after_tax_discount))

    return {
        "engineVersion": ENGINE_VERSION,
        "category": (category or "room").lower(),
        "quantity": float(qty),
        "unitPrice": float(d_money(price)),
        "subtotalBeforeDiscount": float(raw_subtotal),
        "discountAmount": float(disc_req),
        "discountBeforeTax": bool(discount_before_tax),
        "taxableBase": float(net_amount),
        "netAmount": float(net_amount),
        "serviceChargeAmount": float(service_charge_total),
        "taxAmount": float(tax_total),
        "totalTaxAndService": float(d_money(service_charge_total + tax_total)),
        "grossTotal": float(gross_total),
        "taxExempt": bool(tax_exempt),
        "roundingAdjustment": float(rounding_adj),
        "appliedComponents": applied_components,
    }


def compute_split_allocations(
    *,
    original_amount: Any,
    original_tax_amount: Any = 0,
    mode: str = "percentage",
    shares: Sequence[dict[str, Any]] = (),
) -> list[dict[str, Any]]:
    """
    Deterministically split a charge across N bills by percentage (must sum to 100%)
    or fixed amount (must sum to original_amount).
    Any rounding remainder is deterministically placed on the first tranche so that
    sum(parts) == original_amount and sum(part_taxes) == original_tax_amount ALWAYS holds.
    """
    orig = d_money(original_amount)
    orig_tax = d_money(original_tax_amount)
    if orig <= Decimal("0.00"):
        raise ValueError("Only positive charge items can be split")
    if len(shares) < 2:
        raise ValueError("At least 2 split targets are required")

    mode_low = (mode or "percentage").strip().lower()
    out: list[dict[str, Any]] = []

    if mode_low == "percentage":
        pct_vals = [d_raw(s.get("percentage") or 0).quantize(RATE_Q, rounding=ROUND_HALF_UP) for s in shares]
        if any(p <= Decimal("0") for p in pct_vals):
            raise ValueError("Every split percentage must be greater than zero")
        total_pct = sum(pct_vals, Decimal("0"))
        if abs(total_pct - Decimal("100")) > Decimal("0.01"):
            raise ValueError(f"Split percentages must total 100% (got {total_pct}%)")

        raw_amounts = [d_money(orig * p / Decimal("100")) for p in pct_vals]
        rem = d_money(orig - sum(raw_amounts, Decimal("0.00")))
        raw_amounts[0] = d_money(raw_amounts[0] + rem)

        raw_taxes = [d_money(orig_tax * p / Decimal("100")) for p in pct_vals]
        tax_rem = d_money(orig_tax - sum(raw_taxes, Decimal("0.00")))
        raw_taxes[0] = d_money(raw_taxes[0] + tax_rem)

        for idx, s in enumerate(shares):
            out.append(
                {
                    "billId": s.get("billId"),
                    "windowNo": int(s.get("windowNo") or 1),
                    "percentage": float(pct_vals[idx]),
                    "amount": float(raw_amounts[idx]),
                    "taxAmount": float(raw_taxes[idx]),
                }
            )
        return out

    if mode_low == "amount":
        amt_vals = [d_money(s.get("amount") or 0) for s in shares]
        if any(a <= Decimal("0.00") for a in amt_vals):
            raise ValueError("Every split amount must be greater than zero")
        sum_amt = d_money(sum(amt_vals, Decimal("0.00")))
        if abs(sum_amt - orig) > Decimal("0.01"):
            raise ValueError(f"Split amounts ({sum_amt}) must equal original charge amount ({orig})")
        diff = d_money(orig - sum_amt)
        amt_vals[0] = d_money(amt_vals[0] + diff)

        raw_taxes = [d_money(orig_tax * (a / orig)) for a in amt_vals]
        tax_rem = d_money(orig_tax - sum(raw_taxes, Decimal("0.00")))
        raw_taxes[0] = d_money(raw_taxes[0] + tax_rem)

        for idx, s in enumerate(shares):
            out.append(
                {
                    "billId": s.get("billId"),
                    "windowNo": int(s.get("windowNo") or 1),
                    "percentage": float((amt_vals[idx] * Decimal("100") / orig).quantize(MONEY_Q, rounding=ROUND_HALF_UP)),
                    "amount": float(amt_vals[idx]),
                    "taxAmount": float(raw_taxes[idx]),
                }
            )
        return out

    raise ValueError(f"Unsupported split mode '{mode}' (expected percentage or amount)")


DEFAULT_ROLE_DISCOUNT_LIMITS: dict[str, dict[str, Any]] = {
    "Owner": {"maxPct": Decimal("100.00"), "maxFixed": Decimal("9999999.00"), "allowSelfApproval": True},
    "Superadmin": {"maxPct": Decimal("100.00"), "maxFixed": Decimal("9999999.00"), "allowSelfApproval": True},
    "Administrator": {"maxPct": Decimal("100.00"), "maxFixed": Decimal("9999999.00"), "allowSelfApproval": True},
    "General Manager": {"maxPct": Decimal("100.00"), "maxFixed": Decimal("9999999.00"), "allowSelfApproval": True},
    "Manager": {"maxPct": Decimal("50.00"), "maxFixed": Decimal("50000.00"), "allowSelfApproval": False},
    "Finance Manager": {"maxPct": Decimal("50.00"), "maxFixed": Decimal("50000.00"), "allowSelfApproval": False},
    "Accountant": {"maxPct": Decimal("35.00"), "maxFixed": Decimal("35000.00"), "allowSelfApproval": False},
    "Department Manager": {"maxPct": Decimal("20.00"), "maxFixed": Decimal("15000.00"), "allowSelfApproval": False},
    "F&B Manager": {"maxPct": Decimal("25.00"), "maxFixed": Decimal("15000.00"), "allowSelfApproval": False},
    "Receptionist": {"maxPct": Decimal("10.00"), "maxFixed": Decimal("5000.00"), "allowSelfApproval": False},
    "Cashier": {"maxPct": Decimal("5.00"), "maxFixed": Decimal("2500.00"), "allowSelfApproval": False},
    "Waiter": {"maxPct": Decimal("0.00"), "maxFixed": Decimal("0.00"), "allowSelfApproval": False},
}


def evaluate_discount_limit(
    *,
    role: str,
    original_amount: Any,
    discount_type: str,
    discount_value: Any,
    configured_policy: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Compute exact discount amount and determine whether manager approval is required."""
    orig = d_money(original_amount)
    if orig <= Decimal("0.00"):
        raise ValueError("Original amount must be greater than zero")
    dtype = (discount_type or "percentage").strip().lower()
    val = d_raw(discount_value or 0)
    if val <= Decimal("0"):
        raise ValueError("Discount value must be greater than zero")

    if dtype == "percentage":
        if val > Decimal("100"):
            raise ValueError("Percentage discount cannot exceed 100%")
        disc_amt = d_money(orig * val / Decimal("100"))
        equiv_pct = d_money(val)
    elif dtype == "fixed":
        disc_amt = d_money(val)
        if disc_amt > orig:
            raise ValueError("Fixed discount cannot exceed the original eligible amount")
        equiv_pct = d_money((disc_amt * Decimal("100")) / orig)
    else:
        raise ValueError("discount_type must be percentage or fixed")

    fallback = DEFAULT_ROLE_DISCOUNT_LIMITS.get(role, {"maxPct": Decimal("0.00"), "maxFixed": Decimal("0.00"), "allowSelfApproval": False})
    max_pct = d_money(configured_policy["max_pct"]) if configured_policy else fallback["maxPct"]
    max_fixed = d_money(configured_policy["max_fixed_amount"]) if configured_policy else fallback["maxFixed"]
    allow_self = bool(configured_policy.get("allow_self_approval")) if configured_policy else bool(fallback["allowSelfApproval"])

    exceeds_pct = equiv_pct > max_pct
    exceeds_fixed = disc_amt > max_fixed
    requires_approval = exceeds_pct or exceeds_fixed

    return {
        "discountType": dtype,
        "discountValue": float(d_money(val)),
        "discountAmount": float(disc_amt),
        "equivalentPct": float(equiv_pct),
        "finalAmount": float(d_money(orig - disc_amt)),
        "roleMaxPct": float(max_pct),
        "roleMaxFixed": float(max_fixed),
        "allowSelfApproval": allow_self,
        "requiresApproval": requires_approval,
        "exceedsReason": (
            f"Requested discount ({equiv_pct}% / {disc_amt}) exceeds {role} limit ({max_pct}% / {max_fixed})"
            if requires_approval
            else ""
        ),
    }


def evaluate_refund_request(
    *,
    role: str,
    confirmed_paid_amount: Any,
    already_refunded_amount: Any,
    requested_refund_amount: Any,
    max_direct_refund_without_approval: Any = 0,
    has_direct_refund_perm: bool = False,
) -> dict[str, Any]:
    paid = d_money(confirmed_paid_amount)
    refunded = d_money(already_refunded_amount)
    req = d_money(requested_refund_amount)
    remaining = d_money(max(Decimal("0.00"), paid - refunded))
    if req <= Decimal("0.00"):
        raise ValueError("Refund amount must be positive")
    if req > remaining:
        raise ValueError(f"Refund amount ({req}) exceeds refundable remaining balance ({remaining})")

    threshold = d_money(max_direct_refund_without_approval or 0)
    needs_approval = (not has_direct_refund_perm) or (threshold > Decimal("0.00") and req > threshold and role not in ("Owner", "Superadmin", "Administrator", "General Manager"))
    return {
        "refundableRemaining": float(remaining),
        "requestedAmount": float(req),
        "requiresApproval": bool(needs_approval),
    }
