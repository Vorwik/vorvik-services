"""Phase 1 Commercial QA Suite: Decimal pricing/tax invariants, RBAC matrix, and tenant isolation."""

from __future__ import annotations

import sys
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest
from fastapi import HTTPException

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "packages" / "vorvik-shared"))

from vorvik_shared.pricing import PromoRule, RatePlanRule, calculate_stay_quote
from vorvik_shared.security import TenantContext


def test_pricing_weekday_weekend_and_priority_precedence():
    """Room-type specific plan overrides property-wide plan; weekend surge applies strictly on Fri/Sat."""
    # 2026-12-10 is Thu (3), 11 is Fri (4), 12 is Sat (5), 13 is Sun (6)
    plans = [
        RatePlanRule(
            id="p-weekend",
            name="Weekend +20%",
            room_type_id=None,
            start_date=date(2026, 12, 1),
            end_date=date(2026, 12, 31),
            days_of_week=(4, 5),
            modifier_type="percent",
            modifier_value=Decimal("20"),
            priority=10,
        ),
        RatePlanRule(
            id="p-suite-sat",
            name="Suite Gala Saturday",
            room_type_id="rt-suite",
            start_date=date(2026, 12, 12),
            end_date=date(2026, 12, 12),
            days_of_week=(5,),
            modifier_type="fixed",
            modifier_value=Decimal("500.00"),
            priority=5,
        ),
    ]

    quote = calculate_stay_quote(
        base_rate=Decimal("200.00"),
        check_in=date(2026, 12, 10),
        check_out=date(2026, 12, 13),  # Thu, Fri, Sat (3 nights)
        room_type_id="rt-suite",
        rate_plans=plans,
        tax_rate_pct=Decimal("10.00"),
        service_charge_pct=Decimal("5.00"),
        tax_mode="exclusive",
    )

    assert quote.nights == 3
    assert [n.effective_rate for n in quote.nightly_breakdown] == [
        Decimal("200.00"),  # Thu base
        Decimal("240.00"),  # Fri +20%
        Decimal("500.00"),  # Sat room-type fixed override
    ]
    assert quote.room_subtotal == Decimal("940.00")
    assert quote.service_charge_amount == Decimal("47.00")  # 5% of 940
    assert quote.taxable_subtotal == Decimal("987.00")
    assert quote.tax_amount == Decimal("98.70")  # 10% of 987
    assert quote.total_amount == Decimal("1085.70")


def test_pricing_tax_inclusive_vat_extraction_exact_cents():
    """Tax-inclusive pricing must extract net + tax cleanly so total never exceeds gross."""
    quote = calculate_stay_quote(
        base_rate=Decimal("119.00"),
        check_in=date(2026, 12, 10),
        check_out=date(2026, 12, 12),  # 2 nights = 238.00 gross
        tax_rate_pct=Decimal("19.00"),
        tax_mode="inclusive",
    )
    assert quote.room_subtotal == Decimal("238.00")
    assert quote.taxable_subtotal == Decimal("200.00")
    assert quote.tax_amount == Decimal("38.00")
    assert quote.total_amount == Decimal("238.00")


def test_promo_code_validation_and_caps():
    """Active promo applies; expired or exhausted promo is ignored; fixed discount never goes negative."""
    active_promo = PromoRule(
        code="DIRECT15",
        discount_type="percent",
        discount_value=Decimal("15"),
        valid_from=date(2026, 1, 1),
        valid_to=date(2026, 12, 31),
        max_uses=100,
        current_uses=5,
    )
    q1 = calculate_stay_quote(
        base_rate=Decimal("100.00"),
        check_in=date(2026, 12, 10),
        check_out=date(2026, 12, 12),
        promo=active_promo,
        booking_date=date(2026, 12, 1),
    )
    assert q1.promo_applied == "DIRECT15"
    assert q1.discount_amount == Decimal("30.00")
    assert q1.total_amount == Decimal("170.00")

    exhausted = PromoRule(
        code="LIMIT1",
        discount_type="fixed",
        discount_value=Decimal("50"),
        max_uses=1,
        current_uses=1,
    )
    q2 = calculate_stay_quote(
        base_rate=Decimal("100.00"),
        check_in=date(2026, 12, 10),
        check_out=date(2026, 12, 11),
        promo=exhausted,
    )
    assert q2.promo_applied is None
    assert q2.discount_amount == Decimal("0.00")

    huge_fixed = PromoRule(code="FREE", discount_type="fixed", discount_value=Decimal("999.00"))
    q3 = calculate_stay_quote(
        base_rate=Decimal("80.00"),
        check_in=date(2026, 12, 10),
        check_out=date(2026, 12, 11),
        promo=huge_fixed,
    )
    assert q3.discount_amount == Decimal("80.00")
    assert q3.total_amount == Decimal("0.00")


def test_pricing_rejects_invalid_dates_and_negative_rates():
    with pytest.raises(ValueError):
        calculate_stay_quote(
            base_rate=Decimal("100"),
            check_in=date(2026, 12, 10),
            check_out=date(2026, 12, 10),
        )
    with pytest.raises(ValueError):
        calculate_stay_quote(
            base_rate=Decimal("-10"),
            check_in=date(2026, 12, 10),
            check_out=date(2026, 12, 11),
        )


def test_rbac_role_isolation_matrix():
    """Housekeepers, Receptionists, and Accountants must stay strictly inside their commercial roles."""
    hk = TenantContext("u1", "hk@hotel.com", "HK", "org-a", "Housekeeping", ["prop-1"])
    assert hk.has_permission("operations:housekeeping")
    assert hk.has_permission("rooms:read")
    for forbidden in ("billing:read", "billing:write", "analytics:read", "staff:manage", "rooms:manage", "audit:read"):
        assert not hk.has_permission(forbidden), f"Housekeeping must NOT have {forbidden}"

    rec = TenantContext("u2", "fd@hotel.com", "FD", "org-a", "Receptionist", ["prop-1"])
    assert rec.has_permission("reservations:write")
    assert rec.has_permission("operations:front_desk")
    assert rec.has_permission("billing:write")
    for forbidden in ("staff:manage", "audit:read", "billing:refund", "property:manage"):
        assert not rec.has_permission(forbidden), f"Receptionist must NOT have {forbidden}"

    acc = TenantContext("u3", "acc@hotel.com", "Acc", "org-a", "Accountant", ["*"])
    assert acc.has_permission("billing:refund")
    assert acc.has_permission("audit:read")
    assert acc.has_permission("analytics:read")
    assert not acc.has_permission("rooms:manage")
    assert not acc.has_permission("staff:manage")


def test_cross_tenant_and_property_scope_enforcement():
    """Hotel A user must NEVER access Hotel B's org or unauthorized property."""
    ctx = TenantContext("u1", "gm@hotela.com", "GM", "org-a", "Manager", ["prop-a1"])
    ctx.assert_tenant_scope("org-a", "prop-a1")

    with pytest.raises(HTTPException) as exc_org:
        ctx.assert_tenant_scope("org-b", "prop-b1")
    assert exc_org.value.status_code == 403

    with pytest.raises(HTTPException) as exc_prop:
        ctx.assert_tenant_scope("org-a", "prop-a2")
    assert exc_prop.value.status_code == 403
