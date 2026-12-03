"""
VORWIK PMS Mandatory Regression Suite:
- Security: Argon2id hashing, JWT lifecycle, RBAC, Multi-tenant isolation (Hotel A vs Hotel B)
- Reservation Integrity: Half-open [check_in, check_out) boundaries, state machine transitions
- Financial Integrity: Fixed-precision Decimal tax & stay totals
"""

from datetime import date
from decimal import Decimal
import pytest
from fastapi import HTTPException

from vorvik_shared.domain import (
    calculate_stay_price,
    stays_overlap,
    to_money,
    validate_reservation_transition,
)
from vorvik_shared.security import (
    TenantContext,
    create_access_token,
    decode_access_token,
    generate_refresh_token,
    hash_password,
    hash_refresh_token,
    verify_password,
)


def test_argon2id_password_hashing_never_plaintext():
    pw = "Vorvik2026!Secure"
    hashed = hash_password(pw)
    assert hashed != pw
    assert hashed.startswith("$argon2id$")
    assert verify_password(pw, hashed) is True
    assert verify_password("WrongPassword!", hashed) is False


def test_jwt_and_rotating_refresh_tokens():
    token = create_access_token(
        user_id="user-1",
        email="elena.r@alderhouse.ch",
        full_name="Elena Rostova",
        organization_id="org-hotel-a",
        role="Manager",
        property_ids=["prop-alder"],
    )
    ctx = decode_access_token(token)
    assert ctx.user_id == "user-1"
    assert ctx.organization_id == "org-hotel-a"
    assert ctx.role == "Manager"

    raw_a, hash_a = generate_refresh_token()
    raw_b, hash_b = generate_refresh_token()
    assert raw_a != raw_b
    assert hash_a == hash_refresh_token(raw_a)
    assert hash_a != hash_b


def test_cross_tenant_isolation_blocks_hotel_b():
    hotel_a_user = TenantContext(
        user_id="user-a",
        email="staff@hotela.ch",
        full_name="Hotel A Manager",
        organization_id="org-hotel-a",
        role="Manager",
        property_ids=["prop-a1"],
    )
    # Same tenant & assigned property -> allowed
    hotel_a_user.assert_tenant_scope("org-hotel-a", "prop-a1")

    # Different organization -> 403 Forbidden
    with pytest.raises(HTTPException) as exc_org:
        hotel_a_user.assert_tenant_scope("org-hotel-b", "prop-b1")
    assert exc_org.value.status_code == 403

    # Same organization, unassigned property -> 403 Forbidden
    with pytest.raises(HTTPException) as exc_prop:
        hotel_a_user.assert_tenant_scope("org-hotel-a", "prop-a2")
    assert exc_prop.value.status_code == 403


def test_rbac_blocks_receptionist_from_refunds_and_role_changes():
    receptionist = TenantContext(
        user_id="u-rec",
        email="sofia.l@alderhouse.ch",
        full_name="Sofia Lind",
        organization_id="org-a",
        role="Receptionist",
        property_ids=["prop-1"],
    )
    accountant = TenantContext(
        user_id="u-acc",
        email="d.chen@vorvik.ch",
        full_name="Daniel Chen",
        organization_id="org-a",
        role="Accountant",
        property_ids=["*"],
    )
    assert receptionist.has_permission("reservations:write") is True
    assert receptionist.has_permission("billing:refund") is False
    assert receptionist.has_permission("staff:manage") is False
    assert accountant.has_permission("billing:refund") is True


def test_half_open_stay_date_boundary_june_10():
    # Guest A checks out June 10; Guest B checks in June 10 -> NO overlap
    assert stays_overlap(date(2026, 6, 8), date(2026, 6, 10), date(2026, 6, 10), date(2026, 6, 12)) is False
    # Overlapping night of June 9 -> OVERLAP
    assert stays_overlap(date(2026, 6, 8), date(2026, 6, 10), date(2026, 6, 9), date(2026, 6, 11)) is True

    # Check-out before or equal to check-in -> rejected
    with pytest.raises(ValueError):
        stays_overlap(date(2026, 6, 10), date(2026, 6, 10), date(2026, 6, 11), date(2026, 6, 12))


def test_reservation_state_machine_transitions():
    validate_reservation_transition("Confirmed", "Checked In")
    validate_reservation_transition("Checked In", "Checked Out")
    validate_reservation_transition("Confirmed", "Cancelled")

    with pytest.raises(ValueError):
        validate_reservation_transition("Cancelled", "Checked In")

    with pytest.raises(ValueError):
        validate_reservation_transition("Checked Out", "Cancelled")


def test_decimal_price_calculation_no_float_drift():
    breakdown = calculate_stay_price(
        check_in=date(2026, 12, 1),
        check_out=date(2026, 12, 4),
        nightly_rate=Decimal("258.60"),
        vat_percent=Decimal("3.8"),
        city_tax_per_night=Decimal("3.50"),
    )
    assert breakdown.nights == 3
    assert breakdown.room_subtotal == Decimal("775.80")
    assert breakdown.vat_amount == Decimal("29.48")
    assert breakdown.city_tax_amount == Decimal("10.50")
    assert breakdown.total_amount == Decimal("815.78")
    assert to_money("0.1") + to_money("0.2") == Decimal("0.30")


def test_event_envelope_and_partition_key_deterministic():
    from vorvik_shared.events import build_event_envelope, partition_key_for_event

    env = build_event_envelope(
        event_id="evt-123",
        event_type="reservation.created",
        organization_id="org-hotel-a",
        property_id="prop-alder",
        aggregate_type="reservation",
        aggregate_id="res-999",
        payload={"code": "VRV-8855", "nights": 2},
    )
    assert env["event_id"] == "evt-123"
    assert env["event_type"] == "reservation.created"
    assert env["payload"]["code"] == "VRV-8855"
    assert partition_key_for_event(env) == b"org-hotel-a:res-999"


def test_redis_rate_limiter_enforces_limit_and_retry_after():
    import asyncio
    from vorvik_shared.cache import check_rate_limit

    class FakeRedis:
        def __init__(self):
            self.counts: dict[str, int] = {}
            self.ttls: dict[str, int] = {}

        async def incr(self, key: str) -> int:
            self.counts[key] = self.counts.get(key, 0) + 1
            return self.counts[key]

        async def expire(self, key: str, seconds: int) -> bool:
            self.ttls[key] = seconds
            return True

        async def ttl(self, key: str) -> int:
            return self.ttls.get(key, 60)

    fake = FakeRedis()

    async def _exercise():
        r1 = await check_rate_limit("ratelimit:login:1.2.3.4:a@b.ch", limit=2, window_seconds=60, client=fake)
        r2 = await check_rate_limit("ratelimit:login:1.2.3.4:a@b.ch", limit=2, window_seconds=60, client=fake)
        r3 = await check_rate_limit("ratelimit:login:1.2.3.4:a@b.ch", limit=2, window_seconds=60, client=fake)
        return r1, r2, r3

    r1, r2, r3 = asyncio.run(_exercise())
    assert r1.allowed is True and r1.remaining == 1
    assert r2.allowed is True and r2.remaining == 0
    assert r3.allowed is False and r3.remaining == 0 and r3.retry_after == 60


def test_folio_invoice_pdf_generation_valid_pdf_bytes():
    from vorvik_shared.pdf import render_folio_invoice_pdf

    pdf_bytes = render_folio_invoice_pdf(
        folio_code="FOL-4012",
        reservation_id="VRV-8839",
        guest_name="Henrik Lindqvist",
        room_label="RM 312",
        stay_dates="Nov 29 – Dec 01, 2026",
        status="Open",
        total_amount=614.50,
        balance_amount=364.50,
        charges=[
            {"label": "Room Rate (2 × $240.00)", "amount": 480.0, "isCredit": False},
            {"label": "Deposit Applied (Visa ••4812)", "amount": -250.0, "isCredit": True},
        ],
    )
    assert isinstance(pdf_bytes, bytes)
    assert pdf_bytes.startswith(b"%PDF-")
    assert len(pdf_bytes) > 1000


def test_metric_path_normalization_prevents_cardinality_explosion():
    from vorvik_shared.observability import normalize_metric_path

    assert normalize_metric_path("/api/v1/reservations/VRV-8855/cancel") == "/api/v1/reservations/{id}/cancel"
    assert normalize_metric_path("/api/v1/folios/FOL-4012/invoice/download") == "/api/v1/folios/{id}/invoice/download"
    assert normalize_metric_path("/api/v1/rooms/401/housekeeping") == "/api/v1/rooms/{id}/housekeeping"
    assert (
        normalize_metric_path("/api/v1/staff/11111111-1111-1111-1111-111111111111/role")
        == "/api/v1/staff/{id}/role"
    )


def test_observability_metrics_and_correlation_id_header():
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from vorvik_shared.observability import setup_observability

    mini = FastAPI()
    setup_observability(mini, "test-service")

    @mini.get("/api/v1/ping")
    async def ping():
        return {"ok": True}

    client = TestClient(mini)
    resp = client.get("/api/v1/ping", headers={"X-Correlation-ID": "corr-abc-123"})
    assert resp.status_code == 200
    assert resp.headers.get("X-Correlation-ID") == "corr-abc-123"

    metrics = client.get("/metrics")
    assert metrics.status_code == 200
    assert "vorvik_http_requests_total" in metrics.text
    assert 'service="test-service"' in metrics.text
