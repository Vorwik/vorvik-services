"""
VORWIK PMS — Requirement B8 (Cancellation Policy Engine: Days-Before-Arrival Tiers,
Automatic Fee & Refund Calculation, Manager Override, Folio Sync, Public Display) QA Suite
"""

from __future__ import annotations

import asyncio
import json
import sys
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "packages" / "vorvik-shared"))
sys.path.insert(0, str(ROOT / "tests"))

import test_b4_rate_management as b4_mod  # noqa: E402
import test_b7_booking_statuses as b7_mod  # noqa: E402
import test_r3_stay_lifecycle as r3_mod  # noqa: E402
from test_r3_stay_lifecycle import _FakeR3Result, _install_prom_stub, _tok  # noqa: E402
from vorvik_shared.cancellation import (  # noqa: E402
    CancellationPolicySpec,
    CancellationTierRule,
    evaluate_cancellation_policy,
    parse_policy_tiers,
)
from vorvik_shared.phase27_b8_schema import PHASE27_B8_DDL  # noqa: E402


class _FakeB8Session(b7_mod._FakeB7Session):
    async def execute(self, statement, params=None):
        sql = " ".join(str(statement).split())
        p = dict(params or {})
        st = self.state
        if not hasattr(st, "cancellation_policies"):
            st.cancellation_policies = []

        if "UPDATE prop.cancellation_policies SET is_default = FALSE" in sql:
            for cp in st.cancellation_policies:
                if cp["organization_id"] == p["org"] and cp["property_id"] == p["pid"]:
                    cp["is_default"] = False
            return _FakeR3Result([], rowcount=1)

        if sql.startswith("INSERT INTO prop.cancellation_policies"):
            st.cancellation_policies.append(
                {
                    "id": p["id"],
                    "organization_id": p["org"],
                    "property_id": p["pid"],
                    "code": p["code"],
                    "name": p["nm"],
                    "description": p["desc"],
                    "channel": p["ch"],
                    "room_type_id": p["rtid"],
                    "is_default": p["isdef"],
                    "tiers": json.loads(p["tiers"]) if isinstance(p["tiers"], str) else list(p["tiers"]),
                    "no_show_fee_type": p["nsft"],
                    "no_show_fee_value": Decimal(str(p["nsfv"])),
                    "is_active": True,
                }
            )
            return _FakeR3Result([], rowcount=1)

        if "SELECT cp.id, cp.code, cp.name" in sql and "FROM prop.cancellation_policies cp" in sql:
            rows = []
            for cp in st.cancellation_policies:
                if cp["organization_id"] == p["org"] and cp["property_id"] == p["pid"] and cp["is_active"]:
                    rt = next((t for t in st.room_types if t["id"] == cp["room_type_id"]), None)
                    rows.append({**cp, "room_type_name": rt["name"] if rt else "All Room Types"})
            rows.sort(key=lambda x: bool(x["is_default"]), reverse=True)
            return _FakeR3Result(rows)

        if "FROM prop.cancellation_policies WHERE id = :id AND organization_id = :org" in sql and sql.startswith("SELECT"):
            rows = [cp for cp in st.cancellation_policies if cp["id"] == p["id"] and cp["organization_id"] == p["org"] and cp["is_active"]]
            return _FakeR3Result(rows[:1])

        if "FROM prop.cancellation_policies WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE" in sql:
            rows = [cp for cp in st.cancellation_policies if cp["organization_id"] == p["org"] and cp["property_id"] == p["pid"] and cp["is_active"]]
            rows.sort(key=lambda x: bool(x["is_default"]), reverse=True)
            if "LIMIT 1" in sql:
                return _FakeR3Result(rows[:1])
            return _FakeR3Result(rows)

        if "UPDATE prop.cancellation_policies SET name = COALESCE" in sql:
            for cp in st.cancellation_policies:
                if cp["id"] == p["id"] and cp["organization_id"] == p["org"]:
                    if p.get("nm"):
                        cp["name"] = p["nm"]
                    if p.get("desc") is not None:
                        cp["description"] = p["desc"]
                    if p.get("isdef") is not None:
                        cp["is_default"] = p["isdef"]
                    if p.get("tiers"):
                        cp["tiers"] = json.loads(p["tiers"])
            return _FakeR3Result([], rowcount=1)

        if "UPDATE prop.cancellation_policies SET is_active = FALSE" in sql:
            for cp in st.cancellation_policies:
                if cp["id"] == p["id"] and cp["organization_id"] == p["org"]:
                    cp["is_active"] = False
                    cp["is_default"] = False
                    return _FakeR3Result([{"property_id": cp["property_id"], "code": cp["code"]}])
            return _FakeR3Result([])

        if "FROM res.reservations WHERE organization_id = :org_id AND code = :code" in sql:
            rows = [r for r in st.reservations if r["organization_id"] == p["org_id"] and r["code"] == p["code"]]
            return _FakeR3Result(rows[:1])

        if "UPDATE res.reservations SET booking_status = 'Cancelled'" in sql:
            for r in st.reservations:
                if r["id"] == p["id"]:
                    r["booking_status"] = "Cancelled"
                    r["overview_status"] = "Cancelled"
                    r["cancellation_reason"] = p["reason"]
                    r["cancellation_policy_id"] = p["cpid"]
                    r["cancellation_policy_name"] = p["cpname"]
                    r["cancellation_fee_amount"] = p["cfee"]
                    r["refund_amount"] = p["rfnd"]
                    if Decimal(str(p["rfnd"])) > Decimal("0"):
                        r["payment_status"] = "Refunded"
            return _FakeR3Result([], rowcount=1)

        if "SELECT id, total_amount, balance_amount, currency FROM bil.folios WHERE organization_id = :org AND reservation_id = :rc" in sql:
            rows = [f for f in st.folios if f["organization_id"] == p["org"] and f["reservation_id"] == p["rc"]]
            return _FakeR3Result(rows[:1])

        if sql.startswith("INSERT INTO bil.folio_items") and ("'adjustment'" in sql or "'fee'" in sql or "'refund'" in sql):
            cat = "adjustment" if "'adjustment'" in sql else ("fee" if "'fee'" in sql else "refund")
            st.folio_items.append(
                {
                    "id": p.get("id") or str(uuid4()),
                    "organization_id": p["org"],
                    "folio_id": p["fid"],
                    "label": p.get("lbl") or "Item",
                    "category": cat,
                    "amount": p["amt"],
                    "currency": p["cur"],
                    "is_credit": "TRUE" in sql,
                    "posted_by": p.get("by", "system"),
                }
            )
            return _FakeR3Result([], rowcount=1)

        return await super().execute(statement, params)


def test_b8_policy_evaluator_and_schema():
    """Verify pure tiered policy engine across all fee types, auto-refunds, additional due & overrides."""
    tiers = parse_policy_tiers(
        [
            {"minDaysBefore": 14, "maxDaysBefore": None, "feeType": "free", "feeValue": 0, "label": "14+d: Free cancel"},
            {"minDaysBefore": 7, "maxDaysBefore": 13, "feeType": "first_night", "feeValue": 1, "label": "7-13d: 1st night"},
            {"minDaysBefore": 3, "maxDaysBefore": 6, "feeType": "percent_total", "feeValue": 50, "label": "3-6d: 50% stay"},
            {"minDaysBefore": 0, "maxDaysBefore": 2, "feeType": "full_stay", "feeValue": 100, "label": "0-2d: Full stay"},
        ]
    )
    policy = CancellationPolicySpec(
        id="pol-1", name="Resort 14-Day Tiered", description="Test tiered policy", tiers=tiers
    )
    ci = date(2027, 6, 20)

    # 20 days prior -> Free cancellation & 100% refund of $300 deposit
    ev_free = evaluate_cancellation_policy(
        policy=policy, check_in_date=ci, cancel_date=date(2027, 5, 31), total_amount=600, nightly_rate=200, nights=3, paid_amount=300
    )
    assert ev_free.days_before_arrival == 20
    assert ev_free.penalty_fee == Decimal("0.00")
    assert ev_free.refund_amount == Decimal("300.00")
    assert ev_free.additional_charge_due == Decimal("0.00")

    # 10 days prior -> 1st night penalty ($200) -> refund $100 of $300 deposit
    ev_1n = evaluate_cancellation_policy(
        policy=policy, check_in_date=ci, cancel_date=date(2027, 6, 10), total_amount=600, nightly_rate=200, nights=3, paid_amount=300
    )
    assert ev_1n.penalty_fee == Decimal("200.00")
    assert ev_1n.refund_amount == Decimal("100.00")
    assert ev_1n.additional_charge_due == Decimal("0.00")

    # 5 days prior -> 50% total ($300) -> $0 refund, $0 additional charge due
    ev_50 = evaluate_cancellation_policy(
        policy=policy, check_in_date=ci, cancel_date=date(2027, 6, 15), total_amount=600, nightly_rate=200, nights=3, paid_amount=300
    )
    assert ev_50.penalty_fee == Decimal("300.00")
    assert ev_50.refund_amount == Decimal("0.00")
    assert ev_50.additional_charge_due == Decimal("0.00")

    # 1 day prior -> Full stay ($600) -> $300 already paid + $300 additional due
    ev_full = evaluate_cancellation_policy(
        policy=policy, check_in_date=ci, cancel_date=date(2027, 6, 19), total_amount=600, nightly_rate=200, nights=3, paid_amount=300
    )
    assert ev_full.penalty_fee == Decimal("600.00")
    assert ev_full.refund_amount == Decimal("0.00")
    assert ev_full.additional_charge_due == Decimal("300.00")

    # Manager waive_fee override -> $0 penalty, $300 full refund even 1 day out
    ev_waive = evaluate_cancellation_policy(
        policy=policy, check_in_date=ci, cancel_date=date(2027, 6, 19), total_amount=600, nightly_rate=200, nights=3, paid_amount=300, waive_fee=True
    )
    assert ev_waive.penalty_fee == Decimal("0.00")
    assert ev_waive.refund_amount == Decimal("300.00")

    # Schema DDL & reversible Alembic migration integrity
    ddl = "\n".join(PHASE27_B8_DDL)
    assert "CREATE TABLE IF NOT EXISTS prop.cancellation_policies" in ddl
    assert "cancellation_fee_amount" in ddl
    assert "refund_amount" in ddl
    mig = (ROOT / "migrations" / "versions" / "20261219_10_b8_cancellation_policies.py").read_text(encoding="utf-8")
    assert 'revision = "20261219_10"' in mig
    assert 'down_revision = "20261219_09"' in mig


def test_b8_end_to_end_cancellation_policy_workflow(monkeypatch):
    """End-to-end B8 QA: policy CRUD, /preview simulator, reservation /cancellation-quote, cancel + auto-refund folio sync & waive override."""
    _install_prom_stub(monkeypatch)
    monkeypatch.setenv("VORWIK_ALLOW_INSECURE_DEFAULTS", "1")
    monkeypatch.setenv("VORWIK_REDIS_DISABLED", "1")
    if "fpdf" not in sys.modules:
        try:
            import fpdf  # noqa: F401
        except ImportError:
            monkeypatch.setitem(sys.modules, "fpdf", SimpleNamespace(FPDF=object))

    prop_mod = r3_mod._load_service("vorvik_prop_b8_qa", "services/property-service/app/main.py")
    res_mod = r3_mod._load_service("vorvik_res_b8_qa", "services/reservation-service/app/main.py")

    async def _noop(*args, **kwargs):
        return None

    for mod, fn in [
        (prop_mod, "init_property_schema"),
        (prop_mod, "ensure_phase12a_schema"),
        (prop_mod, "ensure_phase16_r1_schema"),
        (prop_mod, "ensure_phase23_b4_schema"),
        (prop_mod, "ensure_phase27_b8_schema"),
        (res_mod, "init_reservation_schema"),
        (res_mod, "_sync_stale_property_channels"),
        (res_mod, "ensure_phase12a_schema"),
        (res_mod, "ensure_phase16_r1_schema"),
        (res_mod, "ensure_phase21_r3_schema"),
        (res_mod, "ensure_phase23_b4_schema"),
        (res_mod, "ensure_phase26_b7_schema"),
        (res_mod, "ensure_phase27_b8_schema"),
    ]:
        if hasattr(mod, fn):
            monkeypatch.setattr(mod, fn, _noop)

    state = b4_mod._seed_b4_state()
    state.cancellation_policies = []
    prop_id = state.rooms[0]["property_id"]
    rt_id = state.room_types[0]["id"]
    room_num = state.rooms[0]["room_number"]
    for rm in state.rooms:
        rm["housekeeping"] = "Inspected"
        rm["occupancy"] = "Available"
        rm["operational_status"] = "Available"
    # Upgrade reservation seed helper with B8 columns cleanly
    for r in state.reservations:
        r.setdefault("cancellation_policy_id", None)
        r.setdefault("cancellation_policy_name", "")
        r.setdefault("cancellation_fee_amount", Decimal("0"))
        r.setdefault("refund_amount", Decimal("0"))

    async def override_db():
        async with _FakeB8Session(state) as s:
            yield s

    monkeypatch.setattr(res_mod, "trigger_outbox_relay", lambda *a, **kw: None)
    prop_mod.app.dependency_overrides[prop_mod.get_db_session] = override_db
    res_mod.app.dependency_overrides[res_mod.get_db_session] = override_db
    owner_tok = _tok("Owner")
    hdrs = {"Authorization": f"Bearer {owner_tok}", "X-Property-Id": prop_id}

    async def run():
        async with (
            httpx.AsyncClient(transport=httpx.ASGITransport(app=prop_mod.app), base_url="http://test") as prop_cli,
            httpx.AsyncClient(transport=httpx.ASGITransport(app=res_mod.app), base_url="http://test") as res_cli,
        ):
            # 1. Create tiered default cancellation policy
            cp = await prop_cli.post(
                "/api/v1/cancellation-policies",
                headers=hdrs,
                json={
                    "name": "Thalsewana Tiered Resort Policy",
                    "description": "Free 14d+; 50% 3-13d; 100% under 72h",
                    "channel": "All",
                    "isDefault": True,
                    "noShowFeeType": "full_stay",
                    "noShowFeeValue": 100,
                    "tiers": [
                        {"minDaysBefore": 14, "maxDaysBefore": None, "feeType": "free", "feeValue": 0, "label": "14+d Free"},
                        {"minDaysBefore": 3, "maxDaysBefore": 13, "feeType": "percent_total", "feeValue": 50, "label": "3-13d 50%"},
                        {"minDaysBefore": 0, "maxDaysBefore": 2, "feeType": "full_stay", "feeValue": 100, "label": "0-2d 100%"},
                    ],
                },
            )
            assert cp.status_code == 201, cp.text
            pol_id = cp.json()["id"]

            listed = await prop_cli.get("/api/v1/cancellation-policies", headers=hdrs)
            assert listed.status_code == 200
            assert len(listed.json()) == 1
            assert listed.json()[0]["isDefault"] is True

            # 2. Preview calculator endpoint on property-service (5 days out -> 50% of $600 = $300 fee, $100 refund of $400 paid)
            ci_10d = (date.today() + timedelta(days=10)).isoformat()
            prev = await prop_cli.post(
                "/api/v1/cancellation-policies/preview",
                headers=hdrs,
                json={
                    "policyId": pol_id,
                    "checkInDate": ci_10d,
                    "cancelDate": (date.today() + timedelta(days=5)).isoformat(),
                    "totalAmount": 600,
                    "nightlyRate": 200,
                    "nights": 3,
                    "paidAmount": 400,
                },
            )
            assert prev.status_code == 200, prev.text
            pdata = prev.json()
            assert pdata["daysBeforeArrival"] == 5
            assert pdata["penaltyFee"] == 300.0
            assert pdata["refundAmount"] == 100.0

            # 3. Create reservation arriving in 10 days (Rate ~120 * 3 + 10% tax = $396) with paid deposit $396
            ci = (date.today() + timedelta(days=10)).isoformat()
            co = (date.today() + timedelta(days=13)).isoformat()
            bk = await res_cli.post(
                "/api/v1/reservations",
                headers=hdrs,
                json={
                    "guestName": "Kavindi Jayawardena",
                    "email": "kavindi@example.com",
                    "phone": "+94775551234",
                    "roomNumber": room_num,
                    "roomTypeId": rt_id,
                    "checkInDate": ci,
                    "checkOutDate": co,
                    "adults": 2,
                    "children": 0,
                    "channel": "Website",
                    "reason": "Direct web booking",
                },
            )
            assert bk.status_code == 201, bk.text
            code = bk.json()["id"]

            # Simulate guest having paid full stay deposit ($396)
            res_rec = next(r for r in state.reservations if r["code"] == code)
            tot_dec = Decimal(str(res_rec["total_amount"]))
            res_rec["paid_amount"] = tot_dec
            res_rec.setdefault("cancellation_policy_id", None)
            res_rec.setdefault("cancellation_policy_name", "")
            res_rec.setdefault("cancellation_fee_amount", Decimal("0"))
            res_rec.setdefault("refund_amount", Decimal("0"))
            folio_rec = next(f for f in state.folios if f["reservation_id"] == code)
            folio_rec["total_amount"] = tot_dec
            folio_rec["balance_amount"] = Decimal("0.00")

            # 4. Live GET /cancellation-quote shows 50% penalty & 50% automatic refund!
            q1 = await res_cli.get(f"/api/v1/reservations/{code}/cancellation-quote", headers=hdrs)
            assert q1.status_code == 200, q1.text
            q1j = q1.json()
            assert q1j["daysBeforeArrival"] == 10
            expected_half = float((tot_dec * Decimal("0.50")).quantize(Decimal("0.01")))
            assert abs(q1j["penaltyFee"] - expected_half) < 0.02
            assert abs(q1j["refundAmount"] - expected_half) < 0.02

            # Waive quote preview drops penalty to $0 and full refund
            q_waive = await res_cli.get(f"/api/v1/reservations/{code}/cancellation-quote?waive_fee=true", headers=hdrs)
            assert q_waive.status_code == 200
            assert q_waive.json()["penaltyFee"] == 0.0
            assert abs(q_waive.json()["refundAmount"] - float(tot_dec)) < 0.02

            # 5. Execute real cancellation with policy applied & auto folio sync
            cx = await res_cli.post(
                f"/api/v1/reservations/{code}/cancel",
                headers=hdrs,
                json={"reason": "Flight rescheduled by guest", "applyPolicy": True, "waiveFee": False, "autoPostBilling": True},
            )
            assert cx.status_code == 200, cx.text
            cxj = cx.json()
            assert cxj["bookingStatus"] == "Cancelled"
            assert cxj["policyName"] == "Thalsewana Tiered Resort Policy"
            assert abs(cxj["cancellationFee"] - expected_half) < 0.02
            assert abs(cxj["refundAmount"] - expected_half) < 0.02

            # Verify reservation updated + folio contains penalty fee & auto refund entries + Refunded status
            assert res_rec["booking_status"] == "Cancelled"
            assert res_rec["payment_status"] == "Refunded"
            assert folio_rec["status"] == "Refunded"
            cats = [fi["category"] for fi in state.folio_items if fi["folio_id"] == folio_rec["id"]]
            assert "adjustment" in cats
            assert "fee" in cats
            assert "refund" in cats

    asyncio.run(run())
