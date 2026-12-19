"""
VORWIK PMS — Requirement B7 (Booking Statuses: Pending, Awaiting payment, Confirmed,
Checked-in, Checked-out, Cancelled, No-show + Cross-Service Lifecycle Sync) QA Suite
"""

from __future__ import annotations

import asyncio
import json
import sys
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import httpx
import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "packages" / "vorvik-shared"))
sys.path.insert(0, str(ROOT / "tests"))

import test_b4_rate_management as b4_mod  # noqa: E402
import test_r3_stay_lifecycle as r3_mod  # noqa: E402
from test_b4_rate_management import StatefulB4Session  # noqa: E402
from test_r3_stay_lifecycle import _FakeR3Result, _install_prom_stub, _tok  # noqa: E402
from vorvik_shared.domain import (  # noqa: E402
    BOOKING_STATUSES,
    BOOKING_STATUS_SPEC,
    normalize_booking_status,
    validate_reservation_transition,
)
from vorvik_shared.phase26_b7_schema import PHASE26_B7_DDL  # noqa: E402


class _FakeB7Session(StatefulB4Session):
    async def execute(self, statement, params=None):
        sql = " ".join(str(statement).split())
        p = dict(params or {})
        st = self.state

        if sql.startswith("INSERT INTO res.reservations"):
            if "bst" in p:
                st.reservations.append(
                    {
                        "id": p["id"],
                        "organization_id": p["org"],
                        "property_id": p["prop"],
                        "room_type_id": p.get("rt_id"),
                        "code": p["code"],
                        "guest_name": p["gn"],
                        "guests_label": p.get("gl", "2 Adults"),
                        "email": p["em"],
                        "phone": p.get("ph", ""),
                        "room_number": p["rn"],
                        "room_type": p["rt"],
                        "check_in_date": p["ci"],
                        "check_out_date": p["co"],
                        "dates_short": p["ds"],
                        "dates_full": p["df"],
                        "nights": p["n"],
                        "nightly_rate": p["nr"],
                        "subtotal_amount": p["sub"],
                        "discount_amount": p.get("disc", Decimal("0")),
                        "promo_code": p.get("promo"),
                        "tax_amount": p["tx"],
                        "paid_amount": Decimal("0"),
                        "total_amount": p["tot"],
                        "currency": p["cur"],
                        "channel": p["ch"],
                        "special_requests": p.get("req", ""),
                        "payment_status": "Pending",
                        "booking_status": p["bst"],
                        "overview_status": p["ovst"],
                        "cancellation_reason": "",
                        "guest_id_type": "",
                        "guest_id_number": "",
                        "guest_nationality": "",
                        "checkin_token": "",
                        "guest_eta": "",
                        "vehicle_plate": "",
                        "room_move_count": 0,
                        "early_checkin_approved": False,
                        "early_checkin_fee": Decimal("0"),
                        "late_checkout_approved": False,
                        "late_checkout_fee": Decimal("0"),
                    }
                )
                return _FakeR3Result([], rowcount=1)

        if sql.startswith("INSERT INTO bil.folio_items"):
            st.folio_items.append(
                {
                    "id": p.get("id") or str(uuid4()),
                    "organization_id": p["org"],
                    "folio_id": p["fid"],
                    "label": p.get("lbl") or p.get("label") or "Item",
                    "category": p.get("cat", "room"),
                    "amount": p["amt"],
                    "currency": p["cur"],
                    "is_credit": p.get("cred", False),
                    "window_no": p.get("win", 1),
                    "is_voided": False,
                    "tax_amount": p.get("tax", Decimal("0.00")),
                    "charge_date": date.today(),
                    "posted_by": p.get("by", "system"),
                    "created_at": date.today(),
                }
            )
            return _FakeR3Result([], rowcount=1)

        if "SELECT amount, is_credit, window_no FROM bil.folio_items" in sql:
            rows = [fi for fi in st.folio_items if fi["folio_id"] == p["fid"] and fi["organization_id"] == p["org"] and not fi.get("is_voided")]
            return _FakeR3Result(rows)

        if "SELECT total_amount FROM bil.folios WHERE id = :fid" in sql:
            rows = [f for f in st.folios if f["id"] == p["fid"]]
            return _FakeR3Result(rows[:1])

        if "UPDATE bil.folios SET total_amount = :tot, balance_amount = :bal, status = :st" in sql:
            for f in st.folios:
                if f["id"] == p["fid"]:
                    f["total_amount"] = p["tot"]
                    f["balance_amount"] = p["bal"]
                    f["status"] = p["st"]
            return _FakeR3Result([], rowcount=1)

        if sql.startswith("INSERT INTO bil.folios"):
            st.folios.append(
                {
                    "id": p["fid"],
                    "organization_id": p["org"],
                    "property_id": p["prop"],
                    "code": p["fcode"],
                    "reservation_id": p["rcode"],
                    "guest_name": p["gn"],
                    "room_label": p["rm"],
                    "stay_dates": p["dates"],
                    "currency": p["cur"],
                    "total_amount": p["tot"],
                    "balance_amount": p["bal"],
                    "status": "Open",
                }
            )
            return _FakeR3Result([], rowcount=1)

        if "SELECT id, property_id, reservation_id, currency, balance_amount, status FROM bil.folios" in sql:
            rows = [f for f in st.folios if f["organization_id"] == p["org"] and f["code"] == p["code"]]
            return _FakeR3Result(rows[:1])

        if "SELECT id FROM ops.cash_shifts" in sql:
            return _FakeR3Result([])

        if sql.startswith("INSERT INTO bil.payments"):
            return _FakeR3Result([], rowcount=1)

        if sql.startswith("UPDATE res.reservations SET") and "booking_status = 'Checked In'" in sql:
            for r in st.reservations:
                if r["organization_id"] == p["org"] and r["code"] == p["code"]:
                    r["booking_status"] = "Checked In"
                    r["overview_status"] = "Checked In"
            return _FakeR3Result([], rowcount=1)

        if "SET booking_status = :tgt" in sql:
            for r in st.reservations:
                if r["id"] == p["id"] and r["organization_id"] == p["org"]:
                    r["booking_status"] = p["tgt"]
                    r["overview_status"] = p["ov"]
                    if p.get("rs"):
                        r["cancellation_reason"] = p["rs"]
            return _FakeR3Result([], rowcount=1)

        if "SET booking_status = 'Confirmed', overview_status = 'Confirmed'" in sql and "booking_status IN ('Awaiting payment', 'Pending')" in sql:
            promoted = []
            for r in st.reservations:
                if (
                    r["organization_id"] == p["org"]
                    and r["code"] == p["rcode"]
                    and r["booking_status"] in ("Awaiting payment", "Pending")
                ):
                    r["booking_status"] = "Confirmed"
                    r["overview_status"] = "Confirmed"
                    promoted.append({"code": r["code"]})
            return _FakeR3Result(promoted)

        if "UPDATE ops.front_desk_items SET queue = 'in_house'" in sql or "UPDATE ops.front_desk_items SET queue = 'departed'" in sql or "UPDATE ops.front_desk_items SET queue = 'arrivals'" in sql:
            new_q = "in_house" if "in_house" in sql else ("departed" if "departed" in sql else "arrivals")
            for fi in st.front_desk_items:
                if fi["organization_id"] == p["org"] and fi["code"] == p["code"]:
                    fi["queue"] = new_q
            return _FakeR3Result([], rowcount=1)

        if "UPDATE prop.rooms SET occupancy = 'Occupied', operational_status = 'Occupied' WHERE organization_id = :org AND property_id = :pid AND room_number = :rm" in sql:
            for rm in st.rooms:
                if rm["organization_id"] == p["org"] and rm["property_id"] == p["pid"] and rm["room_number"] == p["rm"]:
                    rm["occupancy"] = "Occupied"
                    rm["operational_status"] = "Occupied"
            return _FakeR3Result([], rowcount=1)

        if "UPDATE prop.rooms SET occupancy = 'Available', housekeeping = 'Dirty', operational_status = 'Dirty' WHERE organization_id = :org AND property_id = :pid AND room_number = :rm" in sql:
            for rm in st.rooms:
                if rm["organization_id"] == p["org"] and rm["property_id"] == p["pid"] and rm["room_number"] == p["rm"]:
                    rm["occupancy"] = "Available"
                    rm["housekeeping"] = "Dirty"
                    rm["operational_status"] = "Dirty"
            return _FakeR3Result([], rowcount=1)

        if "UPDATE prop.rooms SET occupancy = 'Reserved'" in sql:
            for rm in st.rooms:
                if rm["organization_id"] == p["org"] and rm["property_id"] == p["pid"] and rm["room_number"] == p["rm"] and rm["occupancy"] == "Occupied":
                    rm["occupancy"] = "Reserved"
            return _FakeR3Result([], rowcount=1)

        if "FROM ops.front_desk_items f LEFT JOIN prop.rooms r" in sql:
            res_sub = super().execute(statement, params)
            res = await res_sub
            rows = list(res.mappings().all())
            for row in rows:
                r_obj = next((x for x in st.reservations if x["organization_id"] == p["org"] and x["code"] == p["code"]), None)
                row["res_booking_status"] = r_obj["booking_status"] if r_obj else "Confirmed"
            return _FakeR3Result(rows)

        return await super().execute(statement, params)


def test_b7_state_machine_and_migration():
    assert len(BOOKING_STATUSES) == 7
    assert set(BOOKING_STATUS_SPEC.keys()) == set(BOOKING_STATUSES)
    assert normalize_booking_status("pending") == "Pending"
    assert normalize_booking_status("Awaiting Payment") == "Awaiting payment"
    assert normalize_booking_status("confirmed") == "Confirmed"
    assert normalize_booking_status("Checked-in") == "Checked In"
    assert normalize_booking_status("Checked-out") == "Checked Out"
    assert normalize_booking_status("cancelled") == "Cancelled"
    assert normalize_booking_status("no-show") == "No-Show"

    with pytest.raises(ValueError):
        normalize_booking_status("InvalidState")

    # Allowed vs blocked lifecycle transitions
    validate_reservation_transition("Pending", "Awaiting payment")
    validate_reservation_transition("Awaiting payment", "Confirmed")
    validate_reservation_transition("Confirmed", "Checked In")
    validate_reservation_transition("Checked In", "Checked Out")
    validate_reservation_transition("Awaiting payment", "No-Show")
    validate_reservation_transition("Pending", "Cancelled")
    with pytest.raises(ValueError):
        validate_reservation_transition("Checked Out", "Cancelled")
    with pytest.raises(ValueError):
        validate_reservation_transition("Pending", "Checked In")

    ddl = "\n".join(PHASE26_B7_DDL)
    assert "awaiting_payment_deadline" in ddl
    assert "idx_res_reservations_status_lookup" in ddl
    mig = (ROOT / "migrations" / "versions" / "20261219_09_b7_booking_statuses.py").read_text(encoding="utf-8")
    assert 'down_revision = "20261219_08"' in mig


def test_b7_full_booking_status_workflow_e2e(monkeypatch):
    _install_prom_stub(monkeypatch)
    monkeypatch.setenv("VORWIK_ALLOW_INSECURE_DEFAULTS", "1")
    monkeypatch.setenv("VORWIK_REDIS_DISABLED", "1")

    from types import SimpleNamespace
    if "fpdf" not in sys.modules:
        try:
            import fpdf  # noqa: F401
        except ImportError:
            monkeypatch.setitem(sys.modules, "fpdf", SimpleNamespace(FPDF=object))

    res_mod = r3_mod._load_service("vorvik_res_b7_qa", "services/reservation-service/app/main.py")
    ops_mod = r3_mod._load_service("vorvik_ops_b7_qa", "services/operations-service/app/main.py")
    bil_mod = r3_mod._load_service("vorvik_bil_b7_qa", "services/billing-service/app/main.py")

    async def _noop(*args, **kwargs):
        return None

    for mod, fn in [
        (res_mod, "init_reservation_schema"),
        (res_mod, "_sync_stale_property_channels"),
        (res_mod, "ensure_phase12a_schema"),
        (res_mod, "ensure_phase16_r1_schema"),
        (res_mod, "ensure_phase21_r3_schema"),
        (res_mod, "ensure_phase23_b4_schema"),
        (res_mod, "ensure_phase26_b7_schema"),
        (ops_mod, "init_operations_schema"),
        (ops_mod, "ensure_phase21_r3_schema"),
        (ops_mod, "ensure_phase16_r1_schema"),
        (ops_mod, "ensure_phase17_r2_schema"),
        (bil_mod, "init_billing_schema"),
        (bil_mod, "ensure_phase24_b5_schema"),
    ]:
        if hasattr(mod, fn):
            monkeypatch.setattr(mod, fn, _noop)
    monkeypatch.setattr(res_mod, "trigger_outbox_relay", lambda *a, **kw: None)
    monkeypatch.setattr(bil_mod, "trigger_outbox_relay", lambda *a, **kw: None)

    state = b4_mod._seed_b4_state()
    for rm in state.rooms:
        rm["housekeeping"] = "Inspected"
        rm["occupancy"] = "Available"
        rm["operational_status"] = "Available"

    async def override_db():
        async with _FakeB7Session(state) as s:
            yield s

    res_mod.app.dependency_overrides[res_mod.get_db_session] = override_db
    ops_mod.app.dependency_overrides[ops_mod.get_db_session] = override_db
    bil_mod.app.dependency_overrides[bil_mod.get_db_session] = override_db

    owner_headers = {"Authorization": f"Bearer {_tok('Owner')}"}
    ci = date.today() + timedelta(days=3)
    co = ci + timedelta(days=2)

    async def _run():
        async with (
            httpx.AsyncClient(transport=httpx.ASGITransport(app=res_mod.app), base_url="http://test") as res_c,
            httpx.AsyncClient(transport=httpx.ASGITransport(app=ops_mod.app), base_url="http://test") as ops_c,
            httpx.AsyncClient(transport=httpx.ASGITransport(app=bil_mod.app), base_url="http://test") as bil_c,
        ):
            # 1) Metadata endpoint
            meta = await res_c.get("/api/v1/reservations/statuses/meta", headers=owner_headers)
            assert meta.status_code == 200
            assert set(meta.json()["statuses"].keys()) == set(BOOKING_STATUSES)

            # 2) Create Pending reservation
            crt = await res_c.post(
                "/api/v1/reservations",
                headers=owner_headers,
                json={
                    "guestName": "Amal Jayasinghe",
                    "email": "amal@colombo.lk",
                    "phone": "+94 77 321 0000",
                    "roomNumber": "101",
                    "checkInDate": ci.isoformat(),
                    "checkOutDate": co.isoformat(),
                    "bookingStatus": "Pending",
                    "channel": "Phone",
                    "reason": "Phone inquiry awaiting confirmation",
                },
            )
            assert crt.status_code == 201, crt.text
            res_code = crt.json()["id"]
            assert crt.json()["bookingStatus"] == "Pending"

            # Verify Pending locks unit (overlapping booking rejected 409)
            dup = await res_c.post(
                "/api/v1/reservations",
                headers=owner_headers,
                json={
                    "guestName": "Overlap Guest",
                    "email": "overlap@test.lk",
                    "roomNumber": "101",
                    "checkInDate": ci.isoformat(),
                    "checkOutDate": co.isoformat(),
                },
            )
            assert dup.status_code == 409

            # 3) Move Pending -> Awaiting payment
            to_ap = await res_c.post(
                f"/api/v1/reservations/{res_code}/status",
                headers=owner_headers,
                json={"targetStatus": "Awaiting payment", "reason": "Sent bank deposit invoice"},
            )
            assert to_ap.status_code == 200, to_ap.text
            assert to_ap.json()["bookingStatus"] == "Awaiting payment"

            # Check-in blocked while Awaiting payment (409)
            ci_blk = await ops_c.post(
                f"/api/v1/front-desk/{res_code}/check-in",
                headers=owner_headers,
                json={"roomNumber": "101"},
            )
            assert ci_blk.status_code == 409
            assert "Awaiting payment" in ci_blk.json()["detail"]

            # 4) Recording Payment in billing-service auto-promotes Awaiting payment -> Confirmed!
            folio_code = state.folios[0]["code"]
            pay = await bil_c.post(
                f"/api/v1/folios/{folio_code}/payments",
                headers=owner_headers,
                json={"amount": 200.0, "method": "Bank Transfer", "referenceNo": "B7-DEP"},
            )
            assert pay.status_code == 200, pay.text
            assert pay.json()["autoConfirmedReservation"] is True
            assert next(r for r in state.reservations if r["code"] == res_code)["booking_status"] == "Confirmed"

            # 5) Check-In -> Checked Out -> Audited Reinstate -> No-Show (releases room)
            ci_ok = await ops_c.post(
                f"/api/v1/front-desk/{res_code}/check-in",
                headers=owner_headers,
                json={"roomNumber": "101"},
            )
            assert ci_ok.status_code == 200, ci_ok.text

            to_co = await res_c.post(
                f"/api/v1/reservations/{res_code}/status",
                headers=owner_headers,
                json={"targetStatus": "Checked-out", "reason": "Guest departed"},
            )
            assert to_co.status_code == 200, to_co.text
            assert to_co.json()["bookingStatus"] == "Checked Out"
            assert next(r for r in state.rooms if r["room_number"] == "101")["housekeeping"] == "Dirty"

            # Checked Out -> Cancelled must fail 409
            bad_tr = await res_c.post(
                f"/api/v1/reservations/{res_code}/status",
                headers=owner_headers,
                json={"targetStatus": "Cancelled", "reason": "Invalid"},
            )
            assert bad_tr.status_code == 409

            # Reinstate Checked Out -> Confirmed -> Mark No-Show (releases room for rebooking!)
            reinst = await res_c.post(
                f"/api/v1/reservations/{res_code}/status",
                headers=owner_headers,
                json={"targetStatus": "Confirmed", "reason": "Erroneous check-out"},
            )
            assert reinst.status_code == 200

            ns = await res_c.post(
                f"/api/v1/reservations/{res_code}/status",
                headers=owner_headers,
                json={"targetStatus": "No-show", "reason": "Guest failed to appear after reinstate"},
            )
            assert ns.status_code == 200
            assert ns.json()["bookingStatus"] == "No-Show"

            # Rebooking 101 as Cancelled flow succeeds since No-Show released inventory
            crt2 = await res_c.post(
                "/api/v1/reservations",
                headers=owner_headers,
                json={
                    "guestName": "Rebooked Guest",
                    "email": "rebook@test.lk",
                    "roomNumber": "101",
                    "checkInDate": ci.isoformat(),
                    "checkOutDate": co.isoformat(),
                    "bookingStatus": "Awaiting payment",
                },
            )
            assert crt2.status_code == 201, crt2.text
            rc2 = crt2.json()["id"]
            cxl = await res_c.post(
                f"/api/v1/reservations/{rc2}/status",
                headers=owner_headers,
                json={"targetStatus": "Cancelled", "reason": "Payment deadline expired"},
            )
            assert cxl.status_code == 200
            assert cxl.json()["bookingStatus"] == "Cancelled"

    asyncio.run(_run())
