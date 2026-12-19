"""
VORWIK PMS — Requirement B2 (Create, Edit, Move / Drag-and-Drop, Cancel, Mark No-Show — always with a Reason) QA Suite
"""

from __future__ import annotations

import asyncio
import sys
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import httpx

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "packages" / "vorvik-shared"))
sys.path.insert(0, str(ROOT / "tests"))

import test_b1_tape_chart as b1_mod  # noqa: E402
import test_r3_stay_lifecycle as r3_mod  # noqa: E402
from test_b1_tape_chart import StatefulB1Session  # noqa: E402
from test_r3_stay_lifecycle import (  # noqa: E402
    ORG_A,
    PROP_A,
    SharedR3State,
    _FakeR3Result,
    _install_prom_stub,
    _tok,
)


class StatefulB2Session(StatefulB1Session):
    async def execute(self, statement, params=None):
        sql = " ".join(str(statement).split())
        p = dict(params or {})
        st = self.state

        if "COALESCE(r.base_rate_override, rt.base_rate, 150.00) AS base_rate" in sql and "FROM prop.rooms r LEFT JOIN prop.room_types rt" in sql:
            rn = p.get("rn") or p.get("rm")
            rm = next(
                (r for r in st.rooms if r["property_id"] == p["pid"] and (r["room_number"] == rn or r["room_key"] == rn) and r["is_active"]),
                None,
            )
            if not rm:
                return _FakeR3Result([])
            rt = next((t for t in st.room_types if t["id"] == rm.get("room_type_id")), None)
            rate = rm.get("base_rate_override") or (rt["base_rate"] if rt else Decimal("150.00"))
            return _FakeR3Result(
                [
                    {
                        **rm,
                        "base_rate": rate,
                        "type_base_rate": rt["base_rate"] if rt else rate,
                        "min_rate_floor": Decimal("0"),
                        "max_rate_ceiling": Decimal("100000"),
                    }
                ]
            )

        if "COALESCE(rt.base_rate, 0) AS type_base_rate" in sql and "FROM prop.rooms r LEFT JOIN prop.room_types rt" in sql:
            rn = p.get("rn") or p.get("rm")
            rm = next(
                (r for r in st.rooms if r["property_id"] == p["pid"] and (r["room_number"] == rn or r["room_key"] == rn) and r["is_active"]),
                None,
            )
            if not rm:
                return _FakeR3Result([])
            rt = next((t for t in st.room_types if t["id"] == rm.get("room_type_id")), None)
            rate = rt["base_rate"] if rt else Decimal("150.00")
            return _FakeR3Result([{**rm, "type_base_rate": rate}])

        # Create reservation availability/pricing helpers
        if "FROM prop.room_blocks" in sql:
            return _FakeR3Result([])

        if "SELECT id, name, base_rate, category FROM prop.room_types" in sql or (
            "FROM prop.room_types WHERE" in sql and "name =" in sql
        ):
            rows = [
                t
                for t in st.room_types
                if t["property_id"] == p.get("pid")
                and (t["id"] == p.get("rtid") or t["name"] == p.get("rt"))
            ]
            return _FakeR3Result(rows[:1])

        if "SELECT id, promo_code" in sql and "FROM prop.promotions" in sql:
            return _FakeR3Result([])

        if "SELECT rule_date" in sql and "FROM prop.rate_rules" in sql:
            return _FakeR3Result([])

        if "FROM prop.rate_plans" in sql:
            return _FakeR3Result([])

        if "SELECT discount_pct FROM prop.corporate_accounts" in sql:
            return _FakeR3Result([])

        if "SELECT supplement" in sql or "FROM prop.meal_plans" in sql:
            return _FakeR3Result([])

        if "SELECT COALESCE(MAX(" in sql and "room_move_count" in sql:
            return _FakeR3Result([])

        if "FROM res.reservations" in sql and "room_number = :rn" in sql and "FOR UPDATE" not in sql:
            ci = p.get("ci")
            co = p.get("co")
            rn = p.get("rn")
            excl = p.get("excl_id") or p.get("excl")
            rows = []
            for r in st.reservations:
                if (
                    r["property_id"] == p.get("pid")
                    and r["room_number"] == rn
                    and r["id"] != excl
                    and r["booking_status"] not in ("Cancelled", "Checked Out", "No-Show")
                    and (not ci or not co or (r["check_in_date"] < co and r["check_out_date"] > ci))
                ):
                    rows.append(r)
            return _FakeR3Result(rows)

        if "FROM res.reservations" in sql and "WHERE organization_id = :org_id AND property_id = :pid" in sql and "ORDER BY created_at DESC" in sql:
            rows = [
                r
                for r in st.reservations
                if r["organization_id"] == p["org_id"] and r["property_id"] == p["pid"]
            ]
            return _FakeR3Result(rows)

        if "FROM res.reservations" in sql and "code = :code" in sql and "FOR UPDATE" in sql:
            org = p.get("org") or p.get("org_id")
            rows = [r for r in st.reservations if r["organization_id"] == org and r["code"] == p["code"]]
            return _FakeR3Result(rows[:1])

        if sql.startswith("INSERT INTO res.reservations"):
            # Explicit full reservation creation path (not walk-in)
            if "ch" in p:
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
                        "booking_status": "Confirmed",
                        "overview_status": "Confirmed",
                        "meal_plan_code": p.get("mp", "RO"),
                        "corporate_code": p.get("cc", ""),
                        "guest_id_type": "",
                        "guest_id_number": "",
                        "guest_nationality": "",
                        "checkin_token": "",
                        "pre_checkin_completed": False,
                        "guest_eta": "",
                        "vehicle_plate": "",
                        "cancellation_reason": "",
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
                    "label": p["lbl"],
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

        if sql.startswith("UPDATE res.reservations SET"):
            for r in st.reservations:
                if r["id"] == p.get("id") or (
                    r["organization_id"] == (p.get("org") or p.get("org_id"))
                    and r["code"] == (p.get("code") or p.get("rcode"))
                ):
                    if "booking_status = 'Cancelled'" in sql:
                        r["booking_status"] = "Cancelled"
                        r["overview_status"] = "Cancelled"
                        r["cancellation_reason"] = p["reason"]
                    elif "booking_status = 'No-Show'" in sql:
                        r["booking_status"] = "No-Show"
                        r["overview_status"] = "No-Show"
                        r["cancellation_reason"] = p["reason"]
                    if "guest_name = :gn" in sql:
                        r["guest_name"] = p["gn"]
                        r["guests_label"] = p["gl"]
                        r["email"] = p["em"]
                        r["phone"] = p["ph"]
                        r["channel"] = p["ch"]
                        r["special_requests"] = p["req"]
                        r["meal_plan_code"] = p["mp"]
                        r["room_number"] = p["rm"]
                        r["room_type"] = p["rt"]
                        r["room_type_id"] = p["rtid"]
                        r["check_in_date"] = p["ci"]
                        r["check_out_date"] = p["co"]
                        r["dates_short"] = p["ds"]
                        r["dates_full"] = p["df"]
                        r["nights"] = p["n"]
                        r["nightly_rate"] = p["nrate"]
                        r["tax_amount"] = max(Decimal("0"), r["tax_amount"] + Decimal(str(p.get("tdelta", 0))))
                    elif "room_number = :new_rm" in sql:
                        r["room_number"] = p["new_rm"]
                        r["room_type"] = p["new_rt"]
                        r["room_type_id"] = p["new_rt_id"]
                        if "nci" in p:
                            r["check_in_date"] = p["nci"]
                            r["check_out_date"] = p["nco"]
                            r["nights"] = p.get("stay_nights") or p.get("nn") or r["nights"]
                            r["dates_short"] = p["ds"]
                            r["dates_full"] = p["df"]
                        r["nightly_rate"] = Decimal(str(p["nrate"]))
                        r["tax_amount"] = max(Decimal("0"), r["tax_amount"] + Decimal(str(p.get("tdelta", 0))))
                        r["room_move_count"] = r.get("room_move_count", 0) + 1
            return _FakeR3Result([], rowcount=1)

        if sql.startswith("INSERT INTO ops.front_desk_items"):
            st.front_desk_items.append(
                {
                    "id": str(uuid4()),
                    "organization_id": p["org"],
                    "property_id": p["prop"],
                    "code": p["code"],
                    "guest_name": p["gn"],
                    "meta": p["meta"],
                    "room": p.get("room") or p.get("rm"),
                    "room_type": p["rt"],
                    "readiness": p.get("rd", "Occupied"),
                    "eta_or_time": p["eta"],
                    "balance": p.get("bal", Decimal("0")),
                    "queue": "arrivals" if "rm" in p else "in-house",
                    "early_checkin_fee": Decimal("0"),
                    "late_checkout_fee": Decimal("0"),
                }
            )
            return _FakeR3Result([], rowcount=1)

        if sql.startswith("INSERT INTO iam.audit_logs"):
            st.audit_logs.append(
                {
                    "id": str(uuid4()),
                    "organization_id": p.get("org_id"),
                    "property_id": p.get("prop_id"),
                    "action": p.get("action"),
                    "entity_ref": p.get("entity_ref"),
                    "reason": p.get("reason", ""),
                }
            )
            return _FakeR3Result([], rowcount=1)

        if sql.startswith("DELETE FROM ops.front_desk_items"):
            st.front_desk_items = [
                f for f in st.front_desk_items if not (f["organization_id"] == p["org"] and f["code"] == p["code"])
            ]
            return _FakeR3Result([], rowcount=1)

        return await super().execute(statement, params)


def _seed_b2_state() -> SharedR3State:
    st = b1_mod._seed_b1_state()
    for pr in st.properties:
        pr.setdefault("service_charge_pct", Decimal("0.00"))
    for r in st.reservations:
        r.setdefault("overview_status", r["booking_status"])
        r.setdefault("discount_amount", Decimal("0.00"))
        r.setdefault("promo_code", None)
        r.setdefault("guest_nationality", "")
        r.setdefault("checkin_token", "")
        r.setdefault("pre_checkin_completed", False)
        r.setdefault("guest_eta", "")
        r.setdefault("vehicle_plate", "")
        r.setdefault("meal_plan_code", "RO")
        r.setdefault("corporate_code", "")
        r.setdefault("cancellation_reason", "")
    rt_std_id = st.room_types[0]["id"]
    st.rooms.append(
        {
            "id": str(uuid4()),
            "organization_id": ORG_A,
            "property_id": PROP_A,
            "room_key": "102",
            "room_number": "102",
            "room_type": "Standard Room",
            "room_type_id": rt_std_id,
            "category": "standard_room",
            "parent_unit_id": None,
            "unit_name": "Room 102",
            "floor": 1,
            "occupancy": "Available",
            "housekeeping": "Inspected",
            "operational_status": "Available",
            "occupant_or_note": "",
            "is_active": True,
        }
    )
    return st


def test_b2_create_edit_move_cancel_noshow_always_with_reason(monkeypatch):
    _install_prom_stub(monkeypatch)
    monkeypatch.setenv("VORWIK_ALLOW_INSECURE_DEFAULTS", "1")
    monkeypatch.setenv("VORWIK_REDIS_DISABLED", "1")

    res_mod = r3_mod._load_service("vorvik_res_b2_qa", "services/reservation-service/app/main.py")

    async def _noop(*args, **kwargs):
        return None

    async def _false(*args, **kwargs):
        return False

    monkeypatch.setattr(res_mod, "init_reservation_schema", _noop)
    monkeypatch.setattr(res_mod, "_sync_stale_property_channels", _noop)
    monkeypatch.setattr(res_mod, "ensure_phase12a_schema", _noop)
    monkeypatch.setattr(res_mod, "ensure_phase16_r1_schema", _noop)
    monkeypatch.setattr(res_mod, "ensure_phase17_r2_schema", _noop)
    monkeypatch.setattr(res_mod, "ensure_phase21_r3_schema", _noop)
    monkeypatch.setattr(res_mod, "trigger_outbox_relay", lambda *a, **kw: None)
    monkeypatch.setattr(res_mod, "cache_set_json", _noop)

    state = _seed_b2_state()

    async def override_db():
        async with StatefulB2Session(state) as s:
            yield s

    res_mod.app.dependency_overrides[res_mod.get_db_session] = override_db

    tok = _tok("Receptionist")
    headers = {"Authorization": f"Bearer {tok}"}
    today = date.today()

    async def _run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=res_mod.app), base_url="http://test"
        ) as client:
            # 1) Create reservation with explicit reason
            r_create = await client.post(
                "/api/v1/reservations",
                headers=headers,
                json={
                    "guestName": "Saman Silva",
                    "email": "saman@resort.lk",
                    "phone": "+94 77 555 1010",
                    "roomNumber": "101",
                    "checkInDate": (today + timedelta(days=2)).isoformat(),
                    "nights": 2,
                    "channel": "Phone",
                    "reason": "Direct phone inquiry for sea breeze wing",
                },
            )
            assert r_create.status_code == 201, r_create.text
            code_1 = r_create.json()["id"]
            assert r_create.json()["reason"] == "Direct phone inquiry for sea breeze wing"
            assert any(
                a["action"] == "reservation.created"
                and a["entity_ref"] == code_1
                and a["reason"] == "Direct phone inquiry for sea breeze wing"
                for a in state.audit_logs
            )

            # 2) Edit reservation: blank/whitespace reason must fail 422; valid reason updates details & dates
            bad_edit = await client.patch(
                f"/api/v1/reservations/{code_1}",
                headers=headers,
                json={"guestName": "Saman Updated", "reason": "   "},
            )
            assert bad_edit.status_code == 422

            new_ci = (today + timedelta(days=3)).isoformat()
            new_co = (today + timedelta(days=6)).isoformat()
            ok_edit = await client.patch(
                f"/api/v1/reservations/{code_1}",
                headers=headers,
                json={
                    "guestName": "Saman Perera",
                    "channel": "Website",
                    "checkInDate": new_ci,
                    "checkOutDate": new_co,
                    "specialRequests": "King bedding please",
                    "reason": "Guest updated surname & extended to 3 nights via email",
                },
            )
            assert ok_edit.status_code == 200, ok_edit.text
            ed_data = ok_edit.json()
            assert ed_data["guestName"] == "Saman Perera"
            assert ed_data["channel"] == "Website"
            assert ed_data["nights"] == 3
            assert any(
                e["event_type"] == "edited"
                and e["reservation_code"] == code_1
                and "extended to 3 nights" in e["notes"]
                for e in state.stay_events
            )

            # 3) Drag-and-Drop 2D Move (Room 101 -> Room 102 + shifted dates): blank reason rejected 422
            bad_move = await client.post(
                f"/api/v1/reservations/{code_1}/move-room",
                headers=headers,
                json={"newRoomNumber": "102", "reason": " "},
            )
            assert bad_move.status_code == 422

            dnd_ci = (today + timedelta(days=4)).isoformat()
            dnd_co = (today + timedelta(days=7)).isoformat()
            ok_move = await client.post(
                f"/api/v1/reservations/{code_1}/move-room",
                headers=headers,
                json={
                    "newRoomNumber": "102",
                    "newCheckInDate": dnd_ci,
                    "newCheckOutDate": dnd_co,
                    "rateStrategy": "keep_original",
                    "reason": "Quiet wing room relocation requested on drag move",
                },
            )
            assert ok_move.status_code == 200, ok_move.text
            mv = ok_move.json()
            assert mv["oldRoom"] == "101"
            assert mv["newRoom"] == "102"
            assert mv["checkInDate"] == dnd_ci
            assert mv["checkOutDate"] == dnd_co
            assert any(
                a["action"] == "reservation.room_moved"
                and a["entity_ref"] == code_1
                and "Quiet wing" in a["reason"]
                for a in state.audit_logs
            )

            # 4) Mark No-Show on VRV-9101 (seeded Phone booking on Bed A1): blank reason rejected 422; valid No-Show frees Tape Chart
            bad_ns = await client.post(
                "/api/v1/reservations/VRV-9101/no-show",
                headers=headers,
                json={"reason": " "},
            )
            assert bad_ns.status_code == 422

            ok_ns = await client.post(
                "/api/v1/reservations/VRV-9101/no-show",
                headers=headers,
                json={"reason": "Guest unreachable past 21:00 cutoff", "noShowFee": 25.0},
            )
            assert ok_ns.status_code == 200, ok_ns.text
            assert ok_ns.json()["bookingStatus"] == "No-Show"
            assert ok_ns.json()["cancellationReason"] == "Guest unreachable past 21:00 cutoff"
            assert ok_ns.json()["noShowFeePosted"] > 0

            # 5) Cancel code_1: blank reason rejected 422; valid cancel frees Tape Chart & stores reason
            bad_can = await client.post(
                f"/api/v1/reservations/{code_1}/cancel",
                headers=headers,
                json={"reason": " "},
            )
            assert bad_can.status_code == 422

            ok_can = await client.post(
                f"/api/v1/reservations/{code_1}/cancel",
                headers=headers,
                json={"reason": "Flight cancelled due to weather"},
            )
            assert ok_can.status_code == 200, ok_can.text
            assert ok_can.json()["bookingStatus"] == "Cancelled"
            assert ok_can.json()["cancellationReason"] == "Flight cancelled due to weather"

            # 6) Verify Tape Chart no longer shows Cancelled OR No-Show stays, while Reservations retains them with reasons
            tc = await client.get(
                f"/api/v1/tape-chart?start={today.isoformat()}&days=14",
                headers=headers,
            )
            assert tc.status_code == 200
            tc_codes = {s["id"] for s in tc.json()["reservations"]}
            assert code_1 not in tc_codes
            assert "VRV-9101" not in tc_codes
            assert "VRV-9102" in tc_codes

            res_list = await client.get("/api/v1/reservations", headers=headers)
            assert res_list.status_code == 200
            by_id = {r["id"]: r for r in res_list.json()}
            assert by_id[code_1]["bookingStatus"] == "Cancelled"
            assert by_id[code_1]["cancellationReason"] == "Flight cancelled due to weather"
            assert by_id["VRV-9101"]["bookingStatus"] == "No-Show"
            assert by_id["VRV-9101"]["cancellationReason"] == "Guest unreachable past 21:00 cutoff"

    asyncio.run(_run())
