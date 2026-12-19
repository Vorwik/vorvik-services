"""
VORWIK PMS — Requirement B1 (Unified Tape Chart: Day/Week/Month, Rooms & Dormitory Beds,
Walk-In / Phone / Website / OTA Channel Sync & Colour-Coding) QA Suite
"""

from __future__ import annotations

import asyncio
import importlib.util
import sys
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import httpx

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "packages" / "vorvik-shared"))
sys.path.insert(0, str(ROOT / "tests"))

import test_r3_stay_lifecycle as r3_mod  # noqa: E402
from test_r3_stay_lifecycle import (  # noqa: E402
    ORG_A,
    PROP_A,
    SharedR3State,
    StatefulR3Session,
    _FakeR3Result,
    _install_prom_stub,
    _make_apps,
    _tok,
)


class StatefulB1Session(StatefulR3Session):
    def __init__(self, state: SharedR3State):
        super().__init__(state)

    async def execute(self, statement, params=None):
        sql = " ".join(str(statement).split())
        p = dict(params or {})
        st = self.state

        if "SELECT nextval('res.reservation_code_seq')" in sql or "SELECT nextval('bil.folio_code_seq')" in sql:
            st.folio_seq += 1
            return _FakeR3Result([{"nextval": st.folio_seq}])

        if sql.startswith("SELECT id, name, base_rate FROM prop.room_types"):
            matches = [
                t
                for t in st.room_types
                if t["property_id"] == p["pid"]
                and (t["id"] == p.get("rtid") or t["name"] == p.get("rtname"))
            ]
            return _FakeR3Result(matches[:1])

        if sql.startswith("INSERT INTO res.reservations"):
            st.reservations.append(
                {
                    "id": p["id"],
                    "organization_id": p["org"],
                    "property_id": p["prop"],
                    "room_type_id": p["rt_id"],
                    "code": p["code"],
                    "guest_name": p["gn"],
                    "guests_label": "1 Adult",
                    "email": p["em"],
                    "phone": "",
                    "room_number": p["rn"],
                    "room_type": p["rt"],
                    "check_in_date": p["ci"],
                    "check_out_date": p["co"],
                    "dates_short": p["ds"],
                    "dates_full": p["df"],
                    "nights": p["n"],
                    "nightly_rate": p["nr"],
                    "subtotal_amount": p["sub"],
                    "tax_amount": p["tx"],
                    "total_amount": p["tot"],
                    "paid_amount": Decimal("0"),
                    "currency": p["cur"],
                    "channel": "Walk-In",
                    "payment_status": "Pending",
                    "booking_status": "Checked In",
                    "overview_status": "Checked In",
                    "special_requests": "Walk-in check-in at front desk",
                    "guest_id_type": "",
                    "guest_id_number": "",
                    "room_move_count": 0,
                    "early_checkin_approved": False,
                    "early_checkin_fee": Decimal("0"),
                    "late_checkout_approved": False,
                    "late_checkout_fee": Decimal("0"),
                }
            )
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
                    "room": p["room"],
                    "room_type": p["rt"],
                    "readiness": "Occupied",
                    "eta_or_time": p["eta"],
                    "balance": p.get("bal", Decimal("0")),
                    "queue": "in-house",
                    "early_checkin_fee": Decimal("0"),
                    "late_checkout_fee": Decimal("0"),
                }
            )
            return _FakeR3Result([], rowcount=1)

        if "FROM bil.folios" in sql and "reservation_id = :rid" in sql:
            rows = [
                f
                for f in st.folios
                if f["organization_id"] == p["org"] and f["reservation_id"] == p["rid"]
            ]
            return _FakeR3Result(rows[:1])

        if sql.startswith("INSERT INTO bil.folios"):
            st.folios.append(
                {
                    "id": p.get("fid") or p.get("id") or str(uuid4()),
                    "organization_id": p["org"],
                    "property_id": p.get("pid") or p.get("prop"),
                    "code": p.get("fcode") or p.get("num"),
                    "reservation_id": p.get("rcode") or p.get("rid"),
                    "guest_name": p["gn"],
                    "room_label": p["rm"],
                    "stay_dates": p.get("dates") or p.get("sd") or "",
                    "status": "Open",
                    "total_amount": p.get("tot", Decimal("0")),
                    "balance_amount": p.get("bal", Decimal("0")),
                    "currency": p["cur"],
                }
            )
            return _FakeR3Result([], rowcount=1)

        # Tape chart queries
        if "SELECT r.id, r.room_key, r.room_number, r.room_type" in sql and "FROM prop.rooms r LEFT JOIN prop.room_types rt" in sql:
            rows = []
            for rm in st.rooms:
                if rm["organization_id"] == p["org"] and rm["property_id"] == p["pid"] and rm["is_active"]:
                    rt = next((t for t in st.room_types if t["id"] == rm["room_type_id"]), None)
                    rows.append(
                        {
                            "id": rm["id"],
                            "room_key": rm.get("room_key") or rm["room_number"],
                            "room_number": rm["room_number"],
                            "room_type": rm["room_type"],
                            "room_type_id": rm.get("room_type_id"),
                            "category": rm.get("category") or "standard_room",
                            "parent_unit_id": rm.get("parent_unit_id"),
                            "unit_name": rm.get("unit_name") or rm["room_number"],
                            "floor": rm.get("floor", 1),
                            "occupancy": rm["occupancy"],
                            "housekeeping": rm["housekeeping"],
                            "operational_status": rm["operational_status"],
                            "base_rate": rm.get("base_rate_override") or (rt["base_rate"] if rt else Decimal("0")),
                        }
                    )
            return _FakeR3Result(rows)

        if "SELECT code, guest_name, email, phone, room_number, room_type" in sql and "stay_range && daterange(:sd, :ed, '[)')" in sql:
            sd, ed = p["sd"], p["ed"]
            rows = [
                r
                for r in st.reservations
                if r["organization_id"] == p["org"]
                and r["property_id"] == p["pid"]
                and r["booking_status"] not in ("Cancelled", "No-Show")
                and r["check_in_date"] < ed
                and r["check_out_date"] > sd
            ]
            return _FakeR3Result(rows)

        if "SELECT id, room_number, block_type, start_date, end_date, reason" in sql and "FROM prop.room_blocks" in sql:
            return _FakeR3Result([])

        return await super().execute(statement, params)


def _seed_b1_state() -> SharedR3State:
    st = SharedR3State()
    for pr in st.properties:
        pr.setdefault("business_date", date.today())
    rt_std_id = str(uuid4())
    rt_bed_id = str(uuid4())
    rt_villa_id = str(uuid4())
    hall_id = str(uuid4())
    bed_id = str(uuid4())

    st.room_types.extend(
        [
            {"id": rt_std_id, "organization_id": ORG_A, "property_id": PROP_A, "name": "Standard Room", "base_rate": Decimal("100.00"), "category": "standard_room"},
            {"id": rt_bed_id, "organization_id": ORG_A, "property_id": PROP_A, "name": "Dormitory Bed", "base_rate": Decimal("25.00"), "category": "dormitory_bed"},
            {"id": rt_villa_id, "organization_id": ORG_A, "property_id": PROP_A, "name": "Lighthouse Villa", "base_rate": Decimal("350.00"), "category": "villa"},
        ]
    )
    st.rooms.extend(
        [
            {
                "id": str(uuid4()),
                "organization_id": ORG_A,
                "property_id": PROP_A,
                "room_key": "101",
                "room_number": "101",
                "room_type": "Standard Room",
                "room_type_id": rt_std_id,
                "category": "standard_room",
                "parent_unit_id": None,
                "unit_name": "Room 101",
                "floor": 1,
                "occupancy": "Available",
                "housekeeping": "Inspected",
                "operational_status": "Available",
                "occupant_or_note": "",
                "is_active": True,
            },
            {
                "id": hall_id,
                "organization_id": ORG_A,
                "property_id": PROP_A,
                "room_key": "Hall-A",
                "room_number": "Hall-A",
                "room_type": "Dormitory Bed",
                "room_type_id": rt_bed_id,
                "category": "dormitory_hall",
                "parent_unit_id": None,
                "unit_name": "Dormitory Hall A",
                "floor": 2,
                "occupancy": "Available",
                "housekeeping": "Inspected",
                "operational_status": "Available",
                "occupant_or_note": "",
                "is_active": True,
            },
            {
                "id": bed_id,
                "organization_id": ORG_A,
                "property_id": PROP_A,
                "room_key": "Bed-A1",
                "room_number": "Bed A1",
                "room_type": "Dormitory Bed",
                "room_type_id": rt_bed_id,
                "category": "dormitory_bed",
                "parent_unit_id": hall_id,
                "unit_name": "Bed A1",
                "floor": 2,
                "occupancy": "Available",
                "housekeeping": "Inspected",
                "operational_status": "Available",
                "occupant_or_note": "",
                "is_active": True,
            },
            {
                "id": str(uuid4()),
                "organization_id": ORG_A,
                "property_id": PROP_A,
                "room_key": "LV-01",
                "room_number": "Lighthouse Villa",
                "room_type": "Lighthouse Villa",
                "room_type_id": rt_villa_id,
                "category": "villa",
                "parent_unit_id": None,
                "unit_name": "Lighthouse Villa",
                "floor": 1,
                "occupancy": "Available",
                "housekeeping": "Inspected",
                "operational_status": "Available",
                "occupant_or_note": "",
                "is_active": True,
            },
        ]
    )

    today = date.today()
    st.reservations.extend(
        [
            {
                "id": str(uuid4()),
                "organization_id": ORG_A,
                "property_id": PROP_A,
                "room_type_id": rt_bed_id,
                "code": "VRV-9101",
                "guest_name": "Nimal Phone Guest",
                "guests_label": "1 Adult",
                "email": "nimal@phone.lk",
                "phone": "+94 77 123 4567",
                "room_number": "Bed A1",
                "room_type": "Dormitory Bed",
                "check_in_date": today,
                "check_out_date": today + timedelta(days=3),
                "dates_short": "Dec 19–22",
                "dates_full": "Dec 19 – Dec 22",
                "nights": 3,
                "nightly_rate": Decimal("25.00"),
                "tax_amount": Decimal("7.50"),
                "paid_amount": Decimal("0"),
                "total_amount": Decimal("82.50"),
                "channel": "Phone",
                "payment_status": "Pending",
                "booking_status": "Confirmed",
                "special_requests": "",
                "guest_id_type": "",
                "guest_id_number": "",
            },
            {
                "id": str(uuid4()),
                "organization_id": ORG_A,
                "property_id": PROP_A,
                "room_type_id": rt_villa_id,
                "code": "VRV-9102",
                "guest_name": "Amaya Website Guest",
                "guests_label": "4 Adults",
                "email": "amaya@web.lk",
                "phone": "+94 71 999 8888",
                "room_number": "Lighthouse Villa",
                "room_type": "Lighthouse Villa",
                "check_in_date": today + timedelta(days=1),
                "check_out_date": today + timedelta(days=5),
                "dates_short": "Dec 20–24",
                "dates_full": "Dec 20 – Dec 24",
                "nights": 4,
                "nightly_rate": Decimal("350.00"),
                "tax_amount": Decimal("140.00"),
                "paid_amount": Decimal("1540.00"),
                "total_amount": Decimal("1540.00"),
                "channel": "Direct Web",
                "payment_status": "Paid",
                "booking_status": "Confirmed",
                "special_requests": "",
                "guest_id_type": "",
                "guest_id_number": "",
            },
        ]
    )
    return st


def test_b1_unified_tape_chart_day_week_month_and_walkin_sync(monkeypatch):
    _install_prom_stub(monkeypatch)
    monkeypatch.setenv("VORWIK_ALLOW_INSECURE_DEFAULTS", "1")
    monkeypatch.setenv("VORWIK_REDIS_DISABLED", "1")

    ops_mod = r3_mod._load_service("vorvik_ops_b1_qa", "services/operations-service/app/main.py")
    res_mod = r3_mod._load_service("vorvik_res_b1_qa", "services/reservation-service/app/main.py")

    async def _noop(*args, **kwargs):
        return None

    async def _false(*args, **kwargs):
        return False

    monkeypatch.setattr(res_mod, "init_reservation_schema", _noop)
    monkeypatch.setattr(ops_mod, "init_operations_schema", _noop)
    monkeypatch.setattr(res_mod, "_sync_stale_property_channels", _noop)
    monkeypatch.setattr(res_mod, "ensure_phase16_r1_schema", _noop)
    monkeypatch.setattr(ops_mod, "ensure_phase17_r2_schema", _noop)
    monkeypatch.setattr(ops_mod, "ensure_phase21_r3_schema", _noop)
    monkeypatch.setattr(ops_mod, "check_rate_limit", _false)
    monkeypatch.setattr(ops_mod, "cache_delete_prefix", _noop)
    monkeypatch.setattr(ops_mod, "cache_set_json", _noop)

    state = _seed_b1_state()
    async def override_db():
        async with StatefulB1Session(state) as s:
            yield s

    ops_mod.app.dependency_overrides[ops_mod.get_db_session] = override_db
    res_mod.app.dependency_overrides[res_mod.get_db_session] = override_db

    tok = _tok("Receptionist")
    headers = {"Authorization": f"Bearer {tok}"}

    async def _run():
        # 1) Create Walk-In at Front Desk -> must sync to res.reservations & Folio
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=ops_mod.app), base_url="http://test") as ops_client:
            wi_res = await ops_client.post(
                "/api/v1/front-desk/walk-in",
                headers=headers,
                json={"guestName": "Kasun Walkin", "room": "101", "email": "kasun@walkin.lk", "nights": 2},
            )
            assert wi_res.status_code == 201, wi_res.text
            wi_data = wi_res.json()
            assert wi_data["room"] == "101"
            assert wi_data["queue"] == "in-house"

        # 2) Verify synchronized res.reservations + bil.folios record was created
        walkin_stay = next((r for r in state.reservations if r["code"] == wi_data["id"]), None)
        assert walkin_stay is not None
        assert walkin_stay["channel"] == "Walk-In"
        assert walkin_stay["booking_status"] == "Checked In"
        # 2 * $100 + 10% exclusive tax = $220.00
        assert Decimal(str(walkin_stay["total_amount"])) == Decimal("220.00")
        assert len(state.folios) == 1

        # 3) Verify Tape Chart supports Day (1), Week (7), Month (30), rejects out-of-range (0, 36)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=res_mod.app), base_url="http://test") as res_client:
            for d_count in (1, 7, 14, 30):
                tc = await res_client.get(
                    f"/api/v1/tape-chart?start={date.today().isoformat()}&days={d_count}",
                    headers=headers,
                )
                assert tc.status_code == 200, f"days={d_count}: {tc.text}"
                body = tc.json()
                assert body["days"] == d_count
                assert len(body["dates"]) == d_count

                categories = {rm["category"] for rm in body["rooms"]}
                assert {"standard_room", "dormitory_hall", "dormitory_bed", "villa"}.issubset(categories)

                stays_by_code = {s["id"]: s for s in body["reservations"]}
                # Walk-In (Checked In) on Room 101 appears on Day, Week, 2 Weeks & Month!
                assert wi_data["id"] in stays_by_code
                assert stays_by_code[wi_data["id"]]["channel"] == "Walk-In"
                assert stays_by_code[wi_data["id"]]["bookingStatus"] == "Checked In"
                # Phone booking on Dormitory Bed A1 appears in the same unified chart!
                assert stays_by_code["VRV-9101"]["channel"] == "Phone"
                assert stays_by_code["VRV-9101"]["bookingStatus"] == "Confirmed"
                assert stays_by_code["VRV-9101"]["roomNumber"] == "Bed A1"
                # Month & Week views also contain future Website (Direct Web) Lighthouse Villa booking
                if d_count >= 7:
                    assert stays_by_code["VRV-9102"]["channel"] == "Direct Web"
                    assert stays_by_code["VRV-9102"]["roomNumber"] == "Lighthouse Villa"

            bad_low = await res_client.get("/api/v1/tape-chart?days=0", headers=headers)
            assert bad_low.status_code == 422
            bad_high = await res_client.get("/api/v1/tape-chart?days=36", headers=headers)
            assert bad_high.status_code == 422

    asyncio.run(_run())
