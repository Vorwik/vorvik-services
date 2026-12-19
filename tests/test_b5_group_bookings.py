"""
VORWIK PMS — Requirement B5 (Master Group & Bulk Bookings: Multi-Room Events,
Whole Dormitory Halls, Master Folios, Rooming Lists & Bulk Lifecycle) QA Suite
"""

from __future__ import annotations

import asyncio
import importlib.util
import sys
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import httpx

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "packages" / "vorvik-shared"))
sys.path.insert(0, str(ROOT / "tests"))

import test_b4_rate_management as b4_mod  # noqa: E402
import test_r3_stay_lifecycle as r3_mod  # noqa: E402
from test_b4_rate_management import StatefulB4Session  # noqa: E402
from test_r3_stay_lifecycle import ORG_A, PROP_A, _FakeR3Result, _install_prom_stub, _tok  # noqa: E402
from vorvik_shared.phase24_b5_schema import PHASE24_B5_DDL  # noqa: E402


class _FakeB5Session(StatefulB4Session):
    async def execute(self, statement, params=None):
        sql = " ".join(str(statement).split())
        p = dict(params or {})
        st = self.state

        if "SELECT id, name, currency_code, tax_mode, tax_rate_pct, service_charge_pct FROM prop.properties" in sql:
            pid = p.get("pid")
            rows = [
                pr
                for pr in st.properties
                if pr["organization_id"] == p["org"] and (not pid or pr["id"] == pid)
            ]
            return _FakeR3Result(rows[:1])

        if "FROM prop.rooms r LEFT JOIN prop.room_types rt ON rt.id = r.room_type_id" in sql and "base_rate_override" in sql:
            rows = []
            for rm in st.rooms:
                if rm["organization_id"] == p["org"] and rm["property_id"] == p["pid"] and rm["is_active"]:
                    rt = next((t for t in st.room_types if t["id"] == rm.get("room_type_id")), None)
                    rows.append(
                        {
                            "room_uuid": rm["id"],
                            "room_number": rm["room_number"],
                            "room_key": rm.get("room_key") or rm["room_number"],
                            "room_type": rm["room_type"],
                            "room_type_id": rm.get("room_type_id"),
                            "category": rm.get("category") or "standard_room",
                            "parent_unit_id": rm.get("parent_unit_id"),
                            "unit_name": rm.get("unit_name") or rm["room_number"],
                            "base_rate_override": rm.get("base_rate_override"),
                            "rt_base_rate": rt["base_rate"] if rt else Decimal("120.00"),
                            "min_rate_floor": rt.get("min_rate_floor", Decimal("0")) if rt else Decimal("0"),
                            "max_rate_ceiling": rt.get("max_rate_ceiling", Decimal("100000")) if rt else Decimal("100000"),
                            "base_occupancy": rt.get("base_occupancy", 2) if rt else 2,
                            "extra_adult_rate": rt.get("extra_adult_rate", Decimal("0")) if rt else Decimal("0"),
                            "extra_child_rate": rt.get("extra_child_rate", Decimal("0")) if rt else Decimal("0"),
                        }
                    )
            return _FakeR3Result(rows)

        if "FROM prop.rooms WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE" in sql:
            rows = [
                rm
                for rm in st.rooms
                if rm["organization_id"] == p["org"] and rm["property_id"] == p["pid"] and rm["is_active"]
            ]
            return _FakeR3Result(rows)

        if "SELECT DISTINCT room_number FROM res.reservations" in sql and "prop.room_blocks" in sql:
            ci, co = p["ci"], p["co"]
            hits = []
            for r in st.reservations:
                if (
                    r["property_id"] == p["pid"]
                    and r["booking_status"] not in ("Cancelled", "Checked Out", "No-Show")
                    and r["check_in_date"] < co
                    and r["check_out_date"] > ci
                ):
                    hits.append((r["room_number"],))
            return _FakeR3Result(hits)

        if sql.startswith("INSERT INTO bil.folios"):
            rec = {
                "id": p["id"],
                "organization_id": p["org"],
                "property_id": p["pid"],
                "code": p["code"],
                "reservation_id": p["res"],
                "guest_name": p["gn"],
                "room_label": p["rl"],
                "stay_dates": p["sd"],
                "currency": p["curr"],
                "total_amount": p.get("tot", Decimal("0.00")),
                "balance_amount": p.get("tot", Decimal("0.00")),
                "status": "Open",
                "group_code": p.get("gc", ""),
                "is_master_folio": "TRUE" in sql and "is_master_folio" in sql.split("VALUES")[0],
            }
            if "VALUES ( :id" in sql and "TRUE" in sql.split("VALUES")[1] and "'Open', :gc, TRUE" in sql:
                rec["is_master_folio"] = True
            elif "'Open', :gc, FALSE" in sql:
                rec["is_master_folio"] = False
            st.folios.append(rec)
            return _FakeR3Result([], rowcount=1)

        if sql.startswith("INSERT INTO res.group_bookings"):
            st.group_bookings.append(
                {
                    "id": p["id"],
                    "organization_id": p["org"],
                    "property_id": p["pid"],
                    "group_code": p["gc"],
                    "group_name": p["gn"],
                    "event_type": p["ev"],
                    "company_name": p["co_name"],
                    "lead_guest_name": p["lead_gn"],
                    "lead_email": p["lead_em"],
                    "lead_phone": p["lead_ph"],
                    "check_in_date": p["ci"],
                    "check_out_date": p["co"],
                    "cutoff_date": p.get("cutoff"),
                    "status": p["st"],
                    "billing_mode": p["bmode"],
                    "master_folio_id": p.get("mfid"),
                    "master_folio_code": p.get("mfcode", ""),
                    "package_code": p.get("pkg", ""),
                    "promo_code": p.get("promo", ""),
                    "group_discount_pct": p.get("gdisc", 0),
                    "rate_mode": p.get("rmode", "custom"),
                    "notes": p.get("notes", ""),
                    "status_reason": "",
                }
            )
            return _FakeR3Result([], rowcount=1)

        if sql.startswith("INSERT INTO res.reservations"):
            st.reservations.append(
                {
                    "id": p["id"],
                    "organization_id": p["org"],
                    "property_id": p["pid"],
                    "room_type_id": p.get("rt_id"),
                    "code": p["code"],
                    "guest_name": p["gn"],
                    "guests_label": p["gl"],
                    "adults": p.get("ad", 2),
                    "children": p.get("ch_cnt", 0),
                    "email": p.get("em", ""),
                    "phone": p.get("ph", ""),
                    "room_number": p["rm"],
                    "room_type": p["rt"],
                    "check_in_date": p["ci"],
                    "check_out_date": p["co"],
                    "dates_short": p["ds"],
                    "dates_full": p["df"],
                    "nights": p["n"],
                    "nightly_rate": p["rate"],
                    "subtotal_amount": p.get("sub", p["tot"]),
                    "discount_amount": p.get("disc", Decimal("0")),
                    "promo_code": p.get("promo"),
                    "tax_amount": p.get("tx", Decimal("0")),
                    "paid_amount": Decimal("0"),
                    "total_amount": p["tot"],
                    "currency": p["curr"],
                    "channel": "Group",
                    "special_requests": p.get("req", ""),
                    "payment_status": p.get("pay_status", "Pending"),
                    "booking_status": "Confirmed",
                    "overview_status": "Arriving",
                    "group_code": p.get("gc", ""),
                    "group_id": p.get("gid"),
                    "package_code": p.get("pkg_c", ""),
                    "package_amount": p.get("pkg_a", Decimal("0")),
                }
            )
            return _FakeR3Result([], rowcount=1)

        if "UPDATE bil.folios SET total_amount = total_amount + :tot" in sql:
            for f in st.folios:
                if f["id"] == p["fid"] and f["organization_id"] == p["org"]:
                    f["total_amount"] = Decimal(str(f["total_amount"])) + Decimal(str(p["tot"]))
                    f["balance_amount"] = Decimal(str(f["balance_amount"])) + Decimal(str(p["tot"]))
            return _FakeR3Result([], rowcount=1)

        if "UPDATE bil.folios SET total_amount = GREATEST(0, total_amount - :amt)" in sql:
            for f in st.folios:
                if f["id"] == p["fid"] and f["organization_id"] == p["org"]:
                    f["total_amount"] = max(Decimal("0.00"), Decimal(str(f["total_amount"])) - Decimal(str(p["amt"])))
                    f["balance_amount"] = max(Decimal("0.00"), Decimal(str(f["balance_amount"])) - Decimal(str(p["amt"])))
            return _FakeR3Result([], rowcount=1)

        if "FROM res.group_bookings WHERE organization_id = :org AND property_id = :pid" in sql:
            rows = [g for g in st.group_bookings if g["organization_id"] == p["org"] and g["property_id"] == p["pid"]]
            return _FakeR3Result(rows)

        if "FROM res.group_bookings WHERE organization_id = :org AND group_code = :gc" in sql:
            rows = [g for g in st.group_bookings if g["organization_id"] == p["org"] and g["group_code"] == p["gc"]]
            return _FakeR3Result(rows[:1])

        if "FROM res.reservations r LEFT JOIN prop.rooms rm" in sql and "r.group_code <> ''" in sql:
            rows = []
            for r in st.reservations:
                if r["organization_id"] == p["org"] and r["property_id"] == p["pid"] and r.get("group_code"):
                    rm = next((x for x in st.rooms if x["property_id"] == r["property_id"] and x["room_number"] == r["room_number"]), None)
                    rows.append({**r, "unit_category": rm.get("category", "standard_room") if rm else "standard_room"})
            return _FakeR3Result(rows)

        if "FROM res.reservations r LEFT JOIN prop.rooms rm" in sql and "r.group_code = :gc" in sql:
            rows = []
            for r in st.reservations:
                if r["organization_id"] == p["org"] and r.get("group_code") == p["gc"]:
                    rm = next((x for x in st.rooms if x["property_id"] == r["property_id"] and x["room_number"] == r["room_number"]), None)
                    if "r.booking_status = 'Checked In'" in sql and r["booking_status"] != "Checked In":
                        continue
                    if "r.booking_status = 'Confirmed'" in sql and r["booking_status"] != "Confirmed":
                        continue
                    rows.append(
                        {
                            **r,
                            "room_uuid": rm["id"] if rm else None,
                            "category": rm.get("category", "standard_room") if rm else "standard_room",
                            "unit_category": rm.get("category", "standard_room") if rm else "standard_room",
                            "occupancy": rm.get("occupancy", "Available") if rm else "Available",
                            "operational_status": rm.get("operational_status", "Available") if rm else "Available",
                            "room_housekeeping": rm.get("housekeeping", "Inspected") if rm else "Inspected",
                            "room_occupancy": rm.get("occupancy", "Available") if rm else "Available",
                            "room_operational_status": rm.get("operational_status", "Available") if rm else "Available",
                        }
                    )
            return _FakeR3Result(rows)

        if "FROM bil.folios WHERE organization_id = :org AND property_id = :pid AND group_code <> ''" in sql:
            rows = [f for f in st.folios if f["organization_id"] == p["org"] and f["property_id"] == p["pid"] and f.get("group_code")]
            return _FakeR3Result(rows)

        if "SELECT COALESCE(SUM(balance_amount), 0) FROM bil.folios" in sql:
            tot = sum(Decimal(str(f["balance_amount"])) for f in st.folios if f["organization_id"] == p["org"] and f.get("group_code") == p["gc"] and f["status"] == "Open")
            return _FakeR3Result([{"c": tot}])

        if "FROM bil.folios WHERE organization_id = :org AND group_code = :gc" in sql:
            rows = [f for f in st.folios if f["organization_id"] == p["org"] and f.get("group_code") == p["gc"]]
            if "AND status = 'Open'" in sql:
                rows = [f for f in rows if f["status"] == "Open"]
            return _FakeR3Result(rows)

        if sql.startswith("UPDATE res.group_bookings SET"):
            for g in st.group_bookings:
                if g["organization_id"] == p["org"] and g["group_code"] == p["gc"]:
                    if p.get("gn"):
                        g["group_name"] = p["gn"]
                    if p.get("lgn") is not None:
                        g["lead_guest_name"] = p["lgn"]
                    if p.get("notes") is not None:
                        g["notes"] = p["notes"]
                    if p.get("st"):
                        g["status"] = p["st"]
                    if p.get("rs") is not None:
                        g["status_reason"] = p["rs"]
                    return _FakeR3Result([g], rowcount=1)
            return _FakeR3Result([], rowcount=0)

        if "SET guest_name = :gn" in sql and "UPDATE res.reservations" in sql:
            cnt = 0
            for r in st.reservations:
                if r["organization_id"] == p["org"] and r.get("group_code") == p["gc"] and r["code"] == p["code"]:
                    r["guest_name"] = p["gn"]
                    if p.get("em"):
                        r["email"] = p["em"]
                    if p.get("ph"):
                        r["phone"] = p["ph"]
                    r["adults"] = p["ad"]
                    r["children"] = p["ch_cnt"]
                    r["special_requests"] = p["req"]
                    cnt += 1
            return _FakeR3Result([], rowcount=cnt)

        if "FROM res.reservations r LEFT JOIN res.group_bookings g" in sql:
            rows = []
            for r in st.reservations:
                if r["organization_id"] == p["org"] and r.get("group_code") == p["gc"] and r["code"] == p["rc"]:
                    g = next((x for x in st.group_bookings if x["group_code"] == p["gc"]), None)
                    rows.append({**r, "master_folio_id": g["master_folio_id"] if g else None, "billing_mode": g["billing_mode"] if g else "split_per_room"})
            return _FakeR3Result(rows[:1])

        if sql.startswith("INSERT INTO ops.front_desk_items"):
            st.front_desk_items.append(
                {
                    "id": str(uuid4()),
                    "organization_id": p["org"],
                    "property_id": p.get("pid") or p.get("prop"),
                    "code": p["code"],
                    "guest_name": p["gn"],
                    "meta": p["meta"],
                    "room": p.get("room") or p.get("rm"),
                    "room_type": p["rt"],
                    "readiness": p.get("rd", "Inspected"),
                    "eta_or_time": p["eta"],
                    "balance": p.get("bal", Decimal("0")),
                    "queue": "arrivals" if "rm" in p else "in-house",
                    "early_checkin_fee": Decimal("0"),
                    "late_checkout_fee": Decimal("0"),
                }
            )
            return _FakeR3Result([], rowcount=1)

        if sql.startswith("UPDATE ops.front_desk_items SET"):
            target_code = p.get("code") or p.get("rc")
            for fi in st.front_desk_items:
                if fi["organization_id"] == p["org"] and fi["code"] == target_code:
                    if "queue = 'in_house'" in sql:
                        fi["queue"] = "in_house"
                    elif "queue = 'departed'" in sql:
                        fi["queue"] = "departed"
                    if "guest_name = :gn" in sql:
                        fi["guest_name"] = p["gn"]
            return _FakeR3Result([], rowcount=1)

        if sql.startswith("UPDATE res.reservations SET booking_status ="):
            for r in st.reservations:
                if r["id"] == p.get("id") and r["organization_id"] == p["org"]:
                    if "booking_status = 'Checked In'" in sql:
                        r["booking_status"] = "Checked In"
                        r["overview_status"] = "In-House"
                    elif "booking_status = 'Checked Out'" in sql:
                        r["booking_status"] = "Checked Out"
                        r["overview_status"] = "Checked Out"
                    elif "booking_status = 'Cancelled'" in sql:
                        r["booking_status"] = "Cancelled"
                        r["overview_status"] = "Cancelled"
                        r["cancellation_reason"] = p.get("rs", "")
                    elif "booking_status = :st" in sql:
                        r["booking_status"] = p["st"]
                        r["overview_status"] = p["st"]
                        r["cancellation_reason"] = p.get("rs", "")
            return _FakeR3Result([], rowcount=1)

        if "SELECT COUNT(*) FROM res.reservations WHERE organization_id = :org AND group_code = :gc" in sql:
            c = sum(1 for r in st.reservations if r["organization_id"] == p["org"] and r.get("group_code") == p["gc"] and r["booking_status"] == "Confirmed")
            return _FakeR3Result([{"c": c}])

        if "SELECT id, property_id, code, room_number, booking_status FROM res.reservations" in sql and "group_code = :gc" in sql:
            rows = [r for r in st.reservations if r["organization_id"] == p["org"] and r.get("group_code") == p["gc"] and r["booking_status"] in ("Confirmed", "Checked In")]
            return _FakeR3Result(rows)

        if "UPDATE prop.rooms SET occupancy = 'Occupied', operational_status = 'Occupied' WHERE id = :rid" in sql:
            for rm in st.rooms:
                if rm["id"] == p["rid"] and rm["organization_id"] == p["org"]:
                    rm["occupancy"] = "Occupied"
                    rm["operational_status"] = "Occupied"
            return _FakeR3Result([], rowcount=1)

        if "UPDATE prop.rooms SET occupancy = 'Occupied', operational_status = 'Occupied' WHERE parent_unit_id = :hid" in sql:
            cnt = 0
            for rm in st.rooms:
                if rm.get("parent_unit_id") == p["hid"] and rm["organization_id"] == p["org"] and rm["is_active"]:
                    rm["occupancy"] = "Occupied"
                    rm["operational_status"] = "Occupied"
                    cnt += 1
            return _FakeR3Result([], rowcount=cnt)

        if "UPDATE prop.rooms SET occupancy = 'Available', housekeeping = 'Dirty', operational_status = 'Dirty' WHERE id = :rid" in sql:
            for rm in st.rooms:
                if rm["id"] == p["rid"] and rm["organization_id"] == p["org"]:
                    rm["occupancy"] = "Available"
                    rm["housekeeping"] = "Dirty"
                    rm["operational_status"] = "Dirty"
            return _FakeR3Result([], rowcount=1)

        if "UPDATE prop.rooms SET occupancy = 'Available', housekeeping = 'Dirty', operational_status = 'Dirty' WHERE parent_unit_id = :hid" in sql:
            cnt = 0
            for rm in st.rooms:
                if rm.get("parent_unit_id") == p["hid"] and rm["organization_id"] == p["org"] and rm["is_active"]:
                    rm["occupancy"] = "Available"
                    rm["housekeeping"] = "Dirty"
                    rm["operational_status"] = "Dirty"
                    cnt += 1
            return _FakeR3Result([], rowcount=cnt)

        if sql.startswith("INSERT INTO bil.payments"):
            st.payments.append({**p})
            return _FakeR3Result([], rowcount=1)

        if "UPDATE bil.folios SET balance_amount = GREATEST(0, :bal), status = :st" in sql:
            for f in st.folios:
                if f["id"] == p["fid"] and f["organization_id"] == p["org"]:
                    f["balance_amount"] = max(Decimal("0.00"), Decimal(str(p["bal"])))
                    f["status"] = p["st"]
            return _FakeR3Result([], rowcount=1)

        if "UPDATE res.reservations SET payment_status = :pst" in sql:
            for r in st.reservations:
                if r["organization_id"] == p["org"] and r.get("group_code") == p["gc"] and r["booking_status"] not in ("Cancelled", "No-Show"):
                    r["payment_status"] = p["pst"]
            return _FakeR3Result([], rowcount=1)

        return await super().execute(statement, params)


def _seed_b5_state():
    st = b4_mod._seed_b4_state()
    st.group_bookings = []
    st.payments = []
    st.properties[0]["tax_rate_pct"] = Decimal("10.00")
    st.properties[0]["service_charge_pct"] = Decimal("0.00")
    st.properties[0]["tax_mode"] = "exclusive"

    rt_dorm_id = str(uuid4())
    rt_villa_id = str(uuid4())
    st.room_types.extend(
        [
            {
                "id": rt_dorm_id,
                "organization_id": ORG_A,
                "property_id": PROP_A,
                "code": "DORM",
                "name": "Dormitory Hall",
                "category": "dormitory_hall",
                "base_rate": Decimal("300.00"),
                "min_rate_floor": Decimal("0"),
                "max_rate_ceiling": Decimal("100000"),
                "base_occupancy": 6,
                "extra_adult_rate": Decimal("0"),
                "extra_child_rate": Decimal("0"),
                "is_active": True,
            },
            {
                "id": rt_villa_id,
                "organization_id": ORG_A,
                "property_id": PROP_A,
                "code": "VILLA",
                "name": "Lighthouse Villa",
                "category": "villa",
                "base_rate": Decimal("400.00"),
                "min_rate_floor": Decimal("0"),
                "max_rate_ceiling": Decimal("100000"),
                "base_occupancy": 4,
                "extra_adult_rate": Decimal("0"),
                "extra_child_rate": Decimal("0"),
                "is_active": True,
            },
        ]
    )

    hall_id = str(uuid4())
    st.rooms.extend(
        [
            {
                "id": hall_id,
                "organization_id": ORG_A,
                "property_id": PROP_A,
                "room_key": "HALL-B",
                "room_number": "HALL-B",
                "unit_name": "Dormitory Hall B",
                "room_type": "Dormitory Hall",
                "room_type_id": rt_dorm_id,
                "category": "dormitory_hall",
                "parent_unit_id": None,
                "floor": 1,
                "occupancy": "Available",
                "housekeeping": "Inspected",
                "operational_status": "Available",
                "is_active": True,
            },
            {
                "id": str(uuid4()),
                "organization_id": ORG_A,
                "property_id": PROP_A,
                "room_key": "BED-B1",
                "room_number": "Bed B1",
                "unit_name": "Bed B1",
                "room_type": "Dormitory Bed",
                "room_type_id": rt_dorm_id,
                "category": "dormitory_bed",
                "parent_unit_id": hall_id,
                "floor": 1,
                "occupancy": "Available",
                "housekeeping": "Inspected",
                "operational_status": "Available",
                "is_active": True,
            },
            {
                "id": str(uuid4()),
                "organization_id": ORG_A,
                "property_id": PROP_A,
                "room_key": "BED-B2",
                "room_number": "Bed B2",
                "unit_name": "Bed B2",
                "room_type": "Dormitory Bed",
                "room_type_id": rt_dorm_id,
                "category": "dormitory_bed",
                "parent_unit_id": hall_id,
                "floor": 1,
                "occupancy": "Available",
                "housekeeping": "Inspected",
                "operational_status": "Available",
                "is_active": True,
            },
            {
                "id": str(uuid4()),
                "organization_id": ORG_A,
                "property_id": PROP_A,
                "room_key": "VILLA-GDN",
                "room_number": "Garden Villa",
                "unit_name": "Garden Villa",
                "room_type": "Lighthouse Villa",
                "room_type_id": rt_villa_id,
                "category": "villa",
                "parent_unit_id": None,
                "floor": 1,
                "occupancy": "Available",
                "housekeeping": "Inspected",
                "operational_status": "Available",
                "is_active": True,
            },
        ]
    )

    st.packages.append(
        {
            "id": str(uuid4()),
            "organization_id": ORG_A,
            "property_id": PROP_A,
            "code": "CAMP_FB",
            "name": "Camp Full Board Meals",
            "pricing_mode": "per_person_per_night",
            "adult_price": Decimal("25.00"),
            "child_price": Decimal("15.00"),
            "flat_price": Decimal("0.00"),
            "discount_pct": Decimal("0.00"),
            "min_nights": 1,
            "valid_from": None,
            "valid_to": None,
            "room_type_id": None,
            "is_active": True,
        }
    )
    return st


def test_b5_schema_ddl_and_alembic_migration():
    ddl_blob = "\n".join(PHASE24_B5_DDL)
    for token in (
        "CREATE TABLE IF NOT EXISTS res.group_bookings",
        "master_consolidated",
        "split_per_room",
        "hybrid_master_rooms",
        "ADD COLUMN IF NOT EXISTS group_id",
        "ADD COLUMN IF NOT EXISTS is_master_folio",
        "tenant_rls_res_group_bookings",
    ):
        assert token in ddl_blob

    mig_path = ROOT / "migrations" / "versions" / "20261219_07_b5_group_bookings.py"
    src = mig_path.read_text(encoding="utf-8")
    assert 'revision = "20261219_07"' in src
    assert 'down_revision = "20261219_06"' in src
    assert "def upgrade()" in src and "def downgrade()" in src


def test_b5_master_group_lifecycle_dorm_hall_and_master_folio_e2e(monkeypatch):
    _install_prom_stub(monkeypatch)
    monkeypatch.setenv("VORWIK_ALLOW_INSECURE_DEFAULTS", "1")
    monkeypatch.setenv("VORWIK_REDIS_DISABLED", "1")

    res_mod = r3_mod._load_service("vorvik_res_b5_qa", "services/reservation-service/app/main.py")

    async def _noop(*args, **kwargs):
        return None

    monkeypatch.setattr(res_mod, "init_reservation_schema", _noop)
    monkeypatch.setattr(res_mod, "_sync_stale_property_channels", _noop)
    monkeypatch.setattr(res_mod, "ensure_phase12a_schema", _noop)
    monkeypatch.setattr(res_mod, "ensure_phase16_r1_schema", _noop)
    monkeypatch.setattr(res_mod, "ensure_phase21_r3_schema", _noop)
    monkeypatch.setattr(res_mod, "ensure_phase23_b4_schema", _noop)
    monkeypatch.setattr(res_mod, "trigger_outbox_relay", lambda *a, **kw: None)

    state = _seed_b5_state()

    async def override_db():
        async with _FakeB5Session(state) as s:
            yield s

    res_mod.app.dependency_overrides[res_mod.get_db_session] = override_db

    owner_headers = {"Authorization": f"Bearer {_tok('Owner')}"}
    other_org_headers = {"Authorization": f"Bearer {_tok('Owner', org_id=str(uuid4()))}"}

    ci = date.today() + timedelta(days=20)
    co = ci + timedelta(days=2)  # 2 nights

    async def _run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=res_mod.app), base_url="http://test"
        ) as client:
            # 1) Create Master Group booking Whole Dormitory Hall + Room 101 + Full Board package under Master Folio
            # 101: $100/nt*2 = $200 + 2 adults * $25 * 2 = $100 => sub $300 + 10% tax = $330
            # HALL-A: $300/nt*2 = $600 + 4 adults * $25 * 2 = $200 => sub $800 + 10% tax = $880
            # Combined Master Folio Total = $1210.00
            crt = await client.post(
                "/api/v1/reservations/group",
                headers=owner_headers,
                json={
                    "groupName": "Jaffna Youth Robotics Camp",
                    "eventType": "School / Camp",
                    "companyName": "Lanka STEM Network",
                    "leadGuestName": "Kasun Perera",
                    "leadEmail": "kasun@stem.lk",
                    "leadPhone": "+94 77 111 2233",
                    "checkInDate": ci.isoformat(),
                    "checkOutDate": co.isoformat(),
                    "billingMode": "master_consolidated",
                    "packageCode": "CAMP_FB",
                    "rooms": [
                        {"roomNumber": "101", "roomType": "Standard Queen", "guestName": "Mentor Room", "nightlyRate": 100.0, "adults": 2, "children": 0},
                        {"roomNumber": "HALL-B", "roomType": "Dormitory Hall", "guestName": "Robotics Team", "nightlyRate": 300.0, "adults": 4, "children": 0},
                    ],
                },
            )
            assert crt.status_code == 201, crt.text
            c_data = crt.json()
            gc = c_data["groupCode"]
            assert c_data["billingMode"] == "master_consolidated"
            assert c_data["masterFolioCode"] == f"FOL-{gc}"
            assert c_data["roomsCount"] == 2
            assert c_data["totalAmount"] == 1210.0
            res_101 = next(u["code"] for u in c_data["units"] if u["roomNumber"] == "101")

            # 2) Verify Dormitory Hierarchy Conflict: trying to book Bed A1 inside HALL-A returns 409 Conflict!
            bed_conflict = await client.post(
                "/api/v1/reservations/group",
                headers=owner_headers,
                json={
                    "groupName": "Should Conflict With Hall",
                    "checkInDate": ci.isoformat(),
                    "checkOutDate": co.isoformat(),
                    "rooms": [{"roomNumber": "Bed B1", "roomType": "Dormitory Bed", "guestName": "Solo", "nightlyRate": 25.0}],
                },
            )
            assert bed_conflict.status_code == 409

            # 3) Verify GET /reservations/groups list & detail workspace
            lst = await client.get("/api/v1/reservations/groups", headers=owner_headers)
            assert lst.status_code == 200
            grp_summary = next(g for g in lst.json() if g["groupCode"] == gc)
            assert grp_summary["dormHallCount"] == 1
            assert grp_summary["totalAmount"] == 1210.0

            det = await client.get(f"/api/v1/reservations/groups/{gc}", headers=owner_headers)
            assert det.status_code == 200
            assert det.json()["balanceDue"] == 1210.0

            # 4) Cross-tenant isolation check
            iso_det = await client.get(f"/api/v1/reservations/groups/{gc}", headers=other_org_headers)
            assert iso_det.status_code == 404

            # 5) Batch edit Rooming List
            rm_patch = await client.patch(
                f"/api/v1/reservations/groups/{gc}/rooming-list",
                headers=owner_headers,
                json={
                    "updates": [
                        {"code": res_101, "guestName": "Dr. Nimal Silva", "phone": "+94 77 999 0000", "adults": 2, "children": 0, "specialRequests": "Vegetarian"}
                    ]
                },
            )
            assert rm_patch.status_code == 200
            assert rm_patch.json()["updatedCount"] == 1

            # 6) Add Lighthouse Villa ($400*2 + 2*25*2 = $900 + 10% tax = $990) -> total $2200
            add_v = await client.post(
                f"/api/v1/reservations/groups/{gc}/rooms",
                headers=owner_headers,
                json={"rooms": [{"roomNumber": "Garden Villa", "roomType": "Lighthouse Villa", "guestName": "VIP Jury", "nightlyRate": 400.0, "adults": 2, "children": 0}]},
            )
            assert add_v.status_code == 201, add_v.text

            # Remove 101 ($330) with mandatory audit reason -> net balance $1870
            del_r = await client.delete(
                f"/api/v1/reservations/groups/{gc}/rooms/{res_101}?reason=Mentor relocated offsite",
                headers=owner_headers,
            )
            assert del_r.status_code == 200, del_r.text

            det2 = await client.get(f"/api/v1/reservations/groups/{gc}", headers=owner_headers)
            assert det2.json()["balanceDue"] == 1870.0

            # 7) 1-Click Bulk Check-In: syncs HALL-A AND all child beds (Bed A1, Bed A2) -> Occupied!
            ci_res = await client.post(f"/api/v1/reservations/groups/{gc}/checkin", headers=owner_headers, json={"reservationCodes": []})
            assert ci_res.status_code == 200, ci_res.text
            assert ci_res.json()["checkedInCount"] == 2
            hall_rm = next(r for r in state.rooms if r["room_number"] == "HALL-B")
            bed_b1 = next(r for r in state.rooms if r["room_number"] == "Bed B1")
            assert hall_rm["occupancy"] == "Occupied"
            assert bed_b1["occupancy"] == "Occupied"

            # 8) Guarded Check-Out before payment -> 402; Pay Master Folio -> 200; Check-Out -> Dirty!
            co_fail = await client.post(f"/api/v1/reservations/groups/{gc}/checkout", headers=owner_headers, json={"force": False})
            assert co_fail.status_code == 402

            pay_res = await client.post(
                f"/api/v1/reservations/groups/{gc}/pay",
                headers=owner_headers,
                json={"amount": 1870.0, "method": "Bank Transfer", "referenceNo": "BOC-99123"},
            )
            assert pay_res.status_code == 200, pay_res.text
            assert pay_res.json()["paidAmount"] == 1870.0

            co_ok = await client.post(f"/api/v1/reservations/groups/{gc}/checkout", headers=owner_headers, json={"force": False})
            assert co_ok.status_code == 200, co_ok.text
            assert co_ok.json()["masterStatus"] == "Checked Out"
            assert hall_rm["housekeeping"] == "Dirty"
            assert bed_b1["housekeeping"] == "Dirty"
            assert hall_rm["occupancy"] == "Available"

            # 9) Tentative group block + Bulk Cancel with mandatory audit reason
            t_grp = await client.post(
                "/api/v1/reservations/group",
                headers=owner_headers,
                json={
                    "groupName": "Tentative Wedding Block",
                    "status": "Tentative",
                    "billingMode": "hybrid_master_rooms",
                    "checkInDate": (ci + timedelta(days=10)).isoformat(),
                    "checkOutDate": (co + timedelta(days=10)).isoformat(),
                    "rooms": [{"roomNumber": "101", "roomType": "Standard Queen", "guestName": "Bride Suite", "nightlyRate": 150.0}],
                },
            )
            assert t_grp.status_code == 201
            t_gc = t_grp.json()["groupCode"]
            cancel_res = await client.post(
                f"/api/v1/reservations/groups/{t_gc}/cancel",
                headers=owner_headers,
                json={"targetStatus": "Cancelled", "reason": "Event postponed to next quarter"},
            )
            assert cancel_res.status_code == 200
            assert cancel_res.json()["status"] == "Cancelled"

    asyncio.run(_run())
