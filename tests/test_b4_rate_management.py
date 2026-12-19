"""
VORWIK PMS — Requirement B4 (Rate Management: Per Room Type, Per Night, Per Person Count,
Weekday/Weekend, Season/Holiday, Special Offers, Packages & Promo Codes) QA Suite
"""

from __future__ import annotations

import asyncio
import importlib.util
import json
import sys
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import httpx

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "packages" / "vorvik-shared"))
sys.path.insert(0, str(ROOT / "tests"))

import test_b2_reservation_lifecycle as b2_mod  # noqa: E402
import test_r3_stay_lifecycle as r3_mod  # noqa: E402
from test_b2_reservation_lifecycle import StatefulB2Session  # noqa: E402
from test_r3_stay_lifecycle import (  # noqa: E402
    ORG_A,
    PROP_A,
    _FakeR3Result,
    _install_prom_stub,
    _tok,
)
from vorvik_shared.phase23_b4_schema import PHASE23_B4_DDL  # noqa: E402
from vorvik_shared.pricing import (  # noqa: E402
    PackageRule,
    PromoRule,
    RatePlanRule,
    calculate_stay_quote,
)


class _NoopNestedTx:
    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


class StatefulB4Session(StatefulB2Session):
    def begin_nested(self):
        return _NoopNestedTx()

    async def execute(self, statement, params=None):
        sql = " ".join(str(statement).split())
        p = dict(params or {})
        st = self.state

        if "SELECT 1 FROM prop.room_types WHERE id = :id" in sql:
            ok = [
                t
                for t in st.room_types
                if t["id"] == p["id"] and t["property_id"] == p["pid"] and t["organization_id"] == p["org"]
            ]
            return _FakeR3Result(ok[:1])

        if "SELECT base_rate, COALESCE(min_rate_floor, 0)" in sql and "FROM prop.room_types" in sql:
            rows = [t for t in st.room_types if t["organization_id"] == p["org"] and t["id"] == p["id"]]
            return _FakeR3Result(rows[:1])

        if sql.startswith("UPDATE prop.room_types SET"):
            updated = []
            for t in st.room_types:
                if t["organization_id"] == p["org"] and t["id"] == p["id"]:
                    if p.get("rate") is not None:
                        t["base_rate"] = p["rate"]
                    if p.get("rfloor") is not None:
                        t["min_rate_floor"] = p["rfloor"]
                    if p.get("rceil") is not None:
                        t["max_rate_ceiling"] = p["rceil"]
                    if p.get("base_occ") is not None:
                        t["base_occupancy"] = p["base_occ"]
                    if p.get("ex_ad") is not None:
                        t["extra_adult_rate"] = p["ex_ad"]
                    if p.get("ex_ch") is not None:
                        t["extra_child_rate"] = p["ex_ch"]
                    updated.append(t)
            return _FakeR3Result(updated[:1], rowcount=len(updated))

        if sql.startswith("INSERT INTO prop.rate_plans"):
            st.rate_plans.append(
                {
                    "id": p["id"],
                    "organization_id": p["org"],
                    "property_id": p["pid"],
                    "room_type_id": p["rt_id"],
                    "name": p["name"],
                    "start_date": p["sd"],
                    "end_date": p["ed"],
                    "days_of_week": json.loads(p["dow"]),
                    "modifier_type": p["mtype"],
                    "modifier_value": p["mval"],
                    "min_nights": p["min_n"],
                    "max_nights": p.get("max_n"),
                    "priority": p["prio"],
                    "rule_type": p.get("rtype", "season"),
                    "advance_min_days": p.get("adv_min"),
                    "advance_max_days": p.get("adv_max"),
                    "is_stackable": bool(p.get("stack", False)),
                    "is_active": True,
                }
            )
            return _FakeR3Result([], rowcount=1)

        if "FROM prop.rate_plans" in sql:
            rows = [
                rp
                for rp in st.rate_plans
                if rp["organization_id"] == p["org"] and rp["property_id"] == p["pid"] and rp["is_active"]
            ]
            return _FakeR3Result(rows)

        if sql.startswith("INSERT INTO prop.packages"):
            existing = next(
                (pk for pk in st.packages if pk["property_id"] == p["pid"] and pk["code"] == p["code"]),
                None,
            )
            rec = {
                "id": existing["id"] if existing else p["id"],
                "organization_id": p["org"],
                "property_id": p["pid"],
                "code": p["code"],
                "name": p["nm"],
                "description": p["desc"],
                "meal_plan_code": p["mpc"],
                "included_items": json.loads(p["items"]),
                "pricing_mode": p["pmode"],
                "adult_price": p["ap"],
                "child_price": p["cp"],
                "flat_price": p["fp"],
                "discount_pct": p["dpct"],
                "min_nights": p["mn"],
                "valid_from": p.get("vf"),
                "valid_to": p.get("vt"),
                "room_type_id": p.get("rtid"),
                "is_active": True,
            }
            if existing:
                existing.update(rec)
            else:
                st.packages.append(rec)
            return _FakeR3Result([rec], rowcount=1)

        if "FROM prop.packages" in sql:
            rows = [
                pk
                for pk in st.packages
                if pk["organization_id"] == p["org"] and pk["property_id"] == p["pid"] and pk["is_active"]
            ]
            if "UPPER(code)" in sql:
                target_c = (p.get("c") or p.get("pc") or "").upper()
                rows = [pk for pk in rows if pk["code"].upper() == target_c][:1]
            return _FakeR3Result(
                [{**pk, "room_type_name": "All Room Types"} for pk in rows]
            )

        if "SELECT 1 FROM prop.promo_codes" in sql:
            rows = [
                pr
                for pr in st.promo_codes
                if pr["property_id"] == p["pid"] and pr["code"] == p["c"] and pr["is_active"]
            ]
            return _FakeR3Result(rows[:1])

        if sql.startswith("INSERT INTO prop.promo_codes"):
            st.promo_codes.append(
                {
                    "id": p["id"],
                    "organization_id": p["org"],
                    "property_id": p["pid"],
                    "code": p["code"],
                    "description": p["desc"],
                    "discount_type": p["dtype"],
                    "discount_value": p["dval"],
                    "valid_from": p.get("vf"),
                    "valid_to": p.get("vt"),
                    "max_uses": p.get("mu"),
                    "current_uses": 0,
                    "min_nights": p.get("mn", 1),
                    "min_subtotal": p.get("ms", Decimal("0.00")),
                    "is_active": True,
                }
            )
            return _FakeR3Result([], rowcount=1)

        if "FROM prop.promo_codes" in sql:
            code_val = p.get("c") or p.get("code")
            rows = [
                pr
                for pr in st.promo_codes
                if pr["organization_id"] == p["org"]
                and pr["property_id"] == p["pid"]
                and pr["is_active"]
                and (not code_val or pr["code"] == code_val)
            ]
            return _FakeR3Result(rows)

        if sql.startswith("UPDATE prop.promo_codes SET current_uses = current_uses + 1"):
            for pr in st.promo_codes:
                if pr["property_id"] == p["pid"] and pr["code"] == p["c"]:
                    pr["current_uses"] = int(pr.get("current_uses") or 0) + 1
            return _FakeR3Result([], rowcount=1)

        if "FROM prop.room_types WHERE id = :rt_id" in sql:
            rows = [
                t
                for t in st.room_types
                if t["id"] == p["rt_id"] and t["property_id"] == p["pid"] and t["organization_id"] == p["org"] and t["is_active"]
            ]
            return _FakeR3Result(rows[:1])

        if "SELECT currency_code, tax_mode, tax_rate_pct, service_charge_pct FROM prop.properties" in sql:
            rows = [pr for pr in st.properties if pr["id"] == p["pid"] and pr["organization_id"] == p["org"]]
            return _FakeR3Result(rows[:1])

        if "AS effective_rate FROM prop.rooms r" in sql:
            rows = []
            for rm in st.rooms:
                if rm["organization_id"] == p["org"] and rm["property_id"] == p["pid"] and rm["is_active"]:
                    rt = next((t for t in st.room_types if t["id"] == rm["room_type_id"]), None)
                    rows.append(
                        {
                            "room_key": rm.get("room_key") or rm["room_number"],
                            "unit_name": rm.get("unit_name") or rm["room_number"],
                            "category": rm.get("category") or "standard_room",
                            "parent_unit_id": rm.get("parent_unit_id"),
                            "floor": rm.get("floor", 1),
                            "housekeeping": rm.get("housekeeping", "Inspected"),
                            "occupancy": rm.get("occupancy", "Available"),
                            "operational_status": rm.get("operational_status", "Available"),
                            **rm,
                            "effective_rate": rm.get("base_rate_override") if rm.get("base_rate_override") is not None else (rt["base_rate"] if rt else Decimal("0")),
                        }
                    )
            return _FakeR3Result(rows)

        if "COALESCE(r.base_rate_override, rt.base_rate, 150.00) AS base_rate" in sql and "FROM prop.rooms r LEFT JOIN prop.room_types rt" in sql:
            rn = p.get("rn") or p.get("rm")
            rm = next(
                (r for r in st.rooms if r["property_id"] == p["pid"] and (r["room_number"] == rn or r["room_key"] == rn) and r["is_active"]),
                None,
            )
            if not rm:
                return _FakeR3Result([])
            rt = next((t for t in st.room_types if t["id"] == rm.get("room_type_id")), None)
            rate = rm.get("base_rate_override") if rm.get("base_rate_override") is not None else (rt["base_rate"] if rt else Decimal("150.00"))
            return _FakeR3Result(
                [
                    {
                        **rm,
                        "base_rate": rate,
                        "type_base_rate": rt["base_rate"] if rt else rate,
                        "min_rate_floor": rt.get("min_rate_floor", Decimal("0")) if rt else Decimal("0"),
                        "max_rate_ceiling": rt.get("max_rate_ceiling", Decimal("100000")) if rt else Decimal("100000"),
                        "base_occupancy": rt.get("base_occupancy", 2) if rt else 2,
                        "extra_adult_rate": rt.get("extra_adult_rate", Decimal("0")) if rt else Decimal("0"),
                        "extra_child_rate": rt.get("extra_child_rate", Decimal("0")) if rt else Decimal("0"),
                    }
                ]
            )

        if "FROM prop.rate_restrictions" in sql:
            return _FakeR3Result([])

        return await super().execute(statement, params)


def _seed_b4_state():
    st = b2_mod._seed_b2_state()
    st.rate_plans = []
    st.packages = []
    st.promo_codes = []
    for t in st.room_types:
        t.setdefault("category", "standard_room")
        t.setdefault("is_active", True)
        t.setdefault("code", t["name"].upper().replace(" ", "_")[:16])
        t.setdefault("description", "")
        t.setdefault("min_rate_floor", Decimal("0.00"))
        t.setdefault("max_rate_ceiling", Decimal("100000.00"))
        t.setdefault("max_adults", 4)
        t.setdefault("max_children", 2)
        t.setdefault("base_occupancy", 2)
        t.setdefault("extra_adult_rate", Decimal("0.00"))
        t.setdefault("extra_child_rate", Decimal("0.00"))
        t.setdefault("bedroom_count", 1)
        t.setdefault("bed_config", "Queen Bed")
        t.setdefault("size_sqm", 28)
        t.setdefault("amenities", [])
    return st


def test_b4_schema_migration_and_pricing_matrix(monkeypatch):
    combined = "\n".join(PHASE23_B4_DDL)
    for kw in (
        "base_occupancy",
        "extra_adult_rate",
        "extra_child_rate",
        "advance_min_days",
        "is_stackable",
        "prop.packages",
        "tenant_rls_prop_packages",
        "package_code",
    ):
        assert kw in combined

    executed: list[str] = []
    monkeypatch.setitem(
        sys.modules,
        "alembic",
        SimpleNamespace(op=SimpleNamespace(execute=lambda s: executed.append(str(s)))),
    )
    mig_path = ROOT / "migrations" / "versions" / "20261219_06_b4_rate_management.py"
    spec = importlib.util.spec_from_file_location("mig_20261219_06", str(mig_path))
    assert spec and spec.loader
    mig = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mig)
    mig.upgrade()
    mig.downgrade()
    assert any("prop.packages" in s for s in executed)
    assert any("DROP TABLE IF EXISTS prop.packages" in s for s in executed)

    # Multi-factor pricing calculation check:
    # Base = $100, Fri(4)+Sat(5) Weekend = +20% ($120/nt), Stackable Early Bird (14d+) = -10% ($108/nt)
    # 3 Adults (base_occ=2 => +$30/nt), 1 Child (+$15/nt) => Occupancy = +$45/nt
    # Half Board Package per_person_per_night: 3*20 + 1*10 = $70/nt
    # Nightly total = 108 + 45 + 70 = $223/nt * 2 nights = $446.00
    # Promo DIRECT10 (min_nights=2) = -10% ($44.60) => $401.40 + 10% exclusive tax ($40.14) = $441.54
    plans = [
        RatePlanRule(
            id="wk",
            name="Weekend +20%",
            room_type_id=None,
            start_date=date(2026, 12, 1),
            end_date=date(2027, 12, 31),
            days_of_week=(4, 5),
            modifier_type="percent",
            modifier_value=Decimal("20"),
            priority=20,
            rule_type="weekend",
            is_stackable=False,
        ),
        RatePlanRule(
            id="eb",
            name="Early Bird -10%",
            room_type_id=None,
            start_date=date(2026, 12, 1),
            end_date=date(2027, 12, 31),
            days_of_week=(0, 1, 2, 3, 4, 5, 6),
            modifier_type="percent",
            modifier_value=Decimal("-10"),
            priority=40,
            rule_type="special_offer",
            advance_min_days=14,
            is_stackable=True,
        ),
    ]
    pkg = PackageRule(
        code="HB_PKG",
        name="Half Board Package",
        pricing_mode="per_person_per_night",
        adult_price=Decimal("20.00"),
        child_price=Decimal("10.00"),
    )
    promo = PromoRule(
        code="DIRECT10",
        discount_type="percent",
        discount_value=Decimal("10"),
        min_nights=2,
    )
    q = calculate_stay_quote(
        base_rate=Decimal("100.00"),
        check_in=date(2027, 1, 15),  # Friday
        check_out=date(2027, 1, 17),  # Sunday (Fri + Sat = 2 nights)
        booking_date=date(2026, 12, 20),  # 26 days ahead -> qualifies Early Bird
        rate_plans=plans,
        package=pkg,
        promo=promo,
        adults=3,
        children=1,
        base_occupancy=2,
        extra_adult_rate=Decimal("30.00"),
        extra_child_rate=Decimal("15.00"),
        tax_rate_pct=Decimal("10.00"),
        tax_mode="exclusive",
    )
    assert q.room_only_subtotal == Decimal("216.00")
    assert q.occupancy_surcharge_total == Decimal("90.00")
    assert q.package_total == Decimal("140.00")
    assert q.special_offer_discount_total == Decimal("24.00")
    assert q.room_subtotal == Decimal("446.00")
    assert q.discount_amount == Decimal("44.60")
    assert q.tax_amount == Decimal("40.14")
    assert q.total_amount == Decimal("441.54")


def test_b4_property_and_reservation_e2e_workflow(monkeypatch):
    _install_prom_stub(monkeypatch)
    monkeypatch.setenv("VORWIK_ALLOW_INSECURE_DEFAULTS", "1")
    monkeypatch.setenv("VORWIK_REDIS_DISABLED", "1")

    prop_mod = r3_mod._load_service("vorvik_prop_b4_qa", "services/property-service/app/main.py")
    res_mod = r3_mod._load_service("vorvik_res_b4_qa", "services/reservation-service/app/main.py")

    async def _noop(*args, **kwargs):
        return None

    async def _false(*args, **kwargs):
        return False

    monkeypatch.setattr(prop_mod, "init_property_schema", _noop)
    monkeypatch.setattr(res_mod, "init_reservation_schema", _noop)
    monkeypatch.setattr(res_mod, "_sync_stale_property_channels", _noop)
    monkeypatch.setattr(prop_mod, "ensure_phase12a_schema", _noop)
    monkeypatch.setattr(prop_mod, "ensure_phase16_r1_schema", _noop)
    monkeypatch.setattr(prop_mod, "ensure_phase23_b4_schema", _noop)
    monkeypatch.setattr(prop_mod, "require_feature", _noop)
    monkeypatch.setattr(prop_mod, "cache_delete_prefix", _noop)
    monkeypatch.setattr(res_mod, "ensure_phase12a_schema", _noop)
    monkeypatch.setattr(res_mod, "ensure_phase16_r1_schema", _noop)
    monkeypatch.setattr(res_mod, "ensure_phase21_r3_schema", _noop)
    monkeypatch.setattr(res_mod, "ensure_phase23_b4_schema", _noop)
    monkeypatch.setattr(res_mod, "trigger_outbox_relay", lambda *a, **kw: None)

    state = _seed_b4_state()
    rt_std_id = state.room_types[0]["id"]

    async def override_db():
        async with StatefulB4Session(state) as s:
            yield s

    prop_mod.app.dependency_overrides[prop_mod.get_db_session] = override_db
    res_mod.app.dependency_overrides[res_mod.get_db_session] = override_db

    tok = _tok("Owner")
    headers = {"Authorization": f"Bearer {tok}"}

    # Next Friday >= 15 days from today so Early Bird & Weekend both trigger cleanly
    today = date.today()
    days_ahead = (4 - today.weekday()) % 7 + 14  # Friday >= 14 days out
    ci = today + timedelta(days=days_ahead)
    co = ci + timedelta(days=2)  # Fri + Sat (2 nights)

    async def _run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=prop_mod.app), base_url="http://test"
        ) as prop_client:
            # 1) Configure Room Type per-person occupancy rates
            rt_up = await prop_client.patch(
                f"/api/v1/room-types/{rt_std_id}",
                headers=headers,
                json={
                    "baseRate": 100.00,
                    "baseOccupancy": 2,
                    "extraAdultRate": 40.00,
                    "extraChildRate": 20.00,
                },
            )
            assert rt_up.status_code == 200, rt_up.text
            assert rt_up.json()["extraAdultRate"] == 40.0

            # 2) Create Weekend (+20%) and Stackable Early Bird (-10%) rules
            rp1 = await prop_client.post(
                "/api/v1/rate-plans",
                headers=headers,
                json={
                    "name": "Weekend Surge +20%",
                    "ruleType": "weekend",
                    "startDate": today.isoformat(),
                    "endDate": (co + timedelta(days=60)).isoformat(),
                    "daysOfWeek": [4, 5],
                    "modifierType": "percent",
                    "modifierValue": 20,
                    "priority": 20,
                    "isStackable": False,
                },
            )
            assert rp1.status_code == 201, rp1.text

            rp2 = await prop_client.post(
                "/api/v1/rate-plans",
                headers=headers,
                json={
                    "name": "Early Bird 14d+",
                    "ruleType": "special_offer",
                    "startDate": today.isoformat(),
                    "endDate": (co + timedelta(days=60)).isoformat(),
                    "daysOfWeek": [0, 1, 2, 3, 4, 5, 6],
                    "modifierType": "percent",
                    "modifierValue": -10,
                    "advanceMinDays": 14,
                    "priority": 40,
                    "isStackable": True,
                },
            )
            assert rp2.status_code == 201, rp2.text

            # 3) Create Package (Half Board $30/adult, $15/child per night)
            pk = await prop_client.post(
                "/api/v1/packages",
                headers=headers,
                json={
                    "code": "HB_PKG",
                    "name": "Half Board Package",
                    "pricingMode": "per_person_per_night",
                    "adultPrice": 30.00,
                    "childPrice": 15.00,
                    "includedItems": ["Daily Breakfast", "3-Course Dinner"],
                },
            )
            assert pk.status_code == 201, pk.text

            # 4) Create Promo Code (SAVE10, min_nights=2, max_uses=5)
            pr = await prop_client.post(
                "/api/v1/promo-codes",
                headers=headers,
                json={
                    "code": "SAVE10",
                    "description": "10% off 2+ nights",
                    "discountType": "percent",
                    "discountValue": 10,
                    "minNights": 2,
                    "maxUses": 5,
                },
            )
            assert pr.status_code == 201, pr.text

            # 5) Simulate Quote via property-service: 3 Adults, 1 Child + HB_PKG + SAVE10
            # Expected:
            # Room only: 100 * 1.20 * 0.90 = $108/nt -> $216.00
            # Occupancy: (1 extra adult * 40) + (1 child * 20) = $60/nt -> $120.00
            # Package: (3 adults * 30) + (1 child * 15) = $105/nt -> $210.00
            # Subtotal: 216 + 120 + 210 = $546.00
            # Promo 10%: -$54.60 => $491.40 + 10% tax ($49.14) = $540.54
            sim = await prop_client.post(
                "/api/v1/rate-plans/quote",
                headers=headers,
                json={
                    "roomTypeId": rt_std_id,
                    "checkIn": ci.isoformat(),
                    "checkOut": co.isoformat(),
                    "adults": 3,
                    "children": 1,
                    "packageCode": "HB_PKG",
                    "promoCode": "SAVE10",
                },
            )
            assert sim.status_code == 200, sim.text
            sd = sim.json()
            assert sd["roomOnlySubtotal"] == 216.0
            assert sd["occupancySurchargeTotal"] == 120.0
            assert sd["packageTotal"] == 210.0
            assert sd["packageApplied"] == "Half Board Package"
            assert sd["roomSubtotal"] == 546.0
            assert sd["discountAmount"] == 54.6
            assert sd["taxAmount"] == 49.14
            assert sd["totalAmount"] == 540.54

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=res_mod.app), base_url="http://test"
        ) as res_client:
            # 6) Verify reservation-service /availability/quote matches identically & book Room 101
            av = await res_client.get(
                f"/api/v1/availability/quote?check_in={ci.isoformat()}&check_out={co.isoformat()}"
                "&adults=3&children=1&package_code=HB_PKG&promo_code=SAVE10",
                headers=headers,
            )
            assert av.status_code == 200, av.text
            rt_q = next(r["quote"] for r in av.json()["roomTypes"] if r["id"] == rt_std_id)
            assert rt_q["totalAmount"] == 540.54

            bk = await res_client.post(
                "/api/v1/reservations",
                headers=headers,
                json={
                    "guestName": "Tharindu Family",
                    "email": "tharindu@resort.lk",
                    "phone": "+94 77 222 3333",
                    "roomNumber": "101",
                    "checkInDate": ci.isoformat(),
                    "checkOutDate": co.isoformat(),
                    "adults": 3,
                    "children": 1,
                    "guestsLabel": "3 Adults, 1 Child",
                    "channel": "Phone",
                    "packageCode": "HB_PKG",
                    "promoCode": "SAVE10",
                    "reason": "Family weekend package booking",
                },
            )
            assert bk.status_code == 201, bk.text
            bk_data = bk.json()
            assert bk_data["totalAmount"] == 540.54
            assert state.promo_codes[0]["current_uses"] == 1
            folio_labels = [fi["label"] for fi in state.folio_items]
            assert any("Extra Person Occupancy" in lbl for lbl in folio_labels)
            assert any("Half Board Package" in lbl for lbl in folio_labels)

    asyncio.run(_run())
