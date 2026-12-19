"""
VORWIK PMS — Requirement R4 Automated Verification Suite:
- Room Blocking Schema (prop.room_blocks audit columns, indexes, RLS) & Alembic 20261219_01
- Creating Maintenance & Owner Use blocks with mandatory reason and date range (endDate > startDate)
- Reservation conflict protection (Standard Room, Dormitory Hall <-> Individual Beds, Villa)
- Overlapping block rejection & editing/extending dates cleanly
- Future scheduled block keeps today Available while blocking future dates; Active Today block sets Maintenance/Blocked
- Early release / deletion restores room operational status cleanly (Maintenance->Dirty, Owner Use->Available)
- RBAC enforcement (Housekeeping denied Owner Use 403; cross-tenant isolation)
"""

from __future__ import annotations

import asyncio
import importlib.util
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest
from fastapi import FastAPI, HTTPException

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "packages" / "vorvik-shared"))
sys.path.insert(0, str(ROOT / "tests"))

from vorvik_shared.dormitory_locks import (
    normalize_room_block_type,
    validate_and_lock_room_block_window,
    validate_unit_and_hierarchy_availability,
)
from vorvik_shared.phase18_r4_schema import PHASE18_R4_DDL
from vorvik_shared.security import create_access_token

import test_r1_accommodations as r1_mod
import test_r2_room_status as r2_mod


class StatefulR4Session(r2_mod.StatefulR2Session):
    async def execute(self, statement, params=None):
        sql = " ".join(str(statement).split())
        p = params or {}
        st = self.state

        if "FROM information_schema.columns" in sql and "table_name = 'room_blocks'" in sql:
            return r1_mod._FakeResult([{"exists": True}])

        # Check active reservation overlap inside validate_and_lock_room_block_window
        if "SELECT r.code, r.guest_name, r.room_number, r.dates_full FROM res.reservations r" in sql:
            sd, ed = p["sd"], p["ed"]
            targets = set(p.get("targets") or [])
            if p.get("is_hall"):
                for rm in st.rooms:
                    if rm.get("parent_unit_id") == p["unit_id"] and rm["is_active"]:
                        targets.add(rm["room_number"])
            for res in st.reservations:
                if (
                    res["property_id"] == p["pid"]
                    and res["room_number"] in targets
                    and res["booking_status"] not in ("Cancelled", "Checked Out", "No-Show")
                    and res["check_in_date"] < ed
                    and res["check_out_date"] > sd
                ):
                    return r1_mod._FakeResult(
                        [{**res, "dates_full": f"{res['check_in_date']} – {res['check_out_date']}"}]
                    )
            return r1_mod._FakeResult([])

        # Check active block overlap inside validate_and_lock_room_block_window
        if "SELECT blk.id, blk.room_number, blk.block_type, blk.start_date, blk.end_date, blk.reason FROM prop.room_blocks blk" in sql:
            sd, ed = p["sd"], p["ed"]
            excl = p.get("excl_blk")
            targets = set(p.get("targets") or [])
            if p.get("is_hall"):
                for rm in st.rooms:
                    if rm.get("parent_unit_id") == p["unit_id"] and rm["is_active"]:
                        targets.add(rm["room_number"])
            for blk in st.room_blocks:
                if (
                    blk["property_id"] == p["pid"]
                    and blk.get("is_active", True)
                    and (excl is None or blk["id"] != excl)
                    and blk["room_number"] in targets
                    and blk["start_date"] < ed
                    and blk["end_date"] > sd
                ):
                    return r1_mod._FakeResult([blk])
            return r1_mod._FakeResult([])

        if sql.startswith("INSERT INTO prop.room_blocks"):
            sd, ed = p["sd"], p["ed"]
            rn = p["rn"]
            for blk in st.room_blocks:
                if blk["property_id"] == p["pid"] and blk.get("is_active", True) and blk["room_number"] == rn:
                    if blk["start_date"] < ed and blk["end_date"] > sd:
                        from sqlalchemy.exc import IntegrityError

                        raise IntegrityError("excl_room_blocks_no_overlap", {}, Exception("overlap"))
            st.room_blocks.append(
                {
                    "id": p.get("id") or str(uuid4()),
                    "organization_id": str(p["org"]),
                    "property_id": str(p["pid"]),
                    "room_id": p.get("rid"),
                    "room_number": rn,
                    "block_type": p.get("btype", "OOO"),
                    "start_date": sd,
                    "end_date": ed,
                    "reason": p.get("reason", ""),
                    "maintenance_ticket_id": p.get("mt_id"),
                    "is_active": True,
                    "created_by": p.get("by"),
                    "created_by_email": p.get("bemail", ""),
                    "created_by_name": p.get("bname", ""),
                    "created_at": datetime.now(timezone.utc),
                    "released_at": None,
                    "released_by_email": "",
                    "release_reason": "",
                }
            )
            return r1_mod._FakeResult([])

        if "FROM prop.room_blocks blk LEFT JOIN prop.rooms r" in sql:
            inc_rel = bool(p.get("inc_rel"))
            rows = []
            for blk in st.room_blocks:
                if blk["organization_id"] != p["org"] or blk["property_id"] != p["pid"]:
                    continue
                if not inc_rel and not blk.get("is_active", True):
                    continue
                rm = next(
                    (r for r in st.rooms if r["property_id"] == p["pid"] and r["room_number"] == blk["room_number"] and r["is_active"]),
                    {},
                )
                rows.append(
                    {
                        **blk,
                        "unit_name": rm.get("unit_name") or blk["room_number"],
                        "room_type": rm.get("room_type") or "",
                        "category": rm.get("category") or "standard_room",
                    }
                )
            rows.sort(key=lambda x: (not x.get("is_active", True), x["start_date"]))
            return r1_mod._FakeResult(rows)

        if "FROM prop.room_blocks WHERE id = :bid AND organization_id = :org AND property_id = :pid AND is_active = TRUE" in sql:
            rows = [
                blk
                for blk in st.room_blocks
                if blk["id"] == p["bid"]
                and blk["organization_id"] == p["org"]
                and blk["property_id"] == p["pid"]
                and blk.get("is_active", True)
            ]
            return r1_mod._FakeResult(rows[:1])

        if sql.startswith("UPDATE prop.room_blocks SET block_type = :btype"):
            for blk in st.room_blocks:
                if blk["id"] == p["bid"] and blk["organization_id"] == p["org"] and blk["property_id"] == p["pid"]:
                    blk["block_type"] = p["btype"]
                    blk["start_date"] = p["sd"]
                    blk["end_date"] = p["ed"]
                    blk["reason"] = p["reason"]
            return r1_mod._FakeResult([])

        if sql.startswith("UPDATE prop.room_blocks SET is_active = FALSE"):
            for blk in st.room_blocks:
                if blk["id"] == p["bid"] and blk["organization_id"] == p["org"] and blk["property_id"] == p["pid"]:
                    blk["is_active"] = False
                    blk["released_at"] = datetime.now(timezone.utc)
                    blk["released_by"] = p.get("uid")
                    blk["released_by_email"] = p.get("uemail", "")
                    blk["release_reason"] = p.get("rreason", "")
            return r1_mod._FakeResult([])

        if "SELECT id FROM prop.room_blocks WHERE property_id = :pid AND room_number = :rn AND is_active = TRUE" in sql:
            td = p["td"]
            rows = [
                {"id": blk["id"]}
                for blk in st.room_blocks
                if blk["property_id"] == p["pid"]
                and blk["room_number"] == p["rn"]
                and blk.get("is_active", True)
                and blk["start_date"] <= td < blk["end_date"]
            ]
            return r1_mod._FakeResult(rows[:1])

        if "SELECT id, occupancy, housekeeping, operational_status FROM prop.rooms WHERE property_id = :pid AND room_number = :rn" in sql:
            rows = [
                r
                for r in st.rooms
                if r["property_id"] == p["pid"] and r["room_number"] == p["rn"] and r["is_active"]
            ]
            return r1_mod._FakeResult(rows[:1])

        if "FROM prop.room_blocks blk WHERE blk.organization_id = :org AND blk.property_id = :pid AND blk.is_active = TRUE AND blk.room_number = ANY(:targets)" in sql:
            targets = set(p.get("targets") or [])
            rows = [
                blk
                for blk in st.room_blocks
                if blk["organization_id"] == p["org"]
                and blk["property_id"] == p["pid"]
                and blk.get("is_active", True)
                and blk["room_number"] in targets
            ]
            return r1_mod._FakeResult(rows)

        if sql.startswith("UPDATE prop.rooms SET operational_status = :op"):
            rid = p.get("rid") or p.get("id")
            for r in st.rooms:
                if r["id"] == rid:
                    r["operational_status"] = p["op"]
                    r["occupancy"] = p["occ"]
                    r["housekeeping"] = p["hk"]
                    if "note" in p:
                        r["occupant_or_note"] = p["note"]
                    elif "occupant_or_note = ''" in sql:
                        r["occupant_or_note"] = ""
            return r1_mod._FakeResult([])

        return await super().execute(statement, params)


# ---------------------------------------------------------------------------
# 1. DDL & Reversible Alembic Migration Verification
# ---------------------------------------------------------------------------
def test_r4_schema_ddl_and_alembic_migration(monkeypatch):
    ddl_sql = "\n".join(PHASE18_R4_DDL)
    assert "created_by_email" in ddl_sql
    assert "released_at" in ddl_sql
    assert "release_reason" in ddl_sql
    assert "tenant_rls_room_blocks" in ddl_sql

    ops_log: list[str] = []
    monkeypatch.setitem(
        sys.modules,
        "alembic",
        SimpleNamespace(op=SimpleNamespace(execute=lambda stmt: ops_log.append(str(stmt)))),
    )

    mig_path = ROOT / "migrations" / "versions" / "20261219_01_r4_room_blocks.py"
    assert mig_path.is_file()
    spec = importlib.util.spec_from_file_location("r4_migration", mig_path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert mod.revision == "20261219_01"
    assert mod.down_revision == "20261218_02"

    mod.upgrade()
    assert len(ops_log) == len(PHASE18_R4_DDL)
    ops_log.clear()
    mod.downgrade()
    assert any("DROP COLUMN IF EXISTS release_reason" in s for s in ops_log)


# ---------------------------------------------------------------------------
# 2. Block Type Normalization & Validation Guard Tests
# ---------------------------------------------------------------------------
def test_r4_block_type_normalization_and_hierarchy_validation():
    assert normalize_room_block_type("Maintenance") == "MAINTENANCE"
    assert normalize_room_block_type("Owner Use") == "OWNER"
    assert normalize_room_block_type("owner") == "OWNER"
    assert normalize_room_block_type("OOO") == "OOO"
    with pytest.raises(HTTPException) as exc:
        normalize_room_block_type("BogusType")
    assert exc.value.status_code == 422

    state = r2_mod.SharedR2State()
    org_id, prop_id = str(uuid4()), str(uuid4())
    hall_id = str(uuid4())
    state.rooms.extend(
        [
            {"id": hall_id, "organization_id": org_id, "property_id": prop_id, "room_key": "HALL-A", "room_number": "HALL-A", "category": "dormitory_hall", "parent_unit_id": None, "occupancy": "Available", "housekeeping": "Inspected", "operational_status": "Available", "is_active": True},
            {"id": str(uuid4()), "organization_id": org_id, "property_id": prop_id, "room_key": "BED-A1", "room_number": "Bed A1", "category": "dormitory_bed", "parent_unit_id": hall_id, "occupancy": "Available", "housekeeping": "Inspected", "operational_status": "Available", "is_active": True},
        ]
    )

    fut_sd = date.today() + timedelta(days=5)
    fut_ed = date.today() + timedelta(days=8)
    state.reservations.append(
        {
            "id": str(uuid4()),
            "organization_id": org_id,
            "property_id": prop_id,
            "code": "VRV-R4-1",
            "guest_name": "Saman Perera",
            "room_number": "Bed A1",
            "check_in_date": fut_sd,
            "check_out_date": fut_ed,
            "booking_status": "Confirmed",
        }
    )

    async def _run():
        # Reason required
        s1 = StatefulR4Session(state)
        try:
            with pytest.raises(HTTPException) as e_reason:
                await validate_and_lock_room_block_window(s1, prop_id, "HALL-A", fut_sd, fut_ed, " ")
            assert e_reason.value.status_code == 422
        finally:
            await s1.rollback()

        # End date must be > start date
        s2 = StatefulR4Session(state)
        try:
            with pytest.raises(HTTPException) as e_dates:
                await validate_and_lock_room_block_window(s2, prop_id, "HALL-A", fut_ed, fut_sd, "AC Servicing")
            assert e_dates.value.status_code == 422
        finally:
            await s2.rollback()

        # Cannot block entire Hall A when Bed A1 has an active overlapping reservation
        s3 = StatefulR4Session(state)
        try:
            with pytest.raises(HTTPException) as e_hall_res:
                await validate_and_lock_room_block_window(s3, prop_id, "HALL-A", fut_sd, fut_ed, "Owner Group Hold")
            assert e_hall_res.value.status_code == 409
        finally:
            await s3.rollback()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 3. End-to-End FastAPI Router Tests (CRUD, Conflict, Future vs Active, RBAC)
# ---------------------------------------------------------------------------
def test_r4_room_blocks_router_crud_rbac_and_status_sync(monkeypatch):
    sys.path.insert(0, str(ROOT / "services" / "property-service"))
    from app import r1_accommodations as r1_router_mod

    state = r2_mod.SharedR2State()
    org_a, org_b = str(uuid4()), str(uuid4())
    prop_a, prop_b = str(uuid4()), str(uuid4())
    rt_villa = str(uuid4())
    villa_id, room_id = str(uuid4()), str(uuid4())

    state.properties.extend(
        [
            {"id": prop_a, "organization_id": org_a, "slug": "thalsewana", "name": "Thalsewana", "is_active": True},
            {"id": prop_b, "organization_id": org_b, "slug": "other", "name": "Other", "is_active": True},
        ]
    )
    state.room_types.append(
        {"id": rt_villa, "organization_id": org_a, "property_id": prop_a, "name": "Villa", "base_rate": 450, "max_adults": 6, "max_children": 2, "bed_config": "3 King", "bedroom_count": 3, "amenities": [], "is_active": True}
    )
    state.rooms.extend(
        [
            {
                "id": villa_id, "organization_id": org_a, "property_id": prop_a, "room_type_id": rt_villa,
                "room_key": "VILLA-LH", "room_number": "VILLA-LH", "room_type": "Villa", "category": "villa",
                "parent_unit_id": None, "unit_name": "Lighthouse Villa", "description": "", "floor": 1,
                "location_label": "Point", "details": "Villa", "occupancy": "Available",
                "housekeeping": "Inspected", "operational_status": "Available", "occupant_or_note": "",
                "max_adults": 6, "max_children": 2, "total_capacity": 8, "bedroom_count": 3,
                "bed_config": "3 King", "base_rate_override": None, "is_active": True,
            },
            {
                "id": room_id, "organization_id": org_a, "property_id": prop_a, "room_type_id": rt_villa,
                "room_key": "101", "room_number": "101", "room_type": "Deluxe", "category": "standard_room",
                "parent_unit_id": None, "unit_name": "Room 101", "description": "", "floor": 1,
                "location_label": "Main", "details": "Room", "occupancy": "Available",
                "housekeeping": "Inspected", "operational_status": "Available", "occupant_or_note": "",
                "max_adults": 2, "max_children": 1, "total_capacity": 3, "bedroom_count": 1,
                "bed_config": "1 King", "base_rate_override": None, "is_active": True,
            },
        ]
    )

    version_cache: dict[str, dict] = {}

    async def _noop_del(_p: str) -> None:
        return None

    async def _set_cache(k: str, v: dict, ttl_seconds: int = 3600) -> None:
        version_cache[k] = v

    async def _get_cache(k: str):
        return version_cache.get(k)

    monkeypatch.setattr(r1_router_mod, "cache_delete_prefix", _noop_del)
    monkeypatch.setattr(r1_router_mod, "cache_set_json", _set_cache)
    monkeypatch.setattr(r1_router_mod, "cache_get_json", _get_cache)

    async def _override_session():
        s = StatefulR4Session(state)
        try:
            yield s
        finally:
            s._release_locks()

    app = FastAPI()
    app.include_router(r1_router_mod.router)
    app.dependency_overrides[r1_router_mod.get_db_session] = _override_session

    tok_owner = create_access_token(user_id=str(uuid4()), email="owner@thalsewana.lk", full_name="Owner", organization_id=org_a, role="Owner", property_ids=[prop_a])
    tok_hk = create_access_token(user_id=str(uuid4()), email="hk@thalsewana.lk", full_name="HK", organization_id=org_a, role="Housekeeping", property_ids=[prop_a])
    tok_other = create_access_token(user_id=str(uuid4()), email="evil@other.lk", full_name="Other", organization_id=org_b, role="Owner", property_ids=[prop_b])

    h_owner = {"Authorization": f"Bearer {tok_owner}", "X-Property-ID": prop_a}
    h_hk = {"Authorization": f"Bearer {tok_hk}", "X-Property-ID": prop_a}
    h_other = {"Authorization": f"Bearer {tok_other}", "X-Property-ID": prop_b}

    today = date.today()
    fut_sd = (today + timedelta(days=10)).isoformat()
    fut_ed = (today + timedelta(days=14)).isoformat()
    now_sd = today.isoformat()
    now_ed = (today + timedelta(days=3)).isoformat()

    async def _run():
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # 1. Housekeeping CANNOT place Owner Use block (403)
            hk_owner_attempt = await client.post(
                "/api/v1/rooms/blocks",
                headers=h_hk,
                json={"roomNumber": "VILLA-LH", "blockType": "OWNER", "startDate": fut_sd, "endDate": fut_ed, "reason": "Unauthorized hold"},
            )
            assert hk_owner_attempt.status_code == 403

            # 2. Owner places FUTURE Owner Use block on Lighthouse Villa -> today status stays Available!
            create_fut = await client.post(
                "/api/v1/rooms/blocks",
                headers=h_owner,
                json={"roomNumber": "VILLA-LH", "blockType": "OWNER", "startDate": fut_sd, "endDate": fut_ed, "reason": "Owner Family Vacation"},
            )
            assert create_fut.status_code == 201
            fut_blk = create_fut.json()
            assert fut_blk["blockType"] == "OWNER"
            assert fut_blk["lifecycle"] == "Scheduled"
            assert fut_blk["operationalStatusUpdated"] is None
            assert next(r for r in state.rooms if r["id"] == villa_id)["operational_status"] == "Available"

            # Pre-block stays still work BEFORE fut_sd, but overlapping fut_sd..fut_ed FAILS with 409!
            s_pre = StatefulR4Session(state)
            try:
                await validate_unit_and_hierarchy_availability(s_pre, prop_a, "VILLA-LH", today + timedelta(days=1), today + timedelta(days=3))
            finally:
                await s_pre.rollback()

            s_blk = StatefulR4Session(state)
            try:
                with pytest.raises(HTTPException) as e_book_blk:
                    await validate_unit_and_hierarchy_availability(s_blk, prop_a, "VILLA-LH", today + timedelta(days=11), today + timedelta(days=13))
                assert e_book_blk.value.status_code == 409
            finally:
                await s_blk.rollback()

            # 3. Housekeeping places Maintenance block starting TODAY on Room 101 -> live status becomes Maintenance
            create_now = await client.post(
                "/api/v1/rooms/blocks",
                headers=h_hk,
                json={"roomNumber": "101", "blockType": "MAINTENANCE", "startDate": now_sd, "endDate": now_ed, "reason": "AC Compressor Leak"},
            )
            assert create_now.status_code == 201
            now_blk = create_now.json()
            assert now_blk["blockType"] == "MAINTENANCE"
            assert now_blk["lifecycle"] == "Active Now"
            assert now_blk["operationalStatusUpdated"] == "Maintenance"
            assert next(r for r in state.rooms if r["id"] == room_id)["operational_status"] == "Maintenance"

            # Overlapping Maintenance block on Room 101 MUST fail 409
            dup = await client.post(
                "/api/v1/rooms/blocks",
                headers=h_owner,
                json={"roomNumber": "101", "blockType": "OWNER", "startDate": now_sd, "endDate": now_ed, "reason": "Double block attempt"},
            )
            assert dup.status_code == 409

            # 4. List & Edit block
            lst = await client.get("/api/v1/rooms/blocks", headers=h_owner)
            assert lst.status_code == 200
            assert lst.json()["summary"]["activeTotal"] == 2
            assert lst.json()["summary"]["ownerUseCount"] == 1
            assert lst.json()["summary"]["maintenanceCount"] == 1

            new_fut_ed = (today + timedelta(days=16)).isoformat()
            upd = await client.patch(
                f"/api/v1/rooms/blocks/{fut_blk['id']}",
                headers=h_owner,
                json={"endDate": new_fut_ed, "reason": "Owner Extended Stay"},
            )
            assert upd.status_code == 200
            assert upd.json()["nights"] == 6

            # Details endpoint includes scheduled roomBlocks
            det = await client.get("/api/v1/accommodations/VILLA-LH/details", headers=h_owner)
            assert det.status_code == 200
            assert len(det.json()["roomBlocks"]) == 1
            assert det.json()["roomBlocks"][0]["reason"] == "Owner Extended Stay"

            # 5. Cross-tenant isolation: Org B cannot modify or release Org A's block
            cross_rel = await client.post(f"/api/v1/rooms/blocks/{now_blk['id']}/release", headers=h_other)
            assert cross_rel.status_code in (403, 404)

            # 6. Releasing TODAY's Maintenance block transitions Room 101 -> Dirty cleanly
            rel_now = await client.post(
                f"/api/v1/rooms/blocks/{now_blk['id']}/release",
                headers=h_hk,
                json={"releaseReason": "Repair finished early"},
            )
            assert rel_now.status_code == 200
            assert rel_now.json()["restoredStatus"] == "Dirty"
            assert next(r for r in state.rooms if r["id"] == room_id)["operational_status"] == "Dirty"

            # Released block appears when include_released=true
            hist_lst = await client.get("/api/v1/rooms/blocks?include_released=true", headers=h_owner)
            assert hist_lst.status_code == 200
            released_rows = [b for b in hist_lst.json()["blocks"] if b["id"] == now_blk["id"]]
            assert released_rows and released_rows[0]["lifecycle"] == "Released"

    asyncio.run(_run())
