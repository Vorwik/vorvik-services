"""
VORWIK PMS — Requirement R2 Automated Verification Suite:
- Exact 8 room status colors & centralized design tokens verification (frontend contract)
- Relational DDL audit columns, indexes, RLS & reversible Alembic 20261218_02 migration
- Status transition matrix, RBAC enforcement & Occupied->Available hard invariant
- Dormitory hall & independent multi-status bed breakdown preservation
- Audit trail logging (actor, previous/new status, timestamp, reason) & live-version sync
- Checkout -> Dirty, Housekeeping Dirty->Cleaning->Inspected, Release Inspected->Available
- Maintenance/Blocked reservation blocking & concurrent double-booking prevention
"""

from __future__ import annotations

import asyncio
import importlib.util
import re
import sys
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest
from fastapi import FastAPI

ROOT = Path(__file__).resolve().parent.parent
WEB_ROOT = ROOT.parent / "vorvik-web"
sys.path.insert(0, str(ROOT / "packages" / "vorvik-shared"))
sys.path.insert(0, str(ROOT / "tests"))

from vorvik_shared.dormitory_locks import (
    RESTRICTING_OPERATIONAL_STATUSES,
    VALID_OPERATIONAL_STATUSES,
    apply_parent_hall_operational_restriction,
    derive_effective_operational_status,
    operational_status_to_flags,
    record_room_status_change,
    validate_room_status_transition,
    validate_unit_and_hierarchy_availability,
)
from vorvik_shared.phase17_r2_schema import PHASE17_R2_DDL, ensure_phase17_r2_schema
from vorvik_shared.security import ROLE_PERMISSIONS, TenantContext, create_access_token

import test_r1_accommodations as r1_mod


# ---------------------------------------------------------------------------
# Stateful Session Double Extending R1 With R2 Audit + Operations Support
# ---------------------------------------------------------------------------
class SharedR2State(r1_mod.SharedR1State):
    def __init__(self):
        super().__init__()
        self.reservations_table_ops: list[dict] = []
        self.front_desk_items: list[dict] = []
        self.housekeeping_tasks: list[dict] = []
        self.maintenance_tickets: list[dict] = []


class StatefulR2Session(r1_mod.StatefulR1Session):
    def __init__(self, state: SharedR2State | None = None):
        super().__init__(state or SharedR2State())

    async def execute(self, statement, params=None):
        sql = " ".join(str(statement).split())
        p = params or {}
        st: SharedR2State = self.state  # type: ignore[assignment]

        # R2 DDL Readiness check
        if "FROM information_schema.columns" in sql and "table_name = 'room_status_history'" in sql:
            return r1_mod._FakeResult([{"exists": True}])

        # Extended room_status_history insert (with property_id, actor_email, actor_name, actor_role, reason, source)
        if sql.startswith("INSERT INTO prop.room_status_history"):
            st.status_history.append(
                {
                    "id": str(uuid4()),
                    "organization_id": str(p["org"]),
                    "property_id": p.get("pid"),
                    "room_id": str(p["rid"]),
                    "actor_id": p.get("actor"),
                    "actor_email": p.get("aemail", ""),
                    "actor_name": p.get("aname", ""),
                    "actor_role": p.get("arole", ""),
                    "previous_state": p.get("prev_s") or p.get("prev"),
                    "new_state": p.get("new_s") or p.get("nxt"),
                    "reason": p.get("reason", ""),
                    "source": p.get("src", "manual"),
                    "changed_at": datetime.now(timezone.utc),
                    "_seq": len(st.status_history),
                }
            )
            return r1_mod._FakeResult([])

        if "FROM prop.room_status_history h JOIN prop.rooms r ON r.id = h.room_id" in sql:
            rows = []
            for h in st.status_history:
                rm = next((r for r in st.rooms if r["id"] == h["room_id"]), None)
                if rm and h["organization_id"] == p["org"] and rm["property_id"] == p["pid"]:
                    rows.append(
                        {
                            "changed_at": h["changed_at"],
                            "previous_state": h["previous_state"],
                            "new_state": h["new_state"],
                            "room_number": rm["room_number"],
                            "_seq": h.get("_seq", 0),
                        }
                    )
            rows.sort(key=lambda x: (x["changed_at"], x.get("_seq", 0)), reverse=True)
            return r1_mod._FakeResult(rows[:1])

        if "FROM prop.room_status_history" in sql:
            rows = [
                h
                for h in st.status_history
                if h["room_id"] == p["rid"] and (":org" not in sql or h["organization_id"] == p["org"])
            ]
            rows.sort(key=lambda x: (x["changed_at"], x.get("_seq", 0)), reverse=True)
            return r1_mod._FakeResult(rows)

        if "SELECT id, room_key, room_number, unit_name, category, parent_unit_id, occupancy, housekeeping, operational_status FROM prop.rooms" in sql:
            rows = [
                r
                for r in st.rooms
                if r["organization_id"] == p["org"] and r["property_id"] == p["pid"] and r["is_active"]
            ]
            rows.sort(key=lambda x: x["room_number"])
            return r1_mod._FakeResult(rows)

        if "SELECT id, property_id, room_number, category, parent_unit_id, occupancy, housekeeping, operational_status FROM prop.rooms" in sql:
            rk = p.get("rk")
            rows = [
                r
                for r in st.rooms
                if r["organization_id"] == p["org"]
                and r["property_id"] == p["pid"]
                and r["is_active"]
                and (r["room_key"] == rk or r["room_number"] == rk)
            ]
            return r1_mod._FakeResult(rows[:1])

        if "SELECT room_number, unit_name, occupancy, housekeeping, operational_status FROM prop.rooms WHERE id = :hid" in sql:
            rows = [r for r in st.rooms if r["id"] == p["hid"] and r["is_active"]]
            return r1_mod._FakeResult(rows[:1])

        if "SELECT id, room_key, room_number, occupancy, housekeeping, operational_status FROM prop.rooms" in sql:
            rk = p.get("rk")
            rows = [
                r
                for r in st.rooms
                if r["organization_id"] == p["org"]
                and r["property_id"] == p["pid"]
                and r["is_active"]
                and (r["room_key"] == rk or r["room_number"] == rk or str(r["id"]) == rk)
            ]
            return r1_mod._FakeResult(rows[:1])

        if "iam.audit_logs" in sql:
            st.audit_logs.append(p)
            return r1_mod._FakeResult([])

        if "SELECT room_number, occupancy, operational_status FROM prop.rooms WHERE parent_unit_id = :hall_id" in sql:
            restricted = [
                {
                    "room_number": r["room_number"],
                    "occupancy": r["occupancy"],
                    "operational_status": r["operational_status"],
                }
                for r in st.rooms
                if r.get("parent_unit_id") == p["hall_id"]
                and r["is_active"]
                and (
                    r["occupancy"] in ("Occupied", "Out of Order", "Maintenance", "Blocked")
                    or r["operational_status"] in ("Occupied", "Out of Order", "Maintenance", "Blocked")
                )
            ]
            return r1_mod._FakeResult(restricted[:1])

        return await super().execute(statement, params)


def _ctx_for_role(role: str, org_id: str | None = None) -> TenantContext:
    oid = org_id or str(uuid4())
    return TenantContext(
        user_id=str(uuid4()),
        email=f"{role.lower()}@thalsewana.lk",
        full_name=f"Test {role}",
        organization_id=oid,
        role=role,
        property_ids=[str(uuid4())],
    )


# ---------------------------------------------------------------------------
# 1. Exact Design Tokens & Frontend Registry Alignment
# ---------------------------------------------------------------------------
def test_r2_frontend_design_tokens_match_exact_spec():
    """Verify centralized frontend token mapping uses exact R2 hex colors without divergence."""
    ts_path = WEB_ROOT / "src" / "lib" / "roomStatus.ts"
    assert ts_path.is_file(), f"Missing {ts_path}"
    src = ts_path.read_text(encoding="utf-8")

    expected = {
        "Available": ("#16A34A", "#DCFCE7", "#166534"),
        "Reserved": ("#2563EB", "#DBEAFE", "#1E40AF"),
        "Occupied": ("#7C3AED", "#EDE9FE", "#5B21B6"),
        "Dirty": ("#D97706", "#FEF3C7", "#92400E"),
        "Cleaning": ("#EA580C", "#FFEDD5", "#9A3412"),
        "Inspected": ("#0D9488", "#CCFBF1", "#115E59"),
        "Maintenance": ("#DC2626", "#FEE2E2", "#991B1B"),
        "Blocked": ("#475569", "#E2E8F0", "#334155"),
    }
    for st_name, (pri, bg, fg) in expected.items():
        pattern = (
            rf'{st_name}:\s*\{{.*?primary:\s*"{pri}".*?background:\s*"{bg}".*?foreground:\s*"{fg}"'
        )
        assert re.search(pattern, src, re.DOTALL), f"Token mismatch for {st_name}: expected {pri}/{bg}/{fg}"


# ---------------------------------------------------------------------------
# 2. Database Schema & Alembic Reversible Migration Check
# ---------------------------------------------------------------------------
def test_r2_schema_ddl_and_alembic_migration(monkeypatch):
    """Verify R2 room_status_history DDL extensions, RLS policy, and reversible Alembic migration."""
    ddl_sql = "\n".join(PHASE17_R2_DDL)
    assert "actor_email" in ddl_sql
    assert "actor_role" in ddl_sql
    assert "reason" in ddl_sql
    assert "source" in ddl_sql
    assert "tenant_rls_room_status_history" in ddl_sql
    assert "SET operational_status = 'Blocked'" in ddl_sql

    ops_log: list[str] = []
    monkeypatch.setitem(
        sys.modules,
        "alembic",
        SimpleNamespace(op=SimpleNamespace(execute=lambda stmt: ops_log.append(str(stmt)))),
    )

    mig_path = ROOT / "migrations" / "versions" / "20261218_02_r2_room_status_audit.py"
    assert mig_path.is_file()
    spec = importlib.util.spec_from_file_location("r2_migration", mig_path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert mod.revision == "20261218_02"
    assert mod.down_revision == "20261218_01"

    mod.upgrade()
    assert len(ops_log) == len(PHASE17_R2_DDL)
    ops_log.clear()
    mod.downgrade()
    assert any("DROP COLUMN IF EXISTS reason" in s for s in ops_log)


# ---------------------------------------------------------------------------
# 3. Backend Transition Matrix & RBAC Validation Rules
# ---------------------------------------------------------------------------
def test_r2_transition_validation_and_rbac_matrix():
    """Verify Occupied->Available block, RBAC separation, and audited supervisor overrides."""
    from fastapi import HTTPException

    owner = _ctx_for_role("Owner")
    receptionist = _ctx_for_role("Receptionist")
    housekeeping = _ctx_for_role("Housekeeping")
    maintenance = _ctx_for_role("Maintenance")

    # Rule: Occupied room must NEVER be marked Available directly (even by Owner!)
    with pytest.raises(HTTPException) as exc_occ:
        validate_room_status_transition(owner, "Occupied", "Available", "Shortcut attempt")
    assert exc_occ.value.status_code == 409

    # Rule: Occupied -> Dirty (checkout turnover) allowed for Front Desk/Owner, forbidden for Housekeeping
    assert validate_room_status_transition(receptionist, "Occupied", "Dirty", "Guest checked out") is False
    with pytest.raises(HTTPException) as exc_hk_out:
        validate_room_status_transition(housekeeping, "Occupied", "Dirty", "Early clean attempt")
    assert exc_hk_out.value.status_code == 403

    # Rule: Occupied -> Maintenance requires supervisor permission + written reason
    with pytest.raises(HTTPException) as exc_hk_occ:
        validate_room_status_transition(housekeeping, "Occupied", "Maintenance", "AC leak")
    assert exc_hk_occ.value.status_code == 403

    with pytest.raises(HTTPException) as exc_no_reason:
        validate_room_status_transition(owner, "Occupied", "Maintenance", "")
    assert exc_no_reason.value.status_code == 422

    assert validate_room_status_transition(owner, "Occupied", "Maintenance", "Emergency pipe burst") is True

    # Rule: Housekeeping transitions Dirty -> Cleaning -> Inspected allowed; Inspected -> Available FORBIDDEN (403)
    assert validate_room_status_transition(housekeeping, "Dirty", "Cleaning") is False
    assert validate_room_status_transition(housekeeping, "Cleaning", "Inspected") is False
    with pytest.raises(HTTPException) as exc_rel:
        validate_room_status_transition(housekeeping, "Inspected", "Available")
    assert exc_rel.value.status_code == 403

    # Housekeeping also forbidden from blocking/unblocking rooms
    with pytest.raises(HTTPException) as exc_blk:
        validate_room_status_transition(housekeeping, "Available", "Blocked")
    assert exc_blk.value.status_code == 403

    # Maintenance role can flag Maintenance and move Maintenance -> Inspected, cannot skip to Available
    assert validate_room_status_transition(maintenance, "Available", "Maintenance", "Plumbing") is False
    assert validate_room_status_transition(maintenance, "Maintenance", "Inspected", "Fixed") is False
    with pytest.raises(HTTPException) as exc_skip:
        validate_room_status_transition(maintenance, "Maintenance", "Available")
    assert exc_skip.value.status_code == 403

    # Receptionist & Owner CAN release Inspected -> Available & manage Blocked
    assert validate_room_status_transition(receptionist, "Inspected", "Available") is False
    assert validate_room_status_transition(receptionist, "Available", "Blocked", "VIP hold") is False
    assert validate_room_status_transition(receptionist, "Blocked", "Available", "Hold cleared") is False
    assert validate_room_status_transition(owner, "Inspected", "Available") is False

    # Dirty -> Available requires supervisor override + written reason
    with pytest.raises(HTTPException):
        validate_room_status_transition(receptionist, "Dirty", "Available", "Quick check-in")
    with pytest.raises(HTTPException) as exc_dirty_no_reason:
        validate_room_status_transition(owner, "Dirty", "Available", "")
    assert exc_dirty_no_reason.value.status_code == 422
    assert validate_room_status_transition(owner, "Dirty", "Available", "Guest early arrival verified") is True


# ---------------------------------------------------------------------------
# 4. Property Service R2 Endpoints, Dorm Mixed Statuses, Audit & Live Version
# ---------------------------------------------------------------------------
def test_r2_router_dormitory_mixed_statuses_audit_and_live_version(monkeypatch):
    """Test R2 endpoints: status updates, RBAC release, mixed dorm bed summary, audit history & live-version."""
    sys.path.insert(0, str(ROOT / "services" / "property-service"))
    from app import r1_accommodations as r1_router_mod

    state = SharedR2State()
    org_a, org_b = str(uuid4()), str(uuid4())
    prop_a, prop_b = str(uuid4()), str(uuid4())
    rt_std, rt_dorm = str(uuid4()), str(uuid4())
    std_room_id = str(uuid4())

    state.properties.extend(
        [
            {"id": prop_a, "organization_id": org_a, "slug": "thalsewana-resort", "name": "Thalsewana Resort", "is_active": True},
            {"id": prop_b, "organization_id": org_b, "slug": "other-hotel", "name": "Other Hotel", "is_active": True},
        ]
    )
    state.room_types.extend(
        [
            {"id": rt_std, "organization_id": org_a, "property_id": prop_a, "name": "Deluxe Room", "base_rate": 150, "max_adults": 2, "max_children": 1, "bed_config": "1 King", "bedroom_count": 1, "amenities": [], "is_active": True},
            {"id": rt_dorm, "organization_id": org_a, "property_id": prop_a, "name": "Dormitory", "base_rate": 35, "max_adults": 12, "max_children": 0, "bed_config": "Single Bunk", "bedroom_count": 1, "amenities": [], "is_active": True},
        ]
    )
    state.rooms.append(
        {
            "id": std_room_id,
            "organization_id": org_a,
            "property_id": prop_a,
            "room_type_id": rt_std,
            "room_key": "101",
            "room_number": "101",
            "room_type": "Deluxe Room",
            "category": "standard_room",
            "parent_unit_id": None,
            "unit_name": "Room 101",
            "description": "",
            "floor": 1,
            "location_label": "Wing A",
            "details": "Deluxe Room",
            "occupancy": "Available",
            "housekeeping": "Inspected",
            "operational_status": "Available",
            "occupant_or_note": "",
            "base_rate_override": None,
            "max_adults": 2,
            "max_children": 1,
            "total_capacity": 3,
            "bedroom_count": 1,
            "bed_config": "1 King",
            "is_active": True,
        }
    )

    version_cache: dict[str, dict] = {}

    async def _noop_cache_del(_prefix: str) -> None:
        return None

    async def _fake_cache_set(key: str, val: dict, ttl_seconds: int = 3600) -> None:
        version_cache[key] = val

    async def _fake_cache_get(key: str):
        return version_cache.get(key)

    monkeypatch.setattr(r1_router_mod, "cache_delete_prefix", _noop_cache_del)
    monkeypatch.setattr(r1_router_mod, "cache_set_json", _fake_cache_set)
    monkeypatch.setattr(r1_router_mod, "cache_get_json", _fake_cache_get)

    async def _override_session():
        s = StatefulR2Session(state)
        try:
            yield s
        finally:
            s._release_locks()

    app = FastAPI()
    app.include_router(r1_router_mod.router)
    app.dependency_overrides[r1_router_mod.get_db_session] = _override_session

    tok_owner = create_access_token(
        user_id=str(uuid4()),
        email="owner@thalsewana.lk",
        full_name="Owner A",
        organization_id=org_a,
        role="Owner",
        property_ids=[prop_a],
    )
    tok_hk = create_access_token(
        user_id=str(uuid4()),
        email="hk@thalsewana.lk",
        full_name="Housekeeping A",
        organization_id=org_a,
        role="Housekeeping",
        property_ids=[prop_a],
    )
    tok_recep = create_access_token(
        user_id=str(uuid4()),
        email="desk@thalsewana.lk",
        full_name="Receptionist A",
        organization_id=org_a,
        role="Receptionist",
        property_ids=[prop_a],
    )
    tok_other = create_access_token(
        user_id=str(uuid4()),
        email="owner@other.lk",
        full_name="Owner B",
        organization_id=org_b,
        role="Owner",
        property_ids=[prop_b],
    )

    h_owner = {"Authorization": f"Bearer {tok_owner}", "X-Property-ID": prop_a}
    h_hk = {"Authorization": f"Bearer {tok_hk}", "X-Property-ID": prop_a}
    h_recep = {"Authorization": f"Bearer {tok_recep}", "X-Property-ID": prop_a}
    h_other = {"Authorization": f"Bearer {tok_other}", "X-Property-ID": prop_b}

    async def _run():
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # 1. Create 6-bed Dormitory Hall A
            hall_res = await client.post(
                "/api/v1/rooms/dormitories",
                headers=h_owner,
                json={
                    "hallNumber": "HALL-A",
                    "hallName": "Dormitory Hall A",
                    "hallRoomTypeId": rt_dorm,
                    "bedRoomTypeId": rt_dorm,
                    "bedCount": 6,
                    "bedPrefix": "Bed A",
                },
            )
            assert hall_res.status_code == 201
            beds = hall_res.json()["beds"]
            assert len(beds) == 6

            # 2. Simulate full R2 workflow on Room 101:
            # Available -> Reserved -> Occupied
            r_res = await client.patch("/api/v1/rooms/101/status", headers=h_recep, json={"operationalStatus": "Reserved", "reason": "Confirmed stay"})
            assert r_res.status_code == 200 and r_res.json()["operationalStatus"] == "Reserved"

            r_occ = await client.patch("/api/v1/rooms/101/status", headers=h_recep, json={"operationalStatus": "Occupied", "reason": "Guest checked in"})
            assert r_occ.status_code == 200 and r_occ.json()["operationalStatus"] == "Occupied"

            # Occupied MUST NOT be marked Available directly!
            r_bad_avail = await client.patch("/api/v1/rooms/101/status", headers=h_owner, json={"operationalStatus": "Available", "reason": "Invalid shortcut"})
            assert r_bad_avail.status_code == 409

            # Occupied -> Dirty (checkout) -> Cleaning -> Inspected (by Housekeeping)
            assert (await client.patch("/api/v1/rooms/101/status", headers=h_recep, json={"operationalStatus": "Dirty", "reason": "Check-out completed"})).status_code == 200
            assert (await client.patch("/api/v1/rooms/101/status", headers=h_hk, json={"operationalStatus": "Cleaning", "reason": "Turned on cleaning"})).status_code == 200
            assert (await client.patch("/api/v1/rooms/101/status", headers=h_hk, json={"operationalStatus": "Inspected", "reason": "All checks passed"})).status_code == 200

            # Housekeeping CANNOT release Inspected -> Available (403)
            r_hk_rel = await client.post("/api/v1/rooms/101/release", headers=h_hk)
            assert r_hk_rel.status_code == 403

            # Receptionist CAN release Inspected -> Available (200)
            r_desk_rel = await client.post("/api/v1/rooms/101/release?reason=Cleared+by+Front+Desk", headers=h_recep)
            assert r_desk_rel.status_code == 200 and r_desk_rel.json()["operationalStatus"] == "Available"

            # Verify audit history captured actor, reason, and chronological states
            hist_res = await client.get("/api/v1/rooms/101/status-history", headers=h_owner)
            assert hist_res.status_code == 200
            hist = hist_res.json()["history"]
            assert len(hist) == 6
            assert hist[0]["previousState"] == "Inspected"
            assert hist[0]["newState"] == "Available"
            assert hist[0]["actorEmail"] == "desk@thalsewana.lk"
            assert hist[0]["actorRole"] == "Receptionist"
            assert "Cleared by Front Desk" in hist[0]["reason"]
            assert hist[0]["changedAt"]

            # 3. Dormitory independent mixed statuses (Beds A1..A6 across different statuses)
            assert (await client.patch(f"/api/v1/rooms/HALL-A/beds/{beds[0]['id']}", headers=h_owner, json={"operationalStatus": "Occupied", "reason": "Bed guest checked in"})).status_code == 200
            assert (await client.patch(f"/api/v1/rooms/HALL-A/beds/{beds[1]['id']}", headers=h_owner, json={"operationalStatus": "Reserved", "reason": "Evening arrival"})).status_code == 200
            assert (await client.patch(f"/api/v1/rooms/HALL-A/beds/{beds[2]['id']}", headers=h_hk, json={"operationalStatus": "Dirty", "reason": "Checkout turnover"})).status_code == 200
            assert (await client.patch(f"/api/v1/rooms/HALL-A/beds/{beds[3]['id']}", headers=h_hk, json={"operationalStatus": "Cleaning", "reason": "Linen change"})).status_code == 200
            assert (await client.patch(f"/api/v1/rooms/HALL-A/beds/{beds[4]['id']}", headers=h_hk, json={"operationalStatus": "Maintenance", "reason": "Loose bunk rail"})).status_code == 200
            # beds[5] stays Available

            sum_res = await client.get("/api/v1/rooms/status-summary", headers=h_owner)
            assert sum_res.status_code == 200
            sjson = sum_res.json()
            assert sjson["dormitoryHalls"][0]["bedCount"] == 6
            hall_counts = sjson["dormitoryHalls"][0]["statusCounts"]
            assert hall_counts["Occupied"] == 1
            assert hall_counts["Reserved"] == 1
            assert hall_counts["Dirty"] == 1
            assert hall_counts["Cleaning"] == 1
            assert hall_counts["Maintenance"] == 1
            assert hall_counts["Available"] == 1

            # Details endpoint also carries dormitoryHallSummary without losing per-bed statuses
            det_res = await client.get("/api/v1/accommodations/HALL-A/details", headers=h_owner)
            assert det_res.status_code == 200
            djson = det_res.json()
            assert djson["dormitoryHallSummary"] == hall_counts
            assert {b["operationalStatus"] for b in djson["beds"]} == {
                "Occupied", "Reserved", "Dirty", "Cleaning", "Maintenance", "Available"
            }

            # Live-version probe reflects latest change
            lv = await client.get("/api/v1/rooms/live-version", headers=h_owner)
            assert lv.status_code == 200
            assert lv.json()["version"]
            assert lv.json()["latestRoomNumber"]

            # Tenant isolation: Org B cannot view Org A's room status history
            cross = await client.get("/api/v1/rooms/101/status-history", headers=h_other)
            assert cross.status_code in (403, 404)

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 5. Concurrent Reservation Double-Booking & Restricting Status Guard
# ---------------------------------------------------------------------------
def test_r2_restricting_status_and_concurrent_assignment_guard():
    """Maintenance/Blocked rooms reject reservations & concurrent booking race prevents double-booking."""
    state = SharedR2State()
    org_id = str(uuid4())
    prop_id = str(uuid4())
    rm_maint = {
        "id": str(uuid4()),
        "organization_id": org_id,
        "property_id": prop_id,
        "room_type_id": str(uuid4()),
        "room_key": "201",
        "room_number": "201",
        "room_type": "Deluxe",
        "category": "standard_room",
        "parent_unit_id": None,
        "unit_name": "201",
        "occupancy": "Maintenance",
        "housekeeping": "Maintenance",
        "operational_status": "Maintenance",
        "is_active": True,
    }
    rm_blocked = {
        **rm_maint,
        "id": str(uuid4()),
        "room_key": "202",
        "room_number": "202",
        "unit_name": "202",
        "occupancy": "Blocked",
        "operational_status": "Blocked",
    }
    rm_avail = {
        **rm_maint,
        "id": str(uuid4()),
        "room_key": "203",
        "room_number": "203",
        "unit_name": "203",
        "occupancy": "Available",
        "housekeeping": "Inspected",
        "operational_status": "Available",
    }
    state.rooms.extend([rm_maint, rm_blocked, rm_avail])

    async def _run():
        from fastapi import HTTPException

        ci = date.today()
        co = date.fromordinal(ci.toordinal() + 2)

        # 1. Maintenance & Blocked rooms cannot be newly allocated
        for rn in ("201", "202"):
            s = StatefulR2Session(state)
            with pytest.raises(HTTPException) as exc:
                await validate_unit_and_hierarchy_availability(s, prop_id, rn, ci, co)
            assert exc.value.status_code == 409
            await s.rollback()

        # 2. Room marked Available today IS NOT automatically available on dates that already have a future reservation
        fut_ci = date.fromordinal(ci.toordinal() + 10)
        fut_co = date.fromordinal(ci.toordinal() + 13)
        state.reservations.append(
            {
                "id": str(uuid4()),
                "organization_id": org_id,
                "property_id": prop_id,
                "code": "VRV-FUT-1",
                "room_number": "203",
                "check_in_date": fut_ci,
                "check_out_date": fut_co,
                "booking_status": "Confirmed",
            }
        )
        s_fut = StatefulR2Session(state)
        with pytest.raises(HTTPException) as exc_fut:
            await validate_unit_and_hierarchy_availability(s_fut, prop_id, "203", fut_ci, fut_co)
        assert exc_fut.value.status_code == 409
        await s_fut.rollback()

        # 3. Concurrent simultaneous booking requests on Room 203 for today..+2 -> exactly 1 succeeds, 1 fails!
        async def _try_book(code: str) -> str:
            sess = StatefulR2Session(state)
            try:
                await validate_unit_and_hierarchy_availability(sess, prop_id, "203", ci, co)
                state.reservations.append(
                    {
                        "id": str(uuid4()),
                        "organization_id": org_id,
                        "property_id": prop_id,
                        "code": code,
                        "room_number": "203",
                        "check_in_date": ci,
                        "check_out_date": co,
                        "booking_status": "Confirmed",
                    }
                )
                return "BOOKED"
            except HTTPException:
                return "CONFLICT"
            finally:
                await sess.rollback()

        outcomes = await asyncio.gather(_try_book("VRV-RACE-1"), _try_book("VRV-RACE-2"))
        assert outcomes.count("BOOKED") == 1
        assert outcomes.count("CONFLICT") == 1

    asyncio.run(_run())
