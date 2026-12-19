"""
VORWIK PMS — Requirement R6 & System-Wide Universal Audit Verification Suite:
- Relational DDL for ops.maintenance_tickets extensions, ops.maintenance_logs, audit indexes & RLS
- Reversible Alembic 20261219_02 migration chain verification
- Universal catch-all audit middleware (every authenticated mutation logged, secrets redacted, zero duplicate logs)
- Full R6 Maintenance Lifecycle: Report fault -> Assign technician -> Update -> Resolve (close w/ notes, release OOO, room -> Dirty, auto HK task) -> Reopen
- Per-ticket timeline & per-room repair history endpoints + audit log queries
"""

from __future__ import annotations

import asyncio
import importlib.util
import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest
from fastapi import Depends, FastAPI
from sqlalchemy import text

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "packages" / "vorvik-shared"))
sys.path.insert(0, str(ROOT / "tests"))

from vorvik_shared.audit import attach_universal_audit_middleware, record_audit_log, sanitize_audit_payload
from vorvik_shared.phase19_r6_schema import PHASE19_R6_DDL
from vorvik_shared.security import create_access_token

import test_r1_accommodations as r1_mod
import test_r2_room_status as r2_mod
import test_r4_room_blocks as r4_mod


class SharedR6State(r2_mod.SharedR2State):
    def __init__(self):
        super().__init__()
        self.maintenance_logs: list[dict] = []
        self.maint_seq = 1001
        self.hk_seq = 200


class StatefulR6Session(r4_mod.StatefulR4Session):
    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        self._release_locks()

    async def execute(self, statement, params=None):
        sql = " ".join(str(statement).split())
        p = params or {}
        st: SharedR6State = self.state  # type: ignore[assignment]

        if "to_regclass('ops.maintenance_logs')" in sql:
            return r1_mod._FakeResult([{"ready": True}])

        if "SELECT nextval('ops.maintenance_code_seq')" in sql:
            st.maint_seq += 1
            return r1_mod._FakeResult([{"nextval": st.maint_seq}])

        if "SELECT nextval('ops.housekeeping_code_seq')" in sql:
            st.hk_seq += 1
            return r1_mod._FakeResult([{"nextval": st.hk_seq}])

        # Property lookup (_resolve_property_id in operations-service)
        if "FROM prop.properties WHERE organization_id = :org" in sql:
            rows = [pr for pr in st.properties if pr["organization_id"] == p["org"] and pr.get("is_active", True)]
            return r1_mod._FakeResult(rows[:1])

        # Room lookup in create_maintenance_ticket
        if "SELECT id, room_number, room_type, category FROM prop.rooms WHERE organization_id = :org AND property_id = :pid" in sql:
            rn = p.get("rn")
            rows = [
                r
                for r in st.rooms
                if r["organization_id"] == p["org"]
                and r["property_id"] == p["pid"]
                and r["is_active"]
                and (r["room_number"] == rn or r["room_key"] == rn)
            ]
            return r1_mod._FakeResult(rows[:1])

        # Reservation overlap check in create_maintenance_ticket
        if "SELECT r.code, r.guest_name, r.dates_full FROM res.reservations r WHERE r.property_id = :pid" in sql:
            return r1_mod._FakeResult([])

        # INSERT maintenance ticket
        if sql.startswith("INSERT INTO ops.maintenance_tickets"):
            st.maintenance_tickets.append(
                {
                    "id": p["id"],
                    "organization_id": str(p["org"]),
                    "property_id": str(p["pid"]),
                    "code": p["code"],
                    "room_number": p["rn"],
                    "title": p["title"],
                    "description": p.get("desc", ""),
                    "category": p.get("cat", "General"),
                    "priority": p["prio"],
                    "status": p["st"],
                    "blocks_room": bool(p["blk"]),
                    "ooo_start_date": p.get("sd"),
                    "ooo_end_date": p.get("ed"),
                    "reported_by": p.get("rep", ""),
                    "assigned_to": p.get("asg"),
                    "assigned_by": p.get("asg_by", ""),
                    "assigned_at": p.get("asg_at"),
                    "started_at": p.get("st_at"),
                    "resolved_by": "",
                    "resolution_notes": "",
                    "estimated_cost": p.get("ecost", 0.0),
                    "resolved_at": None,
                    "created_at": datetime.now(timezone.utc),
                }
            )
            return r1_mod._FakeResult([])

        if sql.startswith("INSERT INTO ops.maintenance_logs"):
            st.maintenance_logs.append(
                {
                    "id": str(uuid4()),
                    "organization_id": str(p["org"]),
                    "property_id": str(p["pid"]),
                    "ticket_id": str(p["tid"]),
                    "ticket_code": p["tcode"],
                    "room_number": p["rn"],
                    "event_type": p["etype"],
                    "actor_id": str(p["aid"]) if p.get("aid") else None,
                    "actor_email": p.get("aemail", ""),
                    "actor_name": p.get("aname", ""),
                    "actor_role": p.get("arole", ""),
                    "from_status": p.get("fst", ""),
                    "to_status": p.get("tst", ""),
                    "assigned_to": p.get("asg"),
                    "notes": p.get("notes", ""),
                    "created_at": datetime.now(timezone.utc),
                }
            )
            return r1_mod._FakeResult([])

        if "UPDATE prop.rooms SET occupancy = 'Blocked', housekeeping = 'Maintenance'" in sql:
            for r in st.rooms:
                if r["id"] == p["rid"]:
                    r["occupancy"] = "Blocked"
                    r["housekeeping"] = "Maintenance"
                    r["operational_status"] = "Blocked"
                    r["occupant_or_note"] = p.get("note", "")
            return r1_mod._FakeResult([])

        if "FROM ops.maintenance_tickets WHERE organization_id = :org AND property_id = :pid AND (:rn IS NULL" in sql:
            rn = (p.get("rn") or "").lower()
            rows = [
                t
                for t in st.maintenance_tickets
                if t["organization_id"] == p["org"]
                and t["property_id"] == p["pid"]
                and (not rn or t["room_number"].lower() == rn)
            ]
            rows.sort(key=lambda x: (x["status"] == "Resolved", x["created_at"]), reverse=False)
            return r1_mod._FakeResult(rows)

        if "FROM ops.maintenance_tickets WHERE organization_id = :org AND code = :code" in sql:
            rows = [t for t in st.maintenance_tickets if t["organization_id"] == p["org"] and t["code"] == p["code"]]
            return r1_mod._FakeResult(rows[:1])

        if sql.startswith("UPDATE ops.maintenance_tickets SET assigned_to = :asg"):
            for t in st.maintenance_tickets:
                if t["id"] == p["id"]:
                    t["assigned_to"] = p["asg"]
                    t["assigned_by"] = p["asg_by"]
                    t["assigned_at"] = t["assigned_at"] or datetime.now(timezone.utc)
                    t["started_at"] = t["started_at"] or datetime.now(timezone.utc)
                    t["status"] = "In Progress"
                    t["priority"] = p["prio"]
            return r1_mod._FakeResult([])

        if sql.startswith("UPDATE ops.maintenance_tickets SET title = :t"):
            for t in st.maintenance_tickets:
                if t["id"] == p["id"]:
                    t["title"] = p["t"]
                    t["description"] = p["d"]
                    t["category"] = p["c"]
                    t["priority"] = p["p"]
                    t["assigned_to"] = p["a"]
                    t["estimated_cost"] = p["ec"]
            return r1_mod._FakeResult([])

        if sql.startswith("UPDATE ops.maintenance_tickets SET status = 'Resolved'"):
            for t in st.maintenance_tickets:
                if t["organization_id"] == p["org"] and t["code"] == p["code"] and t["status"] != "Resolved":
                    t["status"] = "Resolved"
                    t["resolved_at"] = datetime.now(timezone.utc)
                    t["resolved_by"] = p["rby"]
                    t["resolution_notes"] = p["rnotes"]
                    if p.get("acost") is not None:
                        t["estimated_cost"] = p["acost"]
                    return r1_mod._FakeResult([t])
            return r1_mod._FakeResult([])

        if sql.startswith("UPDATE prop.room_blocks SET is_active = FALSE"):
            mt_id = p.get("mt_id")
            if mt_id:
                for blk in st.room_blocks:
                    if blk.get("maintenance_ticket_id") == mt_id and blk.get("is_active", True):
                        blk["is_active"] = False
                        blk["released_at"] = datetime.now(timezone.utc)
                        blk["released_by"] = p.get("uid")
                        blk["released_by_email"] = p.get("uemail", "")
                        blk["release_reason"] = p.get("rreason", "")
                return r1_mod._FakeResult([])

        if "SELECT id, room_type, occupancy, housekeeping, operational_status FROM prop.rooms" in sql:
            rows = [
                r
                for r in st.rooms
                if r["property_id"] == p["pid"] and r["room_number"] == p["rn"] and r["is_active"]
            ]
            return r1_mod._FakeResult(rows[:1])

        if "UPDATE prop.rooms SET occupancy = CASE WHEN occupancy" in sql:
            for r in st.rooms:
                if r["id"] == p["rid"]:
                    if r["occupancy"] in ("Blocked", "Out of Order", "Maintenance"):
                        r["occupancy"] = "Available"
                    if r["operational_status"] in ("Blocked", "Out of Order", "Maintenance"):
                        r["operational_status"] = "Dirty"
                    r["housekeeping"] = "Dirty"
            return r1_mod._FakeResult([])

        if sql.startswith("INSERT INTO ops.housekeeping_tasks"):
            st.housekeeping_tasks.append({"code": p.get("hk_code") or p.get("code"), "room": p["rn"], "status": "Dirty"})
            return r1_mod._FakeResult([])

        if sql.startswith("UPDATE ops.maintenance_tickets SET status = :st, resolved_at = NULL"):
            for t in st.maintenance_tickets:
                if t["id"] == p["id"]:
                    t["status"] = p["st"]
                    t["resolved_at"] = None
                    t["assigned_to"] = p["asg"]
            return r1_mod._FakeResult([])

        if "FROM ops.maintenance_logs WHERE organization_id = :org AND ticket_code = :code" in sql:
            rows = [e for e in st.maintenance_logs if e["organization_id"] == p["org"] and e["ticket_code"] == p["code"]]
            rows.sort(key=lambda x: x["created_at"], reverse=True)
            return r1_mod._FakeResult(rows)

        if "FROM ops.maintenance_tickets WHERE organization_id = :org AND property_id = :pid AND LOWER(room_number) = LOWER(:rn)" in sql:
            rn = p["rn"].lower()
            rows = [
                t
                for t in st.maintenance_tickets
                if t["organization_id"] == p["org"] and t["property_id"] == p["pid"] and t["room_number"].lower() == rn
            ]
            rows.sort(key=lambda x: x["created_at"], reverse=True)
            return r1_mod._FakeResult(rows)

        if "FROM ops.maintenance_logs WHERE organization_id = :org AND property_id = :pid AND LOWER(room_number) = LOWER(:rn)" in sql:
            rn = p["rn"].lower()
            rows = [
                e
                for e in st.maintenance_logs
                if e["organization_id"] == p["org"] and e["property_id"] == p["pid"] and e["room_number"].lower() == rn
            ]
            rows.sort(key=lambda x: x["created_at"], reverse=True)
            return r1_mod._FakeResult(rows)

        if "INSERT INTO iam.audit_logs" in sql:
            st.audit_logs.append(
                {
                    "id": str(uuid4()),
                    "organization_id": p["org_id"],
                    "actor_id": p["actor_id"],
                    "actor_email": p["actor_email"],
                    "actor_role": p["actor_role"],
                    "property_id": p["prop_id"],
                    "action": p["action"],
                    "entity_ref": p["entity_ref"],
                    "metadata": json.loads(p["meta"]) if isinstance(p["meta"], str) else p["meta"],
                    "reason": p["reason"],
                    "ip_address": p["ip"],
                    "correlation_id": p["corr"],
                    "created_at": datetime.now(timezone.utc),
                }
            )
            return r1_mod._FakeResult([])

        return await super().execute(statement, params)


def _install_prometheus_stub(monkeypatch):
    class _Metric:
        def labels(self, **_kw):
            return self

        def inc(self, *_a):
            return None

        def dec(self, *_a):
            return None

        def observe(self, *_a):
            return None

    stub = SimpleNamespace(
        CONTENT_TYPE_LATEST="text/plain",
        Counter=lambda *a, **kw: _Metric(),
        Gauge=lambda *a, **kw: _Metric(),
        Histogram=lambda *a, **kw: _Metric(),
        generate_latest=lambda: b"",
    )
    monkeypatch.setitem(sys.modules, "prometheus_client", stub)


# ---------------------------------------------------------------------------
# 1. DDL & Reversible Alembic Migration Verification
# ---------------------------------------------------------------------------
def test_r6_schema_ddl_and_alembic_migration(monkeypatch):
    ddl_sql = "\n".join(PHASE19_R6_DDL)
    assert "CREATE TABLE IF NOT EXISTS ops.maintenance_logs" in ddl_sql
    assert "resolution_notes" in ddl_sql
    assert "idx_audit_logs_org_action_created" in ddl_sql
    assert "tenant_rls_maintenance_logs" in ddl_sql

    ops_log: list[str] = []
    monkeypatch.setitem(
        sys.modules,
        "alembic",
        SimpleNamespace(op=SimpleNamespace(execute=lambda stmt: ops_log.append(str(stmt)))),
    )

    mig_path = ROOT / "migrations" / "versions" / "20261219_02_r6_maintenance_audit.py"
    assert mig_path.is_file()
    spec = importlib.util.spec_from_file_location("r6_migration", mig_path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert mod.revision == "20261219_02"
    assert mod.down_revision == "20261219_01"

    mod.upgrade()
    assert len(ops_log) == len(PHASE19_R6_DDL)
    ops_log.clear()
    mod.downgrade()
    assert any("DROP TABLE IF EXISTS ops.maintenance_logs" in s for s in ops_log)


# ---------------------------------------------------------------------------
# 2. Universal Catch-All Audit Middleware Verification ("Log Every Thing")
# ---------------------------------------------------------------------------
def test_universal_audit_middleware_logs_everything_with_redaction():
    sanitized = sanitize_audit_payload(
        {"roomNumber": "101", "password": "secret", "kioskPin": "1234", "photoBase64": "data:image/png;base64," + ("A" * 200)}
    )
    assert sanitized["roomNumber"] == "101"
    assert sanitized["password"] == "[REDACTED]"
    assert sanitized["kioskPin"] == "[REDACTED]"
    assert sanitized["photoBase64"] == "[REDACTED]"

    state = SharedR6State()
    org_id = str(uuid4())
    prop_id = str(uuid4())
    tok = create_access_token(
        user_id=str(uuid4()),
        email="owner@thalsewana.lk",
        full_name="Owner",
        organization_id=org_id,
        role="Owner",
        property_ids=[prop_id],
    )
    headers = {"Authorization": f"Bearer {tok}", "X-Property-ID": prop_id, "X-Correlation-ID": "corr-r6-test"}

    app = FastAPI()
    attach_universal_audit_middleware(app, "test-service", session_factory=lambda: StatefulR6Session(state))

    @app.get("/api/v1/readonly")
    async def readonly_route():
        return {"ok": True}

    @app.post("/api/v1/custom-settings")
    async def uninstrumented_mutation(body: dict):
        # Intentionally does NOT call record_audit_log; middleware must catch it!
        return {"saved": True, "roomNumber": body.get("roomNumber")}

    @app.post("/api/v1/explicit-audit")
    async def explicit_audit_route():
        async with StatefulR6Session(state) as sess:
            await record_audit_log(
                sess,
                organization_id=org_id,
                actor_id=None,
                actor_email="owner@thalsewana.lk",
                actor_role="Owner",
                property_id=prop_id,
                action="custom.explicit",
                entity_ref="RM-202",
            )
        return {"ok": True}

    async def _run():
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # 1. GET must NOT create an audit entry
            assert (await client.get("/api/v1/readonly", headers=headers)).status_code == 200
            assert len(state.audit_logs) == 0

            # 2. Uninstrumented POST -> auto-audited by universal middleware with redaction!
            r1 = await client.post(
                "/api/v1/custom-settings",
                headers=headers,
                json={"roomNumber": "101", "adminPin": "9999", "reason": "Enable sea view wing"},
            )
            assert r1.status_code == 200
            assert len(state.audit_logs) == 1
            entry = state.audit_logs[0]
            assert entry["actor_email"] == "owner@thalsewana.lk"
            assert entry["entity_ref"] == "101"
            assert entry["property_id"] == prop_id
            assert entry["correlation_id"] == "corr-r6-test"
            assert entry["reason"] == "Enable sea view wing"
            assert entry["metadata"]["capturedBy"] == "universal_audit_middleware"
            assert entry["metadata"]["payload"]["adminPin"] == "[REDACTED]"

            # 3. Explicitly audited route -> logs exactly ONCE (zero duplication!)
            r2 = await client.post("/api/v1/explicit-audit", headers=headers)
            assert r2.status_code == 200
            assert len(state.audit_logs) == 2
            assert state.audit_logs[1]["action"] == "custom.explicit"

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 3. Full R6 Maintenance Lifecycle + Per-Room Repair History End-to-End
# ---------------------------------------------------------------------------
def test_r6_maintenance_report_assign_update_resolve_reopen_and_room_history(monkeypatch):
    _install_prometheus_stub(monkeypatch)
    ops_path = ROOT / "services" / "operations-service" / "app" / "main.py"
    spec = importlib.util.spec_from_file_location("ops_main_r6_test", ops_path)
    assert spec and spec.loader
    ops_mod = importlib.util.module_from_spec(spec)
    sys.modules["ops_main_r6_test"] = ops_mod
    spec.loader.exec_module(ops_mod)

    state = SharedR6State()
    org_id = str(uuid4())
    prop_id = str(uuid4())
    room_id = str(uuid4())
    state.properties.append({"id": prop_id, "organization_id": org_id, "slug": "thalsewana", "name": "Thalsewana", "is_active": True})
    state.rooms.append(
        {
            "id": room_id, "organization_id": org_id, "property_id": prop_id, "room_type_id": str(uuid4()),
            "room_key": "101", "room_number": "101", "room_type": "Deluxe Room", "category": "standard_room",
            "parent_unit_id": None, "unit_name": "Room 101", "occupancy": "Available",
            "housekeeping": "Inspected", "operational_status": "Available", "occupant_or_note": "", "is_active": True,
        }
    )

    async def _noop_req_feat(*_a, **_kw):
        return None

    async def _noop_del(_p: str) -> None:
        return None

    async def _noop_set(*_a, **_kw) -> None:
        return None

    monkeypatch.setattr(ops_mod, "require_feature", _noop_req_feat)
    monkeypatch.setattr(ops_mod, "cache_delete_prefix", _noop_del)
    monkeypatch.setattr(ops_mod, "cache_set_json", _noop_set)

    async def _override_db():
        s = StatefulR6Session(state)
        try:
            yield s
        finally:
            s._release_locks()

    ops_mod.app.dependency_overrides[ops_mod.get_db_session] = _override_db

    tok = create_access_token(
        user_id=str(uuid4()),
        email="eng@thalsewana.lk",
        full_name="Ruwan Engineer",
        organization_id=org_id,
        role="Manager",
        property_ids=[prop_id],
    )
    headers = {"Authorization": f"Bearer {tok}", "X-Property-ID": prop_id}

    today = date.today()
    ed = today + timedelta(days=2)

    async def _run():
        transport = httpx.ASGITransport(app=ops_mod.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # 1. Report fault on Room 101 (unassigned -> Open + OOO Block)
            r_rep = await client.post(
                "/api/v1/maintenance",
                headers=headers,
                json={
                    "roomNumber": "101",
                    "title": "Hot water geyser tripping MCB",
                    "description": "Reset didn't hold",
                    "category": "Electrical",
                    "priority": "Urgent",
                    "blocksRoom": True,
                    "oooStartDate": today.isoformat(),
                    "oooEndDate": ed.isoformat(),
                    "estimatedCost": 4500.0,
                },
            )
            assert r_rep.status_code == 201
            mt = r_rep.json()
            code = mt["id"]
            assert mt["status"] == "Open"
            assert mt["category"] == "Electrical"
            assert next(r for r in state.rooms if r["id"] == room_id)["operational_status"] == "Blocked"

            # 2. Assign fault to technician -> In Progress
            r_asg = await client.post(
                f"/api/v1/maintenance/{code}/assign",
                headers=headers,
                json={"assignedTo": "Kamal Perera", "notes": "Inspect thermostat & breaker"},
            )
            assert r_asg.status_code == 200
            assert r_asg.json()["status"] == "In Progress"
            assert r_asg.json()["assignedTo"] == "Kamal Perera"

            # 3. Update fault cost & notes
            r_upd = await client.patch(
                f"/api/v1/maintenance/{code}",
                headers=headers,
                json={"estimatedCost": 6200.0, "notes": "Ordered replacement 20A MCB + element"},
            )
            assert r_upd.status_code == 200 and r_upd.json()["estimatedCost"] == 6200.0

            # 4. Resolve / Close fault -> Resolved, releases OOO block, room -> Dirty, creates HK task
            r_cls = await client.post(
                f"/api/v1/maintenance/{code}/resolve",
                headers=headers,
                json={"resolutionNotes": "Replaced heating element and 20A MCB; tested 30 mins", "actualCost": 5800.0},
            )
            assert r_cls.status_code == 200
            assert r_cls.json()["status"] == "Resolved"
            assert r_cls.json()["housekeepingTask"].startswith("HK-")
            assert next(r for r in state.rooms if r["id"] == room_id)["operational_status"] == "Dirty"
            assert all(not b["is_active"] for b in state.room_blocks)

            # 5. Reopen fault -> In Progress (preserves assignee)
            r_re = await client.post(
                f"/api/v1/maintenance/{code}/reopen",
                headers=headers,
                json={"reason": "Slight drip detected during final HK check"},
            )
            assert r_re.status_code == 200
            assert r_re.json()["status"] == "In Progress"

            # 6. Check per-ticket timeline & per-room repair history
            hist_t = await client.get(f"/api/v1/maintenance/{code}/history", headers=headers)
            assert hist_t.status_code == 200
            event_types = [e["eventType"] for e in hist_t.json()["events"]]
            for expected_ev in ("reported", "assigned", "updated", "resolved", "reopened"):
                assert expected_ev in event_types

            hist_r = await client.get("/api/v1/maintenance/rooms/101/history", headers=headers)
            assert hist_r.status_code == 200
            rjson = hist_r.json()
            assert rjson["summary"]["totalFaults"] == 1
            assert rjson["summary"]["totalCost"] == 5800.0
            assert len(rjson["events"]) >= 5

            # Verify immutable iam.audit_logs recorded ALL 5 lifecycle transitions!
            audit_actions = [a["action"] for a in state.audit_logs]
            for act in ("maintenance.created", "maintenance.assigned", "maintenance.updated", "maintenance.resolved", "maintenance.reopened"):
                assert act in audit_actions

    try:
        asyncio.run(_run())
    finally:
        ops_mod.app.dependency_overrides.clear()
