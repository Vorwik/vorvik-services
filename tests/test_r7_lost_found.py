"""
VORWIK PMS — Requirement R7 (Lost & Found Register — Mews / OPERA Enterprise Standard) Test Suite:
- Relational DDL for ops.lost_and_found extensions, 6-status constraint & ops.lost_and_found_events + RLS
- Reversible Alembic 20261219_03 migration chain verification
- Multi-role RBAC (Receptionist, Housekeeping, Manager allowed; Kitchen denied 403)
- Auto-matching guest & reservation details from room number
- Summary KPIs, Overdue Retention alerts & backward-compatible JSON list output
- Full Custody Lifecycle: stored -> contacted -> claimed / shipped / donated / disposed + custody timeline & audit log
- Tenant isolation and double-handover conflict (409) protection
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
from fastapi import FastAPI
from sqlalchemy import text

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "packages" / "vorvik-shared"))
sys.path.insert(0, str(ROOT / "tests"))

from vorvik_shared.phase20_r7_schema import PHASE20_R7_DDL
from vorvik_shared.security import create_access_token

import test_r1_accommodations as r1_mod
import test_r2_room_status as r2_mod
import test_r4_room_blocks as r4_mod


ORG_A = str(uuid4())
PROP_A = str(uuid4())
ORG_B = str(uuid4())
PROP_B = str(uuid4())


class _FakeR7Result(r1_mod._FakeResult):
    def __init__(self, rows: list[dict] | None = None, as_mappings: bool = False, rowcount: int = 0):
        super().__init__(rows, as_mappings=as_mappings)
        self.rowcount = rowcount

    def mappings(self):
        return _FakeR7Result(self._rows, as_mappings=True, rowcount=self.rowcount)


class SharedR7State(r2_mod.SharedR2State):
    def __init__(self):
        super().__init__()
        self.properties.extend(
            [
                {"id": PROP_A, "organization_id": ORG_A, "slug": "thalsewana", "name": "Thalsewana Resort", "is_active": True},
                {"id": PROP_B, "organization_id": ORG_B, "slug": "other-resort", "name": "Other Resort", "is_active": True},
            ]
        )
        self.lost_found_items: list[dict] = []
        self.lost_found_events: list[dict] = []
        self.reservations: list[dict] = [
            {
                "id": str(uuid4()),
                "organization_id": ORG_A,
                "property_id": PROP_A,
                "code": "RES-101-A",
                "guest_name": "Nadeesha Perera",
                "email": "nadeesha@example.com",
                "phone": "+94771234567",
                "room_number": "101",
                "booking_status": "Checked In",
                "check_out_date": date.today() + timedelta(days=2),
                "created_at": datetime.now(timezone.utc),
            }
        ]


class StatefulR7Session(r4_mod.StatefulR4Session):
    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        self._release_locks()

    async def execute(self, statement, params=None):
        sql = " ".join(str(statement).split())
        p = params or {}
        st: SharedR7State = self.state  # type: ignore[assignment]

        if (
            "to_regclass('ops.lost_and_found_events')" in sql
            or "to_regclass('ops.shift_logbook')" in sql
            or "table_name = 'lost_and_found'" in sql
            or "table_name = 'shift_logbook'" in sql
            or "SELECT set_config('app.current_org_id'" in sql
        ):
            return _FakeR7Result([{"ready": True}])

        if sql.startswith("INSERT INTO iam.audit_logs"):
            return _FakeR7Result([], rowcount=1)

        # Property resolution (resolve_org_property_scoped)
        if "FROM prop.properties" in sql and "WHERE organization_id = :org" in sql:
            rows = [
                pr
                for pr in st.properties
                if pr["organization_id"] == p["org"]
                and pr.get("is_active", True)
                and (not p.get("pid") or pr["id"] == p["pid"] or pr["slug"] == p["pid"])
            ]
            return _FakeR7Result(rows[:1])

        # Reservation / Guest auto-match queries
        if "FROM res.reservations" in sql:
            org = p["org"]
            pid = p["pid"]
            matches = [r for r in st.reservations if r["organization_id"] == org and r["property_id"] == pid]
            if "AND code = :rc" in sql:
                matches = [r for r in matches if r["code"] == p["rc"]]
            elif "AND room_number = :rm" in sql:
                matches = [
                    r
                    for r in matches
                    if r["room_number"] == p["rm"] and r["booking_status"] not in ("Cancelled", "No-Show")
                ]
            return _FakeR7Result(matches[:1])

        # Summary query
        if "SELECT status, is_valuable, retention_until FROM ops.lost_and_found" in sql:
            rows = [
                i
                for i in st.lost_found_items
                if i["organization_id"] == p["org"] and i["property_id"] == p["pid"]
            ]
            return _FakeR7Result(rows)

        # List query
        if "SELECT * FROM ops.lost_and_found WHERE organization_id = :org AND property_id = :pid" in sql:
            rows = [
                i
                for i in st.lost_found_items
                if i["organization_id"] == p["org"] and i["property_id"] == p["pid"]
            ]
            rows.sort(key=lambda x: x["created_at"], reverse=True)
            return _FakeR7Result(rows)

        # Single item lookup by id + org
        if "FROM ops.lost_and_found WHERE id = :iid AND organization_id = :org" in sql:
            rows = [
                i
                for i in st.lost_found_items
                if i["id"] == p["iid"] and i["organization_id"] == p["org"]
            ]
            return _FakeR7Result(rows[:1])

        # Insert lost_and_found
        if sql.startswith("INSERT INTO ops.lost_and_found ("):
            now = datetime.now(timezone.utc)
            st.lost_found_items.append(
                {
                    "id": p["id"],
                    "organization_id": str(p["org"]),
                    "property_id": str(p["pid"]),
                    "item_code": p["code"],
                    "item_name": p["name"],
                    "category": p["cat"],
                    "is_valuable": bool(p["val"]),
                    "description": p["desc"],
                    "location_found": p["loc"],
                    "storage_location": p["sloc"],
                    "room_number": p["rm"],
                    "reservation_code": p["rcode"],
                    "guest_name": p["gn"],
                    "guest_email": p["ge"],
                    "guest_phone": p["gp"],
                    "found_by": p["fb"],
                    "found_at": p["fat"],
                    "retention_until": p["ret"],
                    "status": "stored",
                    "contacted_at": None,
                    "contacted_by": "",
                    "claimed_by": "",
                    "claimed_at": None,
                    "claimant_id_type": "",
                    "claimant_id_number": "",
                    "handover_method": "",
                    "tracking_number": "",
                    "shipping_address": "",
                    "handover_by": "",
                    "disposed_by": "",
                    "disposed_at": None,
                    "disposal_reason": "",
                    "photo_url": p["photo"],
                    "notes": p["notes"],
                    "created_at": now,
                    "updated_at": now,
                }
            )
            return _FakeR7Result([], rowcount=1)

        # Insert lost_and_found_events
        if sql.startswith("INSERT INTO ops.lost_and_found_events"):
            st.lost_found_events.append(
                {
                    "id": p["eid"],
                    "organization_id": str(p["org"]),
                    "property_id": str(p["pid"]),
                    "item_id": p["iid"],
                    "item_code": p["code"],
                    "event_type": p["evt"],
                    "from_status": p["fst"],
                    "to_status": p["tst"],
                    "actor_id": p["aid"],
                    "actor_email": p["aemail"],
                    "actor_name": p["aname"],
                    "actor_role": p["arole"],
                    "notes": p["notes"],
                    "created_at": datetime.now(timezone.utc),
                }
            )
            return _FakeR7Result([], rowcount=1)

        # List events
        if "FROM ops.lost_and_found_events WHERE organization_id = :org AND item_id = :iid" in sql:
            rows = [
                ev
                for ev in st.lost_found_events
                if ev["organization_id"] == p["org"] and ev["item_id"] == p["iid"]
            ]
            rows.sort(key=lambda x: (x["created_at"], st.lost_found_events.index(x)), reverse=True)
            return _FakeR7Result(rows)

        # UPDATE lost_and_found (notify, claim, dispose, patch)
        if sql.startswith("UPDATE ops.lost_and_found SET"):
            target = next(
                (
                    i
                    for i in st.lost_found_items
                    if i["id"] == p["iid"] and i["organization_id"] == p["org"]
                ),
                None,
            )
            if not target:
                return _FakeR7Result([], rowcount=0)
            now = datetime.now(timezone.utc)
            if "contacted_at = NOW()" in sql:
                target["status"] = p["st"]
                if p.get("ge"):
                    target["guest_email"] = p["ge"]
                if p.get("gp"):
                    target["guest_phone"] = p["gp"]
                target["contacted_at"] = now
                target["contacted_by"] = p["cby"]
            elif "claimant_id_type = :idt" in sql:
                target["status"] = p["st"]
                target["claimed_by"] = p["cb"]
                target["claimed_at"] = now
                target["claimant_id_type"] = p["idt"]
                target["claimant_id_number"] = p["idn"]
                target["handover_method"] = p["hm"]
                target["tracking_number"] = p["trk"]
                target["shipping_address"] = p["addr"]
                target["handover_by"] = p["hby"]
                if p.get("notes"):
                    target["notes"] = p["notes"]
            elif "disposed_by = :dby" in sql:
                target["status"] = p["st"]
                target["disposed_by"] = p["dby"]
                target["disposed_at"] = now
                target["disposal_reason"] = p["rsn"]
                if p.get("notes"):
                    target["notes"] = p["notes"]
            else:
                # Generic PATCH
                target["status"] = p["st"]
                for col, key in (
                    ("category", "cat"),
                    ("is_valuable", "val"),
                    ("storage_location", "sloc"),
                    ("guest_name", "gn"),
                    ("guest_email", "ge"),
                    ("guest_phone", "gp"),
                    ("reservation_code", "rcode"),
                    ("photo_url", "photo"),
                    ("notes", "notes"),
                ):
                    if p.get(key) is not None:
                        target[col] = p[key]
                if p.get("cb"):
                    target["claimed_by"] = p["cb"]
                if p.get("cat_ts"):
                    target["claimed_at"] = p["cat_ts"]
                if p.get("dat_ts"):
                    target["disposed_at"] = p["dat_ts"]
            target["updated_at"] = now
            return _FakeR7Result([], rowcount=1)

        return await super().execute(statement, params)


def _load_front_desk_module():
    mod_path = ROOT / "services" / "operations-service" / "app" / "front_desk_ops.py"
    spec = importlib.util.spec_from_file_location("ops_front_desk_r7", str(mod_path))
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules["ops_front_desk_r7"] = mod
    spec.loader.exec_module(mod)
    return mod


def _make_r7_app(state: SharedR7State, fd_mod):
    app = FastAPI()
    app.include_router(fd_mod.router)

    async def override_db():
        async with StatefulR7Session(state) as s:
            yield s

    app.dependency_overrides[fd_mod.get_db_session] = override_db
    return app


def _req(app: FastAPI, method: str, url: str, token: str, **kwargs) -> httpx.Response:
    async def _do():
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            return await client.request(
                method,
                url,
                headers={"Authorization": f"Bearer {token}"},
                **kwargs,
            )

    return asyncio.run(_do())


def _token(role: str, org_id: str = ORG_A) -> str:
    return create_access_token(
        user_id=str(uuid4()),
        email=f"{role.lower().replace(' ', '_')}@thalsewana.lk",
        full_name=f"{role} User",
        organization_id=org_id,
        role=role,
        property_ids=["*"],
    )


def test_r7_schema_and_alembic_migration_reversible(monkeypatch):
    combined = "\n".join(PHASE20_R7_DDL)
    for col in (
        "category",
        "is_valuable",
        "storage_location",
        "retention_until",
        "reservation_code",
        "guest_email",
        "guest_phone",
        "claimant_id_type",
        "claimant_id_number",
        "handover_method",
        "tracking_number",
        "disposal_reason",
        "photo_url",
    ):
        assert col in combined
    assert "chk_lost_and_found_status" in combined
    assert "ops.lost_and_found_events" in combined
    assert "tenant_rls_ops_lost_found_events" in combined

    executed: list[str] = []

    class FakeAlembic:
        op = SimpleNamespace(execute=lambda s: executed.append(str(s)))

    monkeypatch.setitem(sys.modules, "alembic", FakeAlembic)
    mig_path = ROOT / "migrations" / "versions" / "20261219_03_r7_lost_found_register.py"
    spec = importlib.util.spec_from_file_location("mig_r7", str(mig_path))
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    assert mod.revision == "20261219_03"
    assert mod.down_revision == "20261219_02"
    mod.upgrade()
    assert len(executed) == len(PHASE20_R7_DDL)
    executed.clear()
    mod.downgrade()
    assert any("DROP TABLE IF EXISTS ops.lost_and_found_events" in s for s in executed)
    assert any("CHECK (status IN ('stored', 'claimed', 'disposed'))" in s for s in executed)


def test_r7_rbac_housekeeping_and_receptionist_allowed_kitchen_denied():
    fd_mod = _load_front_desk_module()
    st = SharedR7State()
    app = _make_r7_app(st, fd_mod)

    hk_tok = _token("Housekeeping")
    rec_tok = _token("Receptionist")
    kitchen_tok = _token("Kitchen / Chef")

    # Housekeeping can log found item during room cleaning
    r_hk = _req(
        app,
        "POST",
        "/api/v1/front-desk/lost-found",
        hk_tok,
        json={"itemName": "Gold Signet Ring", "category": "Jewelry / Valuables", "roomNumber": "101"},
    )
    assert r_hk.status_code == 201

    # Receptionist can list summary and items
    assert _req(app, "GET", "/api/v1/front-desk/lost-found/summary", rec_tok).status_code == 200
    r_list = _req(app, "GET", "/api/v1/front-desk/lost-found", rec_tok)
    assert r_list.status_code == 200
    assert isinstance(r_list.json(), list) and len(r_list.json()) == 1

    # Kitchen / Chef lacks permissions
    assert _req(app, "GET", "/api/v1/front-desk/lost-found", kitchen_tok).status_code == 403
    assert _req(app, "GET", "/api/v1/front-desk/lost-found/summary", kitchen_tok).status_code == 403


def test_r7_guest_automatch_custody_lifecycle_courier_and_disposal():
    fd_mod = _load_front_desk_module()
    st = SharedR7State()
    app = _make_r7_app(st, fd_mod)
    rec_tok = _token("Receptionist")
    mgr_tok = _token("Manager")

    # 1. Create Electronic item in Room 101 -> auto-matches Nadeesha Perera & sets Vault/180d
    r1 = _req(
        app,
        "POST",
        "/api/v1/front-desk/lost-found",
        rec_tok,
        json={
            "itemName": "Apple iPad Pro",
            "category": "Electronics",
            "roomNumber": "101",
            "locationFound": "Under desk drawer",
            "photoUrl": "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==",
        },
    )
    assert r1.status_code == 201
    b1 = r1.json()
    item_id = b1["id"]
    assert b1["guestName"] == "Nadeesha Perera"
    assert b1["reservationCode"] == "RES-101-A"
    assert b1["guestEmail"] == "nadeesha@example.com"
    assert b1["isValuable"] is True
    assert b1["storageLocation"] == "Front Desk Safety Vault"

    # Summary checks before claim
    s1 = _req(app, "GET", "/api/v1/front-desk/lost-found/summary", rec_tok).json()
    assert s1["activeCustody"] == 1
    assert s1["valuablesInCustody"] == 1

    # 2. Notify Guest -> stored -> contacted
    r_not = _req(
        app,
        "POST",
        f"/api/v1/front-desk/lost-found/{item_id}/notify-guest",
        rec_tok,
        json={"channel": "WhatsApp", "message": "Found your iPad in Room 101"},
    )
    assert r_not.status_code == 200
    assert r_not.json()["status"] == "contacted"

    # 3. Claim in person with Passport verification
    r_cl = _req(
        app,
        "POST",
        f"/api/v1/front-desk/lost-found/{item_id}/claim",
        rec_tok,
        json={
            "handoverMethod": "In-Person Pickup",
            "claimedBy": "Nadeesha Perera",
            "claimantIdType": "Passport",
            "claimantIdNumber": "N9981234",
            "notes": "Verified signature at desk",
        },
    )
    assert r_cl.status_code == 200
    assert r_cl.json()["status"] == "claimed"

    # Duplicate claim blocked -> 409
    r_dup = _req(
        app,
        "POST",
        f"/api/v1/front-desk/lost-found/{item_id}/claim",
        rec_tok,
        json={"handoverMethod": "In-Person Pickup", "claimedBy": "Someone Else"},
    )
    assert r_dup.status_code == 409

    # Cannot dispose an already claimed item -> 409
    r_disp_fail = _req(
        app,
        "POST",
        f"/api/v1/front-desk/lost-found/{item_id}/dispose",
        mgr_tok,
        json={"disposition": "disposed", "reason": "Test disposal block"},
    )
    assert r_disp_fail.status_code == 409

    # History contains claimed -> guest_notified -> logged
    hist = _req(app, "GET", f"/api/v1/front-desk/lost-found/{item_id}/history", rec_tok).json()
    assert [ev["eventType"] for ev in hist["events"]] == ["claimed", "guest_notified", "logged"]

    # 4. Second item: Courier shipping flow
    r2 = _req(
        app,
        "POST",
        "/api/v1/front-desk/lost-found",
        rec_tok,
        json={"itemName": "Kindle Paperwhite", "category": "Electronics", "guestName": "Kamal Silva"},
    )
    assert r2.status_code == 201
    i2 = r2.json()["id"]

    # Courier missing tracking & address -> 400
    assert (
        _req(
            app,
            "POST",
            f"/api/v1/front-desk/lost-found/{i2}/claim",
            rec_tok,
            json={"handoverMethod": "Courier / Postal", "claimedBy": "Kamal Silva"},
        ).status_code
        == 400
    )

    r_ship = _req(
        app,
        "POST",
        f"/api/v1/front-desk/lost-found/{i2}/claim",
        rec_tok,
        json={
            "handoverMethod": "Courier / Postal",
            "claimedBy": "Kamal Silva",
            "trackingNumber": "DHL-7712009",
            "shippingAddress": "42 Galle Rd, Colombo 03",
        },
    )
    assert r_ship.status_code == 200
    assert r_ship.json()["status"] == "shipped"

    # 5. Third item: Overdue retention + Donation closeout
    r3 = _req(
        app,
        "POST",
        "/api/v1/front-desk/lost-found",
        rec_tok,
        json={"itemName": "Linen Hat", "category": "Clothing & Accessories", "locationFound": "Poolside"},
    )
    assert r3.status_code == 201
    i3 = r3.json()["id"]
    # Simulate overdue retention_until on item 3
    next(x for x in st.lost_found_items if x["id"] == i3)["retention_until"] = date.today() - timedelta(days=3)

    overdue_list = _req(app, "GET", "/api/v1/front-desk/lost-found?retention_due=true", rec_tok).json()
    assert len(overdue_list) == 1 and overdue_list[0]["id"] == i3 and overdue_list[0]["isRetentionOverdue"] is True

    s2 = _req(app, "GET", "/api/v1/front-desk/lost-found/summary", rec_tok).json()
    assert s2["overdueRetention"] == 1

    r_don = _req(
        app,
        "POST",
        f"/api/v1/front-desk/lost-found/{i3}/dispose",
        mgr_tok,
        json={"disposition": "donated", "reason": "Retention expired; donated to local community charity"},
    )
    assert r_don.status_code == 200
    assert r_don.json()["status"] == "donated"

    # Cross-tenant isolation: Org B gets 404 on Org A item
    org_b_tok = _token("Manager", org_id=ORG_B)
    assert _req(app, "GET", f"/api/v1/front-desk/lost-found/{item_id}/history", org_b_tok).status_code == 404
    assert _req(app, "PATCH", f"/api/v1/front-desk/lost-found/{item_id}", org_b_tok, json={"notes": "hack"}).status_code == 404
