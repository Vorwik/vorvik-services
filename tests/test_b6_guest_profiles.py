"""
VORWIK PMS — Requirement B6 (Guest Profile Database: Name, NIC/Passport, Phone, Email,
Address, Live Stay History, Categorized Notes, Preferences & Blacklist/DNR Enforcement) QA Suite
"""

from __future__ import annotations

import asyncio
import sys
from datetime import date, datetime, timedelta, timezone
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
from vorvik_shared.phase25_b6_schema import PHASE25_B6_DDL  # noqa: E402


class _FakeB6Session(StatefulB4Session):
    async def execute(self, statement, params=None):
        sql = " ".join(str(statement).split())
        p = dict(params or {})
        st = self.state

        if "SELECT COUNT(*) FROM gst.guests" in sql:
            return _FakeR3Result([{"c": len(st.guests)}])

        if sql.startswith("INSERT INTO gst.guests"):
            is_dnr = bool(p.get("dnr", False))
            rec = {
                "id": p.get("id") or str(uuid4()),
                "organization_id": p["org"],
                "code": p.get("code") or p.get("gcode"),
                "initials": p["init"],
                "full_name": p["fn"],
                "tier": p.get("tier", "First-Time"),
                "location": p.get("loc", "Direct Booking"),
                "status": "Upcoming",
                "email": p["em"],
                "phone": p["ph"],
                "stays": 1,
                "last_visit": p.get("lv", ""),
                "lifetime_spend": Decimal("0.00"),
                "preferences": __import__("json").loads(p["prefs"]) if p.get("prefs") else [],
                "staff_note": p.get("note", ""),
                "recent_stays": [],
                "id_type": p.get("idt", ""),
                "id_number": p.get("idn", ""),
                "nationality": p.get("nat", ""),
                "address": p.get("addr", ""),
                "date_of_birth": p.get("dob"),
                "gender": p.get("gen", ""),
                "company_name": p.get("comp", ""),
                "emergency_contact": p.get("emerg", ""),
                "vehicle_plate": p.get("veh", ""),
                "marketing_opt_in": bool(p.get("mkt", False)),
                "vip_flag": bool(p.get("vip", False)),
                "do_not_rent": is_dnr,
                "dnr_reason": p.get("dnr_r", ""),
                "blacklisted_at": datetime.now(timezone.utc) if is_dnr else None,
                "blacklisted_by": p.get("by", "") if is_dnr else "",
                "created_at": datetime.now(timezone.utc),
            }
            st.guests.append(rec)
            return _FakeR3Result([], rowcount=1)

        if "SELECT id, vip_flag, do_not_rent, dnr_reason FROM gst.guests" in sql:
            em = (p.get("em") or "").lower()
            ph = p.get("ph") or ""
            hits = [
                g
                for g in st.guests
                if g["organization_id"] == p["org"]
                and ((g.get("email") or "").lower() == em or (ph and (g.get("phone") or "") == ph))
            ]
            hits.sort(key=lambda x: bool(x.get("do_not_rent")), reverse=True)
            return _FakeR3Result(hits[:1])

        if "SELECT do_not_rent, dnr_reason FROM gst.guests" in sql:
            em = (p.get("em") or "").lower()
            idn = (p.get("idn") or "").lower()
            hits = [
                g
                for g in st.guests
                if g["organization_id"] == p["org"]
                and (
                    (em and (g.get("email") or "").lower() == em)
                    or (idn and (g.get("id_number") or "").lower() == idn)
                )
            ]
            hits.sort(key=lambda x: bool(x.get("do_not_rent")), reverse=True)
            return _FakeR3Result(hits[:1])

        if "FROM gst.guests WHERE organization_id = :org AND code = :code" in sql:
            rows = [g for g in st.guests if g["organization_id"] == p["org"] and g["code"] == p["code"]]
            return _FakeR3Result(rows[:1])

        if "FROM gst.guests WHERE organization_id = :org AND code = :c FOR UPDATE" in sql:
            rows = [g for g in st.guests if g["organization_id"] == p["org"] and g["code"] == p["c"]]
            return _FakeR3Result(rows[:1])

        if "SELECT full_name FROM gst.guests WHERE organization_id = :org AND code = :c" in sql:
            rows = [g for g in st.guests if g["organization_id"] == p["org"] and g["code"] == p["c"]]
            return _FakeR3Result(rows[:1])

        if "FROM gst.guests WHERE organization_id = :" in sql:
            org = p.get("org_id") or p.get("org")
            rows = [g for g in st.guests if g["organization_id"] == org]
            return _FakeR3Result(rows)

        if sql.startswith("UPDATE gst.guests SET"):
            updated = []
            for g in st.guests:
                if g["organization_id"] == p["org"] and (g["code"] == p.get("code") or g["id"] == p.get("pid")):
                    if "SET email = CASE WHEN" in sql:
                        # merge update
                        if (not g["email"] or g["email"] == "guest@example.com") and p.get("dup_em"):
                            g["email"] = p["dup_em"]
                        if not g["phone"] and p.get("dup_ph"):
                            g["phone"] = p["dup_ph"]
                        if not g.get("id_type") and p.get("dup_idt"):
                            g["id_type"] = p["dup_idt"]
                        if not g.get("id_number") and p.get("dup_idn"):
                            g["id_number"] = p["dup_idn"]
                        g["stays"] = p["stays"]
                        g["lifetime_spend"] = p["spend"]
                        g["preferences"] = __import__("json").loads(p["prefs"])
                        g["recent_stays"] = __import__("json").loads(p["recent"])
                        g["vip_flag"] = p["vip"]
                        g["tier"] = p["tier"]
                        g["do_not_rent"] = p["dnr"]
                        g["dnr_reason"] = p["dnr_r"]
                        g["staff_note"] = p["note"]
                        updated.append(g)
                    else:
                        if p.get("fn"):
                            g["full_name"] = p["fn"]
                        if p.get("init"):
                            g["initials"] = p["init"]
                        if p.get("em") is not None:
                            g["email"] = p["em"]
                        if p.get("ph") is not None:
                            g["phone"] = p["ph"]
                        if p.get("tier") is not None:
                            g["tier"] = p["tier"]
                        if p.get("loc") is not None:
                            g["location"] = p["loc"]
                        if p.get("idt") is not None:
                            g["id_type"] = p["idt"]
                        if p.get("idn") is not None:
                            g["id_number"] = p["idn"]
                        if p.get("nat") is not None:
                            g["nationality"] = p["nat"]
                        if p.get("addr") is not None:
                            g["address"] = p["addr"]
                        if p.get("dob") is not None:
                            g["date_of_birth"] = p["dob"]
                        if p.get("gen") is not None:
                            g["gender"] = p["gen"]
                        if p.get("comp") is not None:
                            g["company_name"] = p["comp"]
                        if p.get("emerg") is not None:
                            g["emergency_contact"] = p["emerg"]
                        if p.get("veh") is not None:
                            g["vehicle_plate"] = p["veh"]
                        if p.get("mkt") is not None:
                            g["marketing_opt_in"] = p["mkt"]
                        if p.get("prefs") is not None:
                            g["preferences"] = __import__("json").loads(p["prefs"])
                        if p.get("vip") is not None:
                            g["vip_flag"] = p["vip"]
                        if p.get("dnr") is not None:
                            was_dnr = bool(g.get("do_not_rent"))
                            g["do_not_rent"] = bool(p["dnr"])
                            if g["do_not_rent"] and not was_dnr:
                                g["blacklisted_at"] = datetime.now(timezone.utc)
                            if g["do_not_rent"]:
                                g["blacklisted_by"] = p["by"]
                            else:
                                g["blacklisted_at"] = None
                                g["blacklisted_by"] = ""
                        if p.get("dnr_r") is not None:
                            g["dnr_reason"] = p["dnr_r"]
                        if p.get("note") is not None:
                            g["staff_note"] = p["note"]
                        updated.append(g)
            return _FakeR3Result(updated[:1], rowcount=len(updated))

        if sql.startswith("DELETE FROM gst.guests"):
            before = len(st.guests)
            st.guests = [g for g in st.guests if not (g["id"] == p["did"] and g["organization_id"] == p["org"])]
            return _FakeR3Result([], rowcount=before - len(st.guests))

        if sql.startswith("INSERT INTO gst.guest_notes"):
            rec = {
                "id": p.get("id") or str(uuid4()),
                "organization_id": p["org"],
                "guest_code": p["gc"],
                "category": p.get("cat", "Security / Blacklist"),
                "note": p["nt"],
                "is_pinned": bool(p["pin"]),
                "created_by": p["by"],
                "created_at": datetime.now(timezone.utc),
            }
            st.guest_notes.append(rec)
            return _FakeR3Result([], rowcount=1)

        if sql.startswith("DELETE FROM gst.guest_notes"):
            before = len(st.guest_notes)
            st.guest_notes = [
                n
                for n in st.guest_notes
                if not (n["id"] == p["id"] and n["organization_id"] == p["org"] and n["guest_code"] == p["gc"])
            ]
            return _FakeR3Result([], rowcount=before - len(st.guest_notes))

        if "FROM gst.guest_notes" in sql:
            rows = [n for n in st.guest_notes if n["organization_id"] == p["org"] and n["guest_code"] == p["code"]]
            rows.sort(key=lambda x: (bool(x["is_pinned"]), x["created_at"]), reverse=True)
            return _FakeR3Result(rows)

        if sql.startswith("UPDATE gst.guest_notes SET guest_code = :pc"):
            for n in st.guest_notes:
                if n["organization_id"] == p["org"] and n["guest_code"] == p["dc"]:
                    n["guest_code"] = p["pc"]
            return _FakeR3Result([], rowcount=1)

        if "FROM res.reservations r LEFT JOIN prop.properties p" in sql:
            em = p.get("em") or ""
            idn = p.get("idn") or ""
            nm = p.get("nm") or ""
            rows = []
            for r in st.reservations:
                if r["organization_id"] == p["org"] and (
                    (em and (r.get("email") or "").lower() == em)
                    or (idn and (r.get("guest_id_number") or "").lower() == idn)
                    or (nm and (r.get("guest_name") or "").lower() == nm)
                ):
                    rows.append({**r, "property_name": st.properties[0]["name"]})
            return _FakeR3Result(rows)

        return await super().execute(statement, params)


def _seed_b6_state():
    st = b4_mod._seed_b4_state()
    st.guests = []
    st.guest_notes = []
    return st


def test_b6_schema_ddl_and_alembic_migration():
    ddl_blob = "\n".join(PHASE25_B6_DDL)
    for token in (
        "date_of_birth",
        "company_name",
        "blacklisted_at",
        "blacklisted_by",
        "idx_gst_guests_org_id_number",
        "idx_gst_guests_org_dnr",
        "CREATE TABLE IF NOT EXISTS gst.guest_notes",
        "tenant_rls_gst_guest_notes",
    ):
        assert token in ddl_blob

    mig_path = ROOT / "migrations" / "versions" / "20261219_08_b6_guest_profile_360.py"
    src = mig_path.read_text(encoding="utf-8")
    assert 'revision = "20261219_08"' in src
    assert 'down_revision = "20261219_07"' in src
    assert "def upgrade()" in src and "def downgrade()" in src


def test_b6_guest_360_crm_blacklist_preferences_notes_and_stay_history_e2e(monkeypatch):
    _install_prom_stub(monkeypatch)
    monkeypatch.setenv("VORWIK_ALLOW_INSECURE_DEFAULTS", "1")
    monkeypatch.setenv("VORWIK_REDIS_DISABLED", "1")

    gst_mod = r3_mod._load_service("vorvik_gst_b6_qa", "services/guest-service/app/main.py")
    res_mod = r3_mod._load_service("vorvik_res_b6_qa", "services/reservation-service/app/main.py")
    ops_mod = r3_mod._load_service("vorvik_ops_b6_qa", "services/operations-service/app/main.py")

    async def _noop(*args, **kwargs):
        return None

    for mod, fn in [
        (gst_mod, "init_guest_schema"),
        (gst_mod, "ensure_phase25_b6_schema"),
        (gst_mod, "ensure_phase12c_schema"),
        (res_mod, "init_reservation_schema"),
        (res_mod, "_sync_stale_property_channels"),
        (res_mod, "ensure_phase12a_schema"),
        (res_mod, "ensure_phase16_r1_schema"),
        (res_mod, "ensure_phase21_r3_schema"),
        (res_mod, "ensure_phase23_b4_schema"),
        (ops_mod, "init_operations_schema"),
        (ops_mod, "ensure_phase21_r3_schema"),
        (ops_mod, "ensure_phase16_r1_schema"),
        (ops_mod, "ensure_phase17_r2_schema"),
    ]:
        if hasattr(mod, fn):
            monkeypatch.setattr(mod, fn, _noop)
    monkeypatch.setattr(res_mod, "trigger_outbox_relay", lambda *a, **kw: None)

    state = _seed_b6_state()

    async def override_db():
        async with _FakeB6Session(state) as s:
            yield s

    gst_mod.app.dependency_overrides[gst_mod.get_db_session] = override_db
    res_mod.app.dependency_overrides[res_mod.get_db_session] = override_db
    ops_mod.app.dependency_overrides[ops_mod.get_db_session] = override_db

    owner_headers = {"Authorization": f"Bearer {_tok('Owner')}"}
    other_org_headers = {"Authorization": f"Bearer {_tok('Owner', org_id=str(uuid4()))}"}

    ci = date.today() + timedelta(days=5)
    co = ci + timedelta(days=2)

    # Seed historical checked-out stay for Dilshan matched by NIC/email
    state.reservations.append(
        {
            "id": str(uuid4()),
            "organization_id": ORG_A,
            "property_id": PROP_A,
            "code": "VRV-HIST1",
            "guest_name": "Dilshan Perera",
            "email": "dilshan@lanka.lk",
            "phone": "+94 77 555 1234",
            "room_number": "101",
            "room_type": "Standard Queen",
            "check_in_date": date.today() - timedelta(days=30),
            "check_out_date": date.today() - timedelta(days=27),
            "nights": 3,
            "nightly_rate": Decimal("120.00"),
            "tax_amount": Decimal("36.00"),
            "paid_amount": Decimal("396.00"),
            "total_amount": Decimal("396.00"),
            "currency": "USD",
            "channel": "Direct",
            "booking_status": "Checked Out",
            "payment_status": "Paid",
            "guest_id_number": "941234567V",
        }
    )

    async def _run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=gst_mod.app), base_url="http://test"
        ) as gst_client:
            # 1) Create Guest with full B6 attributes (Name, NIC, Phone, Email, Address, Prefs, Notes)
            crt = await gst_client.post(
                "/api/v1/guests",
                headers=owner_headers,
                json={
                    "name": "Dilshan Perera",
                    "email": "dilshan@lanka.lk",
                    "phone": "+94 77 555 1234",
                    "city": "Galle",
                    "tier": "VIP",
                    "idType": "NIC",
                    "idNumber": "941234567V",
                    "nationality": "Sri Lankan",
                    "address": "42 Lighthouse St, Galle Fort",
                    "dateOfBirth": "1994-05-14",
                    "companyName": "Fort Heritage",
                    "vehiclePlate": "WP CAE-8899",
                    "preferences": ["High Floor", "King Bed", "Vegetarian"],
                    "staffNote": "Regular VIP returning guest",
                    "vipFlag": True,
                },
            )
            assert crt.status_code == 201, crt.text
            g1 = crt.json()
            g1_code = g1["id"]
            assert g1["idNumber"] == "941234567V"
            assert g1["address"] == "42 Lighthouse St, Galle Fort"
            assert "High Floor" in g1["preferences"]

            # 2) Search by NIC & Address + Tenant Isolation
            s_nic = await gst_client.get("/api/v1/guests?search=941234567V", headers=owner_headers)
            assert s_nic.status_code == 200
            assert len(s_nic.json()) == 1 and s_nic.json()[0]["id"] == g1_code

            s_iso = await gst_client.get("/api/v1/guests?search=941234567V", headers=other_org_headers)
            assert s_iso.status_code == 200 and len(s_iso.json()) == 0

            # 3) Require written reason when flagging Blacklist / DNR -> 422 if missing
            bad_dnr = await gst_client.patch(
                f"/api/v1/guests/{g1_code}",
                headers=owner_headers,
                json={"doNotRent": True, "dnrReason": ""},
            )
            assert bad_dnr.status_code == 422

            # 4) Flag Guest Blacklisted WITH reason + Update Address/Preferences
            ok_dnr = await gst_client.patch(
                f"/api/v1/guests/{g1_code}",
                headers=owner_headers,
                json={
                    "doNotRent": True,
                    "dnrReason": "Property damage and unpaid minibar bill",
                    "address": "88 Galle Road, Colombo 03",
                    "preferences": ["High Floor", "Quiet Wing", "Halal Dining"],
                },
            )
            assert ok_dnr.status_code == 200, ok_dnr.text
            d_data = ok_dnr.json()
            assert d_data["doNotRent"] is True
            assert d_data["address"] == "88 Galle Road, Colombo 03"
            assert "Quiet Wing" in d_data["preferences"]

            # 5) Add & Delete Chronological Notes + Fetch Guest 360 Stay History
            n_add = await gst_client.post(
                f"/api/v1/guests/{g1_code}/notes",
                headers=owner_headers,
                json={"category": "F&B / Dietary", "note": "Allergic to peanuts", "isPinned": True},
            )
            assert n_add.status_code == 201
            note_id = n_add.json()["id"]

            g360 = await gst_client.get(f"/api/v1/guests/{g1_code}", headers=owner_headers)
            assert g360.status_code == 200, g360.text
            full = g360.json()
            assert full["totalNights"] == 3
            assert full["lifetimeSpend"] == 396.0
            assert len(full["stayHistory"]) == 1
            assert full["stayHistory"][0]["code"] == "VRV-HIST1"
            assert any(n["note"] == "Allergic to peanuts" for n in full["notes"])
            assert any("Security / Blacklist" == n["category"] for n in full["notes"])

            n_del = await gst_client.delete(f"/api/v1/guests/{g1_code}/notes/{note_id}", headers=owner_headers)
            assert n_del.status_code == 200

            # 6) Create duplicate guest using SAME NIC (941234567V) with different email -> Detect & Merge!
            crt_dup = await gst_client.post(
                "/api/v1/guests",
                headers=owner_headers,
                json={
                    "name": "D. Perera",
                    "email": "dilshan.alt@yahoo.com",
                    "phone": "+94 77 000 0000",
                    "idType": "NIC",
                    "idNumber": "941234567V",
                },
            )
            assert crt_dup.status_code == 201
            g2_code = crt_dup.json()["id"]

            dups = await gst_client.get("/api/v1/guests/duplicates", headers=owner_headers)
            assert dups.status_code == 200
            assert dups.json()["count"] >= 1
            assert any("Same NIC / Passport" in p["reason"] for p in dups.json()["pairs"])

            mrg = await gst_client.post(
                "/api/v1/guests/merge",
                headers=owner_headers,
                json={"primaryGuestCode": g1_code, "duplicateGuestCode": g2_code},
            )
            assert mrg.status_code == 200, mrg.text
            assert mrg.json()["doNotRent"] is True

        # 7) Cross-Service Check: Reservation & Front Desk Check-In detect Blacklist!
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=res_mod.app), base_url="http://test"
        ) as res_client:
            # Booking by matching PHONE even with a fresh email still surfaces dnrWarning!
            bk = await res_client.post(
                "/api/v1/reservations",
                headers=owner_headers,
                json={
                    "guestName": "Dilshan Perera",
                    "email": "new.burner@gmail.com",
                    "phone": "+94 77 555 1234",
                    "roomNumber": "102",
                    "checkInDate": ci.isoformat(),
                    "checkOutDate": co.isoformat(),
                    "channel": "Walk-In",
                },
            )
            assert bk.status_code == 201, bk.text
            assert bk.json()["dnrWarning"] is not None
            assert "Property damage" in bk.json()["dnrWarning"]
            new_res_code = bk.json()["id"]

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=ops_mod.app), base_url="http://test"
        ) as ops_client:
            # Check-in using blacklisted NIC (941234567V) is BLOCKED (409) unless manager overrides!
            ci_blk = await ops_client.post(
                f"/api/v1/front-desk/{new_res_code}/check-in",
                headers=owner_headers,
                json={"roomNumber": "102", "guestIdType": "NIC", "guestIdNumber": "941234567V"},
            )
            assert ci_blk.status_code == 409
            assert "Do-Not-Rent" in ci_blk.json()["detail"]

    asyncio.run(_run())
