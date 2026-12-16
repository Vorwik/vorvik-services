"""Live Commercial Phase 6 Superadmin Dashboard, Website Analytics, Contact-Sales & Plan Gating QA Suite."""

from __future__ import annotations

import asyncio
import secrets
import sys
from datetime import date, timedelta

import httpx

API = "https://api.vorwik.com/api/v1"
WEB = "https://vorwik.com"


async def main() -> None:
    async with httpx.AsyncClient(timeout=30.0, follow_redirects=True) as c:
        suffix = secrets.token_hex(4)

        # 1. Public Packages + First-Party Website Telemetry + Contact-Sales Inquiry (Zero Auth)
        pkgs = await c.get(f"{API}/public/packages")
        assert pkgs.status_code == 200 and len(pkgs.json()["packages"]) >= 3, pkgs.text

        tel = await c.post(
            f"{API}/public/telemetry",
            json={"eventType": "pageview", "path": "/pricing", "referrer": "https://google.com", "sessionId": f"qa-{suffix}", "deviceType": "desktop"},
        )
        assert tel.status_code == 202, tel.text

        inq = await c.post(
            f"{API}/public/inquiries",
            json={
                "fullName": "Nimali Fernando",
                "email": f"nimali-{suffix}@resort.lk",
                "phone": "+94 77 889 9001",
                "hotelName": f"Kandy Hills Villa {suffix}",
                "roomsCount": 24,
                "requestedPackage": "pro",
                "message": "Interested in Pro plan with Booking.com iCal sync.",
                "sourcePage": "/pricing",
            },
        )
        assert inq.status_code == 201, inq.text
        inq_id = inq.json()["id"]
        print(f"[PASS] 1. Public packages (3 tiers), website telemetry (202) & sales inquiry ({inq_id}) live")

        # 2. Fresh Hotel Signup -> Auto 14-day Pro Trial + Strict Isolation (Owner gets 403 on Superadmin!)
        sg = await c.post(
            f"{API}/auth/signup-hotel",
            json={
                "full_name": "Phase6 Hotel Owner",
                "email": f"p6-owner-{suffix}@qa-hotel.com",
                "password": "StrongPassword123!",
                "hotel_name": f"Phase6 Boutique {suffix}",
                "city": "Galle",
                "country": "Sri Lanka",
                "currency_code": "USD",
                "tax_mode": "exclusive",
                "tax_rate_pct": 10.0,
            },
        )
        assert sg.status_code == 201, sg.text
        owner_hdr = {"Authorization": f"Bearer {sg.json()['access_token']}"}
        org_id = sg.json()["user"]["organization_id"]
        slug = (await c.get(f"{API}/properties", headers=owner_hdr)).json()[0]["slug"]

        me_plan = (await c.get(f"{API}/billing-plan/me", headers=owner_hdr)).json()
        assert me_plan["entitlements"]["packageCode"] == "pro" and me_plan["entitlements"]["status"] == "Trial", me_plan

        # Hotel Owner MUST be rejected (403) on Superadmin endpoints!
        for sa_path in ("/superadmin/overview", "/superadmin/tenants", "/superadmin/packages", "/superadmin/inquiries"):
            denied = await c.get(f"{API}{sa_path}", headers=owner_hdr)
            assert denied.status_code == 403, f"Security breach: Owner got {denied.status_code} on {sa_path}"
        print("[PASS] 2. New hotel auto-assigned 14-day Pro Trial & Owner blocked (403x4) from /superadmin")

        # 3. Superadmin Login + Website/Platform Analytics + Sales Inquiry Pipeline
        sa_login = await c.post(
            f"{API}/auth/login",
            json={
                "email": os.environ.get("VORWIK_SUPERADMIN_EMAIL", "superadmin@vorwik.com"),
                "password": os.environ["VORWIK_SUPERADMIN_PASSWORD"],
            },
        )
        assert sa_login.status_code == 200 and sa_login.json()["user"]["role"] == "Superadmin", sa_login.text
        sa_hdr = {"Authorization": f"Bearer {sa_login.json()['access_token']}"}

        ov = await c.get(f"{API}/superadmin/overview?days=30", headers=sa_hdr)
        assert ov.status_code == 200, ov.text
        ovd = ov.json()
        assert ovd["platform"]["totalOrganizations"] >= 1 and ovd["website"]["pageviews"] >= 1, ovd

        inqs = (await c.get(f"{API}/superadmin/inquiries", headers=sa_hdr)).json()
        assert any(i["id"] == inq_id for i in inqs), "New inquiry missing from Superadmin inbox"
        upd_inq = await c.patch(
            f"{API}/superadmin/inquiries/{inq_id}",
            headers=sa_hdr,
            json={"status": "Contacted", "internalNotes": "Called GM, agreed on Pro $79/mo"},
        )
        assert upd_inq.status_code == 200 and upd_inq.json()["status"] == "Contacted", upd_inq.text
        print(f"[PASS] 3. Superadmin authenticated, overview live ({ovd['platform']['totalOrganizations']} orgs, {ovd['website']['pageviews']} views) & inquiry updated")

        # 4. Superadmin Downgrades Hotel to STARTER (maxRooms=10, Pro features locked) -> Verify Strict 402 Gating!
        set_starter = await c.put(
            f"{API}/superadmin/tenants/{org_id}/subscription",
            headers=sa_hdr,
            json={"packageCode": "starter", "status": "Active", "customMaxRooms": 2, "billingNotes": "Starter 2-room QA test"},
        )
        assert set_starter.status_code == 200, set_starter.text

        # Create 1 room type + 2 rooms (within quota = 2) -> must succeed
        rt = await c.post(f"{API}/room-types", headers=owner_hdr, json={"code": "STD", "name": "Standard", "baseRate": 100.0})
        assert rt.status_code == 201, rt.text
        rt_id = rt.json()["id"]
        r_ok = await c.post(f"{API}/rooms/bulk", headers=owner_hdr, json={"roomTypeId": rt_id, "floor": 1, "startNumber": 101, "count": 2, "prefix": "RM "})
        assert r_ok.status_code == 201, r_ok.text

        # 3rd room MUST be blocked with 402 Payment Required!
        r_over = await c.post(f"{API}/rooms", headers=owner_hdr, json={"roomNumber": "RM 103", "roomTypeId": rt_id, "floor": 1})
        assert r_over.status_code == 402, f"Expected 402 room quota block, got {r_over.status_code}: {r_over.text}"

        # Locked Pro/Enterprise features on Starter MUST return 402 Payment Required!
        ci = (date.today() + timedelta(days=3)).isoformat()
        co = (date.today() + timedelta(days=5)).isoformat()
        g_promo = await c.post(f"{API}/promo-codes", headers=owner_hdr, json={"code": "VIP10", "discountType": "percent", "discountValue": 10})
        g_ical = await c.post(f"{API}/channels", headers=owner_hdr, json={"roomNumber": "RM 101", "channelName": "booking_com"})
        g_maint = await c.post(f"{API}/maintenance", headers=owner_hdr, json={"roomNumber": "RM 101", "title": "Leaky tap"})
        g_shift = await c.post(f"{API}/shifts/open", headers=owner_hdr, json={"openingCash": 100.0})
        g_book = await c.get(f"{API}/public/hotels/{slug}/availability", params={"check_in": ci, "check_out": co})
        g_csv = await c.get(f"{API}/exports/arrivals.csv", headers=owner_hdr)
        g_audit = await c.get(f"{API}/audit-logs", headers=owner_hdr)

        for name, resp in [
            ("promo_codes", g_promo),
            ("ota_ical", g_ical),
            ("maintenance", g_maint),
            ("night_audit_shift", g_shift),
            ("direct_booking", g_book),
            ("csv_exports", g_csv),
            ("audit_logs", g_audit),
        ]:
            assert resp.status_code == 402, f"Expected 402 for {name} on Starter, got {resp.status_code}: {resp.text}"
        print("[PASS] 4. Strict API HTTP 402 gating verified across Room Quota + all 7 Starter-locked capabilities!")

        # 5. Superadmin Upgrades Hotel to ENTERPRISE (Active, $199/mo) -> Instant Redis Cache Invalidation & Unlock!
        set_ent = await c.put(
            f"{API}/superadmin/tenants/{org_id}/subscription",
            headers=sa_hdr,
            json={"packageCode": "enterprise", "status": "Active", "billingNotes": "Upgraded after sales call"},
        )
        assert set_ent.status_code == 200, set_ent.text

        # Now ALL previously locked actions immediately succeed!
        assert (await c.post(f"{API}/rooms", headers=owner_hdr, json={"roomNumber": "RM 103", "roomTypeId": rt_id, "floor": 1})).status_code == 201
        assert (await c.post(f"{API}/promo-codes", headers=owner_hdr, json={"code": "VIP10", "discountType": "percent", "discountValue": 10})).status_code == 201
        assert (await c.post(f"{API}/channels", headers=owner_hdr, json={"roomNumber": "RM 101", "channelName": "booking_com"})).status_code == 201
        assert (await c.get(f"{API}/public/hotels/{slug}/availability", params={"check_in": ci, "check_out": co})).status_code == 200
        assert (await c.get(f"{API}/exports/arrivals.csv", headers=owner_hdr)).status_code == 200
        assert (await c.get(f"{API}/audit-logs", headers=owner_hdr)).status_code == 200
        print("[PASS] 5. Superadmin Enterprise upgrade immediately unlocked rooms, promos, iCal, Direct Booking, CSVs & Audit Logs!")

        # 6. Superadmin Account Suspension Guard (Suspended -> 402)
        susp = await c.put(
            f"{API}/superadmin/tenants/{org_id}/subscription",
            headers=sa_hdr,
            json={"packageCode": "enterprise", "status": "Suspended", "billingNotes": "Overdue invoice"},
        )
        assert susp.status_code == 200, susp.text
        blocked_after_susp = await c.post(f"{API}/rooms", headers=owner_hdr, json={"roomNumber": "RM 104", "roomTypeId": rt_id, "floor": 1})
        assert blocked_after_susp.status_code == 402, blocked_after_susp.text
        print("[PASS] 6. Account Suspension immediately blocked API writes (402 Payment Required)")

        # 7. Superadmin Tenant List & Live Package Matrix Check
        t_list = (await c.get(f"{API}/superadmin/tenants", headers=sa_hdr)).json()
        assert any(t["organizationId"] == org_id and t["status"] == "Suspended" for t in t_list)
        pkg_list = (await c.get(f"{API}/superadmin/packages", headers=sa_hdr)).json()
        assert len(pkg_list["packages"]) >= 3
        print(f"[PASS] 7. Superadmin tenants ({len(t_list)}) & packages ({len(pkg_list['packages'])}) management verified")

        # 8. Frontend Live Routes (/superadmin, /pricing)
        for route in ("/superadmin", "/pricing"):
            wr = await c.get(f"{WEB}{route}")
            assert wr.status_code == 200, f"Frontend {route} returned {wr.status_code}"
        print("[PASS] 8. Frontend Phase 6 routes (/superadmin, /pricing) -> HTTP 200")
        print("\nALL 8 PHASE 6 LIVE SUPERADMIN, WEBSITE ANALYTICS, CONTACT-SALES & PLAN GATING GATES PASSED!")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        sys.exit(1)
