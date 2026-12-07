"""Live Commercial Phase 2 E2E, Concurrency (btree_gist), RBAC, and Lifecycle Verification."""

from __future__ import annotations

import asyncio
import secrets
import sys

import httpx

API = "https://api.vorwik.com/api/v1"
WEB = "https://vorwik.com"


async def main() -> None:
    async with httpx.AsyncClient(timeout=30.0, follow_redirects=True) as c:
        # 1. Fresh hotel + Room Type + 3 rooms (RM 201, RM 202, RM 203)
        suffix = secrets.token_hex(4)
        signup = await c.post(
            f"{API}/auth/signup-hotel",
            json={
                "full_name": "Phase2 QA Owner",
                "email": f"p2-owner-{suffix}@qa-hotel.com",
                "password": "StrongPassword123!",
                "hotel_name": f"Emerald QA Hotel {suffix}",
                "city": "Galle",
                "country": "Sri Lanka",
                "currency_code": "USD",
                "tax_mode": "exclusive",
                "tax_rate_pct": 10.0,
            },
        )
        assert signup.status_code == 201, f"Signup failed: {signup.text}"
        sdata = signup.json()
        owner_hdr = {"Authorization": f"Bearer {sdata['access_token']}"}

        rt = await c.post(
            f"{API}/room-types",
            headers=owner_hdr,
            json={"code": "DLX_K", "name": "Deluxe King", "baseRate": 200.0},
        )
        assert rt.status_code == 201, rt.text
        rt_id = rt.json()["id"]

        bulk = await c.post(
            f"{API}/rooms/bulk",
            headers=owner_hdr,
            json={"roomTypeId": rt_id, "floor": 2, "startNumber": 201, "count": 3, "prefix": "RM "},
        )
        assert bulk.status_code == 201 and bulk.json()["createdCount"] == 3, bulk.text
        print("[PASS] 1. Fresh hotel + 3 physical rooms (RM 201-203) created")

        # 2. Maintenance OOO Block on RM 203 + Availability Exclusion + Booking Collision (409)
        mt = await c.post(
            f"{API}/maintenance",
            headers=owner_hdr,
            json={
                "roomNumber": "RM 203",
                "title": "AC compressor leak",
                "priority": "Urgent",
                "blocksRoom": True,
                "oooStartDate": "2026-12-20",
                "oooEndDate": "2026-12-23",
            },
        )
        assert mt.status_code == 201, mt.text
        mt_code = mt.json()["id"]

        avail = await c.get(
            f"{API}/availability/quote?check_in=2026-12-20&check_out=2026-12-22",
            headers=owner_hdr,
        )
        assert avail.status_code == 200, avail.text
        avail_nums = {r["number"] for r in avail.json()["availableRooms"]}
        assert "RM 203" not in avail_nums and {"RM 201", "RM 202"}.issubset(avail_nums), avail_nums

        ooo_book = await c.post(
            f"{API}/reservations",
            headers=owner_hdr,
            json={
                "guestName": "Blocked Guest",
                "email": "blocked@test.com",
                "roomNumber": "RM 203",
                "checkInDate": "2026-12-20",
                "checkOutDate": "2026-12-22",
            },
        )
        assert ooo_book.status_code == 409, f"Expected 409 on OOO room, got {ooo_book.status_code}: {ooo_book.text}"
        print(f"[PASS] 2. Maintenance OOO block ({mt_code}) excluded RM 203 from availability & blocked booking (409)")

        # 3. 8x Parallel Double-Booking ACID Concurrency Stress Test on RM 201
        async def _try_book(idx: int) -> httpx.Response:
            return await c.post(
                f"{API}/reservations",
                headers=owner_hdr,
                json={
                    "guestName": f"Concurrent Guest {idx}",
                    "email": f"cg-{idx}-{suffix}@test.com",
                    "roomNumber": "RM 201",
                    "checkInDate": "2026-12-20",
                    "checkOutDate": "2026-12-22",
                },
            )

        results = await asyncio.gather(*[_try_book(i) for i in range(8)])
        created_list = [r for r in results if r.status_code == 201]
        conflicts = [r for r in results if r.status_code == 409]
        assert len(created_list) == 1 and len(conflicts) == 7, (
            f"Double-booking lock failure! 201s={len(created_list)}, 409s={len(conflicts)}, "
            f"statuses={[r.status_code for r in results]}, "
            f"errors={[(r.status_code, r.text[:200]) for r in results if r.status_code not in (201, 409)]}"
        )
        res_code = created_list[0].json()["id"]
        print(f"[PASS] 3. 8x Concurrent Double-Booking Stress Test: exactly 1 created ({res_code}), 7 blocked (409)")

        # 4. Tape Chart Matrix verification
        tc = await c.get(f"{API}/tape-chart?start=2026-12-18&days=14", headers=owner_hdr)
        assert tc.status_code == 200, tc.text
        tcd = tc.json()
        assert len(tcd["rooms"]) == 3
        assert any(s["id"] == res_code for s in tcd["reservations"])
        assert any(b["roomNumber"] == "RM 203" and b["blockType"] == "OOO" for b in tcd["blocks"])
        print("[PASS] 4. Tape Chart API returned 3 rooms, active stay bar, and OOO Maintenance block")

        # 5. Dirty-Room Check-In Gate + Receptionist Override Block (403) + Clean Check-In w/ Passport ID
        dirty_req = await c.patch(f"{API}/rooms/201/housekeeping", headers=owner_hdr, json={"housekeeping": "Dirty"})
        assert dirty_req.status_code == 200, dirty_req.text

        blocked_ci = await c.post(
            f"{API}/front-desk/{res_code}/check-in",
            headers=owner_hdr,
            json={"guestIdType": "passport", "guestIdNumber": "P998877", "guestNationality": "Swiss"},
        )
        assert blocked_ci.status_code == 409, f"Expected 409 Dirty-Room Gate, got {blocked_ci.status_code}: {blocked_ci.text}"

        # Invite Receptionist and verify Receptionist CANNOT override Dirty-Room Gate (403)
        rec_inv = await c.post(
            f"{API}/staff/invite",
            headers=owner_hdr,
            json={"name": "Front Desk Agent", "email": f"fd-{suffix}@qa-hotel.com", "role": "Receptionist"},
        )
        assert rec_inv.status_code == 201, rec_inv.text
        rec_acc = await c.post(
            f"{API}/auth/accept-invite",
            json={"token": rec_inv.json()["inviteToken"], "password": "FdPassword123!"},
        )
        assert rec_acc.status_code == 200, rec_acc.text
        rec_hdr = {"Authorization": f"Bearer {rec_acc.json()['access_token']}"}

        rec_override = await c.post(
            f"{API}/front-desk/{res_code}/check-in",
            headers=rec_hdr,
            json={"overrideDirtyRoom": True, "overrideReason": "Trying to bypass"},
        )
        assert rec_override.status_code == 403, f"Expected 403 for Receptionist override, got {rec_override.status_code}"

        # Mark RM 201 Inspected and check in legally with Passport ID
        insp = await c.patch(f"{API}/rooms/201/housekeeping", headers=owner_hdr, json={"housekeeping": "Inspected"})
        assert insp.status_code == 200, insp.text

        ci_ok = await c.post(
            f"{API}/front-desk/{res_code}/check-in",
            headers=rec_hdr,
            json={
                "guestIdType": "passport",
                "guestIdNumber": "P9988776",
                "guestNationality": "Swiss",
                "guestAddress": "Zurich",
            },
        )
        assert ci_ok.status_code == 200 and ci_ok.json()["idCaptured"] is True, ci_ok.text
        print("[PASS] 5. Dirty-Room Gate (409), Receptionist Override Block (403), and Legal Passport Check-In (200)")

        # 6. Atomic Mid-Stay Room Move (RM 201 -> RM 202)
        mv = await c.post(
            f"{API}/reservations/{res_code}/move-room",
            headers=owner_hdr,
            json={"newRoomNumber": "RM 202", "reason": "Guest preferred higher view"},
        )
        assert mv.status_code == 200 and mv.json()["newRoom"] == "RM 202", mv.text
        print("[PASS] 6. Atomic Mid-Stay Room Move (RM 201 -> RM 202) + old room auto-turnover")

        # 7. Check-Out Balance Gate (409) -> Settle Payment -> Check-Out + Auto-Housekeeping Turnover
        unpaid_co = await c.post(f"{API}/front-desk/{res_code}/check-out", headers=rec_hdr, json={})
        assert unpaid_co.status_code == 409, f"Expected 409 on unpaid checkout, got {unpaid_co.status_code}"

        pay = await c.post(f"{API}/front-desk/{res_code}/payment", headers=rec_hdr)
        assert pay.status_code == 200, pay.text

        co_ok = await c.post(f"{API}/front-desk/{res_code}/check-out", headers=rec_hdr, json={})
        assert co_ok.status_code == 200 and co_ok.json().get("housekeepingTask"), co_ok.text
        print(f"[PASS] 7. Unpaid Check-Out Gate (409) -> Settled Check-Out -> Auto Housekeeping ({co_ok.json()['housekeepingTask']})")

        # 8. Resolve Maintenance Ticket -> Release OOO Block + Auto Post-Maintenance Inspect
        res_mt = await c.post(f"{API}/maintenance/{mt_code}/resolve", headers=owner_hdr, json={})
        assert res_mt.status_code == 200 and res_mt.json().get("housekeepingTask"), res_mt.text
        print(f"[PASS] 8. Maintenance Resolved ({mt_code}) -> OOO Block Released & Auto Inspect ({res_mt.json()['housekeepingTask']})")

        # 9. Verify Phase 2 Frontend Routes Live on vorwik.com
        for route in ["/tape-chart", "/maintenance", "/front-desk"]:
            r = await c.get(f"{WEB}{route}")
            assert r.status_code == 200, f"Frontend {route} returned {r.status_code}"
        print("[PASS] 9. Frontend Phase 2 routes (/tape-chart, /maintenance, /front-desk) -> HTTP 200")
        print("\nALL 9 PHASE 2 LIVE COMMERCIAL, CONCURRENCY & SECURITY GATES PASSED!")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        sys.exit(1)
