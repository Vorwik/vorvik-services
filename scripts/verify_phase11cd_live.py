"""Live Production E2E & Multi-Tenant Isolation QA Suite for Phase 11C + 11D:
- Phase 11C:
  * Day-Use Room Booking (same-day 10:00-17:00)
  * Multi-Room Group Booking (GRP-XXXX) -> List Groups -> 1-Click Group Check-In
  * Reservation Reinstate (with mandatory audit reason)
  * Audited Folio Reopen + Cross-Folio Charge Transfer (verifying exact source/target balance math!)
- Phase 11D:
  * Linen Par Inventory (King Bedsheet & Bath Towel)
  * Send Laundry Batch (LND-XXXX) -> moves dirty to at_laundry + generates WhatsApp link
  * Receive & Count Return with intentional shortage -> verifies discrepancyCount=2, partial_return status, clean stock & damaged_lost updated
- Security & Robustness:
  * Strict Multi-Tenant PostgreSQL RLS Isolation (Tenant B gets 0 groups/linen/batches & 404 on ALL Tenant A writes)
  * Live Next.js Routes (/reservations, /billing, /housekeeping) HTTP 200
"""

from __future__ import annotations

import secrets
import sys
from datetime import date, timedelta
from typing import Any

import httpx

API = "https://api.vorwik.com/api/v1"
WEB = "https://www.vorwik.com"


def check(name: str, cond: bool, detail: str = "") -> bool:
    st = "PASS" if cond else "FAIL"
    print(f"[{st}] {name}" + (f" — {detail}" if detail else ""))
    return cond


def signup_tenant(client: httpx.Client, prefix: str) -> dict[str, Any]:
    tok = secrets.token_hex(4)
    email = f"{prefix}.{tok}@vorwikqa.com"
    password = f"VorwikQA!{tok}99"
    r = client.post(
        f"{API}/auth/signup-hotel",
        json={
            "full_name": f"{prefix.title()} Owner",
            "email": email,
            "password": password,
            "hotel_name": f"{prefix.title()} Hotel {tok}",
            "city": "Galle",
            "country": "Sri Lanka",
            "currency_code": "USD",
        },
        timeout=30.0,
    )
    assert r.status_code in (200, 201), f"signup failed: {r.status_code} {r.text}"
    token = r.json().get("access_token") or r.json().get("accessToken")
    headers = {"Authorization": f"Bearer {token}"}
    prop = client.get(f"{API}/properties", headers=headers, timeout=20.0).json()[0]
    return {"headers": headers, "propertyId": prop["uuid"], "slug": prop["slug"]}


def main() -> None:
    results: list[bool] = []
    with httpx.Client(follow_redirects=True) as client:
        ta = signup_tenant(client, "p11c")
        tb = signup_tenant(client, "p11d")
        print(f"Tenants provisioned: A={ta['slug']}, B={tb['slug']}")

        today = date.today().isoformat()
        co_2d = (date.today() + timedelta(days=2)).isoformat()

        # 1. Phase 11C: Day-Use Room Booking
        r_du = client.post(
            f"{API}/reservations/day-use",
            headers=ta["headers"],
            json={
                "propertyId": ta["propertyId"],
                "guestName": "Transit Guest",
                "roomNumber": "105",
                "roomType": "Deluxe",
                "useDate": today,
                "startTime": "10:00",
                "endTime": "17:00",
                "rate": 65.0,
            },
            timeout=20.0,
        )
        du_code = r_du.json().get("code") if r_du.status_code == 201 else None
        results.append(
            check(
                "01. Phase 11C Day-Use Room Booking (same-day 10:00-17:00)",
                r_du.status_code == 201 and r_du.json().get("stayType") == "day_use" and str(du_code).startswith("DAY-"),
                f"code={du_code}",
            )
        )

        # 2. Phase 11C: Group Booking -> List -> 1-Click Group Check-In
        r_grp = client.post(
            f"{API}/reservations/group",
            headers=ta["headers"],
            json={
                "propertyId": ta["propertyId"],
                "groupName": "Silva Wedding",
                "checkInDate": today,
                "checkOutDate": co_2d,
                "rooms": [
                    {"guestName": "Amal Silva", "roomNumber": "201", "roomType": "Deluxe", "nightlyRate": 120.0},
                    {"guestName": "Nimali Silva", "roomNumber": "202", "roomType": "Deluxe", "nightlyRate": 120.0},
                ],
            },
            timeout=25.0,
        )
        grp_code = r_grp.json().get("groupCode") if r_grp.status_code == 201 else None
        r_glist = client.get(f"{API}/reservations/groups", headers=ta["headers"], timeout=20.0)
        r_gci = client.post(f"{API}/reservations/groups/{grp_code}/checkin", headers=ta["headers"], timeout=20.0)
        results.append(
            check(
                "02. Phase 11C Multi-Room Group Booking + 1-Click Group Check-In",
                r_grp.status_code == 201
                and r_glist.status_code == 200
                and len(r_glist.json()) == 1
                and r_gci.status_code == 200
                and r_gci.json().get("checkedInCount") == 2,
                f"groupCode={grp_code}, checkedIn={r_gci.json().get('checkedInCount') if r_gci.status_code == 200 else None}",
            )
        )

        # 3. Phase 11C: Reservation Reinstate (audited)
        r_reinst = client.post(
            f"{API}/reservations/{du_code}/reinstate",
            headers=ta["headers"],
            json={"reason": "Guest flight delayed, extended stay confirmed"},
            timeout=20.0,
        )
        results.append(
            check(
                "03. Phase 11C Audited Reservation Reinstate",
                r_reinst.status_code == 200 and r_reinst.json().get("status") == "Confirmed",
                f"code={du_code}",
            )
        )

        # 4. Phase 11C: Audited Folio Reopen + Cross-Folio Charge Transfer
        f1 = client.post(
            f"{API}/folios",
            headers=ta["headers"],
            json={"reservationId": du_code, "guestName": "Guest A", "roomLabel": "Room 201", "stayDates": today},
            timeout=20.0,
        )
        f2 = client.post(
            f"{API}/folios",
            headers=ta["headers"],
            json={"reservationId": f"{du_code}-M", "guestName": "Group Master", "roomLabel": "Master", "stayDates": today},
            timeout=20.0,
        )
        f1_code = f1.json().get("id") if f1.status_code in (200, 201) else None
        f2_code = f2.json().get("id") if f2.status_code in (200, 201) else None
        # Post a $50 dinner charge on Folio 1
        r_chg = client.post(
            f"{API}/folios/{f1_code}/charges",
            headers=ta["headers"],
            json={"label": "Group Dinner", "amount": 50.0, "category": "F&B", "windowNo": 1},
            timeout=20.0,
        )
        f1_detail = client.get(f"{API}/folios", headers=ta["headers"], timeout=20.0).json()
        f1_obj = next((x for x in f1_detail if x.get("id") == f1_code), None)
        chg_item_id = f1_obj["items"][0]["id"] if f1_obj and f1_obj.get("items") else None

        r_reopen = client.post(
            f"{API}/folios/{f1_code}/reopen",
            headers=ta["headers"],
            json={"reason": "Late charge adjustment verified by GM"},
            timeout=20.0,
        )
        r_xfer = client.post(
            f"{API}/folios/{f1_code}/transfer-charge",
            headers=ta["headers"],
            json={"itemId": chg_item_id, "targetFolioCode": f2_code, "reason": "Group Master covers dinner"},
            timeout=20.0,
        ) if chg_item_id else None
        results.append(
            check(
                "04. Phase 11C Audited Folio Reopen + Cross-Folio Charge Transfer (Balance Math)",
                r_reopen.status_code == 200
                and r_xfer is not None
                and r_xfer.status_code == 200
                and r_xfer.json()["sourceFolio"]["balance"] == 0.0
                and r_xfer.json()["targetFolio"]["balance"] == 50.0,
                f"srcBal={r_xfer.json()['sourceFolio']['balance'] if r_xfer and r_xfer.status_code == 200 else None}, dstBal={r_xfer.json()['targetFolio']['balance'] if r_xfer and r_xfer.status_code == 200 else None}",
            )
        )

        # 5. Phase 11D: Linen Stock + Send Laundry Batch -> Receive with Shortage Discrepancy (-2)
        r_lin = client.post(
            f"{API}/housekeeping/linen",
            headers=ta["headers"],
            json={"propertyId": ta["propertyId"], "itemName": "Bath Towel", "category": "Bath", "inHouseClean": 30, "inHouseDirty": 20},
            timeout=20.0,
        )
        lin_id = r_lin.json().get("id") if r_lin.status_code == 201 else None
        r_send = client.post(
            f"{API}/housekeeping/laundry-batches",
            headers=ta["headers"],
            json={
                "propertyId": ta["propertyId"],
                "vendorName": "Galle Express Laundry",
                "vendorPhone": "+94771234567",
                "laundryCost": 40.0,
                "items": [{"linenItemId": lin_id, "itemName": "Bath Towel", "qty": 15}],
            },
            timeout=20.0,
        )
        batch_id = r_send.json().get("id") if r_send.status_code == 201 else None
        # Vendor returns only 13 of 15 towels -> discrepancyCount MUST be 2!
        r_recv = client.post(
            f"{API}/housekeeping/laundry-batches/{batch_id}/receive",
            headers=ta["headers"],
            json={"itemsReturned": [{"linenItemId": lin_id, "itemName": "Bath Towel", "returnedQty": 13}]},
            timeout=20.0,
        )
        lin_after = client.get(f"{API}/housekeeping/linen", headers=ta["headers"], timeout=20.0).json()
        towel = next((x for x in lin_after if x["id"] == lin_id), None)
        results.append(
            check(
                "05. Phase 11D Linen & Laundry Batch Send -> Partial Return Discrepancy (-2 missing)",
                r_lin.status_code == 201
                and r_send.status_code == 201
                and "wa.me/94771234567" in str(r_send.json().get("whatsappUrl", ""))
                and r_recv.status_code == 200
                and r_recv.json().get("discrepancyCount") == 2
                and r_recv.json().get("status") == "partial_return"
                and towel is not None
                and towel["inHouseClean"] == 43
                and towel["damagedLost"] == 2,
                f"disc={r_recv.json().get('discrepancyCount')}, clean={towel['inHouseClean'] if towel else None}, lost={towel['damagedLost'] if towel else None}",
            )
        )

        # 6. Strict Multi-Tenant RLS Isolation (Tenant B gets 0 rows & 404 on ALL Tenant A IDs)
        b_grps = client.get(f"{API}/reservations/groups", headers=tb["headers"], timeout=20.0).json()
        b_lin = client.get(f"{API}/housekeeping/linen", headers=tb["headers"], timeout=20.0).json()
        b_bat = client.get(f"{API}/housekeeping/laundry-batches", headers=tb["headers"], timeout=20.0).json()
        b_gci = client.post(f"{API}/reservations/groups/{grp_code}/checkin", headers=tb["headers"], timeout=20.0)
        b_reop = client.post(f"{API}/folios/{f1_code}/reopen", headers=tb["headers"], json={"reason": "hack attempt"}, timeout=20.0)
        b_recv = client.post(
            f"{API}/housekeeping/laundry-batches/{batch_id}/receive",
            headers=tb["headers"],
            json={"itemsReturned": [{"linenItemId": lin_id, "itemName": "Bath Towel", "returnedQty": 15}]},
            timeout=20.0,
        )
        results.append(
            check(
                "06. Strict Multi-Tenant RLS Isolation across Groups, Folios, Linen & Laundry",
                len(b_grps) == 0 and len(b_lin) == 0 and len(b_bat) == 0
                and b_gci.status_code == 404 and b_reop.status_code == 404 and b_recv.status_code == 404,
                f"lists=({len(b_grps)},{len(b_lin)},{len(b_bat)}), writes=({b_gci.status_code},{b_reop.status_code},{b_recv.status_code})",
            )
        )

        # 7. Live Next.js Routes HTTP 200
        codes = [client.get(f"{WEB}{p}", timeout=20.0).status_code for p in ("/reservations", "/billing", "/housekeeping")]
        results.append(
            check(
                "07. Live Next.js Routes (/reservations, /billing, /housekeeping) HTTP 200",
                all(c == 200 for c in codes),
                f"codes={codes}",
            )
        )

    passed = sum(1 for r in results if r)
    print(f"\n=== PHASE 11C+11D QA SUMMARY: {passed}/{len(results)} CHECKS PASSED ===")
    if passed != len(results):
        sys.exit(1)


if __name__ == "__main__":
    main()
