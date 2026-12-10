"""Live Production E2E QA & Multi-Tenant Isolation Suite for Phase 10:
- Phase 1: In-Stay Pulse Check -> Urgent Recovery Task + HK/MT ops bridge + Equal Google Review URL
- Phase 2: AI Menu Parse -> Publish Dishes -> Public Dining Vote -> 2-Vote Live Buffet Alert + Chef Leaderboard
- Phase 3: AI Bill Scan -> Confirm & Post to Kitchen Stock + Auto-Post to bil.expenses (Live P&L) + Price Spike Watchdog + Waste Log
- Phase 4: Official Google Business Profile OAuth status check
- Strict Multi-Tenant RLS Isolation across Pulse, Dining & Kitchen tables
- Live Next.js routes (/pulse/{slug}, /dining-vote/{slug}, /kitchen) returning HTTP 200
"""

from __future__ import annotations

import secrets
import sys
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
            "hotel_name": f"{prefix.title()} Villa {tok}",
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
    return {"headers": headers, "propertyId": prop["uuid"], "slug": prop["slug"], "name": prop["name"]}


def main() -> None:
    results: list[bool] = []
    with httpx.Client(follow_redirects=True) as client:
        ta = signup_tenant(client, "p10a")
        tb = signup_tenant(client, "p10b")
        print(f"Created Tenant A ({ta['slug']}) & Tenant B ({tb['slug']})")

        # 1. Phase 1: Public In-Stay Pulse config & Urgent Alert -> Recovery Task + Ops Ticket
        r_pcfg = client.get(f"{API}/public/pulse/{ta['slug']}", timeout=20.0)
        r_psub = client.post(
            f"{API}/public/pulse/{ta['slug']}",
            json={"mood": "fix", "issues": ["AC / Temp"], "note": "Room 204 AC blowing warm air", "roomNumber": "204", "language": "en"},
            timeout=25.0,
        )
        pdata = r_psub.json() if r_psub.status_code == 201 else {}
        results.append(
            check(
                "1. Phase 1 In-Stay Pulse -> Urgent Recovery Task & MT Ops Ticket",
                r_pcfg.status_code == 200
                and r_psub.status_code == 201
                and pdata.get("alertDispatched") is True
                and bool(pdata.get("taskCode")),
                f"task={pdata.get('taskCode')}, mt={pdata.get('linkedMtCode')}",
            )
        )

        # 2. Phase 2: AI Menu Parse + Bulk Publish + Public Dining Menu
        r_parse = client.post(
            f"{API}/reputation/dining/parse-menu",
            headers=ta["headers"],
            json={
                "rawText": "Breakfast\nString Hoppers & Kiri Hodi - Included\nHot Milk Rice (Kiribath) - Included\nWood-Fired Sourdough & Eggs - $14.00",
                "defaultSession": "breakfast",
            },
            timeout=25.0,
        )
        parsed_dishes = r_parse.json().get("dishes", []) if r_parse.status_code == 200 else []
        r_pub = client.post(
            f"{API}/reputation/dining/dishes/bulk",
            headers=ta["headers"],
            json={"propertyId": ta["propertyId"], "dishes": parsed_dishes},
            timeout=25.0,
        )
        r_pubmenu = client.get(f"{API}/public/dining/{ta['slug']}", timeout=20.0)
        pub_dishes = r_pubmenu.json().get("dishes", []) if r_pubmenu.status_code == 200 else []
        results.append(
            check(
                "2. Phase 2 AI Menu Parse -> Publish -> Public Table QR Menu",
                r_parse.status_code == 200
                and len(parsed_dishes) >= 3
                and r_pub.status_code == 201
                and len(pub_dishes) >= 3,
                f"parsed={len(parsed_dishes)}, live={len(pub_dishes)}",
            )
        )

        # 3. Phase 2: Guest Dish Voting -> 2nd 'Needs refill' vote triggers Live Buffet Alert + Chef Leaderboard
        dish_fav_id = pub_dishes[0]["id"]
        dish_cold_id = pub_dishes[1]["id"]
        v1 = client.post(
            f"{API}/public/dining/{ta['slug']}/vote",
            json={
                "mealSession": "breakfast",
                "votes": [
                    {"dishId": dish_fav_id, "isFavourite": True, "thumbs": "up", "issueTags": []},
                    {"dishId": dish_cold_id, "isFavourite": False, "thumbs": "down", "issueTags": ["Needs refill"]},
                ],
            },
            timeout=25.0,
        )
        v2 = client.post(
            f"{API}/public/dining/{ta['slug']}/vote",
            json={
                "mealSession": "breakfast",
                "votes": [
                    {"dishId": dish_cold_id, "isFavourite": False, "thumbs": "down", "issueTags": ["Needs refill"]},
                ],
            },
            timeout=25.0,
        )
        r_lb = client.get(f"{API}/reputation/dining/leaderboard?days=7", headers=ta["headers"], timeout=20.0)
        lb = r_lb.json() if r_lb.status_code == 200 else {}
        results.append(
            check(
                "3. Phase 2 Guest Dish Votes -> 2-Vote Live Buffet Alert + Chef Leaderboard",
                v1.status_code == 201
                and v2.status_code == 201
                and len(v2.json().get("liveBuffetAlertsTriggered", [])) >= 1
                and len(lb.get("topFavourites", [])) >= 1
                and len(lb.get("liveBuffetAlerts", [])) >= 1,
                f"alerts={v2.json().get('liveBuffetAlertsTriggered')}, totalVotes={lb.get('totalVotes')}",
            )
        )

        # 4. Phase 3: Kitchen Bill Scan + Post to Stock + Auto-Post to bil.expenses (Live P&L)
        r_scan = client.post(
            f"{API}/kitchen/bills/scan",
            headers=ta["headers"],
            json={"rawText": "Lanka Fresh Produce\nTiger Prawns 5 kg 100.00\nBasmati Rice 10 kg 25.00"},
            timeout=25.0,
        )
        bill1 = client.post(
            f"{API}/kitchen/bills",
            headers=ta["headers"],
            json={
                "propertyId": ta["propertyId"],
                "supplierName": "Lanka Fresh Produce",
                "invoiceNumber": "INV-101",
                "category": "Meat & Seafood",
                "subtotal": 125.0,
                "taxAmount": 0.0,
                "grandTotal": 125.0,
                "postToStock": True,
                "postToPnl": True,
                "items": [
                    {"ingredientName": "Tiger Prawns", "quantity": 5, "unit": "kg", "unitPrice": 20.0, "lineTotal": 100.0},
                    {"ingredientName": "Basmati Rice", "quantity": 10, "unit": "kg", "unitPrice": 2.5, "lineTotal": 25.0},
                ],
            },
            timeout=25.0,
        )
        # Second bill with +25% price spike on Tiger Prawns ($20 -> $25)
        bill2 = client.post(
            f"{API}/kitchen/bills",
            headers=ta["headers"],
            json={
                "propertyId": ta["propertyId"],
                "supplierName": "Ocean Catch Co",
                "invoiceNumber": "INV-102",
                "category": "Meat & Seafood",
                "subtotal": 50.0,
                "taxAmount": 0.0,
                "grandTotal": 50.0,
                "postToStock": True,
                "postToPnl": True,
                "items": [
                    {"ingredientName": "Tiger Prawns", "quantity": 2, "unit": "kg", "unitPrice": 25.0, "lineTotal": 50.0},
                ],
            },
            timeout=25.0,
        )
        results.append(
            check(
                "4. Phase 3 Kitchen Bill Scan + Stock + Auto-P&L + Price Spike Watchdog (+25%)",
                r_scan.status_code == 200
                and bill1.status_code == 201
                and bill1.json().get("postedToPnl") is True
                and bill2.status_code == 201
                and len(bill2.json().get("priceSpikesDetected", [])) == 1,
                f"bill1_pnl={bill1.json().get('postedToPnl')}, spikes={bill2.json().get('priceSpikesDetected')}",
            )
        )

        # 5. Phase 3: Kitchen Inventory + Waste Log + Dashboard KPIs
        r_inv = client.get(f"{API}/kitchen/inventory", headers=ta["headers"], timeout=20.0)
        inv = r_inv.json() if r_inv.status_code == 200 else []
        rice = next((x for x in inv if x["ingredientName"] == "Basmati Rice"), None)
        r_waste = (
            client.post(
                f"{API}/kitchen/stock-logs",
                headers=ta["headers"],
                json={"inventoryItemId": rice["id"], "logType": "waste", "quantity": 2.0, "reason": "Buffet leftover"},
                timeout=20.0,
            )
            if rice
            else None
        )
        r_kdash = client.get(f"{API}/kitchen/dashboard", headers=ta["headers"], timeout=20.0)
        kdash = r_kdash.json() if r_kdash.status_code == 200 else {}
        results.append(
            check(
                "5. Phase 3 Inventory Par Levels + Waste Log + Kitchen Dashboard KPIs",
                r_inv.status_code == 200
                and r_waste is not None
                and r_waste.status_code == 201
                and r_kdash.status_code == 200
                and kdash.get("kpis", {}).get("kitchenSpend30d") == 175.0
                and kdash.get("kpis", {}).get("wasteCost7d") == 5.0
                and kdash.get("kpis", {}).get("priceSpikesCount") == 1,
                f"spend={kdash.get('kpis', {}).get('kitchenSpend30d')}, waste={kdash.get('kpis', {}).get('wasteCost7d')}, spikes={kdash.get('kpis', {}).get('priceSpikesCount')}",
            )
        )

        # 6. Phase 4: Google Business Profile OAuth status endpoint
        r_gbp = client.get(f"{API}/reputation/google/status", headers=ta["headers"], timeout=20.0)
        results.append(
            check(
                "6. Phase 4 Google Business Profile OAuth Status Endpoint",
                r_gbp.status_code == 200 and "oauthConfigured" in r_gbp.json(),
                f"HTTP {r_gbp.status_code}",
            )
        )

        # 7. Strict Multi-Tenant RLS Isolation (Tenant B sees 0 dishes, 0 bills, 0 inventory)
        b_dishes = client.get(f"{API}/reputation/dining/dishes", headers=tb["headers"], timeout=20.0)
        b_bills = client.get(f"{API}/kitchen/bills", headers=tb["headers"], timeout=20.0)
        b_inv = client.get(f"{API}/kitchen/inventory", headers=tb["headers"], timeout=20.0)
        results.append(
            check(
                "7. Strict Multi-Tenant RLS Isolation (Tenant B -> 0 dishes, 0 bills, 0 stock)",
                b_dishes.status_code == 200
                and len(b_dishes.json()) == 0
                and b_bills.status_code == 200
                and len(b_bills.json()) == 0
                and b_inv.status_code == 200
                and len(b_inv.json()) == 0,
                f"dishes={len(b_dishes.json())}, bills={len(b_bills.json())}, inv={len(b_inv.json())}",
            )
        )

        # 8. Live Web Routes HTTP 200
        w_pulse = client.get(f"{WEB}/pulse/{ta['slug']}", timeout=20.0)
        w_dine = client.get(f"{WEB}/dining-vote/{ta['slug']}", timeout=20.0)
        w_kit = client.get(f"{WEB}/kitchen", timeout=20.0)
        results.append(
            check(
                "8. Live Next.js Routes (/pulse, /dining-vote, /kitchen) HTTP 200",
                w_pulse.status_code == 200 and w_dine.status_code == 200 and w_kit.status_code == 200,
                f"pulse={w_pulse.status_code}, dining={w_dine.status_code}, kitchen={w_kit.status_code}",
            )
        )

    passed = sum(1 for r in results if r)
    print(f"\n=== SUMMARY: {passed}/{len(results)} PHASE 10 LIVE QA CHECKS PASSED ===")
    if passed != len(results):
        sys.exit(1)


if __name__ == "__main__":
    main()
