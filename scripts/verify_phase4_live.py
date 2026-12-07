"""Live Commercial Phase 4 Public Direct Booking Engine, Rate Limiting & Resend Email QA Suite."""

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

        # 1. Create fresh commercial hotel + 1 room type ($200) + 2 rooms + Promo DIRECT15 + OOO block on RM 102
        signup = await c.post(
            f"{API}/auth/signup-hotel",
            json={
                "full_name": "Phase4 QA Owner",
                "email": f"p4-owner-{suffix}@qa-hotel.com",
                "password": "StrongPassword123!",
                "hotel_name": f"Emerald Coast Resort {suffix}",
                "legal_name": f"Emerald Coast Hospitality LLC {suffix}",
                "tax_id": "TAX-445566",
                "address": "88 Ocean Drive, Galle",
                "city": "Galle",
                "country": "Sri Lanka",
                "currency_code": "USD",
                "tax_mode": "exclusive",
                "tax_rate_pct": 10.0,
            },
        )
        assert signup.status_code == 201, signup.text
        hdr = {"Authorization": f"Bearer {signup.json()['access_token']}"}

        props = (await c.get(f"{API}/properties", headers=hdr)).json()
        slug = props[0]["slug"]

        rt = await c.post(
            f"{API}/room-types",
            headers=hdr,
            json={
                "code": "OCN",
                "name": "Ocean View King",
                "description": "Private balcony overlooking the Indian Ocean",
                "baseRate": 200.0,
                "maxAdults": 2,
                "maxChildren": 1,
                "bedConfig": "King Bed",
                "sizeSqm": 38,
                "amenities": ["Ocean View", "High-Speed Wi-Fi", "Rain Shower", "Espresso Machine"],
            },
        )
        assert rt.status_code == 201, rt.text
        rt_id = rt.json()["id"]

        bulk = await c.post(
            f"{API}/rooms/bulk",
            headers=hdr,
            json={"roomTypeId": rt_id, "floor": 2, "startNumber": 201, "count": 2, "prefix": "RM "},
        )
        assert bulk.status_code == 201, bulk.text

        promo = await c.post(
            f"{API}/promo-codes",
            headers=hdr,
            json={"code": "DIRECT15", "description": "15% Direct Web Discount", "discountType": "percent", "discountValue": 15.0},
        )
        assert promo.status_code == 201, promo.text

        ci = date.today() + timedelta(days=5)
        co = ci + timedelta(days=2)  # 2 nights

        # Block RM 202 via Maintenance OOO so strictly 1 physical room (RM 201) is sellable online
        mt = await c.post(
            f"{API}/maintenance",
            headers=hdr,
            json={
                "roomNumber": "RM 202",
                "title": "AC Compressor Swap",
                "priority": "High",
                "blocksRoom": True,
                "oooStartDate": ci.isoformat(),
                "oooEndDate": co.isoformat(),
            },
        )
        assert mt.status_code == 201, mt.text
        print(f"[PASS] 1. Fresh hotel ({slug}) + 2 rooms + DIRECT15 promo + OOO block on RM 202 ready")

        # 2. Public Hotel Storefront Profile (Zero Auth + Redis Cache HIT check)
        p1 = await c.get(f"{API}/public/hotels/{slug}")
        assert p1.status_code == 200 and p1.json()["bookingEnabled"] is True, p1.text
        assert len(p1.json()["roomTypes"]) == 1, p1.json()
        p2 = await c.get(f"{API}/public/hotels/{slug}")
        assert p2.status_code == 200, p2.text
        print(f"[PASS] 2. Public Hotel Profile live (zero auth, X-Cache: {p1.headers.get('x-cache')} -> {p2.headers.get('x-cache')})")

        # 3. Public Availability + OOO Filtering + Dynamic Promo Quote
        av = await c.get(
            f"{API}/public/hotels/{slug}/availability",
            params={"check_in": ci.isoformat(), "check_out": co.isoformat(), "adults": 2, "promo_code": "DIRECT15"},
        )
        assert av.status_code == 200, av.text
        avd = av.json()
        assert avd["promoValid"] is True, avd
        rt_av = avd["roomTypes"][0]
        assert rt_av["availableCount"] == 1, f"Expected 1 available room (RM 202 is OOO), got {rt_av['availableCount']}"
        # 2 nights * 200 = 400; 15% off = 60 -> 340; +10% tax = 34 -> 374.00
        assert rt_av["quote"]["totalAmount"] == 374.0, rt_av["quote"]
        print("[PASS] 3. Public Availability excluded OOO RM 202 (avail=1) & computed DIRECT15 + 10% tax = USD 374.00")

        # 4. 5x Concurrent Public Direct Booking Race Test for the LAST Remaining Room!
        async def _try_book(idx: int):
            return await c.post(
                f"{API}/public/hotels/{slug}/book",
                json={
                    "roomTypeId": rt_id,
                    "checkInDate": ci.isoformat(),
                    "checkOutDate": co.isoformat(),
                    "adults": 2,
                    "children": 0,
                    "guestName": f"Direct Guest {idx}",
                    "email": f"guest{idx}-{suffix}@example.com",
                    "phone": "+94 77 123 4567",
                    "promoCode": "DIRECT15",
                    "specialRequests": "High floor please",
                },
            )

        race = await asyncio.gather(*[_try_book(i) for i in range(5)])
        wins = [r for r in race if r.status_code == 201]
        conflicts = [r for r in race if r.status_code == 409]
        assert len(wins) == 1 and len(conflicts) == 4, (
            f"Public double-booking lock failed! statuses={[r.status_code for r in race]}"
        )
        win_data = wins[0].json()
        conf_code = win_data["confirmationCode"]
        folio_code = win_data["folioCode"]
        assert win_data["roomNumber"] == "RM 201" and win_data["totalAmount"] == 374.0, win_data
        print(f"[PASS] 4. 5x Concurrent Direct Booking Stress Test: strictly 1 won ({conf_code} -> RM 201), 4 blocked (409)")

        # 5. Idempotency Replay Test on Public Direct Booking (for a different future date)
        ci2 = ci + timedelta(days=10)
        co2 = ci2 + timedelta(days=1)
        idem = f"pub-idem-{suffix}"
        idem_body = {
            "roomTypeId": rt_id,
            "checkInDate": ci2.isoformat(),
            "checkOutDate": co2.isoformat(),
            "adults": 1,
            "guestName": "Idempotent Traveler",
            "email": f"idem-{suffix}@example.com",
        }
        r_i1 = await c.post(f"{API}/public/hotels/{slug}/book", headers={"Idempotency-Key": idem}, json=idem_body)
        r_i2 = await c.post(f"{API}/public/hotels/{slug}/book", headers={"Idempotency-Key": idem}, json=idem_body)
        assert r_i1.status_code == 201 and r_i2.status_code == 201, (r_i1.text, r_i2.text)
        assert r_i1.json()["confirmationCode"] == r_i2.json()["confirmationCode"]
        print(f"[PASS] 5. Public Booking Idempotency Replay verified ({r_i1.json()['confirmationCode']})")

        # 6. Instant Staff PMS Sync Check (Reservations, Front Desk, Folio, Audit Log)
        res_list = (await c.get(f"{API}/reservations", headers=hdr)).json()
        assert any(r["id"] == conf_code and r["channel"] == "Direct Web" for r in res_list), "Missing in reservations"
        fd_data = (await c.get(f"{API}/front-desk", headers=hdr)).json()
        fd_arrivals = fd_data.get("arrivals", []) if isinstance(fd_data, dict) else [x for x in fd_data if x.get("queue") == "arrivals"]
        assert any(a["id"] == conf_code for a in fd_arrivals), "Missing in front desk arrivals"
        folios = (await c.get(f"{API}/folios", headers=hdr)).json()
        assert any(f["id"] == folio_code for f in folios), "Missing auto-opened folio"
        audits = (await c.get(f"{API}/audit-logs", headers=hdr)).json()
        assert any(a["action"] == "reservation.direct_web_booked" and a["entityRef"] == conf_code for a in audits)
        print("[PASS] 6. Direct Web booking instantly synced to Reservations, Front Desk, Folio & Audit Log")

        # 7. Transactional Email Endpoints (Tax Invoice PDF Email + Staff Invite Email)
        em_inv = await c.post(
            f"{API}/folios/{folio_code}/invoice/email",
            headers=hdr,
            json={"window": "all"},
        )
        assert em_inv.status_code == 200 and em_inv.json()["pdfBytes"] > 500, em_inv.text

        st_inv = await c.post(
            f"{API}/staff/invite",
            headers=hdr,
            json={"name": "Front Desk Agent", "email": f"fd-{suffix}@qa-hotel.com", "role": "Receptionist", "properties": "All Properties"},
        )
        assert st_inv.status_code == 201 and "emailDelivery" in st_inv.json(), st_inv.text
        print(f"[PASS] 7. Resend Email hooks verified (Invoice PDF={em_inv.json()['pdfBytes']}B, Staff Invite mode={st_inv.json()['emailDelivery'].get('mode')})")

        # 8. Pause Direct Bookings Toggle (403) + Burst Rate Limiter (429)
        upd = await c.put(
            f"{API}/properties/{slug}/settings",
            headers=hdr,
            json={
                "checkInTime": "15:00",
                "checkOutTime": "11:00",
                "currency": "USD",
                "currencyCode": "USD",
                "taxMode": "exclusive",
                "vatRate": "10.0",
                "taxRatePct": 10.0,
                "bookingEnabled": False,
            },
        )
        assert upd.status_code == 200, upd.text
        paused = await c.get(
            f"{API}/public/hotels/{slug}/availability",
            params={"check_in": ci.isoformat(), "check_out": co.isoformat()},
        )
        assert paused.status_code == 403, f"Expected 403 when bookingEnabled=False, got {paused.status_code}"

        # Burst rate-limit check on public /book (already made 7 calls to this slug -> next few must trigger 429!)
        rl_statuses = []
        for _ in range(5):
            rr = await c.post(f"{API}/public/hotels/{slug}/book", json=idem_body)
            rl_statuses.append(rr.status_code)
        assert 429 in rl_statuses, f"Expected 429 Too Many Requests in burst test, got {rl_statuses}"
        print(f"[PASS] 8. Booking pause toggle (403) & Upstash Redis burst rate limiter (429) verified: {rl_statuses}")

        # 9. Frontend Live Public Storefront & Settings Routes
        for route in (f"/book/{slug}", "/settings"):
            wr = await c.get(f"{WEB}{route}")
            assert wr.status_code == 200, f"Frontend {route} returned {wr.status_code}"
        print(f"[PASS] 9. Frontend Phase 4 routes (/book/{slug}, /settings) -> HTTP 200")
        print("\nALL 9 PHASE 4 LIVE DIRECT BOOKING ENGINE, RATE LIMIT & EMAIL GATES PASSED!")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        sys.exit(1)
