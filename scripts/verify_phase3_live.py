"""Live Commercial Phase 3 Accounting, Split Folio, Idempotent Night Audit, Cash Shift & CSV QA Suite."""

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
        # 1. Create fresh commercial hotel (LKR, 10% exclusive tax) + 2 rooms + booking + check-in
        signup = await c.post(
            f"{API}/auth/signup-hotel",
            json={
                "full_name": "Phase3 QA GM",
                "email": f"p3-gm-{suffix}@qa-hotel.com",
                "password": "StrongPassword123!",
                "hotel_name": f"Ceylon Grand QA {suffix}",
                "legal_name": f"Ceylon Grand Hospitality Pvt Ltd {suffix}",
                "tax_id": "VAT-99887766",
                "address": "42 Galle Face, Colombo",
                "city": "Colombo",
                "country": "Sri Lanka",
                "currency_code": "LKR",
                "tax_mode": "exclusive",
                "tax_rate_pct": 10.0,
            },
        )
        assert signup.status_code == 201, signup.text
        hdr = {"Authorization": f"Bearer {signup.json()['access_token']}"}

        rt = await c.post(f"{API}/room-types", headers=hdr, json={"code": "DLX", "name": "Deluxe", "baseRate": 100.0})
        assert rt.status_code == 201, rt.text
        rt_id = rt.json()["id"]

        bulk = await c.post(
            f"{API}/rooms/bulk",
            headers=hdr,
            json={"roomTypeId": rt_id, "floor": 1, "startNumber": 101, "count": 2, "prefix": "RM "},
        )
        assert bulk.status_code == 201, bulk.text

        today = date.today()
        bk = await c.post(
            f"{API}/reservations",
            headers=hdr,
            json={
                "guestName": "Kavindu Perera",
                "email": f"kavindu-{suffix}@test.com",
                "roomNumber": "RM 101",
                "checkInDate": today.isoformat(),
                "checkOutDate": (today + timedelta(days=2)).isoformat(),
            },
        )
        assert bk.status_code == 201, bk.text
        res_code = bk.json()["id"]

        # Check in guest into RM 101 so Night Audit has an In-House room
        ci = await c.post(
            f"{API}/front-desk/{res_code}/check-in",
            headers=hdr,
            json={"guestIdType": "passport", "guestIdNumber": "N998811", "guestNationality": "Sri Lankan"},
        )
        assert ci.status_code == 200, ci.text

        # Second booking left unarrived to test Night Audit No-Show handling
        bk2 = await c.post(
            f"{API}/reservations",
            headers=hdr,
            json={
                "guestName": "NoShow Guest",
                "email": f"noshow-{suffix}@test.com",
                "roomNumber": "RM 102",
                "checkInDate": today.isoformat(),
                "checkOutDate": (today + timedelta(days=1)).isoformat(),
            },
        )
        assert bk2.status_code == 201, bk2.text
        noshow_code = bk2.json()["id"]
        print(f"[PASS] 1. Fresh hotel + In-House ({res_code}) + Unarrived ({noshow_code}) ready")

        # 2. Open Cash Shift Drawer (opening cash = 500.00)
        sh = await c.post(f"{API}/shifts/open", headers=hdr, json={"openingCash": 500.0})
        assert sh.status_code == 201, sh.text
        shift_code = sh.json()["id"]
        # Second open shift must be blocked (409)
        sh_dup = await c.post(f"{API}/shifts/open", headers=hdr, json={"openingCash": 100.0})
        assert sh_dup.status_code == 409, f"Expected 409 for duplicate open shift, got {sh_dup.status_code}"
        print(f"[PASS] 2. Opened Cash Shift ({shift_code}) & verified single-open-shift lock (409)")

        # 3. Fetch Auto-Created Folio + Post Minibar Charge (W1) & Corporate Dinner (W2) + Split Transfer + Void
        folios = (await c.get(f"{API}/folios", headers=hdr)).json()
        folio = next(f for f in folios if f["reservationId"] == res_code)
        fcode = folio["id"]

        ch_mb = await c.post(
            f"{API}/folios/{fcode}/charges",
            headers=hdr,
            json={"category": "minibar", "description": "Minibar Drinks", "quantity": 2, "unitPrice": 25.0, "windowNo": 1, "applyTax": True},
        )
        assert ch_mb.status_code == 201, ch_mb.text
        # 2 * 25 = 50 + 10% tax = 55.00
        assert ch_mb.json()["amount"] == 55.0, ch_mb.json()

        ch_err = await c.post(
            f"{API}/folios/{fcode}/charges",
            headers=hdr,
            json={"category": "spa", "description": "Wrong Spa Charge", "quantity": 1, "unitPrice": 80.0, "windowNo": 1, "applyTax": False},
        )
        assert ch_err.status_code == 201, ch_err.text
        err_item_id = ch_err.json()["itemId"]

        # Audited void removes Wrong Spa Charge from balance while preserving row
        vd = await c.post(
            f"{API}/folios/{fcode}/charges/{err_item_id}/void",
            headers=hdr,
            json={"reason": "Posted to wrong room"},
        )
        assert vd.status_code == 200, vd.text

        # Split transfer: move first room charge to Window 2 (Corporate)
        folios2 = (await c.get(f"{API}/folios", headers=hdr)).json()
        f2 = next(f for f in folios2 if f["id"] == fcode)
        room_item_id = f2["charges"][0]["id"]
        tr = await c.post(
            f"{API}/folios/{fcode}/charges/{room_item_id}/transfer",
            headers=hdr,
            json={"windowNo": 2},
        )
        assert tr.status_code == 200 and tr.json()["window2Balance"] > 0, tr.text
        print("[PASS] 3. Posted Minibar (+10% tax), Audited Void, and Split Folio Transfer (W1 -> W2)")

        # 4. Idempotent Payment (Cash -> W1, Bank Transfer -> W2) + Replay Check
        idem_key = f"pay-{suffix}-1"
        p1 = await c.post(
            f"{API}/folios/{fcode}/payments",
            headers={**hdr, "Idempotency-Key": idem_key},
            json={"amount": 55.0, "method": "Cash", "referenceNo": "RCPT-001", "windowNo": 1},
        )
        assert p1.status_code == 200, p1.text
        # Replay identical Idempotency-Key -> must return identical paymentId without double-deducting!
        p1_replay = await c.post(
            f"{API}/folios/{fcode}/payments",
            headers={**hdr, "Idempotency-Key": idem_key},
            json={"amount": 55.0, "method": "Cash", "referenceNo": "RCPT-001", "windowNo": 1},
        )
        assert p1_replay.status_code == 200 and p1_replay.json()["paymentId"] == p1.json()["paymentId"], p1_replay.text

        p2 = await c.post(
            f"{API}/folios/{fcode}/payments",
            headers=hdr,
            json={"amount": 100.0, "method": "Bank Transfer", "referenceNo": "WIRE-8891", "windowNo": 2},
        )
        assert p2.status_code == 200, p2.text
        print("[PASS] 4. Idempotent Cash + Bank Transfer payments recorded & linked to Open Shift")

        # 5. Legal Multi-Currency Tax Invoice PDF download (Full + Window 1 + Window 2)
        for win in ("all", "1", "2"):
            pdf_r = await c.get(f"{API}/folios/{fcode}/invoice/download?window={win}", headers=hdr)
            assert pdf_r.status_code == 200 and pdf_r.content.startswith(b"%PDF-"), f"Invalid PDF for window {win}"
        print("[PASS] 5. Legal Tax Invoice PDFs verified valid (%PDF-) for Full, Window 1 (Guest), and Window 2 (Corporate)")

        # 6. Close Cash Shift Drawer & Verify Exact Cash Reconciliation + Variance
        cl = await c.post(
            f"{API}/shifts/{shift_code}/close",
            headers=hdr,
            json={"actualCash": 555.0, "handoverNotes": "Exact cash match (500 opening + 55 cash)"},
        )
        assert cl.status_code == 200, cl.text
        cld = cl.json()
        assert cld["expectedCash"] == 555.0 and cld["variance"] == 0.0 and cld["bankTransferCollected"] == 100.0, cld
        print(f"[PASS] 6. Shift {shift_code} reconciled: Expected LKR 555.00, Actual 555.00, Variance 0.00, Bank 100.00")

        # 7. One-Click Night Audit + Concurrent Idempotency Check (No Double Posting!)
        prev = await c.get(f"{API}/night-audit/preview", headers=hdr)
        assert prev.status_code == 200 and prev.json()["inHouseCount"] == 1, prev.text

        async def _run_na():
            return await c.post(
                f"{API}/night-audit/run",
                headers=hdr,
                json={"noShowCodes": [noshow_code], "chargeNoShowPenalty": True, "postNightlyRoomCharges": True},
            )

        na_results = await asyncio.gather(_run_na(), _run_na(), _run_na())
        na_ok = [r for r in na_results if r.status_code == 200]
        na_conflict = [r for r in na_results if r.status_code == 409]
        assert len(na_ok) == 1 and len(na_conflict) == 2, (
            f"Night Audit idempotency failed! statuses={[r.status_code for r in na_results]}"
        )
        fr = na_ok[0].json()["flashReport"]
        assert fr["roomsPosted"] == 1 and fr["noShowsMarked"] == 1, fr
        print(f"[PASS] 7. 3x Concurrent Night Audit Stress Test: strictly 1 succeeded (roomsPosted=1, noShows=1), 2 blocked (409)")

        # 8. Live SQL KPIs + All 4 Accountant/Safety CSV Exports
        kpi = await c.get(f"{API}/analytics/summary", headers=hdr)
        assert kpi.status_code == 200 and kpi.json()["currencyCode"] == "LKR", kpi.text

        for exp in ("arrivals.csv", "in-house.csv", "revenue-ledger.csv", "tax-summary.csv"):
            er = await c.get(f"{API}/exports/{exp}", headers=hdr)
            assert er.status_code == 200 and "text/csv" in er.headers.get("content-type", ""), f"CSV {exp} failed: {er.status_code}"
        print("[PASS] 8. Live SQL Analytics (LKR) + All 4 CSV Exports (Arrivals, In-House Police Register, Revenue Ledger, Tax Summary)")

        # 9. Frontend Phase 3 Routes Live on vorwik.com
        for route in ("/billing", "/night-audit", "/analytics"):
            wr = await c.get(f"{WEB}{route}")
            assert wr.status_code == 200, f"Frontend {route} returned {wr.status_code}"
        print("[PASS] 9. Frontend Phase 3 routes (/billing, /night-audit, /analytics) -> HTTP 200")
        print("\nALL 9 PHASE 3 LIVE COMMERCIAL ACCOUNTING, NIGHT AUDIT & EXPORT GATES PASSED!")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        sys.exit(1)
