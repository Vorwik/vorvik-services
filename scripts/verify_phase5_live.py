"""Live Commercial Phase 5 Two-Way OTA iCal Sync, Collision Alert, SSRF & Channex Webhook QA Suite."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import secrets
import sys
from datetime import date, timedelta

import httpx

API = "https://api.vorwik.com/api/v1"
WEB = "https://vorwik.com"


async def _create_hotel(c: httpx.AsyncClient, label: str, suffix: str) -> tuple[dict, str, str]:
    sg = await c.post(
        f"{API}/auth/signup-hotel",
        json={
            "full_name": f"Phase5 {label} GM",
            "email": f"p5-{label.lower()}-{suffix}@qa-hotel.com",
            "password": "StrongPassword123!",
            "hotel_name": f"P5 {label} Resort {suffix}",
            "city": "Colombo",
            "country": "Sri Lanka",
            "currency_code": "USD",
            "tax_mode": "exclusive",
            "tax_rate_pct": 10.0,
        },
    )
    assert sg.status_code == 201, sg.text
    hdr = {"Authorization": f"Bearer {sg.json()['access_token']}"}
    slug = (await c.get(f"{API}/properties", headers=hdr)).json()[0]["slug"]
    rt = await c.post(f"{API}/room-types", headers=hdr, json={"code": "STD", "name": "Standard King", "baseRate": 150.0})
    assert rt.status_code == 201, rt.text
    rt_id = rt.json()["id"]
    bk = await c.post(
        f"{API}/rooms/bulk",
        headers=hdr,
        json={"roomTypeId": rt_id, "floor": 1, "startNumber": 101, "count": 1, "prefix": "RM "},
    )
    assert bk.status_code == 201, bk.text
    return hdr, slug, rt_id


async def main() -> None:
    async with httpx.AsyncClient(timeout=30.0, follow_redirects=True) as c:
        suffix = secrets.token_hex(4)

        # 1. Provision Hotel A (acting as External OTA Calendar) + Hotel B (Target VORWIK Hotel)
        hdr_a, slug_a, _ = await _create_hotel(c, "ExternalOTA", suffix)
        hdr_b, slug_b, rt_b = await _create_hotel(c, "BoutiqueHotel", suffix)

        ci = date.today() + timedelta(days=12)
        co = ci + timedelta(days=3)

        # Create a real reservation on Hotel A RM 101 (with guest PII we must verify is NEVER leaked in .ics!)
        res_a = await c.post(
            f"{API}/reservations",
            headers=hdr_a,
            json={
                "guestName": "TopSecret VIP Guest",
                "email": "secret-vip@private.com",
                "roomNumber": "RM 101",
                "checkInDate": ci.isoformat(),
                "checkOutDate": co.isoformat(),
            },
        )
        assert res_a.status_code == 201, res_a.text
        print(f"[PASS] 1. Provisioned Hotel A ({slug_a}) & Hotel B ({slug_b}) with active stay on RM 101")

        # 2. Create iCal Export Feed on Hotel A and verify valid RFC 5545 with ZERO Guest PII
        ch_a = await c.post(
            f"{API}/channels",
            headers=hdr_a,
            json={"roomNumber": "RM 101", "channelName": "booking_com", "label": "Hotel A Export Feed"},
        )
        assert ch_a.status_code == 201, ch_a.text
        export_url_a = ch_a.json()["exportUrl"]

        ics_resp = await c.get(export_url_a)
        assert ics_resp.status_code == 200 and "text/calendar" in ics_resp.headers.get("content-type", ""), ics_resp.text
        ics_body = ics_resp.text
        assert "BEGIN:VCALENDAR" in ics_body and f"DTSTART;VALUE=DATE:{ci.strftime('%Y%m%d')}" in ics_body, ics_body
        assert "TopSecret" not in ics_body and "secret-vip@private.com" not in ics_body, "Guest PII leaked into public .ics!"
        print(f"[PASS] 2. Public RFC 5545 .ics export verified ({len(ics_body)} bytes, ZERO guest PII)")

        # 3. SSRF Protection: Reject localhost / AWS metadata / private IPs cleanly (422)
        for bad_url in ("http://127.0.0.1:8000/cal.ics", "http://169.254.169.254/latest/meta-data/"):
            bad = await c.post(
                f"{API}/channels",
                headers=hdr_b,
                json={"roomNumber": "RM 101", "channelName": "custom", "importUrl": bad_url},
            )
            assert bad.status_code == 422, f"SSRF check failed for {bad_url}: {bad.status_code}"
        print("[PASS] 3. SSRF guard cleanly rejected localhost & cloud metadata URLs (422)")

        # 4. Live Two-Way Round-Trip Sync: Connect Hotel B RM 101 to Hotel A's live .ics URL & Sync Now!
        ch_b = await c.post(
            f"{API}/channels",
            headers=hdr_b,
            json={"roomNumber": "RM 101", "channelName": "airbnb", "importUrl": export_url_a},
        )
        assert ch_b.status_code == 201, ch_b.text
        conn_b_id = ch_b.json()["id"]

        sync_r = await c.post(f"{API}/channels/{conn_b_id}/sync", headers=hdr_b)
        assert sync_r.status_code == 200, sync_r.text
        sd = sync_r.json()
        assert sd["status"] == "Synced" and sd["importedEvents"] == 1 and len(sd["collisions"]) == 0, sd
        print("[PASS] 4. Live Two-Way iCal Sync imported external stay into Hotel B RM 101")

        # 5. Verify Imported ICAL Block immediately blocks BOTH Tape Chart AND Public /book/[slug] AND Staff Booking!
        av_b = await c.get(
            f"{API}/public/hotels/{slug_b}/availability",
            params={"check_in": ci.isoformat(), "check_out": co.isoformat(), "adults": 2},
        )
        assert av_b.status_code == 200 and av_b.json()["roomTypes"][0]["availableCount"] == 0, av_b.text

        blk_try = await c.post(
            f"{API}/reservations",
            headers=hdr_b,
            json={
                "guestName": "Overlap Attempt",
                "email": "overlap@test.com",
                "roomNumber": "RM 101",
                "checkInDate": ci.isoformat(),
                "checkOutDate": co.isoformat(),
            },
        )
        assert blk_try.status_code == 409, f"Expected 409 against ICAL block, got {blk_try.status_code}"
        print("[PASS] 5. Imported ICAL block immediately sold out /book/[slug] (avail=0) & blocked double-booking (409)")

        # 6. Collision Detection Test: Book Hotel B RM 101 on another date, then also book Hotel A on same date & re-sync!
        ci_col = ci + timedelta(days=10)
        co_col = ci_col + timedelta(days=2)
        assert (
            await c.post(
                f"{API}/reservations",
                headers=hdr_b,
                json={"guestName": "Direct Hotel B Guest", "email": "b@test.com", "roomNumber": "RM 101", "checkInDate": ci_col.isoformat(), "checkOutDate": co_col.isoformat()},
            )
        ).status_code == 201
        assert (
            await c.post(
                f"{API}/reservations",
                headers=hdr_a,
                json={"guestName": "Airbnb Overlap", "email": "a@test.com", "roomNumber": "RM 101", "checkInDate": ci_col.isoformat(), "checkOutDate": co_col.isoformat()},
            )
        ).status_code == 201

        sync_col = await c.post(f"{API}/channels/{conn_b_id}/sync", headers=hdr_b)
        assert sync_col.status_code == 200, sync_col.text
        sc = sync_col.json()
        assert sc["status"] == "Collision" and len(sc["collisions"]) == 1, sc
        print(f"[PASS] 6. Collision detection triggered accurately ({sc['collisions'][0]['vorwikReservationCode']})")

        # 7. Channex / Direct OTA API HMAC Webhook Receiver Test (Block + Cancel + Invalid Sig 401)
        ci_wh = ci + timedelta(days=20)
        co_wh = ci_wh + timedelta(days=2)
        wh_body = json.dumps(
            {
                "provider": "channex",
                "propertySlug": slug_b,
                "externalBookingId": f"CHX-{suffix}",
                "action": "block",
                "roomNumber": "RM 101",
                "checkInDate": ci_wh.isoformat(),
                "checkOutDate": co_wh.isoformat(),
                "guestName": "Channex API Guest",
            }
        ).encode("utf-8")
        bad_wh = await c.post(f"{API}/webhooks/ota", content=wh_body, headers={"Content-Type": "application/json", "X-Vorvik-OTA-Signature": "deadbeef"})
        assert bad_wh.status_code == 401, bad_wh.text

        sig = hmac.new(b"vorvik-ota-webhook-dev", wh_body, hashlib.sha256).hexdigest()
        ok_wh = await c.post(f"{API}/webhooks/ota", content=wh_body, headers={"Content-Type": "application/json", "X-Vorvik-OTA-Signature": sig})
        assert ok_wh.status_code == 200 and ok_wh.json()["action"] == "blocked", ok_wh.text
        print("[PASS] 7. Channex-ready HMAC OTA webhook verified (bad sig -> 401, valid sig -> 200 blocked)")

        # 8. Disconnect Channel cleans up imported ICAL blocks automatically
        del_r = await c.delete(f"{API}/channels/{conn_b_id}", headers=hdr_b)
        assert del_r.status_code == 200, del_r.text
        av_after = await c.get(
            f"{API}/public/hotels/{slug_b}/availability",
            params={"check_in": ci.isoformat(), "check_out": co.isoformat(), "adults": 2},
        )
        assert av_after.status_code == 200 and av_after.json()["roomTypes"][0]["availableCount"] == 1, av_after.text
        print("[PASS] 8. Disconnecting OTA channel cleanly purged imported ICAL blocks (room sellable again)")

        # 9. Frontend Live Settings & Tape Chart Routes
        for route in ("/settings", "/tape-chart"):
            wr = await c.get(f"{WEB}{route}")
            assert wr.status_code == 200, f"Frontend {route} returned {wr.status_code}"
        print("[PASS] 9. Frontend Phase 5 routes (/settings, /tape-chart) -> HTTP 200")
        print("\nALL 9 PHASE 5 LIVE OTA iCAL SYNC, COLLISION, WEBHOOK & FRONTEND GATES PASSED!")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        sys.exit(1)
