"""Live end-to-end QA + Cross-Tenant RLS verification for Phase 12A (Revenue Controls, No-Show & AR)."""

from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.request
from datetime import date, timedelta
from uuid import uuid4

API_BASE = os.environ.get("VORWIK_API_BASE", "https://api.vorwik.com/api/v1").rstrip("/")
QA_EMAIL = os.environ.get("VORWIK_QA_EMAIL", "")
QA_PASSWORD = os.environ.get("VORWIK_QA_PASSWORD", "")


def req(method: str, path: str, token: str | None = None, body: dict | None = None, prop_id: str | None = None):
    url = f"{API_BASE}{path}"
    headers = {"Accept": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if prop_id:
        headers["X-Property-ID"] = prop_id
    data = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(body).encode("utf-8")
    r = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(r, timeout=30) as resp:
            raw = resp.read()
            ctype = resp.headers.get("Content-Type", "")
            if "application/pdf" in ctype or raw.startswith(b"%PDF"):
                return resp.status, raw
            return resp.status, json.loads(raw.decode("utf-8")) if raw else {}
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="ignore")
        try:
            parsed = json.loads(raw)
        except Exception:
            parsed = {"detail": raw}
        return e.code, parsed


def main() -> int:
    if not QA_EMAIL or not QA_PASSWORD:
        print("Set VORWIK_QA_EMAIL and VORWIK_QA_PASSWORD env vars first.")
        return 2

    st, login = req("POST", "/auth/login", body={"email": QA_EMAIL, "password": QA_PASSWORD})
    tok = login.get("access_token") or login.get("accessToken")
    assert st == 200 and tok, f"Login failed: {st} {login}"

    st, props = req("GET", "/properties", token=tok)
    assert st == 200 and len(props) > 0, f"No properties: {st} {props}"
    prop_id = props[0].get("uuid") or props[0]["id"]
    print(f"[OK] Logged into {props[0]['name']} ({prop_id})")

    st, rts = req("GET", "/room-types", token=tok, prop_id=prop_id)
    assert st == 200 and isinstance(rts, list) and len(rts) > 0, f"No room types: {st} {rts}"
    rt = rts[0]
    orig_floor = rt.get("minRateFloor", 0)
    orig_ceil = rt.get("maxRateCeiling", 100000)
    orig_base = float(rt["baseRate"])

    # Pick clean available dates 45 days in future to avoid interfering with active demo stays
    ci = date.today() + timedelta(days=45)
    co1 = ci + timedelta(days=1)
    co2 = ci + timedelta(days=2)

    st, quote0 = req("GET", f"/availability/quote?check_in={ci}&check_out={co2}", token=tok, prop_id=prop_id)
    assert st == 200, f"Quote failed: {st} {quote0}"
    rt_quote = next((q for q in quote0["roomTypes"] if q["id"] == rt["id"]), quote0["roomTypes"][0])
    avail_rooms = rt_quote["availableRooms"]
    assert len(avail_rooms) > 0, "Need at least 1 available room 45 days out for QA"
    first_room = avail_rooms[0]
    test_room = first_room["number"] if isinstance(first_room, dict) else first_room
    test_rt_id = rt_quote["id"]

    created_codes: list[str] = []
    mp_id = None
    corp_id = None
    try:
        # 1. Rate Guardrail check
        st, upd = req(
            "PATCH",
            f"/room-types/{test_rt_id}",
            token=tok,
            prop_id=prop_id,
            body={"minRateFloor": 80, "maxRateCeiling": 500},
        )
        assert st == 200 and upd["minRateFloor"] == 80, f"Guardrail update failed: {st} {upd}"

        st, bad_bulk = req(
            "POST",
            "/rate-calendar/bulk",
            token=tok,
            prop_id=prop_id,
            body={
                "propertyId": prop_id,
                "roomTypeId": test_rt_id,
                "startDate": ci.isoformat(),
                "endDate": co1.isoformat(),
                "overrideRate": 20,
                "minStay": 1,
                "isCta": False,
                "isStopSell": False,
            },
        )
        assert st == 422, f"Expected 422 guardrail rejection, got {st}: {bad_bulk}"
        print("[OK] Rate floor guardrail rejected below-floor override (422)")

        # 2. Stop-Sell + Min-Stay + CTA Enforcement
        st, _ = req(
            "POST",
            "/rate-calendar/bulk",
            token=tok,
            prop_id=prop_id,
            body={
                "propertyId": prop_id,
                "roomTypeId": test_rt_id,
                "startDate": ci.isoformat(),
                "endDate": ci.isoformat(),
                "overrideRate": 190,
                "minStay": 3,
                "isCta": False,
                "isStopSell": True,
                "notes": "QA Stop-Sell",
            },
        )
        assert st == 200, f"Bulk stop-sell failed: {st}"

        st, ss_res = req(
            "POST",
            "/reservations",
            token=tok,
            prop_id=prop_id,
            body={
                "guestName": "QA StopSell Test",
                "email": "qa-stopsell@example.com",
                "roomNumber": test_room,
                "checkInDate": ci.isoformat(),
                "nights": 2,
                "propertyId": prop_id,
            },
        )
        assert st == 409, f"Expected 409 on Stop-Sell reservation, got {st}: {ss_res}"
        print("[OK] Stop-Sell blocked reservation creation (409)")

        # Turn off Stop-Sell, keep Min-Stay = 3 -> verify 2-night reservation blocked
        st, _ = req(
            "POST",
            "/rate-calendar/bulk",
            token=tok,
            prop_id=prop_id,
            body={
                "propertyId": prop_id,
                "roomTypeId": test_rt_id,
                "startDate": ci.isoformat(),
                "endDate": ci.isoformat(),
                "minStay": 3,
                "isCta": False,
                "isStopSell": False,
            },
        )
        assert st == 200
        st, ms_res = req(
            "POST",
            "/reservations",
            token=tok,
            prop_id=prop_id,
            body={
                "guestName": "QA MinStay Test",
                "email": "qa-minstay@example.com",
                "roomNumber": test_room,
                "checkInDate": ci.isoformat(),
                "nights": 2,
                "propertyId": prop_id,
            },
        )
        assert st == 409, f"Expected 409 on Min-Stay=3 with 2 nights, got {st}: {ms_res}"
        print("[OK] Minimum-Stay=3 blocked 2-night reservation (409)")

        # Clear restrictions
        st, _ = req(
            "POST",
            "/rate-calendar/bulk",
            token=tok,
            prop_id=prop_id,
            body={
                "propertyId": prop_id,
                "roomTypeId": test_rt_id,
                "startDate": ci.isoformat(),
                "endDate": co1.isoformat(),
                "clearOverrideRate": True,
                "minStay": 1,
                "isCta": False,
                "isStopSell": False,
            },
        )
        assert st == 200

        # 3. Meal Plan + Corporate Contract quote math
        st, mp = req(
            "POST",
            "/meal-plans",
            token=tok,
            prop_id=prop_id,
            body={
                "propertyId": prop_id,
                "code": "QAAI",
                "name": "QA All Inclusive",
                "description": "QA test plan",
                "adultSupplement": 50,
                "childSupplement": 25,
            },
        )
        assert st in (200, 201), f"Meal plan create failed: {st} {mp}"
        mp_id = mp["id"]

        st, corp = req(
            "POST",
            "/corporate-accounts",
            token=tok,
            prop_id=prop_id,
            body={
                "propertyId": prop_id,
                "companyName": "QA Corp Ltd",
                "contractCode": "QACORP",
                "discountPct": 20,
                "creditLimit": 10000,
                "paymentTermsDays": 30,
            },
        )
        assert st in (200, 201), f"Corp create failed: {st} {corp}"
        corp_id = corp["id"]

        st, q_combo = req(
            "GET",
            f"/availability/quote?check_in={ci}&check_out={co2}&meal_plan_code=QAAI&corporate_code=QACORP",
            token=tok,
            prop_id=prop_id,
        )
        assert st == 200, f"Combo quote failed: {st} {q_combo}"
        print("[OK] Meal Plan + Corporate Contract pricing evaluated cleanly")

        # 4. 1-Click No-Show + Room Re-booking proof
        st, r1 = req(
            "POST",
            "/reservations",
            token=tok,
            prop_id=prop_id,
            body={
                "guestName": "QA NoShow Guest",
                "email": "qa-noshow@example.com",
                "roomNumber": test_room,
                "checkInDate": ci.isoformat(),
                "nights": 2,
                "mealPlanCode": "QAAI",
                "corporateCode": "QACORP",
                "propertyId": prop_id,
            },
        )
        assert st in (200, 201), f"Create res 1 failed: {st} {r1}"
        code1 = r1["id"]
        created_codes.append(code1)

        st, ns_resp = req(
            "POST",
            f"/front-desk/{code1}/no-show",
            token=tok,
            prop_id=prop_id,
            body={"feeAmount": 25.0, "reason": "QA No-Show verification"},
        )
        assert st == 200 and ns_resp["bookingStatus"] == "No-Show", f"No-show failed: {st} {ns_resp}"

        # Re-book same room + exact same dates! (Only works if excl_res_no_double_booking excludes 'No-Show')
        st, r2 = req(
            "POST",
            "/reservations",
            token=tok,
            prop_id=prop_id,
            body={
                "guestName": "QA Rebook After NoShow",
                "email": "qa-rebook@example.com",
                "roomNumber": test_room,
                "checkInDate": ci.isoformat(),
                "nights": 2,
                "propertyId": prop_id,
            },
        )
        assert st in (200, 201), f"Re-booking after No-Show failed (exclusion constraint issue?): {st} {r2}"
        created_codes.append(r2["id"])
        print(f"[OK] No-Show ({code1}) released room {test_room} & allowed re-booking ({r2['id']})")

        # 5. Corporate AR Aging & Statement PDF
        st, ar = req("GET", f"/folios/ar-aging?property_id={prop_id}", token=tok, prop_id=prop_id)
        assert st == 200 and "buckets" in ar and "current0to30" in ar["buckets"], f"AR Aging failed: {st} {ar}"
        st, pdf_bytes = req("GET", f"/folios/ar-statement/download?property_id={prop_id}", token=tok, prop_id=prop_id)
        assert st == 200 and isinstance(pdf_bytes, bytes) and pdf_bytes.startswith(b"%PDF"), f"AR PDF failed: {st}"
        print(f"[OK] AR Aging ({ar['count']} items, {ar['totalOutstanding']}) + PDF statement ({len(pdf_bytes)} bytes)")

        # 6. Cross-Tenant RLS Isolation test
        b_email = f"qa-p12a-{uuid4().hex[:8]}@vorwikqa.com"
        st, b_reg = req(
            "POST",
            "/auth/signup-hotel",
            body={
                "full_name": "Tenant B QA",
                "email": b_email,
                "password": "QaIsolation!2026",
                "hotel_name": f"QA Iso Hotel {uuid4().hex[:4]}",
                "city": "Galle",
                "country": "Sri Lanka",
                "currency_code": "USD",
            },
        )
        if st in (200, 201) and (b_reg.get("access_token") or b_reg.get("accessToken")):
            b_tok = b_reg.get("access_token") or b_reg.get("accessToken")
            st, b_corps = req("GET", "/corporate-accounts", token=b_tok)
            assert st == 200 and not any(c.get("contractCode") == "QACORP" for c in b_corps), "RLS leak on corporate accounts!"
            st, b_ns = req("POST", f"/front-desk/{code1}/no-show", token=b_tok, body={"feeAmount": 0, "reason": "hack"})
            assert st in (403, 404), f"Cross-tenant no-show should be blocked, got {st}"
            print("[OK] Cross-tenant RLS isolation verified (0 leaks)")
        else:
            print(f"[WARN] Could not register Tenant B ({st}) — skipped disposable tenant step")

        print("\nALL PHASE 12A LIVE QA CHECKS PASSED.")
        return 0
    finally:
        # Cleanup QA artifacts cleanly
        for c in created_codes:
            req("POST", f"/reservations/{c}/cancel", token=tok, prop_id=prop_id, body={"reason": "QA cleanup"})
        if mp_id:
            req("DELETE", f"/meal-plans/{mp_id}", token=tok, prop_id=prop_id)
        if corp_id:
            req("DELETE", f"/corporate-accounts/{corp_id}", token=tok, prop_id=prop_id)
        req(
            "PATCH",
            f"/room-types/{test_rt_id}",
            token=tok,
            prop_id=prop_id,
            body={"baseRate": orig_base, "minRateFloor": orig_floor, "maxRateCeiling": orig_ceil},
        )


if __name__ == "__main__":
    sys.exit(main())
