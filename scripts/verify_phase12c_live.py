"""Live E2E & Cross-Tenant RLS verification for Phase 12C (Guest Merge, Companions, HK Photo+Amenities, Staff Roster)."""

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
        print("Set VORWIK_QA_EMAIL and VORWIK_QA_PASSWORD env vars.")
        return 2

    st, login = req("POST", "/auth/login", body={"email": QA_EMAIL, "password": QA_PASSWORD})
    tok = login.get("access_token") or login.get("accessToken")
    assert st == 200 and tok, f"Login failed: {st}"

    st, props = req("GET", "/properties", token=tok)
    assert st == 200 and len(props) > 0
    prop_id = props[0].get("uuid") or props[0]["id"]
    print(f"[OK] Logged into {props[0]['name']} ({prop_id})")

    # 1. Duplicate Guest Detection & Merge
    dup_phone = f"+9477{uuid4().hex[:7]}"
    st, g1 = req("POST", "/guests", token=tok, prop_id=prop_id, body={"name": "QA Merge Guest", "email": f"qa1-{uuid4().hex[:4]}@vorwikqa.com", "phone": dup_phone})
    st2, g2 = req("POST", "/guests", token=tok, prop_id=prop_id, body={"name": "QA Merge Guest", "email": f"qa2-{uuid4().hex[:4]}@vorwikqa.com", "phone": dup_phone})
    assert st in (200, 201) and st2 in (200, 201), f"Create guests failed: {st} {st2}"

    st, dups = req("GET", "/guests/duplicates", token=tok, prop_id=prop_id)
    assert st == 200 and dups["count"] >= 1, f"Duplicate detection missed pair: {dups}"
    found_pair = any(
        {p["primary"]["id"], p["duplicate"]["id"]} == {g1["id"], g2["id"]}
        for p in dups["pairs"]
    )
    assert found_pair, f"Pair not matched cleanly: {dups}"

    st, merged = req("POST", "/guests/merge", token=tok, prop_id=prop_id, body={"primaryGuestCode": g1["id"], "duplicateGuestCode": g2["id"]})
    assert st == 200 and merged["stays"] == int(g1.get("stays", 1)) + int(g2.get("stays", 1)), f"Merge failed: {st} {merged}"
    print(f"[OK] Duplicate guest merge combined {g1['id']} + {g2['id']} (stays={merged['stays']})")

    # 2. Accompanying Guests on Reservation
    ci = (date.today() + timedelta(days=50)).isoformat()
    co = (date.today() + timedelta(days=52)).isoformat()
    st, q = req("GET", f"/availability/quote?check_in={ci}&check_out={co}", token=tok, prop_id=prop_id)
    rm = q["roomTypes"][0]["availableRooms"][0]
    rm_num = rm["number"] if isinstance(rm, dict) else rm
    st, res = req("POST", "/reservations", token=tok, prop_id=prop_id, body={"guestName": "QA Lead Guest", "email": "lead@example.com", "roomNumber": rm_num, "checkInDate": ci, "nights": 2, "propertyId": prop_id})
    assert st in (200, 201)
    res_code = res["id"]

    st, comp = req("POST", f"/reservations/{res_code}/companions", token=tok, prop_id=prop_id, body={"fullName": "QA Companion Spouse", "idType": "Passport", "idNumber": "P998811", "nationality": "Sri Lankan", "relationship": "Spouse"})
    assert st in (200, 201), f"Companion add failed: {st} {comp}"
    st, comps = req("GET", f"/reservations/{res_code}/companions", token=tok, prop_id=prop_id)
    assert st == 200 and any(c["id"] == comp["id"] for c in comps)
    print(f"[OK] Accompanying Guest ({comp['fullName']}) attached to {res_code}")

    # 3. Housekeeping Photo Proof + Amenity Audit
    st, hk = req("POST", "/housekeeping", token=tok, prop_id=prop_id, body={"room": rm_num, "roomType": "Standard Queen", "taskType": "QA Inspection", "priority": "Normal", "assignedStaff": "Sofia L."})
    assert st in (200, 201), f"HK create failed: {st} {hk}"
    tiny_png = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=="
    st, comp_hk = req("POST", f"/housekeeping/{hk['id']}/complete", token=tok, prop_id=prop_id, body={"photoBase64": tiny_png, "amenitiesUsed": [{"itemName": "Bottled Water (500ml)", "qtyUsed": 2, "chargedToFolio": False}]})
    assert st == 200 and comp_hk["photoSaved"] is True and comp_hk["amenitiesLogged"] == 1, f"HK complete failed: {st} {comp_hk}"
    st, ams = req("GET", f"/housekeeping/amenities?property_id={prop_id}", token=tok, prop_id=prop_id)
    assert st == 200 and any(a["taskCode"] == hk["id"] for a in ams), f"Amenity log missing: {ams}"
    print(f"[OK] Housekeeping {hk['id']} completed with Photo Proof + Amenity Audit log")

    # 4. Weekly Staff Shift Roster
    today_s = date.today().isoformat()
    st, r_save = req("POST", "/staff/roster", token=tok, prop_id=prop_id, body={"propertyId": prop_id, "entries": [{"staffName": "QA Duty Officer", "department": "Front Desk", "shiftDate": today_s, "shiftSlot": "Evening"}]})
    assert st == 200 and r_save["saved"] == 1, f"Roster save failed: {st} {r_save}"
    st, r_get = req("GET", f"/staff/roster?start={today_s}&days=7&property_id={prop_id}", token=tok, prop_id=prop_id)
    shift_hit = next((s for s in r_get["shifts"] if s["staffName"] == "QA Duty Officer" and s["shiftDate"] == today_s), None)
    assert shift_hit and shift_hit["shiftSlot"] == "Evening", f"Roster verify failed: {r_get}"
    req("DELETE", f"/staff/roster/{shift_hit['id']}", token=tok, prop_id=prop_id)
    print("[OK] Weekly Staff Shift Roster CRUD verified")

    # Cleanup
    req("DELETE", f"/reservations/{res_code}/companions/{comp['id']}", token=tok, prop_id=prop_id)
    req("POST", f"/reservations/{res_code}/cancel", token=tok, prop_id=prop_id, body={"reason": "QA cleanup"})

    # 5. Cross-tenant RLS Isolation
    b_email = f"qa-p12c-{uuid4().hex[:8]}@vorwikqa.com"
    st, b_reg = req(
        "POST",
        "/auth/signup-hotel",
        body={
            "full_name": "Tenant B P12C",
            "email": b_email,
            "password": "QaIsolation!2026",
            "hotel_name": f"QA P12C Iso {uuid4().hex[:4]}",
            "city": "Galle",
            "country": "Sri Lanka",
            "currency_code": "USD",
        },
    )
    assert st in (200, 201), f"Tenant B signup failed: {st}"
    b_tok = b_reg.get("access_token") or b_reg.get("accessToken")
    st, b_ams = req("GET", "/housekeeping/amenities", token=b_tok)
    assert st == 200 and len(b_ams) == 0, f"RLS leak on amenities: {b_ams}"
    st, b_comp = req("GET", f"/reservations/{res_code}/companions", token=b_tok)
    assert st == 200 and len(b_comp) == 0, f"RLS leak on companions: {b_comp}"
    st, b_merge = req("POST", "/guests/merge", token=b_tok, body={"primaryGuestCode": g1["id"], "duplicateGuestCode": g2["id"]})
    assert st == 404, f"Cross-tenant guest merge must return 404, got {st}"
    print("[OK] Cross-tenant RLS isolation verified across Phase 12C")

    print("\nALL PHASE 12C LIVE QA CHECKS PASSED.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
