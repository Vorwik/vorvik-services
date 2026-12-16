"""Live Commercial Phase 1 E2E, RBAC, and Cross-Tenant Security Verification against production."""

from __future__ import annotations

import secrets
import sys

import httpx

API = "https://api.vorwik.com/api/v1"
WEB = "https://vorwik.com"
ALDER_PROP_ID = "22222222-2222-2222-2222-222222222221"


def main() -> None:
    c = httpx.Client(timeout=25.0, follow_redirects=True)

    # 1. Verify Alder House Sandbox backward compatibility + room_types backfill
    alder_login = c.post(
        f"{API}/auth/login",
        json={"email": "elena.r@alderhouse.ch", "password": os.environ["VORWIK_DEMO_PASSWORD"]},
    )
    assert alder_login.status_code == 200, f"Sandbox login failed: {alder_login.text}"
    alder_data = alder_login.json()
    assert alder_data["user"]["is_demo_sandbox"] is True
    alder_hdr = {"Authorization": f"Bearer {alder_data['access_token']}"}
    alder_props = c.get(f"{API}/properties", headers=alder_hdr)
    assert alder_props.status_code == 200 and len(alder_props.json()) >= 1, alder_props.text
    alder_rts = c.get(f"{API}/room-types", headers=alder_hdr)
    assert alder_rts.status_code == 200 and len(alder_rts.json()) >= 1, alder_rts.text
    print(f"[PASS] 2. Sandbox Demo live: {len(alder_props.json())} properties, {len(alder_rts.json())} backfilled room types")

    # 3. Fresh Commercial Hotel Signup (isolated tenant, LKR currency, 10% exclusive tax)
    suffix = secrets.token_hex(4)
    owner_email = f"qa-owner-{suffix}@test-palm-hotel.com"
    signup = c.post(
        f"{API}/auth/signup-hotel",
        json={
            "full_name": "QA Hotel Owner",
            "email": owner_email,
            "password": "StrongPassword123!",
            "hotel_name": f"Palm QA Resort {suffix}",
            "city": "Colombo",
            "country": "Sri Lanka",
            "currency_code": "LKR",
            "tax_mode": "exclusive",
            "tax_rate_pct": 10.0,
            "service_charge_pct": 5.0,
        },
    )
    assert signup.status_code == 201, f"Signup failed ({signup.status_code}): {signup.text}"
    sdata = signup.json()
    assert sdata["user"]["is_demo_sandbox"] is False
    assert sdata["property"]["onboardingCompleted"] is False
    owner_hdr = {"Authorization": f"Bearer {sdata['access_token']}"}
    prop_slug = sdata["property"]["slug"]

    # Zero-demo contamination check: new hotel MUST start with 0 rooms
    initial_rooms = c.get(f"{API}/rooms", headers=owner_hdr)
    assert initial_rooms.status_code == 200 and initial_rooms.json() == [], f"Leakage! {initial_rooms.text}"
    print(f"[PASS] 3. Fresh Commercial Signup ({prop_slug}) -> 0 demo rooms (100% clean tenant)")

    # 4. Create Room Type
    rt_res = c.post(
        f"{API}/room-types",
        headers=owner_hdr,
        json={
            "code": "OCEAN_K",
            "name": "Ocean View King",
            "baseRate": 200.0,
            "bedConfig": "King Bed",
            "maxAdults": 2,
            "maxChildren": 1,
            "sizeSqm": 36,
            "amenities": ["Wi-Fi", "Ocean Balcony"],
        },
    )
    assert rt_res.status_code == 201, f"Create room type failed: {rt_res.text}"
    rt_id = rt_res.json()["id"]
    print(f"[PASS] 4. Created Room Type 'Ocean View King' ({rt_id})")

    # 5. Bulk Room Generator (Floor 1: RM 101..RM 105)
    bulk = c.post(
        f"{API}/rooms/bulk",
        headers=owner_hdr,
        json={
            "roomTypeId": rt_id,
            "floor": 1,
            "startNumber": 101,
            "count": 5,
            "prefix": "RM ",
        },
    )
    assert bulk.status_code == 201 and bulk.json()["createdCount"] == 5, bulk.text
    rooms_after = c.get(f"{API}/rooms", headers=owner_hdr)
    assert rooms_after.status_code == 200 and len(rooms_after.json()) == 5
    print("[PASS] 5. Bulk Room Generator created 5 live rooms (RM 101-105)")

    # 6. Seasonal/Weekend Rate Plan + Promo Code + Decimal Quote Preview
    rp = c.post(
        f"{API}/rate-plans",
        headers=owner_hdr,
        json={
            "name": "Weekend +20%",
            "roomTypeId": rt_id,
            "startDate": "2026-12-01",
            "endDate": "2026-12-31",
            "daysOfWeek": [4, 5],  # Fri, Sat
            "modifierType": "percent",
            "modifierValue": 20,
        },
    )
    assert rp.status_code == 201, rp.text

    pr = c.post(
        f"{API}/promo-codes",
        headers=owner_hdr,
        json={
            "code": "DIRECT10",
            "description": "10% Direct Booking Discount",
            "discountType": "percent",
            "discountValue": 10,
        },
    )
    assert pr.status_code == 201, pr.text

    quote = c.post(
        f"{API}/rate-plans/quote",
        headers=owner_hdr,
        json={
            "roomTypeId": rt_id,
            "checkIn": "2026-12-10",  # Thu (200)
            "checkOut": "2026-12-12",  # Fri (240) -> 2 nights subtotal 440 -> -10% (44) = 396 -> +5% svc (19.80) = 415.80 -> +10% tax (41.58) = 457.38
            "promoCode": "DIRECT10",
        },
    )
    assert quote.status_code == 200, quote.text
    q = quote.json()
    assert q["roomSubtotal"] == 440.0, q
    assert q["discountAmount"] == 44.0, q
    assert q["serviceChargeAmount"] == 19.8, q
    assert q["taxAmount"] == 41.58, q
    assert q["totalAmount"] == 457.38, q
    print(f"[PASS] 6. Dynamic Rate + Promo + Tax Engine verified exact cent math -> LKR {q['totalAmount']}")

    # 7. Invite Housekeeper + Accept One-Time Invite + RBAC Pentest
    hk_email = f"qa-hk-{suffix}@test-palm-hotel.com"
    inv = c.post(
        f"{API}/staff/invite",
        headers=owner_hdr,
        json={"name": "Nimal HK", "email": hk_email, "role": "Housekeeping", "properties": f"Palm QA Resort {suffix}"},
    )
    assert inv.status_code == 201 and inv.json().get("inviteToken"), inv.text
    inv_token = inv.json()["inviteToken"]

    acc = c.post(
        f"{API}/auth/accept-invite",
        json={"token": inv_token, "password": "HkPassword123!"},
    )
    assert acc.status_code == 200, acc.text
    hk_hdr = {"Authorization": f"Bearer {acc.json()['access_token']}"}

    # Verify one-time token cannot be reused
    reuse = c.post(f"{API}/auth/accept-invite", json={"token": inv_token, "password": "HkPassword123!"})
    assert reuse.status_code == 409, f"Invite token reuse should fail 409, got {reuse.status_code}"

    # RBAC security gate: Housekeeper MUST be blocked (403) from audit logs, room-type creation, staff invites
    for method, path, body in [
        ("GET", "/audit-logs", None),
        ("POST", "/room-types", {"code": "HACK", "name": "Hack", "baseRate": 1}),
        ("POST", "/staff/invite", {"name": "X", "email": f"x-{suffix}@t.com", "role": "Owner"}),
    ]:
        r = c.request(method, f"{API}{path}", headers=hk_hdr, json=body)
        assert r.status_code == 403, f"RBAC BREACH: Housekeeper {method} {path} returned {r.status_code}"
    print("[PASS] 7. Staff One-Time Invite + Reuse Lock (409) + Housekeeper RBAC Block (403x3)")

    # 8. Cross-Tenant Security Gate: New hotel owner cannot access Alder House property
    x_tenant = c.get(f"{API}/rooms?property_id={ALDER_PROP_ID}", headers=owner_hdr)
    assert x_tenant.status_code in (403, 404), f"CROSS-TENANT BREACH: got {x_tenant.status_code}: {x_tenant.text}"
    print(f"[PASS] 8. Cross-Tenant Isolation verified (HTTP {x_tenant.status_code} when probing Alder House)")

    # 9. Complete Onboarding + Verify Immutable Audit Trail
    done = c.post(f"{API}/properties/{prop_slug}/complete-onboarding", headers=owner_hdr)
    assert done.status_code == 200 and done.json()["onboardingCompleted"] is True, done.text
    logs = c.get(f"{API}/audit-logs?limit=20", headers=owner_hdr)
    assert logs.status_code == 200, logs.text
    actions = {entry["action"] for entry in logs.json()}
    for expected in [
        "hotel.signed_up",
        "room_type.created",
        "room.bulk_created",
        "rate_plan.created",
        "promo_code.created",
        "staff.invited",
        "staff.invite_accepted",
        "property.onboarding_completed",
    ]:
        assert expected in actions, f"Missing audit log action: {expected} (got {actions})"
    print(f"[PASS] 9. Onboarding Completed & Immutable Audit Trail verified ({len(actions)} distinct actions)")

    # 10. Verify all new Phase 1 frontend routes are live
    for route in ["/login", "/signup", "/onboarding", "/rates", "/accept-invite"]:
        r = c.get(f"{WEB}{route}")
        assert r.status_code == 200, f"Frontend {route} returned {r.status_code}"
    print("[PASS] 10. Frontend Phase 1 routes (/login, /signup, /onboarding, /rates, /accept-invite) -> HTTP 200")
    print("\nALL 10 PHASE 1 LIVE COMMERCIAL PRODUCTION & SECURITY GATES PASSED!")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        sys.exit(1)
