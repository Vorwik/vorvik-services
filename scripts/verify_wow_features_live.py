"""
VORWIK PMS — Live Production E2E QA Suite for All 8 Zero-Approval Commercial Features.
Tests live https://api.vorwik.com and https://vorwik.com across 12 strict gates with zero mocking.
"""

from __future__ import annotations

import json
import secrets
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, timedelta
from pathlib import Path

API = "https://api.vorwik.com/api/v1"
WEB = "https://vorwik.com"


def http_req(
    url: str,
    method: str = "GET",
    body: dict | None = None,
    token: str | None = None,
    prop_id: str | None = None,
    expect_json: bool = True,
) -> tuple[int, dict | list | str]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Accept": "application/json" if expect_json else "*/*"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if prop_id:
        headers["X-Property-ID"] = prop_id
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=25) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            if expect_json:
                return resp.status, json.loads(raw)
            return resp.status, raw
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        try:
            parsed = json.loads(raw) if expect_json else raw
        except Exception:
            parsed = raw
        return e.code, parsed


def main() -> int:
    passed = 0
    failed = 0

    def gate(name: str, ok: bool, detail: str = "") -> None:
        nonlocal passed, failed
        if ok:
            passed += 1
            print(f"[PASS] {name}" + (f" — {detail}" if detail else ""))
        else:
            failed += 1
            print(f"[FAIL] {name}" + (f" — {detail}" if detail else ""))

    # Wait briefly if Vercel deploy is still finishing
    print("=== VORWIK Commercial Wow Features — Live Production QA ===")
    st_h, _ = http_req("https://api.vorwik.com/health")
    print(f"API Health: {st_h}")

    # Gate 1: Fresh hotel signup + Pro Trial entitlements (owner_watchdog + qr_concierge)
    uid = secrets.token_hex(4)
    email = f"qa.wow.{uid}@example.com"
    st, signup = http_req(
        f"{API}/auth/signup-hotel",
        method="POST",
        body={
            "full_name": "QA Hotel Owner",
            "email": email,
            "password": f"QaPass!{uid}2026",
            "hotel_name": f"QA Lagoon Resort {uid}",
            "city": "Galle",
            "country": "Sri Lanka",
            "currency_code": "LKR",
            "tax_mode": "exclusive",
            "tax_rate_pct": 10,
        },
    )
    tok = signup.get("access_token") if isinstance(signup, dict) else None
    st_p, props = http_req(f"{API}/properties", token=tok)
    prop = props[0] if isinstance(props, list) and props else {}
    prop_uuid = prop.get("uuid", "")
    prop_slug = prop.get("slug", "")
    st_e, ent = http_req(f"{API}/billing-plan/me", token=tok, prop_id=prop_uuid)
    feats = ent.get("entitlements", {}).get("features", {}) if isinstance(ent, dict) else {}
    gate(
        "Gate 1: Signup + Pro Trial Entitlements (owner_watchdog & qr_concierge)",
        st == 201 and bool(tok) and bool(prop_uuid) and feats.get("owner_watchdog") is True and feats.get("qr_concierge") is True,
        f"slug={prop_slug}, watchdog={feats.get('owner_watchdog')}, qr_concierge={feats.get('qr_concierge')}",
    )
    if not tok or not prop_uuid:
        print("Aborting remaining gates: signup failed:", signup)
        return 1

    # Gate 2: Property Settings (otaCommissionPct, ownerPhone, googleReviewUrl, mapUrl, returningPromoCode)
    st_s, _ = http_req(
        f"{API}/properties/{prop_slug}/settings",
        method="PUT",
        token=tok,
        prop_id=prop_uuid,
        body={
            "checkInTime": "14:00",
            "checkOutTime": "11:00",
            "currency": "LKR",
            "currencyCode": "LKR",
            "taxMode": "exclusive",
            "vatRate": "10",
            "taxRatePct": 10,
            "serviceChargePct": 10,
            "cityTax": "0.00",
            "channelSync": True,
            "autoAssignHk": True,
            "bookingEnabled": True,
            "otaCommissionPct": 20,
            "ownerPhone": "+94771234567",
            "googleReviewUrl": "https://g.page/r/vorwik-qa-review/review",
            "mapUrl": "https://maps.google.com/?q=Galle+Fort+Sri+Lanka",
            "returningPromoCode": "WELCOME10",
        },
    )
    st_p2, props2 = http_req(f"{API}/properties", token=tok)
    p2 = props2[0] if isinstance(props2, list) and props2 else {}
    gate(
        "Gate 2: Property Settings Persistence (OTA %, WhatsApp Phone, Review & Map URLs)",
        st_s == 200
        and p2.get("otaCommissionPct") == 20.0
        and p2.get("ownerPhone") == "+94771234567"
        and p2.get("returningPromoCode") == "WELCOME10"
        and "vorwik-qa-review" in (p2.get("googleReviewUrl") or ""),
        f"ota={p2.get('otaCommissionPct')}, ownerPhone={p2.get('ownerPhone')}, promo={p2.get('returningPromoCode')}",
    )

    # Gate 3: Create Room Type + 2 Rooms + Direct Reservation + Live OTA Savings Counter
    st_rt, rt = http_req(
        f"{API}/room-types",
        method="POST",
        token=tok,
        prop_id=prop_uuid,
        body={"code": "OCN", "name": "Ocean Suite", "baseRate": 25000, "maxAdults": 2},
    )
    rt_id = rt.get("id") if isinstance(rt, dict) else None
    http_req(
        f"{API}/rooms/bulk",
        method="POST",
        token=tok,
        prop_id=prop_uuid,
        body={"roomTypeId": rt_id, "floor": 1, "startNumber": 101, "count": 3, "prefix": "RM "},
    )
    today = date.today()
    ci = today.isoformat()
    co = (today + timedelta(days=2)).isoformat()
    st_r, res = http_req(
        f"{API}/reservations",
        method="POST",
        token=tok,
        prop_id=prop_uuid,
        body={
            "guestName": "Kasun Perera",
            "email": f"kasun.{uid}@example.com",
            "phone": "+94779998888",
            "roomNumber": "RM 101",
            "checkInDate": ci,
            "checkOutDate": co,
            "channel": "Direct Website",
            "guestsLabel": "2 Adults",
        },
    )
    res_code = res.get("id") if isinstance(res, dict) else ""
    st_an, summary = http_req(f"{API}/analytics/summary?range=30d", token=tok, prop_id=prop_uuid)
    ota = summary.get("otaSavings", {}) if isinstance(summary, dict) else {}
    gate(
        "Gate 3: Direct Booking + Live OTA Commission Savings SQL Counter",
        st_r == 201 and st_an == 200 and ota.get("otaCommissionPct") == 20.0 and float(ota.get("ytdCommissionSaved", 0)) > 0,
        f"res={res_code}, directRev={ota.get('ytdDirectRevenue')}, saved={ota.get('ytdCommissionSaved')} LKR @ {ota.get('otaCommissionPct')}%",
    )

    # Gate 4: Legal Guest Register JSON & CSV (Tourist Police / SLTDA)
    st_gj, gj = http_req(f"{API}/analytics/guest-register?date={ci}", token=tok, prop_id=prop_uuid)
    st_gc, gc = http_req(f"{API}/exports/guest-register.csv?date={ci}", token=tok, prop_id=prop_uuid, expect_json=False)
    gate(
        "Gate 4: Daily Legal Guest Register (JSON + CSV)",
        st_gj == 200 and gj.get("totalGuests", 0) >= 1 and st_gc == 200 and "Passport / NIC #" in str(gc) and "Kasun Perera" in str(gc),
        f"entries={gj.get('totalGuests') if isinstance(gj, dict) else 0}, csv_bytes={len(str(gc))}",
    )

    # Gate 5: Empty-Room Rescue Engine + 1-Click Promo Code Launch
    st_resc, resc = http_req(f"{API}/analytics/rescue-opportunities?days=14", token=tok, prop_id=prop_uuid)
    opps = resc.get("opportunities", []) if isinstance(resc, dict) else []
    promo_ok = False
    first_code = ""
    if opps:
        o0 = opps[0]
        first_code = o0["suggestedPromoCode"]
        st_pr, _ = http_req(
            f"{API}/promo-codes",
            method="POST",
            token=tok,
            prop_id=prop_uuid,
            body={
                "code": first_code,
                "description": "QA Rescue",
                "discountType": "percent",
                "discountValue": o0["suggestedDiscountPct"],
                "validFrom": o0["startDate"],
                "validTo": o0["endDate"],
            },
        )
        promo_ok = st_pr == 201
    gate(
        "Gate 5: Empty-Room Rescue Radar + 1-Click Promo Code Creation",
        st_resc == 200 and len(opps) >= 1 and promo_ok,
        f"opportunities={len(opps)}, launched={first_code}",
    )

    # Gate 6: Pre-Arrival Self Check-In Token + Public Submission + Front Desk Sync
    st_tok, tok_data = http_req(f"{API}/reservations/{res_code}/checkin-link", method="POST", token=tok, prop_id=prop_uuid)
    ci_token = tok_data.get("checkinToken", "") if isinstance(tok_data, dict) else ""
    st_pcg, pcg = http_req(f"{API}/public/checkin/{ci_token}")
    st_pcp, pcp = http_req(
        f"{API}/public/checkin/{ci_token}",
        method="POST",
        body={
            "guestIdType": "Passport",
            "guestIdNumber": "N9876543",
            "guestNationality": "Sri Lankan",
            "guestAddress": "12 Marine Drive, Colombo",
            "guestEta": "14:30",
            "vehiclePlate": "WP CAB-9999",
            "specialRequests": "High floor please",
            "guestSignature": "Kasun Perera",
        },
    )
    st_fd, fd_list = http_req(f"{API}/front-desk", token=tok, prop_id=prop_uuid)
    fd_item = next((x for x in (fd_list if isinstance(fd_list, list) else []) if x.get("id") == res_code), {})
    gate(
        "Gate 6: Public Pre-Arrival Check-In -> Live Front Desk Pre-Fill & Badge",
        st_tok == 200
        and st_pcg == 200
        and st_pcp == 200
        and fd_item.get("preCheckinCompleted") is True
        and fd_item.get("guestIdNumber") == "N9876543"
        and fd_item.get("vehiclePlate") == "WP CAB-9999",
        f"preCheckin={fd_item.get('preCheckinCompleted')}, id={fd_item.get('guestIdNumber')}, vehicle={fd_item.get('vehiclePlate')}",
    )

    # Gate 7: Front Desk Check-In + Public Stay Receipt & 5-Star Google Review Booster
    st_ci, ci_res = http_req(
        f"{API}/front-desk/{res_code}/check-in",
        method="POST",
        token=tok,
        prop_id=prop_uuid,
        body={
            "guestIdType": "Passport",
            "guestIdNumber": "N9876543",
            "guestNationality": "Sri Lankan",
            "overrideDirtyRoom": True,
            "overrideReason": "QA verification override",
        },
    )
    st_stay, stay = http_req(f"{API}/public/stay/{ci_token}")
    gate(
        "Gate 7: Check-In + Public Digital Stay Receipt & 5-Star Google Review Booster",
        st_ci == 200
        and st_stay == 200
        and "vorwik-qa-review" in (stay.get("googleReviewUrl") or "")
        and stay.get("returningPromoCode") == "WELCOME10"
        and "promo=WELCOME10" in (stay.get("rebookUrl") or ""),
        f"rebookUrl={stay.get('rebookUrl') if isinstance(stay, dict) else ''}",
    )

    # Gate 8: Public In-Room QR Concierge Menu + Anti-Spoofing Guard (Wrong Last Name -> 403)
    rm_enc = urllib.parse.quote("RM 101")
    st_menu, menu = http_req(f"{API}/public/room-menu/{prop_slug}/{rm_enc}")
    items = menu.get("items", []) if isinstance(menu, dict) else []
    paid_item = next((i for i in items if float(i.get("price", 0)) > 0), None)
    hk_item = next((i for i in items if i.get("category") == "housekeeping"), None)
    st_spoof, spoof_body = http_req(
        f"{API}/public/room-menu/{prop_slug}/{rm_enc}/request",
        method="POST",
        body={"guestLastName": "WrongPerson", "itemId": paid_item["id"] if paid_item else "x", "quantity": 1},
    )
    gate(
        "Gate 8: Public In-Room QR Menu (Auto-Seeded) + Anti-Spoofing 403 Guard",
        st_menu == 200 and len(items) >= 6 and st_spoof == 403,
        f"menu_items={len(items)}, spoof_status={st_spoof}",
    )

    # Gate 9: Valid Guest Upsell + Auto-HK Task + Staff Approve & Post to Folio Window 2
    st_up, up_res = http_req(
        f"{API}/public/room-menu/{prop_slug}/{rm_enc}/request",
        method="POST",
        body={"guestLastName": "Perera", "itemId": paid_item["id"], "quantity": 1, "notes": "2 PM checkout please"},
    )
    st_hk, hk_res = http_req(
        f"{API}/public/room-menu/{prop_slug}/{rm_enc}/request",
        method="POST",
        body={"guestLastName": "Perera", "itemId": hk_item["id"], "quantity": 1, "notes": "2 extra towels"},
    )
    up_id = up_res.get("id") if isinstance(up_res, dict) else ""
    st_act, act_res = http_req(
        f"{API}/concierge/requests/{up_id}/action",
        method="POST",
        token=tok,
        prop_id=prop_uuid,
        body={"status": "Completed", "postToFolio": True},
    )
    st_fol, folios = http_req(f"{API}/folios", token=tok, prop_id=prop_uuid)
    f0 = folios[0] if isinstance(folios, list) and folios else {}
    w2_items = [i for i in f0.get("charges", []) if i.get("windowNo") == 2 and "QR Concierge" in (i.get("label") or "")]
    gate(
        "Gate 9: Guest QR Upsell -> Auto-HK Task + Approve & Post to Folio Window 2",
        st_up == 201
        and st_hk == 201
        and bool(hk_res.get("autoHousekeepingTask") if isinstance(hk_res, dict) else False)
        and st_act == 200
        and act_res.get("postedToFolio") is True
        and len(w2_items) >= 1,
        f"hkTask={hk_res.get('autoHousekeepingTask') if isinstance(hk_res, dict) else None}, folio={act_res.get('folioCode') if isinstance(act_res, dict) else None}, w2_items={len(w2_items)}",
    )

    # Gate 10: Owner Anti-Theft Watchdog Live Anomaly Detection (Cash Variance + Voided Charge)
    st_so, sh_open = http_req(
        f"{API}/shifts/open", method="POST", token=tok, prop_id=prop_uuid, body={"openingCash": 1000}
    )
    sh_id = sh_open.get("id") if isinstance(sh_open, dict) else ""
    st_sc, _ = http_req(
        f"{API}/shifts/{sh_id}/close",
        method="POST",
        token=tok,
        prop_id=prop_uuid,
        body={"actualCash": 925, "handoverNotes": "QA shortage test"},
    )
    if w2_items and f0.get("id"):
        http_req(
            f"{API}/folios/{f0['id']}/charges/{w2_items[0]['id']}/void",
            method="POST",
            token=tok,
            prop_id=prop_uuid,
            body={"reason": "QA void watchdog test"},
        )
    st_wd, wd = http_req(f"{API}/analytics/watchdog?days=30", token=tok, prop_id=prop_uuid)
    alert_types = {a.get("type") for a in (wd.get("alerts", []) if isinstance(wd, dict) else [])}
    gate(
        "Gate 10: Owner Anti-Theft Watchdog Detects Live Cash Variance & Voided Charge",
        st_wd == 200 and wd.get("status") == "alert" and "cash_variance" in alert_types and "voided_charge" in alert_types,
        f"status={wd.get('status') if isinstance(wd, dict) else None}, types={sorted(alert_types)}",
    )

    # Gate 11: Live Public Guest Web Routes on https://vorwik.com (200 OK, zero auth redirect!)
    urls = [
        f"{WEB}/checkin/{ci_token}",
        f"{WEB}/stay/{ci_token}",
        f"{WEB}/room/{prop_slug}/{rm_enc}",
        f"{WEB}/book/{prop_slug}?promo=WELCOME10",
    ]
    web_statuses = []
    for u in urls:
        code, _ = http_req(u, expect_json=False)
        web_statuses.append(code)
    gate(
        "Gate 11: All 4 Public Guest Pages Live 200 OK on https://vorwik.com",
        all(c == 200 for c in web_statuses),
        f"statuses={web_statuses}",
    )

    # Gate 12: Vercel Serverless Function Budget <= 12 (strictly 8/12)
    vjson = json.loads((Path(__file__).resolve().parents[1] / "vercel.json").read_text(encoding="utf-8"))
    fn_count = len(vjson.get("functions", {}))
    gate(
        "Gate 12: Vercel Serverless Function Budget Unchanged (8/12)",
        fn_count == 8,
        f"functions={fn_count}/12",
    )

    print(f"\n=== QA SUMMARY: {passed}/{passed + failed} GATES PASSED ===")
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
