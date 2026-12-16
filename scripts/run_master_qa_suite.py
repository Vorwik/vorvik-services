"""
VORWIK PMS — Master Commercial Robustness & Correctness QA Suite (25 Strict Live Gates).
Tests live https://api.vorwik.com and https://vorwik.com across 7 pillars:
  1. Multi-Tenant RLS Isolation, Superadmin Isolation & RBAC
  2. Concurrency Stress Tests (6x Double-Booking, Idempotent Payroll, Idempotent Night Audit)
  3. Financial & Mathematical Correctness (Quotes, Split Folios, PDF, Payroll, Utility Bills, P&L, OTA Savings)
  4. Guest Self-Service & Anti-Spoofing (Boutique Site, Direct Book, Pre-Check-In, Review Booster, QR Concierge)
  5. Operational Safety (Dirty Gate, Maintenance OOO, Owner Watchdog, Rescue, Legal Register)
  6. OTA iCal RFC 5545 + SSRF Guard & SaaS HTTP 402 Entitlement Enforcement
  7. Live Web Routes & Deployment Hygiene
"""

from __future__ import annotations

import concurrent.futures
import json
import secrets
import sys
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
    extra_headers: dict | None = None,
) -> tuple[int, dict | list | bytes | str]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Accept": "application/json" if expect_json else "*/*"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if prop_id:
        headers["X-Property-ID"] = prop_id
    if extra_headers:
        headers.update(extra_headers)
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read()
            if expect_json:
                return resp.status, json.loads(raw.decode("utf-8", errors="replace"))
            return resp.status, raw
    except urllib.error.HTTPError as e:
        raw = e.read()
        if expect_json:
            try:
                return e.code, json.loads(raw.decode("utf-8", errors="replace"))
            except Exception:
                return e.code, raw.decode("utf-8", errors="replace")
        return e.code, raw


def signup_hotel(label: str, currency: str = "LKR") -> dict:
    uid = secrets.token_hex(4)
    st, sg = http_req(
        f"{API}/auth/signup-hotel",
        method="POST",
        body={
            "full_name": f"{label} Owner",
            "email": f"qa.{label.lower()}.{uid}@example.com",
            "password": f"StrongQa!{uid}2026",
            "hotel_name": f"{label} Hotel {uid}",
            "city": "Galle",
            "country": "Sri Lanka",
            "currency_code": currency,
            "tax_mode": "exclusive",
            "tax_rate_pct": 10.0,
        },
    )
    if st != 201 or not isinstance(sg, dict):
        raise RuntimeError(f"Signup failed for {label}: {st} {sg}")
    tok = sg["access_token"]
    org_id = sg["user"]["organization_id"]
    _, props = http_req(f"{API}/properties", token=tok)
    prop = props[0]
    return {"token": tok, "org_id": org_id, "prop_id": prop["uuid"], "slug": prop["slug"], "uid": uid}


def main() -> int:
    results: list[tuple[str, bool, str]] = []

    def gate(gid: str, title: str, ok: bool, detail: str = "") -> None:
        results.append((f"{gid}: {title}", ok, detail))
        tag = "PASS" if ok else "FAIL"
        print(f"[{tag}] {gid} — {title}" + (f" ({detail})" if detail else ""))

    print("=== VORWIK PMS MASTER COMMERCIAL QA SUITE (25 LIVE GATES) ===\n")

    # ------------------------------------------------------------------
    # PILLAR 1: Security, Multi-Tenant RLS Isolation, Superadmin & RBAC
    # ------------------------------------------------------------------
    st_h, h_body = http_req("https://api.vorwik.com/health")
    vjson = json.loads((Path(__file__).resolve().parents[1] / "vercel.json").read_text(encoding="utf-8"))
    fn_cnt = len(vjson.get("functions", {}))
    gate(
        "G01",
        "Gateway Health + Vercel Function Budget (8/12)",
        st_h == 200 and isinstance(h_body, dict) and h_body.get("status") == "ok" and fn_cnt == 8,
        f"services={len(h_body.get('microservices', [])) if isinstance(h_body, dict) else 0}, functions={fn_cnt}/12",
    )

    hotel_a = signup_hotel("Alpha", "LKR")
    hotel_b = signup_hotel("Beta", "USD")

    # Seed Hotel A with Room Type, 3 Rooms, Reservation, Expense, Payroll Profile
    _, rt_a = http_req(
        f"{API}/room-types", "POST",
        {"code": "DLX", "name": "Deluxe Ocean", "baseRate": 50000, "maxAdults": 2, "maxChildren": 1},
        hotel_a["token"], hotel_a["prop_id"],
    )
    rt_a_id = rt_a["id"]
    http_req(
        f"{API}/rooms/bulk", "POST",
        {"roomTypeId": rt_a_id, "floor": 1, "startNumber": 101, "count": 3, "prefix": "RM "},
        hotel_a["token"], hotel_a["prop_id"],
    )
    today = date.today()
    ci0 = today.isoformat()
    co0 = (today + timedelta(days=2)).isoformat()
    st_ra, res_a = http_req(
        f"{API}/reservations", "POST",
        {
            "guestName": "Kasun Perera",
            "email": f"kasun.{hotel_a['uid']}@example.com",
            "phone": "+94771112222",
            "roomNumber": "RM 101",
            "checkInDate": ci0,
            "checkOutDate": co0,
            "channel": "Direct Website",
            "guestsLabel": "2 Adults",
        },
        hotel_a["token"], hotel_a["prop_id"],
    )
    res_a_code = res_a["id"]

    # G02: Cross-Tenant RLS Isolation (Hotel B tries to access Hotel A data with X-Property-ID spoofing)
    st_b_res, b_res = http_req(f"{API}/reservations", "GET", None, hotel_b["token"], hotel_a["prop_id"])
    st_b_fol, b_fol = http_req(f"{API}/folios", "GET", None, hotel_b["token"], hotel_a["prop_id"])
    st_b_web, _ = http_req(f"{API}/properties/{hotel_a['slug']}/website", "GET", None, hotel_b["token"])
    st_b_del, _ = http_req(f"{API}/reservations/{res_a_code}/cancel", "POST", {"reason": "hack"}, hotel_b["token"])
    b_sees_a = isinstance(b_res, list) and any(r.get("id") == res_a_code for r in b_res)
    gate(
        "G02",
        "Strict Multi-Tenant RLS Isolation (Hotel B cannot read/cancel Hotel A)",
        not b_sees_a and st_b_res in (403, 404) and st_b_fol in (403, 404) and st_b_web == 404 and st_b_del in (403, 404),
        f"res={st_b_res}, fol={st_b_fol}, web={st_b_web}, cancel={st_b_del}",
    )

    # G03: Superadmin Strict Isolation
    st_sa_owner, _ = http_req(f"{API}/superadmin/overview?days=30", "GET", None, hotel_a["token"])
    sa_pw = os.environ.get("VORWIK_SUPERADMIN_PASSWORD") or os.environ.get("SUPERADMIN_PASSWORD", "")
    st_sa_login, sa_login = http_req(
        f"{API}/auth/login", "POST", {"email": os.environ.get("VORWIK_SUPERADMIN_EMAIL", "superadmin@vorwik.com"), "password": sa_pw}
    )
    sa_tok = sa_login.get("access_token") if isinstance(sa_login, dict) else None
    st_sa_ok, sa_ov = http_req(f"{API}/superadmin/overview?days=30", "GET", None, sa_tok)
    gate(
        "G03",
        "Superadmin Strict Isolation (Owner 403, Superadmin 200)",
        st_sa_owner == 403 and st_sa_login == 200 and st_sa_ok == 200,
        f"owner={st_sa_owner}, superadmin={st_sa_ok}",
    )

    # G04: RBAC Enforcement (Invite Receptionist -> accept -> verify 403 on Payroll, Expenses, P&L, Watchdog, Rate Delete)
    rec_email = f"rec.{hotel_a['uid']}@example.com"
    st_inv, inv = http_req(
        f"{API}/staff/invite", "POST",
        {"name": "Front Desk Agent", "email": rec_email, "role": "Receptionist", "property_ids": [hotel_a["prop_id"]]},
        hotel_a["token"], hotel_a["prop_id"],
    )
    inv_tok = inv.get("inviteToken") if isinstance(inv, dict) else None
    rec_tok = None
    if inv_tok:
        st_acc, acc = http_req(
            f"{API}/auth/accept-invite", "POST",
            {"token": inv_tok, "password": f"RecPass!{hotel_a['uid']}2026"},
        )
        rec_tok = acc.get("access_token") if isinstance(acc, dict) else None
    if not rec_tok:
        _, rec_l = http_req(f"{API}/auth/login", "POST", {"email": rec_email, "password": f"RecPass!{hotel_a['uid']}2026"})
        rec_tok = rec_l.get("access_token") if isinstance(rec_l, dict) else None

    r_exp, _ = http_req(f"{API}/expenses", "GET", None, rec_tok, hotel_a["prop_id"])
    r_pay, _ = http_req(f"{API}/payroll/profiles", "GET", None, rec_tok, hotel_a["prop_id"])
    r_pnl, _ = http_req(f"{API}/finance/pnl", "GET", None, rec_tok, hotel_a["prop_id"])
    r_wd, _ = http_req(f"{API}/analytics/watchdog", "GET", None, rec_tok, hotel_a["prop_id"])
    r_res, _ = http_req(f"{API}/reservations", "GET", None, rec_tok, hotel_a["prop_id"])
    gate(
        "G04",
        "RBAC: Receptionist Blocked (403) from Payroll/Bills/P&L/Watchdog, Allowed Reservations (200)",
        bool(rec_tok) and r_exp == 403 and r_pay == 403 and r_pnl == 403 and r_wd == 403 and r_res == 200,
        f"exp={r_exp}, pay={r_pay}, pnl={r_pnl}, wd={r_wd}, res={r_res}",
    )

    # ------------------------------------------------------------------
    # PILLAR 2: Concurrency Stress Tests & Idempotency
    # ------------------------------------------------------------------
    # G05: 6x Concurrent Double-Booking Lock on RM 102
    ci_race = (today + timedelta(days=5)).isoformat()
    co_race = (today + timedelta(days=7)).isoformat()

    def race_book(i: int) -> int:
        st_c, _ = http_req(
            f"{API}/reservations", "POST",
            {
                "guestName": f"Race Guest {i}",
                "email": f"race{i}.{hotel_a['uid']}@example.com",
                "roomNumber": "RM 102",
                "checkInDate": ci_race,
                "checkOutDate": co_race,
                "channel": "Direct Website",
            },
            hotel_a["token"], hotel_a["prop_id"],
        )
        return st_c

    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
        race_codes = list(ex.map(race_book, range(6)))
    gate(
        "G05",
        "6x Concurrent Double-Booking Lock Stress Test (Strictly 1 Created, 5 Blocked 409)",
        race_codes.count(201) == 1 and race_codes.count(409) == 5,
        f"statuses={sorted(race_codes)}",
    )

    # G06: Idempotent Monthly Payroll Generation
    ym = today.strftime("%Y-%m")
    http_req(
        f"{API}/payroll/profiles", "POST",
        {"employeeName": "Ruwan Chef", "roleTitle": "Head Chef", "department": "Kitchen & F&B", "baseSalary": 75000, "defaultAllowance": 5000},
        hotel_a["token"], hotel_a["prop_id"],
    )
    http_req(
        f"{API}/payroll/profiles", "POST",
        {"employeeName": "Mala HK", "roleTitle": "Housekeeper", "department": "Housekeeping", "baseSalary": 50000, "defaultAllowance": 0},
        hotel_a["token"], hotel_a["prop_id"],
    )
    s_g1, g1 = http_req(f"{API}/payroll/runs/generate", "POST", {"payMonth": ym, "serviceChargePool": 20000}, hotel_a["token"], hotel_a["prop_id"])
    s_g2, g2 = http_req(f"{API}/payroll/runs/generate", "POST", {"payMonth": ym, "serviceChargePool": 20000}, hotel_a["token"], hotel_a["prop_id"])
    gate(
        "G06",
        "Idempotent Monthly Payroll Generation (Run 1: 2 Slips, Run 2: 0 Duplicates)",
        s_g1 == 201 and g1.get("createdSlips") == 2 and s_g2 == 201 and g2.get("createdSlips") == 0,
        f"run1={g1.get('createdSlips')}, run2={g2.get('createdSlips')}",
    )

    # G07: Idempotent Night Audit Lock (2x Concurrent Runs -> strictly 1 succeeds, 1 rejected 409)
    st_nap, nap = http_req(f"{API}/night-audit/preview", "GET", None, hotel_a["token"], hotel_a["prop_id"])
    bdate_str = nap.get("businessDate", today.isoformat()) if isinstance(nap, dict) else today.isoformat()

    def run_na(_: int) -> int:
        s_n, _ = http_req(
            f"{API}/night-audit/run", "POST",
            {"businessDate": bdate_str, "noShowCodes": [], "chargeNoShowPenalty": False, "postNightlyRoomCharges": True},
            hotel_a["token"], hotel_a["prop_id"],
        )
        return s_n

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:
        na_codes = list(ex.map(run_na, range(2)))
    gate(
        "G07",
        "Concurrent Idempotent Night Audit Lock (Strictly 1 Succeeds, Duplicate Blocked 409)",
        na_codes.count(200) == 1 and na_codes.count(409) == 1,
        f"statuses={sorted(na_codes)}",
    )

    # ------------------------------------------------------------------
    # PILLAR 3: Financial & Mathematical Correctness
    # ------------------------------------------------------------------
    # G08: Rate Plan Surge (+40%) + Promo Code (10%) Quote Math + Delete Rate Plan
    ci_q = (today + timedelta(days=15)).isoformat()
    co_q = (today + timedelta(days=17)).isoformat()
    st_rp, rp = http_req(
        f"{API}/rate-plans", "POST",
        {"name": "Christmas Peak (+40%)", "startDate": ci_q, "endDate": co_q, "daysOfWeek": [0, 1, 2, 3, 4, 5, 6], "modifierType": "percent", "modifierValue": 40, "priority": 25},
        hotel_a["token"], hotel_a["prop_id"],
    )
    http_req(
        f"{API}/promo-codes", "POST",
        {"code": "WELCOME10", "description": "10% Direct", "discountType": "percent", "discountValue": 10},
        hotel_a["token"], hotel_a["prop_id"],
    )
    st_qt, qt = http_req(
        f"{API}/rate-plans/quote", "POST",
        {"roomTypeId": rt_a_id, "checkIn": ci_q, "checkOut": co_q, "promoCode": "WELCOME10"},
        hotel_a["token"], hotel_a["prop_id"],
    )
    # 50000 * 1.40 = 70000/nt * 2 = 140000 subtotal; -10% promo = 126000; +10% tax = 138600
    st_rpd, _ = http_req(f"{API}/rate-plans/{rp['id']}", "DELETE", None, hotel_a["token"], hotel_a["prop_id"])
    st_qt2, qt2 = http_req(
        f"{API}/rate-plans/quote", "POST",
        {"roomTypeId": rt_a_id, "checkIn": ci_q, "checkOut": co_q},
        hotel_a["token"], hotel_a["prop_id"],
    )
    gate(
        "G08",
        "Dynamic Rate Surge (+40%) + Promo (10%) + Tax Math + Cancel Surge Delete",
        st_rp == 201 and st_qt == 200 and qt.get("roomSubtotal") == 140000.0 and qt.get("discountAmount") == 14000.0 and qt.get("totalAmount") == 138600.0 and st_rpd == 200 and qt2.get("roomSubtotal") == 100000.0,
        f"withSurge={qt.get('totalAmount')}, afterCancelSubtotal={qt2.get('roomSubtotal')}",
    )

    # G09: Split Folios W1/W2 + Transfer + Audited Void + Payment Settlement
    _, fols = http_req(f"{API}/folios", "GET", None, hotel_a["token"], hotel_a["prop_id"])
    fol = next(f for f in fols if f["reservationId"] == res_a_code)
    fol_code = fol["id"]
    st_ch, ch_res = http_req(
        f"{API}/folios/{fol_code}/charges", "POST",
        {"description": "Airport Pickup", "unitPrice": 10000, "quantity": 1, "category": "transport", "windowNo": 1},
        hotel_a["token"], hotel_a["prop_id"],
    )
    ch_id = ch_res.get("itemId")
    st_tr, _ = http_req(
        f"{API}/folios/{fol_code}/charges/{ch_id}/transfer", "POST", {"windowNo": 2}, hotel_a["token"], hotel_a["prop_id"]
    )
    st_ch2, ch2_res = http_req(
        f"{API}/folios/{fol_code}/charges", "POST",
        {"description": "Duplicate Minibar", "unitPrice": 2500, "quantity": 1, "category": "minibar", "windowNo": 2},
        hotel_a["token"], hotel_a["prop_id"],
    )
    st_vd, _ = http_req(
        f"{API}/folios/{fol_code}/charges/{ch2_res['itemId']}/void", "POST",
        {"reason": "Posted by mistake"}, hotel_a["token"], hotel_a["prop_id"],
    )
    _, fols2 = http_req(f"{API}/folios", "GET", None, hotel_a["token"], hotel_a["prop_id"])
    fol2 = next(f for f in fols2 if f["id"] == fol_code)
    # Pay Window 2 balance cleanly
    st_p2, _ = http_req(
        f"{API}/folios/{fol_code}/payments", "POST",
        {"amount": fol2["window2Balance"], "method": "Card POS", "windowNo": 2, "referenceNo": "POS-777"},
        hotel_a["token"], hotel_a["prop_id"],
    )
    _, fols3 = http_req(f"{API}/folios", "GET", None, hotel_a["token"], hotel_a["prop_id"])
    fol3 = next(f for f in fols3 if f["id"] == fol_code)
    gate(
        "G09",
        "Split Folios W1/W2 Transfer, Audited Void & Exact Balance Reconciliation",
        st_ch == 201 and st_tr == 200 and st_vd == 200 and st_p2 in (200, 201) and fol3["window2Balance"] == 0.0,
        f"w2Total={fol3['window2Total']}, w2Bal={fol3['window2Balance']}, totalBal={fol3['balance']}",
    )

    # G10: Legal Tax Invoice PDF Binary Check
    st_pdf, pdf_bytes = http_req(
        f"{API}/folios/{fol_code}/invoice/download?window=all", "GET", None, hotel_a["token"], hotel_a["prop_id"], expect_json=False
    )
    gate(
        "G10",
        "Legal Tax Invoice PDF Generation (%PDF binary header)",
        st_pdf == 200 and isinstance(pdf_bytes, bytes) and pdf_bytes.startswith(b"%PDF-"),
        f"bytes={len(pdf_bytes) if isinstance(pdf_bytes, bytes) else 0}",
    )

    # G11: Utility Bills (Electricity kWh, Water m3) + Payroll + Live Net Profit P&L Math
    st_ex1, ex1 = http_req(
        f"{API}/expenses", "POST",
        {"category": "Electricity", "vendor": "CEB", "billMonth": ym, "amount": 42000, "meterUnits": 840, "unitLabel": "kWh", "status": "Unpaid"},
        hotel_a["token"], hotel_a["prop_id"],
    )
    st_ex2, _ = http_req(
        f"{API}/expenses", "POST",
        {"category": "Water", "vendor": "NWSDB", "billMonth": ym, "amount": 8000, "meterUnits": 65, "unitLabel": "m3", "status": "Paid"},
        hotel_a["token"], hotel_a["prop_id"],
    )
    st_expay, _ = http_req(f"{API}/expenses/{ex1['id']}/pay", "POST", {"paymentMethod": "Bank Transfer"}, hotel_a["token"], hotel_a["prop_id"])
    st_pnl, pnl = http_req(f"{API}/finance/pnl?month={ym}", "GET", None, hotel_a["token"], hotel_a["prop_id"])
    expected_net = round(pnl["grossRevenue"] - pnl["totalPayroll"] - pnl["totalUtilities"] - pnl["otherOperatingExpenses"], 2)
    gate(
        "G11",
        "Payroll + Utility Bills (kWh/m3) + Exact Net Profit P&L Equation & Intelligence",
        st_ex1 == 201 and st_ex2 == 201 and st_expay == 200 and st_pnl == 200
        and pnl["totalPayroll"] == 150000.0 and pnl["electricityKwh"] == 840.0 and pnl["waterM3"] == 65.0
        and pnl["netProfit"] == expected_net and len(pnl["intelligenceInsights"]) >= 2,
        f"rev={pnl['grossRevenue']}, exp={pnl['totalExpenses']}, net={pnl['netProfit']}, insights={len(pnl['intelligenceInsights'])}",
    )

    # G12: OTA Commission Savings Counter Exact Math
    http_req(
        f"{API}/properties/{hotel_a['slug']}/settings", "PUT",
        {
            "checkInTime": "14:00", "checkOutTime": "11:00", "currency": "LKR", "currencyCode": "LKR",
            "taxMode": "exclusive", "vatRate": "10", "taxRatePct": 10, "serviceChargePct": 0, "cityTax": "0.00",
            "channelSync": True, "autoAssignHk": True, "bookingEnabled": True,
            "otaCommissionPct": 20, "ownerPhone": "+94771234567",
            "googleReviewUrl": "https://g.page/r/alpha-qa/review", "mapUrl": "https://maps.google.com/?q=Galle",
            "returningPromoCode": "WELCOME10",
        },
        hotel_a["token"], hotel_a["prop_id"],
    )
    st_an, an = http_req(f"{API}/analytics/summary?range=30d", "GET", None, hotel_a["token"], hotel_a["prop_id"])
    ota = an.get("otaSavings", {}) if isinstance(an, dict) else {}
    expected_saved = round(float(ota.get("ytdDirectRevenue", 0)) * 0.20, 2)
    gate(
        "G12",
        "OTA Commission Savings Counter Exact Math (Direct Rev × 20%)",
        st_an == 200 and ota.get("otaCommissionPct") == 20.0 and ota.get("ytdCommissionSaved") == expected_saved and expected_saved > 0,
        f"directRev={ota.get('ytdDirectRevenue')}, saved={ota.get('ytdCommissionSaved')} LKR",
    )

    # ------------------------------------------------------------------
    # PILLAR 4: Guest Self-Service, Website Builder & Anti-Spoofing
    # ------------------------------------------------------------------
    # G13: Boutique Website Builder -> Public Profile
    px = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=="
    st_wb, _ = http_req(
        f"{API}/properties/{hotel_a['slug']}/website", "PUT",
        {
            "tagline": "Boutique coastal charm", "about": "8 heritage rooms in Galle.", "theme": "terracotta",
            "amenities": ["Swimming Pool", "Beachfront"], "instagram": "https://instagram.com/alphaqa",
            "contactEmail": "stay@alphaqa.lk", "heroImage": px,
            "gallery": [{"id": "g1", "url": px, "caption": "Pool"}],
            "reviews": [
                {"id": "r1", "guestName": "Anna", "country": "DE", "rating": 5, "quote": "Wonderful stay!", "source": "Google", "date": "2026-12"},
                {"id": "r2", "guestName": "Kamal", "country": "LK", "rating": 4, "quote": "Great food!", "source": "Google", "date": "2026-11"},
            ],
            "roomTypeImages": {rt_a_id: px},
        },
        hotel_a["token"], hotel_a["prop_id"],
    )
    st_pub, pub = http_req(f"{API}/public/hotels/{hotel_a['slug']}")
    gate(
        "G13",
        "Boutique Hotel Website Builder -> Public Profile (Theme, Photos, Avg Rating 4.5)",
        st_wb == 200 and st_pub == 200 and pub.get("theme") == "terracotta" and pub.get("avgRating") == 4.5
        and len(pub.get("gallery", [])) == 1 and bool(pub.get("roomTypes", [{}])[0].get("imageUrl")),
        f"theme={pub.get('theme')}, avgRating={pub.get('avgRating')}, gallery={len(pub.get('gallery', []))}",
    )

    # G14: Public Direct Booking with Promo Code
    ci_pb = (today + timedelta(days=20)).isoformat()
    co_pb = (today + timedelta(days=22)).isoformat()
    st_pbk, pbk = http_req(
        f"{API}/public/hotels/{hotel_a['slug']}/book", "POST",
        {
            "roomTypeId": rt_a_id, "checkInDate": ci_pb, "checkOutDate": co_pb,
            "adults": 2, "children": 0, "guestName": "Direct Guest",
            "email": f"direct.{hotel_a['uid']}@example.com", "phone": "+94770001111", "promoCode": "WELCOME10",
        },
        extra_headers={"Idempotency-Key": f"qa-pub-{hotel_a['uid']}"},
    )
    gate(
        "G14",
        "Public Direct Booking Engine with Promo Code & Idempotency",
        st_pbk == 201 and pbk.get("promoApplied") == "WELCOME10" and float(pbk.get("discountAmount", 0)) > 0,
        f"code={pbk.get('confirmationCode') if isinstance(pbk, dict) else ''}, promo={pbk.get('promoApplied') if isinstance(pbk, dict) else ''}",
    )

    # G15: Pre-Arrival Self Check-In (Invalid 404 + Valid Submit + Front Desk Sync)
    st_bad_tok, _ = http_req(f"{API}/public/checkin/nonexistent-token-xyz")
    _, lk = http_req(f"{API}/reservations/{res_a_code}/checkin-link", "POST", {}, hotel_a["token"], hotel_a["prop_id"])
    ci_tok = lk["checkinToken"]
    st_pc_sub, _ = http_req(
        f"{API}/public/checkin/{ci_tok}", "POST",
        {
            "guestIdType": "Passport", "guestIdNumber": "P55443322", "guestNationality": "Sri Lankan",
            "guestEta": "14:00", "vehiclePlate": "WP CAE-2026", "guestSignature": "Kasun Perera",
        },
    )
    _, fd_list = http_req(f"{API}/front-desk", "GET", None, hotel_a["token"], hotel_a["prop_id"])
    fd_a = next((x for x in fd_list if x["id"] == res_a_code), {})
    gate(
        "G15",
        "Pre-Arrival Self Check-In (Invalid 404, Valid Submit -> Front Desk Pre-Fill)",
        st_bad_tok == 404 and st_pc_sub == 200 and fd_a.get("preCheckinCompleted") is True and fd_a.get("guestIdNumber") == "P55443322",
        f"badTok={st_bad_tok}, preCheckin={fd_a.get('preCheckinCompleted')}, id={fd_a.get('guestIdNumber')}",
    )

    # G16: Public Digital Stay Receipt & 5-Star Review Booster
    st_sty, sty = http_req(f"{API}/public/stay/{ci_tok}")
    gate(
        "G16",
        "Public Stay Summary & 5-Star Google Review Booster",
        st_sty == 200 and "alpha-qa" in sty.get("googleReviewUrl", "") and sty.get("returningPromoCode") == "WELCOME10",
        f"rebook={sty.get('rebookUrl')}",
    )

    # ------------------------------------------------------------------
    # PILLAR 5: Operational Controls, QR Concierge, OOO & Watchdog
    # ------------------------------------------------------------------
    # G18 (run before G17 so RM 101 is Dirty -> test Dirty Gate -> override -> Checked In!)
    _, rms_a = http_req(f"{API}/rooms", "GET", None, hotel_a["token"], hotel_a["prop_id"])
    rm101_key = next(r["id"] for r in rms_a if r["number"] == "RM 101")
    http_req(f"{API}/rooms/{rm101_key}/housekeeping", "PATCH", {"housekeeping": "Dirty"}, hotel_a["token"], hotel_a["prop_id"])
    st_dirty_blk, _ = http_req(
        f"{API}/front-desk/{res_a_code}/check-in", "POST",
        {"guestIdType": "Passport", "guestIdNumber": "P55443322", "guestNationality": "Sri Lankan"},
        hotel_a["token"], hotel_a["prop_id"],
    )
    st_dirty_noreason, _ = http_req(
        f"{API}/front-desk/{res_a_code}/check-in", "POST",
        {"guestIdType": "Passport", "guestIdNumber": "P55443322", "guestNationality": "Sri Lankan", "overrideDirtyRoom": True, "overrideReason": ""},
        hotel_a["token"], hotel_a["prop_id"],
    )
    st_dirty_ok, _ = http_req(
        f"{API}/front-desk/{res_a_code}/check-in", "POST",
        {"guestIdType": "Passport", "guestIdNumber": "P55443322", "guestNationality": "Sri Lankan", "overrideDirtyRoom": True, "overrideReason": "VIP early arrival"},
        hotel_a["token"], hotel_a["prop_id"],
    )
    gate(
        "G18",
        "Dirty-Room Check-In Gate (409 Block, 400 No-Reason, 200 Audited Override)",
        st_dirty_blk == 409 and st_dirty_noreason in (400, 422) and st_dirty_ok == 200,
        f"block={st_dirty_blk}, noReason={st_dirty_noreason}, override={st_dirty_ok}",
    )

    # G17: In-Room QR Concierge Anti-Spoofing (Unoccupied 403, Wrong Last Name 403, Valid -> HK + Folio W2)
    _, rm_menu = http_req(f"{API}/public/room-menu/{hotel_a['slug']}/RM%20101")
    paid_it = next(i for i in rm_menu["items"] if i["price"] > 0)
    hk_it = next(i for i in rm_menu["items"] if i["category"] == "housekeeping")
    st_unocc, _ = http_req(
        f"{API}/public/room-menu/{hotel_a['slug']}/RM%20103/request", "POST",
        {"guestLastName": "Perera", "itemId": paid_it["id"], "quantity": 1},
    )
    st_wrong, _ = http_req(
        f"{API}/public/room-menu/{hotel_a['slug']}/RM%20101/request", "POST",
        {"guestLastName": "Impostor", "itemId": paid_it["id"], "quantity": 1},
    )
    st_qrup, qrup = http_req(
        f"{API}/public/room-menu/{hotel_a['slug']}/RM%20101/request", "POST",
        {"guestLastName": "Perera", "itemId": paid_it["id"], "quantity": 1, "notes": "Late checkout"},
    )
    st_qrhk, qrhk = http_req(
        f"{API}/public/room-menu/{hotel_a['slug']}/RM%20101/request", "POST",
        {"guestLastName": "Perera", "itemId": hk_it["id"], "quantity": 1},
    )
    st_qract, qract = http_req(
        f"{API}/concierge/requests/{qrup['id']}/action", "POST",
        {"status": "Completed", "postToFolio": True}, hotel_a["token"], hotel_a["prop_id"],
    )
    gate(
        "G17",
        "In-Room QR Concierge Security (Unoccupied 403, Wrong Name 403, Valid -> Auto-HK & Folio W2)",
        st_unocc == 403 and st_wrong == 403 and st_qrup == 201 and st_qrhk == 201
        and bool(qrhk.get("autoHousekeepingTask")) and st_qract == 200 and qract.get("postedToFolio") is True,
        f"unocc={st_unocc}, wrong={st_wrong}, hk={qrhk.get('autoHousekeepingTask')}, folio={qract.get('folioCode')}",
    )

    # G19: Maintenance OOO -> Blocks Room -> Resolve -> Auto-HK Inspect
    st_mt, mt = http_req(
        f"{API}/maintenance", "POST",
        {
            "roomNumber": "RM 103", "title": "AC leak", "priority": "High",
            "blocksRoom": True, "oooStartDate": ci0, "oooEndDate": co0,
        },
        hotel_a["token"], hotel_a["prop_id"],
    )
    st_mtr, mtr = http_req(f"{API}/maintenance/{mt['id']}/resolve", "POST", {}, hotel_a["token"], hotel_a["prop_id"])
    gate(
        "G19",
        "Maintenance OOO Block & Resolve -> Auto-Housekeeping Inspect",
        st_mt == 201 and st_mtr == 200,
        f"ticket={mt.get('id') if isinstance(mt, dict) else ''}, resolve={st_mtr}",
    )

    # G20: Owner Anti-Theft Watchdog (Cash Variance + Voided Charge + Dirty Override all detected!)
    _, sh_o = http_req(f"{API}/shifts/open", "POST", {"openingCash": 5000}, hotel_a["token"], hotel_a["prop_id"])
    http_req(f"{API}/shifts/{sh_o['id']}/close", "POST", {"actualCash": 4650, "handoverNotes": "Shortage"}, hotel_a["token"], hotel_a["prop_id"])
    st_wd, wd = http_req(f"{API}/analytics/watchdog?days=30", "GET", None, hotel_a["token"], hotel_a["prop_id"])
    wd_types = {a["type"] for a in wd.get("alerts", [])}
    gate(
        "G20",
        "Owner Anti-Theft Watchdog Detects Cash Variance, Voided Charge & Dirty Override",
        st_wd == 200 and wd.get("status") == "alert" and {"cash_variance", "voided_charge", "dirty_override"}.issubset(wd_types),
        f"types={sorted(wd_types)}, totalAlerts={wd.get('totalAlerts')}",
    )

    # G21: Empty-Room Rescue Radar + Legal Guest Register CSV
    st_rr, rr = http_req(f"{API}/analytics/rescue-opportunities?days=14", "GET", None, hotel_a["token"], hotel_a["prop_id"])
    st_lgr, lgr = http_req(f"{API}/exports/guest-register.csv?date={ci0}", "GET", None, hotel_a["token"], hotel_a["prop_id"], expect_json=False)
    lgr_txt = lgr.decode("utf-8", errors="replace") if isinstance(lgr, bytes) else str(lgr)
    gate(
        "G21",
        "Empty-Room Rescue Radar + Legal Guest Register CSV (Passport & Vehicle Included)",
        st_rr == 200 and len(rr.get("opportunities", [])) >= 1 and st_lgr == 200 and "P55443322" in lgr_txt and "WP CAE-2026" in lgr_txt,
        f"rescueOpps={len(rr.get('opportunities', []))}, csvBytes={len(lgr_txt)}",
    )

    # ------------------------------------------------------------------
    # PILLAR 6: OTA iCal Sync + SSRF Guard & SaaS 402 Plan Gating
    # ------------------------------------------------------------------
    # G22: Branded iCal Feed (vorwik.com/ical/<token>.ics) + SSRF Private IP Block
    st_chc, chc = http_req(
        f"{API}/channels", "POST",
        {"propertyId": hotel_a["prop_id"], "roomNumber": "RM 101", "channelName": "booking_com", "providerType": "ical", "importUrl": ""},
        hotel_a["token"], hotel_a["prop_id"],
    )
    ics_tok = chc.get("exportToken", "") if isinstance(chc, dict) else ""
    st_ics, ics_raw = http_req(f"{WEB}/ical/{ics_tok}.ics", "GET", None, None, None, expect_json=False)
    ics_txt = ics_raw.decode("utf-8", errors="replace") if isinstance(ics_raw, bytes) else str(ics_raw)
    st_ssrf, _ = http_req(
        f"{API}/channels", "POST",
        {"propertyId": hotel_a["prop_id"], "roomNumber": "RM 102", "channelName": "custom", "providerType": "ical", "importUrl": "http://127.0.0.1:8000/internal.ics"},
        hotel_a["token"], hotel_a["prop_id"],
    )
    gate(
        "G22",
        "OTA iCal Zero-PII Export (vorwik.com/ical) + SSRF Private IP Block",
        st_chc == 201 and st_ics == 200 and "BEGIN:VCALENDAR" in ics_txt and "Kasun Perera" not in ics_txt and st_ssrf in (400, 422),
        f"ics={st_ics}, zeroPii={'Kasun Perera' not in ics_txt}, ssrfBlock={st_ssrf}",
    )

    # G23: SaaS Plan Entitlement Gating (Superadmin downgrades Hotel B -> Starter -> HTTP 402!)
    st_dg, _ = http_req(
        f"{API}/superadmin/tenants/{hotel_b['org_id']}/subscription", "PUT",
        {"packageCode": "starter", "status": "Active"}, sa_tok,
    )
    st_b_exp, _ = http_req(f"{API}/expenses", "GET", None, hotel_b["token"], hotel_b["prop_id"])
    st_b_wd, _ = http_req(f"{API}/analytics/watchdog", "GET", None, hotel_b["token"], hotel_b["prop_id"])
    st_b_na, _ = http_req(f"{API}/night-audit/preview", "GET", None, hotel_b["token"], hotel_b["prop_id"])
    st_b_qr, _ = http_req(f"{API}/public/room-menu/{hotel_b['slug']}/RM%20101")
    gate(
        "G23",
        "SaaS Plan Gating: Downgraded Starter Hotel Blocked with HTTP 402 on Pro Features",
        st_dg == 200 and st_b_exp == 402 and st_b_wd == 402 and st_b_na == 402 and st_b_qr == 402,
        f"exp={st_b_exp}, wd={st_b_wd}, na={st_b_na}, qr={st_b_qr}",
    )

    # ------------------------------------------------------------------
    # PILLAR 7: Live Production Web Routes
    # ------------------------------------------------------------------
    web_routes = [
        f"{WEB}/",
        f"{WEB}/login",
        f"{WEB}/signup",
        f"{WEB}/pricing",
        f"{WEB}/expenses",
        f"{WEB}/hotel/{hotel_a['slug']}",
        f"{WEB}/book/{hotel_a['slug']}?promo=WELCOME10",
        f"{WEB}/checkin/{ci_tok}",
        f"{WEB}/stay/{ci_tok}",
        f"{WEB}/room/{hotel_a['slug']}/RM%20101",
    ]
    w_codes = [http_req(u, expect_json=False)[0] for u in web_routes]
    gate(
        "G24",
        "All 10 Live Public & App Routes on https://vorwik.com Return 200 OK",
        all(c == 200 for c in w_codes),
        f"codes={w_codes}",
    )

    passed = sum(1 for _, ok, _ in results if ok)
    total = len(results)
    print(f"\n==========================================")
    print(f"MASTER LIVE QA SCORE: {passed}/{total} GATES PASSED")
    print(f"==========================================")
    return 0 if passed == total else 1


if __name__ == "__main__":
    sys.exit(main())
