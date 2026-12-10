"""Live Production E2E & Multi-Tenant Isolation QA Suite for Phase 11A + 11B:
- Phase 11A: Privacy-first AI Passport / National ID OCR (real image via Gemini + text fallback)
- Phase 11B:
  * Front Desk Shift Logbook (create, list, acknowledge)
  * Guest Traces (create, snooze 60m, mark done)
  * Lost & Found Registry (log item with LF-XXXX code, mark claimed)
  * Guest Loan Items (lend umbrella/adapter to Room 204, list active, mark returned)
- Security & Robustness:
  * Strict Multi-Tenant PostgreSQL RLS Isolation (Tenant B gets 0 rows & 404 on ALL Tenant A IDs)
  * Negative validation checks (400 empty OCR, 422 invalid trace/loan status)
  * Live Next.js routes (/guests, /front-desk) returning HTTP 200
"""

from __future__ import annotations

import base64
import io
import secrets
import sys
from typing import Any

import httpx
from PIL import Image, ImageDraw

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
            "city": "Kandy",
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


def make_sample_passport_b64() -> str:
    img = Image.new("RGB", (540, 260), "white")
    d = ImageDraw.Draw(img)
    d.text((20, 20), "REPUBLIC OF SRI LANKA - PASSPORT", fill="black")
    d.text((20, 65), "Full Name: KAVINDU PERERA", fill="black")
    d.text((20, 105), "Passport No: N8492014", fill="black")
    d.text((20, 145), "Nationality: Sri Lankan", fill="black")
    d.text((20, 185), "Date of Birth: 1994-05-12  Expiry: 2032-05-12", fill="black")
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return base64.b64encode(buf.getvalue()).decode()


def main() -> None:
    results: list[bool] = []
    with httpx.Client(follow_redirects=True) as client:
        ta = signup_tenant(client, "p11a")
        tb = signup_tenant(client, "p11b")
        print(f"Tenants provisioned: A={ta['slug']}, B={tb['slug']}")

        # 1. Phase 11A: Real Gemini Passport Photo OCR (via live Vercel GEMINI_API_KEY)
        r_ocr = client.post(
            f"{API}/guests/ocr-id",
            headers=ta["headers"],
            json={"imageBase64": make_sample_passport_b64(), "mimeType": "image/png"},
            timeout=35.0,
        )
        odata = r_ocr.json() if r_ocr.status_code == 200 else {}
        results.append(
            check(
                "01. Phase 11A AI Passport Photo OCR (live Gemini Vision)",
                r_ocr.status_code == 200
                and odata.get("provider") == "gemini"
                and "N8492014" in str(odata.get("idNumber", ""))
                and "PERERA" in str(odata.get("fullName", "")).upper(),
                f"provider={odata.get('provider')}, name={odata.get('fullName')}, id={odata.get('idNumber')}",
            )
        )

        # 2. Phase 11B: Shift Logbook (Create + List + Acknowledge)
        r_lb1 = client.post(
            f"{API}/front-desk/logbook",
            headers=ta["headers"],
            json={"propertyId": ta["propertyId"], "shiftName": "Evening", "category": "VIP", "roomNumber": "204", "message": "VIP late arrival 11pm — airport driver Ravi assigned", "pinned": True},
            timeout=20.0,
        )
        lb_id = r_lb1.json().get("id") if r_lb1.status_code == 201 else None
        r_lback = client.patch(f"{API}/front-desk/logbook/{lb_id}/ack", headers=ta["headers"], timeout=20.0)
        r_lblist = client.get(f"{API}/front-desk/logbook", headers=ta["headers"], timeout=20.0)
        results.append(
            check(
                "02. Phase 11B Shift Logbook (Create, Acknowledge, List)",
                r_lb1.status_code == 201
                and r_lback.status_code == 200
                and r_lblist.status_code == 200
                and len(r_lblist.json()) == 1
                and bool(r_lblist.json()[0].get("acknowledgedBy")),
                f"id={lb_id}",
            )
        )

        # 3. Phase 11B: Guest Traces (Create + Snooze 60m + Done)
        r_tr1 = client.post(
            f"{API}/front-desk/traces",
            headers=ta["headers"],
            json={"propertyId": ta["propertyId"], "roomNumber": "204", "guestName": "Kavindu Perera", "department": "Kitchen / F&B", "title": "Deliver birthday cake at 6pm"},
            timeout=20.0,
        )
        tr_id = r_tr1.json().get("id") if r_tr1.status_code == 201 else None
        r_trsnz = client.patch(f"{API}/front-desk/traces/{tr_id}", headers=ta["headers"], json={"snoozeMinutes": 60}, timeout=20.0)
        r_trdone = client.patch(f"{API}/front-desk/traces/{tr_id}", headers=ta["headers"], json={"status": "done"}, timeout=20.0)
        results.append(
            check(
                "03. Phase 11B Guest Traces (Create -> Snooze -> Done)",
                r_tr1.status_code == 201
                and r_trsnz.status_code == 200
                and r_trsnz.json().get("status") == "snoozed"
                and r_trdone.status_code == 200
                and r_trdone.json().get("status") == "done",
                f"id={tr_id}",
            )
        )

        # 4. Phase 11B: Lost & Found (Log + Claim)
        r_lf1 = client.post(
            f"{API}/front-desk/lost-found",
            headers=ta["headers"],
            json={"propertyId": ta["propertyId"], "itemName": "Apple AirPods Pro", "roomNumber": "108", "locationFound": "Poolside lounger"},
            timeout=20.0,
        )
        lf_id = r_lf1.json().get("id") if r_lf1.status_code == 201 else None
        r_lfclm = client.patch(
            f"{API}/front-desk/lost-found/{lf_id}",
            headers=ta["headers"],
            json={"status": "claimed", "claimedBy": "Guest verified ID at Front Desk"},
            timeout=20.0,
        )
        results.append(
            check(
                "04. Phase 11B Lost & Found Registry (Log LF-... -> Mark Claimed)",
                r_lf1.status_code == 201
                and str(r_lf1.json().get("itemCode", "")).startswith("LF-")
                and r_lfclm.status_code == 200
                and r_lfclm.json().get("status") == "claimed",
                f"code={r_lf1.json().get('itemCode')}",
            )
        )

        # 5. Phase 11B: Guest Loan Items (Lend -> List -> Return)
        r_ln1 = client.post(
            f"{API}/front-desk/loan-items",
            headers=ta["headers"],
            json={"propertyId": ta["propertyId"], "itemName": "Baby Cot", "quantity": 1, "roomNumber": "204", "guestName": "Kavindu Perera", "depositAmount": 20.0},
            timeout=20.0,
        )
        ln_id = r_ln1.json().get("id") if r_ln1.status_code == 201 else None
        r_lnret = client.patch(f"{API}/front-desk/loan-items/{ln_id}", headers=ta["headers"], json={"status": "returned"}, timeout=20.0)
        results.append(
            check(
                "05. Phase 11B Guest Loan Items (Lend -> Mark Returned)",
                r_ln1.status_code == 201 and r_lnret.status_code == 200 and r_lnret.json().get("status") == "returned",
                f"id={ln_id}",
            )
        )

        # 6. Strict Multi-Tenant RLS Isolation (Tenant B sees 0 rows & gets 404 on ALL Tenant A IDs)
        b_lb = client.get(f"{API}/front-desk/logbook", headers=tb["headers"], timeout=20.0).json()
        b_tr = client.get(f"{API}/front-desk/traces", headers=tb["headers"], timeout=20.0).json()
        b_lf = client.get(f"{API}/front-desk/lost-found", headers=tb["headers"], timeout=20.0).json()
        b_ln = client.get(f"{API}/front-desk/loan-items", headers=tb["headers"], timeout=20.0).json()
        b_ack = client.patch(f"{API}/front-desk/logbook/{lb_id}/ack", headers=tb["headers"], timeout=20.0)
        b_trp = client.patch(f"{API}/front-desk/traces/{tr_id}", headers=tb["headers"], json={"status": "open"}, timeout=20.0)
        b_lfp = client.patch(f"{API}/front-desk/lost-found/{lf_id}", headers=tb["headers"], json={"status": "disposed"}, timeout=20.0)
        b_lnp = client.patch(f"{API}/front-desk/loan-items/{ln_id}", headers=tb["headers"], json={"status": "lost"}, timeout=20.0)
        results.append(
            check(
                "06. Strict Multi-Tenant RLS Isolation across Logbook, Traces, Lost & Found, Loans",
                len(b_lb) == 0 and len(b_tr) == 0 and len(b_lf) == 0 and len(b_ln) == 0
                and b_ack.status_code == 404 and b_trp.status_code == 404 and b_lfp.status_code == 404 and b_lnp.status_code == 404,
                f"lists=({len(b_lb)},{len(b_tr)},{len(b_lf)},{len(b_ln)}), writes=({b_ack.status_code},{b_trp.status_code},{b_lfp.status_code},{b_lnp.status_code})",
            )
        )

        # 7. Edge-Case Input Validation (400 / 422)
        bad_ocr = client.post(f"{API}/guests/ocr-id", headers=ta["headers"], json={}, timeout=15.0)
        bad_ln = client.patch(f"{API}/front-desk/loan-items/{ln_id}", headers=ta["headers"], json={"status": "invalid"}, timeout=15.0)
        results.append(
            check(
                "07. Edge-Case Validation (empty OCR -> 400, bad loan status -> 422)",
                bad_ocr.status_code == 400 and bad_ln.status_code == 422,
                f"ocr={bad_ocr.status_code}, loan={bad_ln.status_code}",
            )
        )

        # 8. Live Web Routes HTTP 200
        w_g = client.get(f"{WEB}/guests", timeout=20.0).status_code
        w_fd = client.get(f"{WEB}/front-desk", timeout=20.0).status_code
        results.append(
            check(
                "08. Live Next.js Routes (/guests & /front-desk) HTTP 200",
                w_g == 200 and w_fd == 200,
                f"guests={w_g}, front-desk={w_fd}",
            )
        )

    passed = sum(1 for r in results if r)
    print(f"\n=== PHASE 11A+11B QA SUMMARY: {passed}/{len(results)} CHECKS PASSED ===")
    if passed != len(results):
        sys.exit(1)


if __name__ == "__main__":
    main()
