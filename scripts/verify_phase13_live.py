"""Live E2E verification for Phase 13: Sales WhatsApp Config, Person-First Signup + Email PIN Guard, Sign-In PIN & Password Reset."""

from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.request
from uuid import uuid4

API_BASE = os.environ.get("VORWIK_API_BASE", "https://api.vorwik.com/api/v1").rstrip("/")
QA_EMAIL = os.environ.get("VORWIK_QA_EMAIL", "")
QA_PASSWORD = os.environ.get("VORWIK_QA_PASSWORD", "")
SUPERADMIN_EMAIL = os.environ.get("VORWIK_SUPERADMIN_EMAIL", "superadmin@vorwik.com")
SUPERADMIN_PASSWORD = os.environ.get("VORWIK_SUPERADMIN_PASSWORD", "VorvikAdmin2026!")


def req(method: str, path: str, token: str | None = None, body: dict | None = None):
    url = f"{API_BASE}{path}"
    headers = {"Accept": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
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
    # 1. Public Sales WhatsApp config + Superadmin update + Non-superadmin guard
    st, cfg0 = req("GET", "/public/sales-config")
    assert st == 200 and "whatsappNumber" in cfg0 and "defaultPrompt" in cfg0, f"Public sales-config failed: {st} {cfg0}"
    print(f"[OK] GET /public/sales-config returned {cfg0['whatsappNumber']}")

    if QA_EMAIL and QA_PASSWORD:
        st, qa_login = req("POST", "/auth/login", body={"email": QA_EMAIL, "password": QA_PASSWORD})
        assert st == 200, f"Existing verified user login failed (regression!): {st} {qa_login}"
        qa_tok = qa_login["access_token"]
        st, forbid_cfg = req(
            "PUT",
            "/superadmin/sales-config",
            token=qa_tok,
            body={"whatsappNumber": "+94779999999", "defaultPrompt": "Hack"},
        )
        assert st == 403, f"Non-superadmin PUT /superadmin/sales-config should be 403, got {st}"
        print("[OK] Existing verified user login OK + Superadmin sales-config RBAC enforced (403)")

    # Test Superadmin live update + restore
    st, sa_login = req("POST", "/auth/login", body={"email": SUPERADMIN_EMAIL, "password": SUPERADMIN_PASSWORD})
    if st == 200 and sa_login.get("access_token"):
        sa_tok = sa_login["access_token"]
        test_num = "+94771112233"
        test_prompt = "Hello VORWIK Sales! Tell me about {package} for {hotel} ({rooms} rooms)."
        st, upd = req(
            "PUT",
            "/superadmin/sales-config",
            token=sa_tok,
            body={"whatsappNumber": test_num, "defaultPrompt": test_prompt},
        )
        assert st == 200 and upd["whatsappNumber"] == test_num, f"Superadmin update failed: {st} {upd}"
        st, cfg1 = req("GET", "/public/sales-config")
        assert st == 200 and cfg1["whatsappNumber"] == test_num and cfg1["defaultPrompt"] == test_prompt
        # Restore prior number/prompt cleanly
        req(
            "PUT",
            "/superadmin/sales-config",
            token=sa_tok,
            body={"whatsappNumber": cfg0["whatsappNumber"], "defaultPrompt": cfg0["defaultPrompt"]},
        )
        print("[OK] Superadmin updated & persisted Sales WhatsApp number + prompt live")
    else:
        print(f"[WARN] Superadmin login skipped ({st}) — set VORWIK_SUPERADMIN_EMAIL/PASSWORD to test PUT")

    # 2. Person-first signup enforcement: direct hotel signup & unauthenticated setup-hotel must be blocked
    st, blocked_hotel = req(
        "POST",
        "/auth/signup-hotel",
        body={
            "full_name": "Bypass Tester",
            "email": f"bypass-{uuid4().hex[:6]}@vorwikqa.com",
            "password": "StrongPass!2026",
            "hotel_name": "Bypass Hotel",
            "city": "Colombo",
        },
    )
    assert st == 403, f"Unverified direct /auth/signup-hotel must return 403, got {st}: {blocked_hotel}"

    st, unauth_setup = req(
        "POST",
        "/auth/setup-hotel",
        body={"hotel_name": "NoAuth Hotel", "city": "Colombo"},
    )
    assert st == 401, f"Unauthenticated /auth/setup-hotel must return 401, got {st}: {unauth_setup}"
    print("[OK] Direct unverified hotel registration blocked (403) & setup-hotel requires auth (401)")

    # 3. Person signup creates unverified person -> password login blocked with EMAIL_NOT_VERIFIED
    p_email = f"qa-person-{uuid4().hex[:8]}@vorwikqa.com"
    p_pw = "PersonPass!2026"
    st, sp = req(
        "POST",
        "/auth/signup-person",
        body={"full_name": "QA Person", "email": p_email, "password": p_pw},
    )
    assert st == 201 and sp.get("requiresEmailVerification") is True, f"signup-person failed: {st} {sp}"
    assert "access_token" not in sp, "Unverified signup-person must NOT issue an active JWT!"

    st, uv_login = req("POST", "/auth/login", body={"email": p_email, "password": p_pw})
    assert st == 403 and uv_login.get("detail") == "EMAIL_NOT_VERIFIED", f"Unverified login must return EMAIL_NOT_VERIFIED 403, got {st}: {uv_login}"

    st, bad_pin = req("POST", "/auth/verify-email-pin", body={"email": p_email, "pin": "000000"})
    assert st == 400, f"Wrong verification PIN must fail cleanly with 400, got {st}: {bad_pin}"

    st, resend = req("POST", "/auth/resend-verification-pin", body={"email": p_email})
    assert st == 200
    print("[OK] Person signup -> unverified login guard (EMAIL_NOT_VERIFIED) -> PIN rejection verified")

    # 4. Separate Sign-In PIN must be disabled (410) & Password Reset PIN flow active
    st, spin_req = req("POST", "/auth/signin-pin/request", body={"email": p_email})
    assert st == 410, f"Separate Email PIN login must return 410, got {st}: {spin_req}"
    st, spin_bad = req("POST", "/auth/signin-pin/verify", body={"email": p_email, "pin": "111111"})
    assert st == 410, f"Separate Email PIN verify must return 410, got {st}: {spin_bad}"

    st, fp_req = req("POST", "/auth/forgot-password", body={"email": p_email})
    assert st == 200
    st, fp_bad = req("POST", "/auth/reset-password", body={"email": p_email, "pin": "222222", "new_password": "NewPassword!2026"})
    assert st == 400
    print("[OK] Separate Email PIN login disabled (410) & Forgot/Reset Password PIN flow verified")

    print("\nALL PHASE 13 LIVE QA CHECKS PASSED.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
