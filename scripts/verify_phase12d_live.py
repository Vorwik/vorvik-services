"""Live E2E & Cross-Tenant RLS verification for Phase 12D (Migration Importer, Automations, Unified Inbox, Forecast & MCP)."""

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

    # 1. CSV Migration Preview & Commit (Guests)
    csv_sample = "Guest Name,Email,Mobile,City\nQA Migrated Traveler,mig-qa@vorwikqa.com,+94771112233,Kandy\n"
    st, prev = req(
        "POST",
        "/migrations/preview",
        token=tok,
        prop_id=prop_id,
        body={"kind": "guests", "preset": "ezee", "csvText": csv_sample},
    )
    assert st == 200 and prev["validCount"] == 1, f"Migration preview failed: {st} {prev}"
    st, comm = req(
        "POST",
        "/migrations/commit",
        token=tok,
        prop_id=prop_id,
        body={"propertyId": prop_id, "kind": "guests", "csvText": csv_sample, "mapping": prev["suggestedMapping"]},
    )
    assert st == 200 and comm["imported"] == 1, f"Migration commit failed: {st} {comm}"
    print("[OK] CSV Migration (eZee preset) preview & commit verified")

    # 2. Rule Automation & Approval Queue + Unified Guest Inbox
    st, rules = req("GET", f"/automations/rules?property_id={prop_id}", token=tok, prop_id=prop_id)
    assert st == 200 and len(rules) >= 3, f"Automation rules seed failed: {st} {rules}"
    st, ev = req("POST", f"/automations/evaluate?property_id={prop_id}", token=tok, prop_id=prop_id)
    assert st == 200, f"Evaluate failed: {st} {ev}"
    st, runs = req("GET", f"/automations/runs?property_id={prop_id}", token=tok, prop_id=prop_id)
    assert st == 200
    print(f"[OK] Automation rules ({len(rules)}) & evaluator (queued={ev['queued']}) verified")

    st, msg_c = req(
        "POST",
        "/inbox",
        token=tok,
        prop_id=prop_id,
        body={
            "propertyId": prop_id,
            "guestName": "QA Inbox Guest",
            "phoneOrEmail": "+94770000111",
            "channel": "WhatsApp",
            "direction": "outbound",
            "subject": "Airport Pickup Info",
            "body": "Welcome to Ceylon Coast Villa!",
        },
    )
    assert st in (200, 201), f"Inbox create failed: {st} {msg_c}"
    st, inbox = req("GET", f"/inbox?property_id={prop_id}", token=tok, prop_id=prop_id)
    assert st == 200 and any(m["id"] == msg_c["id"] for m in inbox)
    print("[OK] Unified Guest Inbox verified")

    # 3. 30-Day AI Occupancy Forecast
    st, fc = req("GET", f"/analytics/forecast?days=14&property_id={prop_id}", token=tok, prop_id=prop_id)
    assert st == 200 and len(fc["forecast"]) == 14, f"Forecast failed: {st} {fc}"
    print(f"[OK] Occupancy Forecast (avg={fc['avgForecastOccupancyPct']}%, rooms={fc['totalSellableRooms']})")

    # 4. Governed AI MCP Gateway
    st, mcp_init = req("POST", "/mcp", token=tok, prop_id=prop_id, body={"jsonrpc": "2.0", "id": 1, "method": "initialize"})
    assert st == 200 and mcp_init["result"]["serverInfo"]["name"] == "vorwik-pms-mcp", f"MCP init failed: {st} {mcp_init}"
    st, mcp_call = req(
        "POST",
        "/mcp",
        token=tok,
        prop_id=prop_id,
        body={"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "get_occupancy_summary", "arguments": {}}},
    )
    assert st == 200 and "occupancyPct" in mcp_call["result"]["structuredContent"], f"MCP tool failed: {st} {mcp_call}"
    print("[OK] Governed MCP JSON-RPC tool gateway verified")

    # 5. Cross-tenant RLS Isolation
    b_email = f"qa-p12d-{uuid4().hex[:8]}@vorwikqa.com"
    st, b_reg = req(
        "POST",
        "/auth/signup-hotel",
        body={
            "full_name": "Tenant B P12D",
            "email": b_email,
            "password": "QaIsolation!2026",
            "hotel_name": f"QA P12D Iso {uuid4().hex[:4]}",
            "city": "Galle",
            "country": "Sri Lanka",
            "currency_code": "USD",
        },
    )
    assert st in (200, 201)
    b_tok = b_reg.get("access_token") or b_reg.get("accessToken")
    st, b_inbox = req("GET", "/inbox", token=b_tok)
    assert st == 200 and not any(m["id"] == msg_c["id"] for m in b_inbox), f"RLS leak on inbox: {b_inbox}"
    st, b_imp = req("POST", f"/superadmin/impersonate/{props[0]['organizationId']}" if "organizationId" in props[0] else "/superadmin/impersonate/a107ca73-6e90-4322-a55d-0334bb28032a", token=b_tok)
    assert st == 403, f"Non-superadmin impersonate must return 403, got {st}"
    print("[OK] Cross-tenant RLS + Superadmin Impersonate RBAC verified")

    print("\nALL PHASE 12D LIVE QA CHECKS PASSED.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
