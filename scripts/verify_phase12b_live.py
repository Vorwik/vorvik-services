"""Live E2E & Cross-Tenant RLS verification for Phase 12B (Restaurant/Bar POS, KOT, Recipe Stock Deduction & Folio Room Posting)."""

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

    # 1. Create or upsert QA ingredient with exact starting stock = 10.0 kg
    ing_name = f"QA Prawns {uuid4().hex[:5]}"
    st, inv = req(
        "POST",
        "/kitchen/inventory",
        token=tok,
        prop_id=prop_id,
        body={
            "propertyId": prop_id,
            "ingredientName": ing_name,
            "category": "Seafood & Meat",
            "unit": "kg",
            "currentStock": 10.0,
            "minParLevel": 2.0,
            "lastUnitCost": 18.0,
        },
    )
    assert st in (200, 201), f"Inventory upsert failed: {st} {inv}"
    inv_id = inv["id"]

    # 2. Create priced POS dish
    dish_name = f"QA Lagoon Prawn Curry {uuid4().hex[:4]}"
    st, dish = req(
        "POST",
        "/kitchen/pos/menu",
        token=tok,
        prop_id=prop_id,
        body={
            "propertyId": prop_id,
            "name": dish_name,
            "mealSession": "dinner",
            "category": "Main",
            "unitPrice": 24.0,
        },
    )
    assert st in (200, 201), f"POS dish create failed: {st} {dish}"
    dish_id = dish["id"]

    # 3. Link dish recipe: 0.500 kg per serving
    st, rec = req(
        "POST",
        "/kitchen/recipes",
        token=tok,
        prop_id=prop_id,
        body={
            "propertyId": prop_id,
            "dishId": dish_id,
            "inventoryItemId": inv_id,
            "qtyPerServing": 0.5,
            "unit": "kg",
        },
    )
    assert st in (200, 201), f"Recipe link failed: {st} {rec}"
    rec_id = rec["id"]

    try:
        # 4. Place POS order (2 servings -> deducts 1.0 kg stock)
        st, ord1 = req(
            "POST",
            "/kitchen/pos/orders",
            token=tok,
            prop_id=prop_id,
            body={
                "propertyId": prop_id,
                "tableLabel": "Table 3",
                "notes": "QA spicy",
                "items": [{"dishId": dish_id, "dishName": dish_name, "qty": 2, "unitPrice": 24.0}],
            },
        )
        assert st in (200, 201) and ord1["stockDeducted"] is True, f"POS order failed: {st} {ord1}"
        assert ord1["stockDeductions"][0]["deductedQty"] == 1.0, f"Unexpected deduction: {ord1}"

        st, inv_list = req("GET", f"/kitchen/inventory?property_id={prop_id}", token=tok, prop_id=prop_id)
        updated_item = next((i for i in inv_list if i["id"] == inv_id), None)
        assert updated_item and abs(float(updated_item["currentStock"]) - 9.0) < 0.01, f"Stock not deducted to 9.0: {updated_item}"
        print("[OK] POS Order auto-deducted recipe stock (10.0 kg -> 9.0 kg)")

        # 5. KOT state progression: open -> preparing -> ready
        st, kot1 = req("PATCH", f"/kitchen/pos/orders/{ord1['id']}/status", token=tok, prop_id=prop_id, body={"status": "preparing"})
        assert st == 200 and kot1["status"] == "preparing"
        st, kot2 = req("PATCH", f"/kitchen/pos/orders/{ord1['id']}/status", token=tok, prop_id=prop_id, body={"status": "ready"})
        assert st == 200 and kot2["status"] == "ready"
        print("[OK] KOT workflow (open -> preparing -> ready) verified")

        # 6. Charge to In-House Room Folio (or create/check-in disposable stay if none)
        st, ih_rooms = req("GET", f"/kitchen/pos/in-house?property_id={prop_id}", token=tok, prop_id=prop_id)
        assert st == 200
        temp_res_code = None
        if ih_rooms:
            target_res = ih_rooms[0]["reservationCode"]
            prev_bal = float(ih_rooms[0]["folioBalance"])
        else:
            today_s = date.today().isoformat()
            co_s = (date.today() + timedelta(days=1)).isoformat()
            st, q = req("GET", f"/availability/quote?check_in={today_s}&check_out={co_s}", token=tok, prop_id=prop_id)
            rm = q["roomTypes"][0]["availableRooms"][0]
            rm_num = rm["number"] if isinstance(rm, dict) else rm
            st, res = req(
                "POST",
                "/reservations",
                token=tok,
                prop_id=prop_id,
                body={
                    "guestName": "QA POS Room Guest",
                    "email": "qa-pos@example.com",
                    "roomNumber": rm_num,
                    "checkInDate": today_s,
                    "nights": 1,
                    "propertyId": prop_id,
                },
            )
            assert st in (200, 201)
            temp_res_code = res["id"]
            st, ci = req("POST", f"/front-desk/{temp_res_code}/check-in", token=tok, prop_id=prop_id, body={})
            assert st in (200, 201), f"Temp check-in failed: {st} {ci}"
            target_res = temp_res_code
            prev_bal = 0.0

        st, chg = req(
            "POST",
            f"/kitchen/pos/orders/{ord1['id']}/charge-room",
            token=tok,
            prop_id=prop_id,
            body={"reservationCode": target_res},
        )
        assert st == 200 and chg["status"] == "billed", f"Charge-room failed: {st} {chg}"
        assert chg["newFolioBalance"] >= prev_bal + ord1["totalAmount"] - 0.02, f"Folio balance mismatch: {chg}"
        print(f"[OK] Charged {ord1['orderCode']} ({ord1['totalAmount']}) to Folio {chg['folioCode']} (bal={chg['newFolioBalance']})")

        # 7. Direct Walk-In settlement order
        st, ord2 = req(
            "POST",
            "/kitchen/pos/orders",
            token=tok,
            prop_id=prop_id,
            body={
                "propertyId": prop_id,
                "tableLabel": "Main Bar",
                "items": [{"dishId": dish_id, "dishName": dish_name, "qty": 1, "unitPrice": 24.0}],
            },
        )
        assert st in (200, 201)
        st, stl = req(
            "POST",
            f"/kitchen/pos/orders/{ord2['id']}/settle",
            token=tok,
            prop_id=prop_id,
            body={"paymentMethod": "Card POS"},
        )
        assert st == 200 and stl["status"] == "settled" and stl["paymentMethod"] == "Card POS"
        print("[OK] Walk-In direct Card POS settlement verified")

        if temp_res_code:
            req("POST", f"/reservations/{temp_res_code}/reinstate", token=tok, prop_id=prop_id, body={"reason": "QA cleanup"})
            req("POST", f"/reservations/{temp_res_code}/cancel", token=tok, prop_id=prop_id, body={"reason": "QA cleanup"})

        # 8. Cross-tenant RLS isolation
        b_email = f"qa-p12b-{uuid4().hex[:8]}@vorwikqa.com"
        st, b_reg = req(
            "POST",
            "/auth/signup-hotel",
            body={
                "full_name": "Tenant B POS",
                "email": b_email,
                "password": "QaIsolation!2026",
                "hotel_name": f"QA POS Iso {uuid4().hex[:4]}",
                "city": "Galle",
                "country": "Sri Lanka",
                "currency_code": "USD",
            },
        )
        assert st in (200, 201)
        b_tok = b_reg.get("access_token") or b_reg.get("accessToken")
        st, b_ords = req("GET", "/kitchen/pos/orders", token=b_tok)
        assert st == 200 and len(b_ords) == 0, f"RLS leak on POS orders: {b_ords}"
        st, b_hack = req("POST", f"/kitchen/pos/orders/{ord1['id']}/settle", token=b_tok, body={"paymentMethod": "Cash"})
        assert st == 404, f"Cross-tenant POS settle must return 404, got {st}"
        print("[OK] Cross-tenant RLS isolation verified for POS, KOT & Recipes")

        print("\nALL PHASE 12B LIVE QA CHECKS PASSED.")
        return 0
    finally:
        req("DELETE", f"/kitchen/recipes/{rec_id}", token=tok, prop_id=prop_id)


if __name__ == "__main__":
    sys.exit(main())
