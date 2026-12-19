"""
VORWIK HOSPITALITY — Complete F&B POS, KOT, BOT, Inventory, Folio, QR & Mobile Acceptance Suite
Covers Phase 1–9 hardening and all 13 Mandatory Acceptance Tests from Section 27.
"""

from __future__ import annotations

import asyncio
import json
import sys
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "packages" / "vorvik-shared"))
sys.path.insert(0, str(ROOT / "tests"))

import test_b4_rate_management as b4_mod  # noqa: E402
import test_r3_stay_lifecycle as r3_mod  # noqa: E402
from test_r3_stay_lifecycle import _FakeR3Result, _install_prom_stub, _tok  # noqa: E402
from vorvik_shared.fnb_domain import (  # noqa: E402
    compute_payment_status,
    convert_recipe_qty_to_stock_unit,
    derive_order_status_from_tickets,
    derive_ticket_status_from_items,
    resolve_station_for_menu_item,
    validate_ticket_transition,
)
from vorvik_shared.phase28_fnb_schema import ALL_PHASE28_FNB_DDL  # noqa: E402
from vorvik_shared.security import ROLE_PERMISSIONS  # noqa: E402


class _FakeFnbSession(b4_mod.StatefulB4Session):
    def __init__(self, state):
        super().__init__(state)
        if not hasattr(state, "inventory_items"):
            state.inventory_items = []
        if not hasattr(state, "fnb"):
            state.fnb = {
                "order_seq": 6000,
                "ticket_seq": 8000,
                "shift_seq": 1000,
                "po_seq": 3000,
                "rt_seq": 0,
                "outlets": [],
                "stations": [],
                "categories": [],
                "menu_items": [],
                "variants": [],
                "modifier_groups": [],
                "modifiers": [],
                "item_mod_groups": [],
                "areas": [],
                "tables": [],
                "qr_tokens": [],
                "orders": [],
                "order_items": [],
                "tickets": [],
                "ticket_items": [],
                "history": [],
                "recipes": [],
                "ledger": [],
                "movements": [],
                "promotions": [],
                "approvals": [],
                "registers": [],
                "shifts": [],
                "splits": [],
                "payments": [],
                "events": [],
            }

    async def execute(self, statement, params=None):
        sql = " ".join(str(statement).split())
        p = dict(params or {})
        st = self.state
        fnb = st.fnb

        # Sequences
        if "nextval('fnb.order_seq')" in sql:
            fnb["order_seq"] += 1
            return _FakeR3Result([{"v": fnb["order_seq"]}])
        if "nextval('fnb.ticket_seq')" in sql:
            fnb["ticket_seq"] += 1
            return _FakeR3Result([{"v": fnb["ticket_seq"]}])
        if "nextval('fnb.shift_seq')" in sql:
            fnb["shift_seq"] += 1
            return _FakeR3Result([{"v": fnb["shift_seq"]}])

        # Properties resolution (extends parent with slug & service_charge_pct)
        if "FROM prop.properties WHERE organization_id = :org AND (CAST(id AS text) = :cand OR slug = :cand)" in sql:
            cand = str(p["cand"])
            rows = [
                pr for pr in st.properties
                if str(pr["organization_id"]) == str(p["org"]) and (str(pr["id"]) == cand or pr.get("slug") == cand)
            ]
            return _FakeR3Result(rows[:1])
        if "FROM prop.properties WHERE organization_id = :org ORDER BY created_at ASC LIMIT 1" in sql:
            rows = [pr for pr in st.properties if str(pr["organization_id"]) == str(p["org"])]
            return _FakeR3Result(rows[:1])

        # Events
        if sql.startswith("INSERT INTO fnb.realtime_events"):
            fnb["rt_seq"] += 1
            fnb["events"].append(
                {
                    "seq": fnb["rt_seq"],
                    "event_id": p["eid"],
                    "organization_id": str(p["org"]),
                    "property_id": str(p["pid"]),
                    "outlet_id": str(p["oid"]) if p.get("oid") else None,
                    "station_id": str(p["sid"]) if p.get("sid") else None,
                    "event_type": p["etype"],
                    "payload": json.loads(p["pl"]),
                    "created_at": datetime.now(timezone.utc),
                }
            )
            return _FakeR3Result([{"seq": fnb["rt_seq"]}])
        if "FROM fnb.realtime_events WHERE" in sql:
            rows = [
                e for e in fnb["events"]
                if e["organization_id"] == str(p["org"])
                and e["property_id"] == str(p["pid"])
                and e["seq"] > int(p.get("since", p.get("cur", 0)))
            ]
            return _FakeR3Result(rows)

        # Expo Push tokens
        if "FROM ops.device_push_tokens" in sql:
            return _FakeR3Result([])

        # Outlets
        if sql.startswith("INSERT INTO fnb.outlets"):
            fnb["outlets"].append(
                {
                    "id": p["id"],
                    "organization_id": str(p["org"]),
                    "property_id": str(p["pid"]),
                    "code": p["cd"],
                    "name": p["nm"],
                    "description": p.get("desc", ""),
                    "outlet_type": p["ot"],
                    "location": p.get("loc", ""),
                    "opening_hours": json.loads(p.get("oh", "{}")),
                    "operating_days": json.loads(p.get("od", "[0,1,2,3,4,5,6]")),
                    "currency": p["cur"],
                    "tax_rate_pct": p.get("tx"),
                    "service_charge_pct": p.get("svc"),
                    "order_enabled": p.get("oe", True),
                    "qr_ordering_enabled": p.get("qre", True),
                    "room_service_enabled": p.get("rse", True),
                    "stock_deduction_mode": p.get("sdm", "on_submit"),
                    "is_active": True,
                }
            )
            return _FakeR3Result([], rowcount=1)
        if "FROM fnb.outlets o WHERE o.organization_id = :org AND o.property_id = :pid" in sql:
            rows = [
                {
                    **o,
                    "table_count": sum(1 for t in fnb["tables"] if t["outlet_id"] == o["id"]),
                    "item_count": sum(1 for m in fnb["menu_items"] if m["outlet_id"] == o["id"]),
                    "station_count": sum(1 for s in fnb["stations"] if s["outlet_id"] == o["id"]),
                }
                for o in fnb["outlets"]
                if o["organization_id"] == str(p["org"]) and o["property_id"] == str(p["pid"]) and o["is_active"]
            ]
            return _FakeR3Result(rows)
        if "SELECT * FROM fnb.outlets WHERE id = :oid AND organization_id = :org AND property_id = :pid" in sql:
            rows = [o for o in fnb["outlets"] if o["id"] == p["oid"] and o["organization_id"] == str(p["org"]) and o["property_id"] == str(p["pid"])]
            return _FakeR3Result(rows[:1])

        # Stations
        if sql.startswith("UPDATE fnb.preparation_stations SET is_default_for_outlet = FALSE"):
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("UPDATE fnb.preparation_stations SET is_fallback = FALSE"):
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("INSERT INTO fnb.preparation_stations"):
            fnb["stations"].append(
                {
                    "id": p["id"],
                    "organization_id": str(p["org"]),
                    "property_id": str(p["pid"]),
                    "outlet_id": p.get("oid"),
                    "code": p["cd"],
                    "name": p["nm"],
                    "station_type": p["st"],
                    "ticket_prefix": p["pfx"],
                    "display_device": p.get("dev", ""),
                    "assigned_roles": json.loads(p.get("roles", "[]")),
                    "settings": {"warnMinutes": 15},
                    "is_default_for_outlet": p.get("isd", False),
                    "is_fallback": p.get("isf", False),
                    "sort_order": p.get("so", 0),
                    "is_active": True,
                }
            )
            return _FakeR3Result([], rowcount=1)
        if "SELECT * FROM fnb.preparation_stations WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE" in sql:
            rows = [s for s in fnb["stations"] if s["organization_id"] == str(p["org"]) and s["property_id"] == str(p["pid"]) and s["is_active"]]
            return _FakeR3Result(rows)

        # Categories & Menu Items
        if sql.startswith("INSERT INTO fnb.categories"):
            fnb["categories"].append(
                {
                    "id": p["id"],
                    "organization_id": str(p["org"]),
                    "property_id": str(p["pid"]),
                    "outlet_id": p.get("oid"),
                    "default_station_id": p.get("dsid"),
                    "name": p["nm"],
                    "description": p.get("desc", ""),
                    "image_url": p.get("img", ""),
                    "display_order": p.get("ord", 0),
                    "is_active": True,
                }
            )
            return _FakeR3Result([], rowcount=1)
        if "FROM fnb.categories" in sql and sql.startswith("SELECT"):
            rows = [
                {**c, "default_station_name": ""}
                for c in fnb["categories"]
                if c["organization_id"] == str(p["org"]) and c["property_id"] == str(p["pid"]) and c["is_active"]
            ]
            return _FakeR3Result(rows)
        if sql.startswith("INSERT INTO fnb.menu_items"):
            fnb["menu_items"].append(
                {
                    "id": p["id"],
                    "organization_id": str(p["org"]),
                    "property_id": str(p["pid"]),
                    "outlet_id": p.get("oid"),
                    "category_id": p.get("cid"),
                    "station_id": p.get("sid"),
                    "sku": p.get("sku", ""),
                    "name": p["nm"],
                    "description": p.get("desc", ""),
                    "image_url": p.get("img", ""),
                    "base_price": p["bp"],
                    "selling_price": p["sp"],
                    "prep_time_minutes": p.get("pt", 12),
                    "tax_category": p.get("tc", "standard"),
                    "service_charge_applicable": p.get("sca", True),
                    "availability_status": p.get("avs", "available"),
                    "dietary_tags": json.loads(p.get("dt", "[]")),
                    "allergens": json.loads(p.get("alg", "[]")),
                    "item_type": p.get("itype", "food"),
                    "is_active": True,
                }
            )
            return _FakeR3Result([], rowcount=1)
        if "SELECT m.*, c.default_station_id AS cat_station_id FROM fnb.menu_items m" in sql:
            rows = []
            for m in fnb["menu_items"]:
                if m["id"] == p["mid"] and m["organization_id"] == str(p["org"]) and m["property_id"] == str(p["pid"]):
                    cat = next((c for c in fnb["categories"] if c["id"] == m["category_id"]), None)
                    rows.append({**m, "cat_station_id": cat["default_station_id"] if cat else None})
            return _FakeR3Result(rows[:1])
        if "FROM fnb.menu_items m" in sql and "m.organization_id = :org" in sql and sql.startswith("SELECT"):
            rows = []
            for m in fnb["menu_items"]:
                if m["organization_id"] == str(p["org"]) and m["property_id"] == str(p["pid"]) and m["is_active"]:
                    if p.get("oid") and m.get("outlet_id") and m["outlet_id"] != p["oid"]:
                        continue
                    if "available" in sql and "availability_status = 'available'" in sql and m["availability_status"] != "available":
                        continue
                    cat = next((c for c in fnb["categories"] if c["id"] == m["category_id"]), None)
                    sid = m["station_id"] or (cat["default_station_id"] if cat else None)
                    st_obj = next((s for s in fnb["stations"] if s["id"] == sid), None)
                    rows.append(
                        {
                            **m,
                            "category_name": cat["name"] if cat else "Uncategorized",
                            "cat_station_id": cat["default_station_id"] if cat else None,
                            "station_name": st_obj["name"] if st_obj else "",
                            "ticket_prefix": st_obj["ticket_prefix"] if st_obj else "",
                        }
                    )
            return _FakeR3Result(rows)
        if "FROM fnb.item_variants" in sql:
            return _FakeR3Result([])
        if "FROM fnb.item_modifier_groups" in sql:
            return _FakeR3Result([])
        if "FROM fnb.modifiers" in sql:
            return _FakeR3Result([])

        # Tables & QR
        if sql.startswith("INSERT INTO fnb.tables"):
            fnb["tables"].append(
                {
                    "id": p["id"],
                    "organization_id": str(p["org"]),
                    "property_id": str(p["pid"]),
                    "outlet_id": p.get("oid"),
                    "area_id": p.get("aid"),
                    "table_number": p["tno"],
                    "name": p.get("nm", p["tno"]),
                    "capacity": p.get("cap", 4),
                    "status": "AVAILABLE",
                    "active_order_id": None,
                    "is_active": True,
                }
            )
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("INSERT INTO fnb.qr_tokens"):
            fnb["qr_tokens"].append(
                {
                    "id": p["id"],
                    "organization_id": str(p["org"]),
                    "property_id": str(p["pid"]),
                    "token": p["tok"],
                    "outlet_id": p.get("oid"),
                    "table_id": p.get("tid"),
                    "room_number": p.get("rn", ""),
                    "label": p.get("lbl", ""),
                    "qr_type": p.get("qt", "table"),
                    "scan_count": 0,
                    "is_active": True,
                }
            )
            return _FakeR3Result([], rowcount=1)
        if "SELECT id, table_number, status FROM fnb.tables" in sql or "SELECT id, table_number, status, active_order_id FROM fnb.tables" in sql:
            rows = [t for t in fnb["tables"] if t["id"] == p["tid"] and t["organization_id"] == str(p["org"])]
            return _FakeR3Result(rows[:1])
        if "UPDATE fnb.tables SET status = 'OCCUPIED', active_order_id = :oid" in sql or "UPDATE fnb.tables SET active_order_id = :oid, status = 'OCCUPIED'" in sql:
            for t in fnb["tables"]:
                if t["id"] == p["tid"]:
                    t["status"] = "OCCUPIED"
                    t["active_order_id"] = p["oid"]
            return _FakeR3Result([], rowcount=1)
        if "UPDATE fnb.tables SET active_order_id = NULL, status = 'AVAILABLE'" in sql:
            for t in fnb["tables"]:
                if t["id"] == p["tid"]:
                    t["status"] = "AVAILABLE"
                    t["active_order_id"] = None
            return _FakeR3Result([], rowcount=1)
        if "UPDATE fnb.tables SET status = 'CLEANING', active_order_id = NULL" in sql:
            for t in fnb["tables"]:
                if t["id"] == p["tid"]:
                    t["status"] = "CLEANING"
                    t["active_order_id"] = None
            return _FakeR3Result([], rowcount=1)

        if "FROM fnb.qr_tokens q JOIN prop.properties p" in sql:
            q = next((x for x in fnb["qr_tokens"] if x["token"] == p["tok"] and x["is_active"]), None)
            if not q:
                return _FakeR3Result([])
            pr = next(x for x in st.properties if str(x["id"]) == str(q["property_id"]))
            out = next((o for o in fnb["outlets"] if o["id"] == q["outlet_id"]), {})
            tbl = next((t for t in fnb["tables"] if t["id"] == q["table_id"]), {})
            return _FakeR3Result(
                [
                    {
                        **q,
                        "outlet_name": out.get("name", ""),
                        "outlet_desc": "",
                        "outlet_type": out.get("outlet_type", "restaurant"),
                        "currency": out.get("currency", ""),
                        "order_enabled": out.get("order_enabled", True),
                        "qr_ordering_enabled": out.get("qr_ordering_enabled", True),
                        "out_tax": out.get("tax_rate_pct"),
                        "out_svc": out.get("service_charge_pct"),
                        "hotel_name": pr["name"],
                        "prop_id": pr["id"],
                        "prop_name": pr["name"],
                        "slug": pr.get("slug", "alder"),
                        "currency_code": pr["currency_code"],
                        "tax_mode": pr["tax_mode"],
                        "tax_rate_pct": pr["tax_rate_pct"],
                        "service_charge_pct": pr["service_charge_pct"],
                        "prop_curr": pr["currency_code"],
                        "prop_tax": pr["tax_rate_pct"],
                        "prop_svc": pr["service_charge_pct"],
                        "table_number": tbl.get("table_number", ""),
                    }
                ]
            )
        if "FROM fnb.qr_tokens WHERE token = :tok" in sql:
            rows = [q for q in fnb["qr_tokens"] if q["token"] == p["tok"] and q["is_active"]]
            return _FakeR3Result(rows[:1])
        if "UPDATE fnb.qr_tokens SET scan_count = scan_count + 1" in sql:
            return _FakeR3Result([], rowcount=1)

        # Orders
        if "SELECT id, order_number, order_status, payment_status, total_amount FROM fnb.orders WHERE organization_id = :org AND idempotency_key = :ik" in sql:
            rows = [o for o in fnb["orders"] if o["organization_id"] == str(p["org"]) and o.get("idempotency_key") == p["ik"]]
            return _FakeR3Result(rows[:1])
        if sql.startswith("INSERT INTO fnb.orders"):
            fnb["orders"].append(
                {
                    "id": p["id"],
                    "organization_id": str(p["org"]),
                    "property_id": str(p["pid"]),
                    "outlet_id": p["oid"],
                    "order_number": p["onum"],
                    "source": p["src"],
                    "order_type": p["otype"],
                    "order_status": "SUBMITTED",
                    "payment_status": "UNPAID",
                    "table_id": p.get("tid"),
                    "table_label": p.get("tlbl", ""),
                    "room_number": p.get("rn", ""),
                    "reservation_code": p.get("rc", ""),
                    "guest_id": p.get("gid"),
                    "guest_name": p.get("gn", ""),
                    "guest_count": p.get("gc", 1),
                    "folio_code": p.get("fc", ""),
                    "currency": p["cur"],
                    "subtotal": Decimal("0.00"),
                    "modifier_total": Decimal("0.00"),
                    "discount_total": Decimal("0.00"),
                    "tax_total": Decimal("0.00"),
                    "service_charge_total": Decimal("0.00"),
                    "total_amount": Decimal("0.00"),
                    "paid_amount": Decimal("0.00"),
                    "refunded_amount": Decimal("0.00"),
                    "balance_due": Decimal("0.00"),
                    "applied_discount_lbl": "",
                    "bill_requested": False,
                    "notes": p.get("notes", ""),
                    "priority": p.get("pri", "normal"),
                    "stock_deducted": False,
                    "idempotency_key": p.get("ikey"),
                    "created_by": p.get("cby", ""),
                    "created_at": datetime.now(timezone.utc),
                }
            )
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("INSERT INTO fnb.order_items"):
            fnb["order_items"].append(
                {
                    "id": p["id"],
                    "organization_id": str(p["org"]),
                    "property_id": str(p["pid"]),
                    "order_id": p["oid"],
                    "menu_item_id": p["mid"],
                    "variant_id": p.get("vid"),
                    "station_id": p["sid"],
                    "item_name": p["nm"],
                    "variant_name": p.get("vn", ""),
                    "quantity": p["qty"],
                    "unit_price": Decimal(str(p["up"])),
                    "modifiers_unit_price": Decimal(str(p["mup"])),
                    "modifiers_json": json.loads(p["mj"]),
                    "line_subtotal": Decimal("0.00"),
                    "tax_amount": Decimal("0.00"),
                    "service_charge_amount": Decimal("0.00"),
                    "line_total": Decimal("0.00"),
                    "item_status": "NEW",
                    "prep_notes": p.get("pn", ""),
                    "is_complimentary": p.get("comp", False),
                    "void_reason": "",
                }
            )
            return _FakeR3Result([], rowcount=1)
        if "SELECT id, unit_price, modifiers_unit_price, quantity, is_complimentary, item_status" in sql:
            rows = [{**i, "svc_ok": True} for i in fnb["order_items"] if i["order_id"] == p["oid"]]
            return _FakeR3Result(rows)
        if "SELECT discount_total, paid_amount, refunded_amount FROM fnb.orders WHERE id = :oid" in sql:
            rows = [o for o in fnb["orders"] if o["id"] == p["oid"]]
            return _FakeR3Result(rows[:1])
        if sql.startswith("UPDATE fnb.order_items SET line_subtotal"):
            for i in fnb["order_items"]:
                if i["id"] == p["id"]:
                    i["line_subtotal"] = p["ls"]
                    i["tax_amount"] = p["lt"]
                    i["service_charge_amount"] = p["lsc"]
                    i["line_total"] = p["ltot"]
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("UPDATE fnb.orders SET subtotal = :sub"):
            for o in fnb["orders"]:
                if o["id"] == p["oid"]:
                    o.update(
                        {
                            "subtotal": p["sub"],
                            "modifier_total": p["mod"],
                            "service_charge_total": p["svc"],
                            "tax_total": p["tax"],
                            "total_amount": p["tot"],
                            "balance_due": p["bal"],
                            "payment_status": p["pst"],
                        }
                    )
            return _FakeR3Result([], rowcount=1)

        # Tickets & Ticket Items
        if sql.startswith("INSERT INTO fnb.preparation_tickets"):
            fnb["tickets"].append(
                {
                    "id": p["id"],
                    "organization_id": str(p["org"]),
                    "property_id": str(p["pid"]),
                    "outlet_id": p["oid"],
                    "order_id": p["ordid"],
                    "station_id": p["sid"],
                    "ticket_number": p["tnum"],
                    "ticket_kind": p["tkind"],
                    "ticket_status": "NEW",
                    "priority": p.get("pri", "normal"),
                    "is_delayed": False,
                    "is_addendum": p.get("add", False),
                    "internal_notes": "",
                    "assigned_staff_name": "",
                    "created_at": datetime.now(timezone.utc),
                    "ready_at": None,
                }
            )
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("INSERT INTO fnb.preparation_ticket_items"):
            fnb["ticket_items"].append(
                {
                    "id": p["id"],
                    "organization_id": str(p["org"]),
                    "ticket_id": p["tid"],
                    "order_item_id": p["oiid"],
                    "menu_item_name": p["nm"],
                    "variant_name": p.get("vn", ""),
                    "quantity": p["qty"],
                    "modifiers_json": json.loads(p["mj"]),
                    "prep_notes": p.get("pn", ""),
                    "status": "NEW",
                    "ready_at": None,
                }
            )
            return _FakeR3Result([], rowcount=1)

        # Order Serialization & Queries
        if "SELECT o.*, COALESCE(out.name, '') AS outlet_name, COALESCE(out.outlet_type, '') AS outlet_type FROM fnb.orders o" in sql:
            rows = []
            for o in fnb["orders"]:
                if o["organization_id"] == str(p["org"]) and (o["id"] == p["oid"] or o["order_number"] == p["oid"]):
                    out = next((x for x in fnb["outlets"] if x["id"] == o["outlet_id"]), {})
                    rows.append({**o, "outlet_name": out.get("name", ""), "outlet_type": out.get("outlet_type", "")})
            return _FakeR3Result(rows[:1])
        if "FROM fnb.order_items WHERE order_id = :oid" in sql:
            rows = [
                i for i in fnb["order_items"]
                if i["order_id"] == p["oid"] and ("CANCELLED" not in sql or i["item_status"] != "CANCELLED")
            ]
            return _FakeR3Result(rows)
        if "FROM fnb.preparation_tickets t JOIN fnb.preparation_stations s" in sql and "WHERE t.order_id = :oid" in sql:
            rows = []
            for t in fnb["tickets"]:
                if t["order_id"] == p["oid"]:
                    s = next(x for x in fnb["stations"] if x["id"] == t["station_id"])
                    rows.append({**t, "station_name": s["name"], "station_type": s["station_type"], "ticket_prefix": s["ticket_prefix"]})
            return _FakeR3Result(rows)
        if "SELECT ti.* FROM fnb.preparation_ticket_items ti JOIN fnb.preparation_tickets t" in sql:
            tids = {t["id"] for t in fnb["tickets"] if t["order_id"] == p["oid"]}
            rows = [ti for ti in fnb["ticket_items"] if ti["ticket_id"] in tids]
            return _FakeR3Result(rows)
        if "SELECT o.id FROM fnb.orders o WHERE" in sql:
            rows = [
                {"id": o["id"]}
                for o in fnb["orders"]
                if o["organization_id"] == str(p["org"]) and o["property_id"] == str(p["pid"])
                and (not p.get("oid") or o["outlet_id"] == p["oid"])
            ]
            return _FakeR3Result(rows)

        # Addendum / Void / Transfer / Settle Lookups on Order
        if "FROM fnb.orders o JOIN prop.properties p ON p.id = o.property_id" in sql:
            rows = []
            for o in fnb["orders"]:
                if o["organization_id"] == str(p["org"]) and (o["id"] == p["oid"] or o["order_number"] == p["oid"]):
                    pr = next(x for x in st.properties if str(x["id"]) == str(o["property_id"]))
                    out = next((x for x in fnb["outlets"] if x["id"] == o["outlet_id"]), {})
                    rows.append({**o, "prop_tax": pr["tax_rate_pct"], "prop_svc": pr["service_charge_pct"], "tax_mode": pr["tax_mode"], "out_tax": out.get("tax_rate_pct"), "out_svc": out.get("service_charge_pct"), "stock_deduction_mode": out.get("stock_deduction_mode", "on_submit")})
            return _FakeR3Result(rows[:1])
        if "SELECT * FROM fnb.orders WHERE organization_id = :org AND (CAST(id AS text) = :oid OR order_number = :oid)" in sql or "SELECT id, property_id, outlet_id, order_number, table_id, order_status FROM fnb.orders" in sql:
            rows = [o for o in fnb["orders"] if o["organization_id"] == str(p["org"]) and (o["id"] == p["oid"] or o["order_number"] == p["oid"])]
            return _FakeR3Result(rows[:1])

        if "SELECT * FROM fnb.order_items WHERE id = :iid AND order_id = :oid" in sql:
            rows = [i for i in fnb["order_items"] if i["id"] == p["iid"] and i["order_id"] == p["oid"]]
            return _FakeR3Result(rows[:1])
        if "UPDATE fnb.order_items SET item_status = 'CANCELLED'" in sql:
            for i in fnb["order_items"]:
                if i["id"] == p["iid"]:
                    i["item_status"] = "CANCELLED"
                    i["void_reason"] = p["rsn"]
            return _FakeR3Result([], rowcount=1)
        if "UPDATE fnb.preparation_ticket_items SET status = 'CANCELLED'" in sql:
            out = []
            for ti in fnb["ticket_items"]:
                if ti["order_item_id"] == p["iid"]:
                    ti["status"] = "CANCELLED"
                    ti["prep_notes"] = f"VOID: {p['pn']}"
                    out.append({"ticket_id": ti["ticket_id"]})
            return _FakeR3Result(out)
        if "UPDATE fnb.orders SET table_id = :tid, table_label = :tl" in sql:
            for o in fnb["orders"]:
                if o["id"] == p["oid"]:
                    o["table_id"] = p["tid"]
                    o["table_label"] = p["tl"]
            return _FakeR3Result([], rowcount=1)

        # Ticket queues & items batch lookup
        if "SELECT t.*, s.name AS station_name" in sql and "FROM fnb.preparation_tickets t" in sql:
            rows = []
            for t in fnb["tickets"]:
                if t["organization_id"] != str(p["org"]) or t["property_id"] != str(p["pid"]):
                    continue
                if p.get("tk") and t["ticket_kind"] != p["tk"]:
                    continue
                if p.get("sid") and t["station_id"] != p["sid"]:
                    continue
                if p.get("oid") and t["outlet_id"] != p["oid"]:
                    continue
                if "NOT IN ('SERVED','CANCELLED')" in sql and t["ticket_status"] in ("SERVED", "CANCELLED"):
                    continue
                s = next(x for x in fnb["stations"] if x["id"] == t["station_id"])
                o = next(x for x in fnb["orders"] if x["id"] == t["order_id"])
                out = next((x for x in fnb["outlets"] if x["id"] == t["outlet_id"]), {})
                rows.append(
                    {
                        **t,
                        "station_name": s["name"],
                        "station_type": s["station_type"],
                        "station_settings": s.get("settings") or {},
                        "order_number": o["order_number"],
                        "table_label": o.get("table_label", ""),
                        "room_number": o.get("room_number", ""),
                        "source": o.get("source", ""),
                        "order_type": o.get("order_type", "dine_in"),
                        "guest_name": o.get("guest_name", ""),
                        "order_notes": o.get("notes", ""),
                        "outlet_name": out.get("name", ""),
                    }
                )
            return _FakeR3Result(rows)
        if "FROM fnb.preparation_ticket_items WHERE ticket_id = ANY(" in sql:
            tids = set(p.get("tids") or [])
            rows = [ti for ti in fnb["ticket_items"] if ti["ticket_id"] in tids]
            return _FakeR3Result(rows)

        # Ticket transitions
        if "SELECT t.*, o.order_number, o.order_status" in sql:
            rows = []
            for t in fnb["tickets"]:
                if t["organization_id"] == str(p["org"]) and (t["id"] == p["tid"] or t["ticket_number"] == p["tid"]):
                    o = next(x for x in fnb["orders"] if x["id"] == t["order_id"])
                    out = next((x for x in fnb["outlets"] if x["id"] == t["outlet_id"]), {})
                    rows.append({**t, "order_number": o["order_number"], "order_status": o["order_status"], "stock_deduction_mode": out.get("stock_deduction_mode", "on_submit")})
            return _FakeR3Result(rows[:1])
        if "SELECT id, order_item_id, menu_item_name FROM fnb.preparation_ticket_items WHERE id = :tiid AND ticket_id = :tid" in sql:
            rows = [ti for ti in fnb["ticket_items"] if ti["id"] == p["tiid"] and ti["ticket_id"] == p["tid"]]
            return _FakeR3Result(rows[:1])
        if sql.startswith("UPDATE fnb.preparation_ticket_items SET status = :st") and "WHERE id = :tiid" in sql:
            for ti in fnb["ticket_items"]:
                if ti["id"] == p["tiid"]:
                    ti["status"] = p["st"]
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("UPDATE fnb.order_items SET item_status = :st WHERE id = :oiid"):
            for i in fnb["order_items"]:
                if i["id"] == p["oiid"]:
                    i["item_status"] = p["st"]
            return _FakeR3Result([], rowcount=1)
        if "SELECT status FROM fnb.preparation_ticket_items WHERE ticket_id = :tid" in sql:
            rows = [{"status": ti["status"]} for ti in fnb["ticket_items"] if ti["ticket_id"] == p["tid"]]
            return _FakeR3Result(rows)
        if sql.startswith("UPDATE fnb.preparation_tickets SET ticket_status ="):
            tid = p["tid"]
            nst = p.get("st") or p.get("ts")
            for t in fnb["tickets"]:
                if t["id"] == tid:
                    t["ticket_status"] = nst
                    if nst == "READY":
                        t["ready_at"] = datetime.now(timezone.utc)
            return _FakeR3Result([], rowcount=1)
        if "UPDATE fnb.preparation_ticket_items SET status = :st" in sql and "WHERE ticket_id = :tid" in sql:
            for ti in fnb["ticket_items"]:
                if ti["ticket_id"] == p["tid"] and ti["status"] != "CANCELLED":
                    ti["status"] = p["st"]
            return _FakeR3Result([], rowcount=1)
        if "UPDATE fnb.order_items oi SET item_status = :st" in sql:
            oiids = {ti["order_item_id"] for ti in fnb["ticket_items"] if ti["ticket_id"] == p["tid"]}
            for i in fnb["order_items"]:
                if i["id"] in oiids and i["item_status"] != "CANCELLED":
                    i["item_status"] = p["st"]
            return _FakeR3Result([], rowcount=1)
        if "SELECT ticket_status FROM fnb.preparation_tickets WHERE order_id = :oid" in sql:
            rows = [{"ticket_status": t["ticket_status"]} for t in fnb["tickets"] if t["order_id"] == p["oid"]]
            return _FakeR3Result(rows)
        if sql.startswith("UPDATE fnb.orders SET order_status = :ost"):
            for o in fnb["orders"]:
                if o["id"] == p["oid"]:
                    o["order_status"] = p["ost"]
            return _FakeR3Result([], rowcount=1)

        # Inventory & Recipes
        if sql.startswith("INSERT INTO kit.inventory_items"):
            fnb.setdefault("inv", [])
            existing = next((x for x in st.inventory_items if x["organization_id"] == str(p["org"]) and x["ingredient_name"].lower() == p["nm"].lower()), None)
            if existing:
                return _FakeR3Result([{"id": existing["id"]}])
            row = {
                "id": p["id"],
                "organization_id": str(p["org"]),
                "property_id": str(p["pid"]),
                "sku": p.get("sku", ""),
                "ingredient_name": p["nm"],
                "category": p["cat"],
                "unit": p["u"],
                "purchase_unit": p.get("pu", p["u"]),
                "conversion_factor": p.get("cf", 1),
                "current_stock": Decimal(str(p["cs"])),
                "min_par_level": Decimal(str(p["mp"])),
                "last_unit_cost": Decimal(str(p["uc"])),
                "storage_location": p.get("loc", "Main Store"),
                "prevent_negative_stock": p.get("pns", True),
            }
            st.inventory_items.append(row)
            return _FakeR3Result([{"id": row["id"]}])
        if sql.startswith("INSERT INTO fnb.recipes"):
            rec = {"id": p["id"], "organization_id": str(p["org"]), "property_id": str(p["pid"]), "menu_item_id": p["mid"], "inventory_item_id": p["iid"], "qty_per_unit": p["qty"], "unit": p["u"]}
            fnb["recipes"].append(rec)
            return _FakeR3Result([{"id": rec["id"]}])
        if "SELECT inventory_item_id, qty_per_unit, unit FROM fnb.recipes" in sql:
            rows = [r for r in fnb["recipes"] if r["menu_item_id"] == p["mid"] and r["organization_id"] == str(p["org"])]
            return _FakeR3Result(rows)
        if "FROM kit.inventory_items WHERE id = :iid AND organization_id = :org" in sql:
            rows = [i for i in st.inventory_items if i["id"] == p["iid"] and str(i["organization_id"]) == str(p["org"])]
            return _FakeR3Result(rows[:1])
        if sql.startswith("INSERT INTO fnb.stock_deduction_ledger"):
            dup = next((l for l in fnb["ledger"] if l["order_item_id"] == p["oiid"] and l["inventory_item_id"] == p["iid"]), None)
            if dup:
                return _FakeR3Result([])
            fnb["ledger"].append({"id": p["id"], "order_item_id": p["oiid"], "inventory_item_id": p["iid"]})
            return _FakeR3Result([{"id": p["id"]}])
        if sql.startswith("UPDATE kit.inventory_items SET current_stock = :ns"):
            for i in st.inventory_items:
                if i["id"] == p["iid"]:
                    i["current_stock"] = p["ns"]
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("INSERT INTO fnb.stock_movements"):
            fnb["movements"].append({"id": p["id"], "ingredient_name": p["nm"], "movement_type": p.get("mt", "sale_deduction"), "quantity_delta": p["dlt"], "unit": p["u"], "stock_after": p["sa"], "unit_cost": p["uc"]})
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("UPDATE fnb.orders SET stock_deducted = TRUE"):
            for o in fnb["orders"]:
                if o["id"] == p["oid"]:
                    o["stock_deducted"] = True
            return _FakeR3Result([], rowcount=1)

        # Split Bills, Settle, Folio Room Charge, Cash Shifts
        if sql.startswith("DELETE FROM fnb.split_bills"):
            fnb["splits"] = [s for s in fnb["splits"] if s["order_id"] != p["oid"]]
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("INSERT INTO fnb.split_bills"):
            fnb["splits"].append({"id": p["id"], "order_id": p["oid"], "bill_code": p["bc"], "amount_due": p["amt"], "amount_paid": Decimal("0")})
            return _FakeR3Result([], rowcount=1)
        if "FROM fnb.payments WHERE organization_id = :org AND order_id = :oid AND idempotency_key LIKE :pfx" in sql:
            rows = [pay for pay in fnb["payments"] if pay["order_id"] == p["oid"] and str(pay.get("idempotency_key") or "").startswith(p["pfx"].rstrip("%"))]
            return _FakeR3Result(rows)
        if "SELECT folio_code, amount FROM fnb.payments WHERE order_id = :oid AND payment_method = 'Room Charge'" in sql:
            rows = [pay for pay in fnb["payments"] if pay["order_id"] == p["oid"] and pay["payment_method"] == "Room Charge"]
            return _FakeR3Result(rows[:1])
        if sql.startswith("INSERT INTO fnb.payments"):
            fnb["payments"].append({"id": p["id"], "organization_id": str(p["org"]), "property_id": str(p["pid"]), "order_id": p["oid"], "payment_method": p["pm"], "amount": p["amt"], "folio_code": p["fc"], "idempotency_key": p.get("ik"), "status": "COMPLETED"})
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("UPDATE fnb.orders SET paid_amount = :pd"):
            for o in fnb["orders"]:
                if o["id"] == p["oid"]:
                    o["paid_amount"] = p["pd"]
                    o["balance_due"] = p["bal"]
                    o["payment_status"] = p["pst"]
                    o["order_status"] = p["ost"]
            return _FakeR3Result([], rowcount=1)

        # PMS Reservation + Folio Charge Integration
        if "FROM res.reservations r LEFT JOIN bil.folios f" in sql or "FROM res.reservations r JOIN bil.folios f" in sql:
            is_folio_select = "LEFT JOIN" not in sql
            rows = []
            for r in st.reservations:
                if str(r["organization_id"]) == str(p["org"]) and r["booking_status"] == "Checked In":
                    if (not p.get("rc") or r["code"] == p.get("rc")) and (not p.get("rn") or r["room_number"] == p.get("rn")):
                        fol = next((f for f in st.folios if f["reservation_id"] == r["code"]), None)
                        if is_folio_select and not fol:
                            continue
                        rows.append(
                            {
                                "id": fol["id"] if fol else None,
                                "code": (fol["code"] if fol else "") if is_folio_select else r["code"],
                                "reservation_id": r["code"],
                                "reservation_code": r["code"],
                                "currency": fol["currency"] if fol else "USD",
                                "room_number": r["room_number"],
                                "guest_name": r["guest_name"],
                                "guest_id": None,
                                "check_in_date": r.get("check_in_date"),
                                "check_out_date": r.get("check_out_date"),
                                "booking_status": r["booking_status"],
                                "folio_code": fol["code"] if fol else "",
                                "folio_balance": fol.get("balance_amount", 0) if fol else 0,
                                "_has_fol": 1 if fol else 0,
                            }
                        )
            rows.sort(key=lambda x: x["_has_fol"], reverse=True)
            return _FakeR3Result(rows[:1])
        if sql.startswith("INSERT INTO bil.folio_items"):
            st.folio_items.append(
                {
                    "id": p.get("id") or str(uuid4()),
                    "organization_id": str(p["org"]),
                    "folio_id": p["fid"],
                    "label": p["lbl"],
                    "amount": p["amt"],
                    "currency": p["cur"],
                    "is_credit": False,
                    "is_voided": False,
                    "window_no": p.get("win", 1),
                    "category": "fnb",
                }
            )
            return _FakeR3Result([], rowcount=1)
        if "SELECT amount, is_credit, is_voided FROM bil.folio_items WHERE folio_id = :fid" in sql:
            rows = [fi for fi in st.folio_items if fi["folio_id"] == p["fid"]]
            return _FakeR3Result(rows)
        if "UPDATE bil.folios SET total_amount = :tot, balance_amount = :bal, status = :st WHERE id = :fid" in sql:
            for f in st.folios:
                if f["id"] == p["fid"]:
                    f["total_amount"] = p["tot"]
                    f["balance_amount"] = p["bal"]
                    f["status"] = p["st"]
            return _FakeR3Result([], rowcount=1)
        if "UPDATE fnb.orders SET folio_code = :fc" in sql:
            for o in fnb["orders"]:
                if o["id"] == p["oid"]:
                    o["folio_code"] = p["fc"]
                    o["reservation_code"] = p["rc"]
                    o["room_number"] = p["rn"]
            return _FakeR3Result([], rowcount=1)

        # Shifts & Registers
        if sql.startswith("INSERT INTO fnb.cash_registers"):
            fnb["registers"].append({"id": p["id"], "code": p["cd"], "name": p["nm"], "organization_id": str(p["org"]), "property_id": str(p["pid"])})
            return _FakeR3Result([], rowcount=1)
        if "SELECT shift_code FROM fnb.cashier_shifts WHERE organization_id = :org AND register_id = :rid AND status = 'OPEN'" in sql:
            rows = [s for s in fnb["shifts"] if s["register_id"] == p["rid"] and s["status"] == "OPEN"]
            return _FakeR3Result(rows[:1])
        if sql.startswith("INSERT INTO fnb.cashier_shifts"):
            fnb["shifts"].append(
                {
                    "id": p["id"],
                    "organization_id": str(p["org"]),
                    "property_id": str(p["pid"]),
                    "register_id": p["rid"],
                    "shift_code": p["sc"],
                    "status": "OPEN",
                    "opening_balance": p["ob"],
                    "cash_sales": Decimal("0"),
                    "card_sales": Decimal("0"),
                    "expected_cash": p["ob"],
                }
            )
            return _FakeR3Result([], rowcount=1)
        if "SELECT id FROM fnb.cashier_shifts WHERE organization_id = :org AND property_id = :pid AND status = 'OPEN'" in sql:
            rows = [s for s in fnb["shifts"] if s["organization_id"] == str(p["org"]) and s["status"] == "OPEN"]
            return _FakeR3Result(rows[:1])
        if "UPDATE fnb.cashier_shifts SET cash_sales = cash_sales + :a" in sql:
            for s in fnb["shifts"]:
                if s["id"] == p["sid"]:
                    s["cash_sales"] += p["a"]
                    s["expected_cash"] += p["a"]
            return _FakeR3Result([], rowcount=1)
        if "UPDATE fnb.cashier_shifts SET card_sales = card_sales + :a" in sql:
            for s in fnb["shifts"]:
                if s["id"] == p["sid"]:
                    s["card_sales"] += p["a"]
            return _FakeR3Result([], rowcount=1)
        if "SELECT * FROM fnb.cashier_shifts WHERE organization_id = :org" in sql:
            rows = [s for s in fnb["shifts"] if s["id"] == p["sid"] or s["shift_code"] == p["sid"]]
            return _FakeR3Result(rows[:1])
        if "UPDATE fnb.cashier_shifts SET status = 'CLOSED'" in sql:
            for s in fnb["shifts"]:
                if s["id"] == p["id"]:
                    s["status"] = "CLOSED"
                    s["actual_cash"] = p["ac"]
                    s["variance"] = p["var"]
            return _FakeR3Result([], rowcount=1)

        # Guest QR tracker & Reports
        if "SELECT id, order_number, order_status, payment_status" in sql and "FROM fnb.orders" in sql:
            rows = [o for o in fnb["orders"] if o["order_number"] == p["onum"] and o["outlet_id"] == p["oid"]]
            return _FakeR3Result(rows[:1])
        if "SELECT t.ticket_kind, t.ticket_status, s.name AS station_name FROM fnb.preparation_tickets t" in sql:
            rows = [
                {"ticket_kind": t["ticket_kind"], "ticket_status": t["ticket_status"], "station_name": next(s["name"] for s in fnb["stations"] if s["id"] == t["station_id"])}
                for t in fnb["tickets"] if t["order_id"] == p["oid"]
            ]
            return _FakeR3Result(rows)
        if "SELECT COALESCE(out.name, 'Unassigned') AS outlet_name" in sql:
            grouped: dict[str, dict] = {}
            for o in fnb["orders"]:
                if o["organization_id"] == str(p["org"]) and o["order_status"] != "CANCELLED":
                    oname = next((out["name"] for out in fnb["outlets"] if out["id"] == o["outlet_id"]), "Unassigned")
                    g = grouped.setdefault(oname, {"outlet_name": oname, "orders_count": 0, "revenue": Decimal("0"), "discounts": Decimal("0"), "taxes": Decimal("0"), "service_charges": Decimal("0"), "refunds": Decimal("0")})
                    g["orders_count"] += 1
                    g["revenue"] += Decimal(str(o["total_amount"]))
            return _FakeR3Result(list(grouped.values()))
        if "FROM fnb.orders o WHERE organization_id = :org" in sql and "GROUP BY source" in sql:
            return _FakeR3Result([])
        if "SELECT oi.item_name" in sql and "GROUP BY oi.item_name" in sql:
            return _FakeR3Result([])
        if "SELECT payment_method, COUNT(*) AS tx_count" in sql:
            return _FakeR3Result([])
        if "SELECT ticket_kind, COUNT(*) AS ticket_count" in sql:
            return _FakeR3Result([])
        if "FROM fnb.stock_movements WHERE organization_id" in sql and "COALESCE(SUM" in sql:
            return _FakeR3Result([{"v": Decimal("0")}])
        if sql.startswith(("INSERT INTO fnb.order_status_history", "INSERT INTO fnb.approvals", "UPDATE fnb.approvals")):
            return _FakeR3Result([], rowcount=1)
        if "SELECT COUNT(*) FROM fnb.outlets" in sql:
            cnt = sum(1 for o in fnb["outlets"] if o["organization_id"] == str(p["org"]) and o["property_id"] == str(p["pid"]))
            return _FakeR3Result([{"c": cnt}])

        return await super().execute(statement, params)


def test_fnb_domain_units_routing_rbac_and_schema():
    """Verify F&B unit conversions, ticket/order state derivation, 4-level station routing, RBAC & DDL."""
    assert convert_recipe_qty_to_stock_unit(150, "g", "kg") == Decimal("0.1500")
    assert convert_recipe_qty_to_stock_unit(250, "ml", "l") == Decimal("0.2500")
    assert derive_ticket_status_from_items(["READY", "PREPARING"]) == "PARTIALLY_READY"
    assert derive_ticket_status_from_items(["READY", "READY"]) == "READY"
    assert derive_order_status_from_tickets(["READY", "NEW"]) == "PARTIALLY_READY"
    assert derive_order_status_from_tickets(["READY", "READY"]) == "READY"
    assert compute_payment_status(Decimal("100"), Decimal("40"), Decimal("0")) == "PARTIALLY_PAID"
    assert compute_payment_status(Decimal("100"), Decimal("100"), Decimal("0")) == "PAID"

    validate_ticket_transition("READY", "PREPARING")  # Recall allowed
    with pytest.raises(ValueError):
        validate_ticket_transition("CANCELLED", "READY")

    # Station fallback fails cleanly when missing
    with pytest.raises(ValueError):
        resolve_station_for_menu_item(
            item_station_id=None,
            category_station_id=None,
            outlet_default_station_id=None,
            property_fallback_station_id=None,
            stations_by_id={},
        )

    assert "fnb:orders:write" in ROLE_PERMISSIONS["Waiter"]
    assert "fnb:kot:manage" in ROLE_PERMISSIONS["Kitchen / Chef"]
    assert "fnb:bot:manage" in ROLE_PERMISSIONS["Bartender"]
    assert "fnb:discounts:approve" in ROLE_PERMISSIONS["F&B Manager"]
    assert "fnb:cash_shifts:manage" in ROLE_PERMISSIONS["Cashier"]
    assert "fnb:inventory:manage" in ROLE_PERMISSIONS["Inventory Manager"]

    ddl = "\n".join(ALL_PHASE28_FNB_DDL)
    assert "CREATE TABLE IF NOT EXISTS fnb.preparation_tickets" in ddl
    assert "CREATE TABLE IF NOT EXISTS fnb.stock_deduction_ledger" in ddl
    assert "ENABLE ROW LEVEL SECURITY" in ddl
    mig = (ROOT / "migrations" / "versions" / "20261219_11_fnb_pos_kot_bot_mobile.py").read_text(encoding="utf-8")
    assert 'revision = "20261219_11"' in mig
    assert 'down_revision = "20261219_10"' in mig


def test_fnb_acceptance_scenarios_1_through_13(monkeypatch):
    """Run all 13 mandatory F&B hospitality acceptance tests end-to-end against billing-service."""
    _install_prom_stub(monkeypatch)
    monkeypatch.setenv("VORWIK_ALLOW_INSECURE_DEFAULTS", "1")
    monkeypatch.setenv("VORWIK_REDIS_DISABLED", "1")
    if "fpdf" not in sys.modules:
        try:
            import fpdf  # noqa: F401
        except ImportError:
            monkeypatch.setitem(sys.modules, "fpdf", SimpleNamespace(FPDF=object))

    bil_mod = r3_mod._load_service("vorvik_bil_fnb_qa", "services/billing-service/app/main.py")
    fnb_f = sys.modules["fnb_foundation"]
    fnb_o = sys.modules["vorvik_billing_fnb_orders"]
    fnb_b = sys.modules["vorvik_billing_fnb_billing"]

    async def _noop(*args, **kwargs):
        return None

    for mod in (bil_mod, fnb_f, fnb_o, fnb_b):
        for fn in ("init_billing_schema", "ensure_phase10_schema", "ensure_phase28_fnb_schema", "dispatch_fnb_expo_push"):
            if hasattr(mod, fn):
                monkeypatch.setattr(mod, fn, _noop)
    monkeypatch.setattr(bil_mod, "_bil_schema_ready", True)
    monkeypatch.setattr(
        _FakeR3Result,
        "scalars",
        lambda self: SimpleNamespace(all=lambda: [next(iter(r.values())) for r in self.mappings().all()]),
        raising=False,
    )

    state = b4_mod._seed_b4_state()
    import vorvik_shared.database as vs_db
    monkeypatch.setattr(vs_db, "AsyncSessionLocal", lambda: _FakeFnbSession(state))
    state.inventory_items = []
    state.properties[0]["slug"] = "alder-house"
    state.properties[0]["service_charge_pct"] = Decimal("10.00")
    # Seed a Checked-In guest & Folio for Test 6 Room Service!
    res_code = "VRV-RM101"
    folio_id = str(uuid4())
    state.reservations.insert(
        0,
        {
            "id": str(uuid4()),
            "organization_id": state.properties[0]["organization_id"],
            "property_id": state.properties[0]["id"],
            "code": res_code,
            "room_number": state.rooms[0]["room_number"],
            "guest_name": "Nadeesha Perera",
            "booking_status": "Checked In",
            "check_in_date": date.today(),
        }
    )
    state.folios.append(
        {
            "id": folio_id,
            "organization_id": state.properties[0]["organization_id"],
            "property_id": state.properties[0]["id"],
            "code": "FOL-901",
            "reservation_id": res_code,
            "currency": "USD",
            "total_amount": Decimal("200.00"),
            "balance_amount": Decimal("200.00"),
            "status": "Open",
        }
    )
    state.folio_items.append({"id": str(uuid4()), "organization_id": state.properties[0]["organization_id"], "folio_id": folio_id, "label": "Room Stay", "amount": Decimal("200.00"), "is_credit": False, "is_voided": False})

    async def override_db():
        async with _FakeFnbSession(state) as s:
            yield s

    bil_mod.app.dependency_overrides[bil_mod.get_db_session] = override_db

    prop_id = str(state.properties[0]["id"])
    owner_hdrs = {"Authorization": f"Bearer {_tok('Owner')}", "X-Property-ID": prop_id}
    waiter_hdrs = {"Authorization": f"Bearer {_tok('Waiter')}", "X-Property-ID": prop_id}
    mgr_hdrs = {"Authorization": f"Bearer {_tok('F&B Manager')}", "X-Property-ID": prop_id}
    other_org_hdrs = {"Authorization": f"Bearer {_tok('Owner', org_id=str(uuid4()))}", "X-Property-ID": prop_id}

    async def _run():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=bil_mod.app), base_url="http://test") as cli:
            # Setup: Two Outlets (Test 10), Stations (KOT & BOT), Tables, Ingredients + Recipe (Test 8), Register + Shift
            r_o1 = await cli.post("/api/v1/fnb/outlets", headers=owner_hdrs, json={"code": "MAIN-REST", "name": "Main Restaurant", "outletType": "restaurant"})
            r_o2 = await cli.post("/api/v1/fnb/outlets", headers=owner_hdrs, json={"code": "ROOF-BAR", "name": "Rooftop Bar", "outletType": "bar"})
            assert r_o1.status_code == 201 and r_o2.status_code == 201
            o1_id, o2_id = r_o1.json()["id"], r_o2.json()["id"]

            r_sk = await cli.post("/api/v1/fnb/stations", headers=owner_hdrs, json={"outletId": o1_id, "code": "KOT-1", "name": "Main Kitchen", "stationType": "kitchen", "ticketPrefix": "KOT", "isDefaultForOutlet": True, "isFallback": True})
            r_sb = await cli.post("/api/v1/fnb/stations", headers=owner_hdrs, json={"outletId": o1_id, "code": "BOT-1", "name": "Main Bar", "stationType": "bar", "ticketPrefix": "BOT"})
            sk_id, sb_id = r_sk.json()["id"], r_sb.json()["id"]

            r_t1 = await cli.post("/api/v1/fnb/tables", headers=owner_hdrs, json={"outletId": o1_id, "tableNumber": "T1"})
            r_t2 = await cli.post("/api/v1/fnb/tables", headers=owner_hdrs, json={"outletId": o1_id, "tableNumber": "T2"})
            t1_id, t2_id = r_t1.json()["id"], r_t2.json()["id"]

            r_reg = await cli.post("/api/v1/fnb/registers", headers=owner_hdrs, json={"outletId": o1_id, "code": "POS1", "name": "Main Till"})
            await cli.post("/api/v1/fnb/shifts/open", headers=owner_hdrs, json={"registerId": r_reg.json()["id"], "openingBalance": 100.0})

            # Menu Items: Burger (KOT + 150g Chicken stock), Fries (KOT), Iced Coffee (BOT), Rooftop Mojito (O2)
            r_burger = await cli.post("/api/v1/fnb/menu-items", headers=owner_hdrs, json={"outletId": o1_id, "stationId": sk_id, "name": "Chicken Burger", "basePrice": 20.0, "itemType": "food"})
            r_fries = await cli.post("/api/v1/fnb/menu-items", headers=owner_hdrs, json={"outletId": o1_id, "stationId": sk_id, "name": "French Fries", "basePrice": 8.0, "itemType": "food"})
            r_coffee = await cli.post("/api/v1/fnb/menu-items", headers=owner_hdrs, json={"outletId": o1_id, "stationId": sb_id, "name": "Iced Coffee", "basePrice": 6.0, "itemType": "beverage"})
            r_cake = await cli.post("/api/v1/fnb/menu-items", headers=owner_hdrs, json={"outletId": o1_id, "stationId": sk_id, "name": "Lava Cake", "basePrice": 10.0, "itemType": "pastry"})
            r_mojito = await cli.post("/api/v1/fnb/menu-items", headers=owner_hdrs, json={"outletId": o2_id, "stationId": sb_id, "name": "Sunset Mojito", "basePrice": 14.0, "itemType": "liquor"})
            burger_id, fries_id, coffee_id, cake_id, mojito_id = r_burger.json()["id"], r_fries.json()["id"], r_coffee.json()["id"], r_cake.json()["id"], r_mojito.json()["id"]

            # Test 8 Setup: 10 kg chicken ingredient + 150 g Chicken Burger recipe
            r_ing = await cli.post("/api/v1/fnb/ingredients", headers=owner_hdrs, json={"ingredientName": "Chicken Patty", "unit": "kg", "currentStock": 10.0, "minParLevel": 2.0, "lastUnitCost": 12.0})
            ing_id = r_ing.json()["id"]
            await cli.post("/api/v1/fnb/recipes", headers=owner_hdrs, json={"menuItemId": burger_id, "inventoryItemId": ing_id, "qtyPerUnit": 150, "unit": "g"})

            # --- TEST 1 & TEST 8: Mixed Order -> 1 Parent Order, 1 KOT, 1 BOT, Recipe Deduction ---
            res1 = await cli.post(
                "/api/v1/fnb/orders",
                headers={**waiter_hdrs, "Idempotency-Key": "test1-mixed"},
                json={"outletId": o1_id, "orderType": "dine_in", "source": "waiter_web", "tableId": t1_id, "items": [{"menuItemId": burger_id, "quantity": 1}, {"menuItemId": fries_id, "quantity": 1}, {"menuItemId": coffee_id, "quantity": 1}]},
            )
            assert res1.status_code == 201, res1.text
            o1 = res1.json()
            assert len(o1["tickets"]) == 2
            kot = next(t for t in o1["tickets"] if t["ticketKind"] == "KOT")
            bot = next(t for t in o1["tickets"] if t["ticketKind"] == "BOT")
            assert len(kot["items"]) == 2 and len(bot["items"]) == 1
            # Test 8 stock deducted once (10.000 - 0.150 = 9.850)
            chicken = next(i for i in state.inventory_items if i["id"] == ing_id)
            assert float(chicken["current_stock"]) == pytest.approx(9.85, abs=0.001)

            # --- TEST 2: Independent Preparation ---
            burger_ti = next(it for it in kot["items"] if it["name"] == "Chicken Burger")
            up1 = await cli.patch(f"/api/v1/fnb/tickets/{kot['id']}/items/{burger_ti['id']}", headers=owner_hdrs, json={"status": "READY"})
            assert up1.status_code == 200
            assert up1.json()["ticketStatus"] == "PARTIALLY_READY"
            assert up1.json()["orderStatus"] == "PARTIALLY_READY"
            # BOT still NEW
            bot_check = (await cli.get("/api/v1/fnb/tickets?ticket_kind=BOT", headers=owner_hdrs)).json()
            assert bot_check[0]["ticketStatus"] == "NEW"
            # Bar marks coffee READY
            up2 = await cli.patch(f"/api/v1/fnb/tickets/{bot['id']}/status", headers=owner_hdrs, json={"status": "READY"})
            assert up2.status_code == 200 and up2.json()["ticketStatus"] == "READY"

            # --- TEST 3: Additional Items (Addendum Ticket, Original Tickets Intact) ---
            res_add = await cli.post(f"/api/v1/fnb/orders/{o1['id']}/items", headers=waiter_hdrs, json={"items": [{"menuItemId": cake_id, "quantity": 1}]})
            assert res_add.status_code == 200
            assert len(res_add.json()["tickets"]) == 3
            assert any(t["isAddendum"] for t in res_add.json()["tickets"])

            # --- TEST 4: Item Cancellation / Void with Approval & Audit ---
            cake_item = next(i for i in res_add.json()["items"] if i["itemName"] == "Lava Cake")
            # Prepare cake then attempt unapproved Waiter void -> 403
            add_tkt = next(t for t in res_add.json()["tickets"] if t["isAddendum"])
            await cli.patch(f"/api/v1/fnb/tickets/{add_tkt['id']}/status", headers=owner_hdrs, json={"status": "PREPARING"})
            deny_v = await cli.patch(f"/api/v1/fnb/orders/{o1['id']}/items/{cake_item['id']}", headers=waiter_hdrs, json={"action": "cancel", "reason": "Guest changed mind"})
            assert deny_v.status_code == 403
            ok_v = await cli.patch(f"/api/v1/fnb/orders/{o1['id']}/items/{cake_item['id']}", headers=mgr_hdrs, json={"action": "cancel", "reason": "Guest full after burger"})
            assert ok_v.status_code == 200
            assert next(i for i in ok_v.json()["items"] if i["id"] == cake_item["id"])["itemStatus"] == "CANCELLED"

            # --- TEST 5: Table Transfer ---
            tr = await cli.post(f"/api/v1/fnb/orders/{o1['id']}/transfer-table", headers=waiter_hdrs, json={"targetTableId": t2_id, "reason": "Window seat"})
            assert tr.status_code == 200
            assert tr.json()["tableLabel"] == "Table T2"
            assert next(t for t in state.fnb["tables"] if t["id"] == t1_id)["status"] == "AVAILABLE"
            assert next(t for t in state.fnb["tables"] if t["id"] == t2_id)["active_order_id"] == o1["id"]

            # --- TEST 7: Split Settlement (Two Payment Methods) ---
            tot = ok_v.json()["totalAmount"]
            half = round(tot / 2.0, 2)
            rem = round(tot - half, 2)
            await cli.post(f"/api/v1/fnb/orders/{o1['id']}/split-bills", headers=owner_hdrs, json={"mode": "equal", "parts": 2})
            s1 = await cli.post(f"/api/v1/fnb/orders/{o1['id']}/settle", headers=owner_hdrs, json={"payments": [{"paymentMethod": "Cash", "amount": half}]})
            assert s1.status_code == 200 and s1.json()["paymentStatus"] == "PARTIALLY_PAID"
            s2 = await cli.post(f"/api/v1/fnb/orders/{o1['id']}/settle", headers=owner_hdrs, json={"payments": [{"paymentMethod": "Card", "amount": rem}]})
            assert s2.status_code == 200 and s2.json()["paymentStatus"] == "PAID" and s2.json()["balanceDue"] == 0.0

            # --- TEST 6: Room Service & PMS Folio Charge (Idempotent) ---
            rs_ord = await cli.post("/api/v1/fnb/orders", headers=waiter_hdrs, json={"outletId": o1_id, "orderType": "room_service", "source": "room_service", "roomNumber": state.rooms[0]["room_number"], "items": [{"menuItemId": fries_id, "quantity": 1}]})
            assert rs_ord.status_code == 201
            rs_id = rs_ord.json()["id"]
            chg1 = await cli.post(f"/api/v1/fnb/orders/{rs_id}/charge-room", headers=owner_hdrs, json={})
            assert chg1.status_code == 200, chg1.text
            assert chg1.json()["folioCode"] == "FOL-901"
            chg2 = await cli.post(f"/api/v1/fnb/orders/{rs_id}/charge-room", headers=owner_hdrs, json={})
            assert chg2.status_code == 200 and chg2.json().get("idempotent") is True

            # --- TEST 9: Guest QR Ordering ---
            qr_tok = next(q["token"] for q in state.fnb["qr_tokens"] if q["table_id"] == t1_id)
            pub_menu = await cli.get(f"/api/v1/public/fnb/qr/{qr_tok}")
            assert pub_menu.status_code == 200 and "reservations" not in pub_menu.text
            qr_ord = await cli.post(f"/api/v1/public/fnb/qr/{qr_tok}/orders", json={"guestName": "QR Guest", "items": [{"menuItemId": coffee_id, "quantity": 1}]})
            assert qr_ord.status_code == 201 and qr_ord.json()["source"] == "qr"
            trk = await cli.get(f"/api/v1/public/fnb/qr/{qr_tok}/orders/{qr_ord.json()['orderNumber']}")
            assert trk.status_code == 200 and len(trk.json()["tickets"]) == 1

            # --- TEST 10 & TEST 12: Second Outlet + Mobile App POS (Idempotent) ---
            mob_ord = await cli.post("/api/v1/fnb/orders", headers={**waiter_hdrs, "Idempotency-Key": "mob-123"}, json={"outletId": o2_id, "orderType": "dine_in", "source": "mobile_pos", "items": [{"menuItemId": mojito_id, "quantity": 2}]})
            assert mob_ord.status_code == 201 and mob_ord.json()["source"] == "mobile_pos"
            mob_dup = await cli.post("/api/v1/fnb/orders", headers={**waiter_hdrs, "Idempotency-Key": "mob-123"}, json={"outletId": o2_id, "orderType": "dine_in", "source": "mobile_pos", "items": [{"menuItemId": mojito_id, "quantity": 2}]})
            assert mob_dup.json()["id"] == mob_ord.json()["id"] and mob_dup.json().get("idempotent") is True

            rep = await cli.get("/api/v1/fnb/reports/overview", headers=owner_hdrs)
            assert rep.status_code == 200 and len(rep.json()["salesByOutlet"]) == 2

            # --- TEST 11: Disconnection & Recovery Catch-Up Feed ---
            catchup = await cli.get("/api/v1/fnb/events?since_seq=0", headers=owner_hdrs)
            assert catchup.status_code == 200 and len(catchup.json()["events"]) >= 4

            # --- TEST 11b: Tables & In-House Room Service List ---
            ih_res = await cli.get("/api/v1/fnb/room-service/in-house", headers=owner_hdrs)
            assert ih_res.status_code == 200 and len(ih_res.json()) == 1

            # --- TEST 13: Tenant Isolation ---
            iso_out = await cli.get("/api/v1/fnb/outlets", headers=other_org_hdrs)
            assert iso_out.status_code in (403, 404)
            iso_ord = await cli.get(f"/api/v1/fnb/orders/{o1['id']}", headers=other_org_hdrs)
            assert iso_ord.status_code == 404

    asyncio.run(_run())


def test_fnb_schema_lock_sql_casts_and_cors_errors(monkeypatch):
    """Verify PostgreSQL SQL safety fixes, DDL compile hygiene, schema advisory locking, and CORS headers on 500 errors."""
    from fastapi import FastAPI
    from sqlalchemy import text
    from sqlalchemy.dialects import postgresql
    from vorvik_shared import (
        phase10_schema,
        phase28_fnb_schema,
        phase29_finance_schema,
        phase30_billing_invoicing_schema,
        vercel_adapter,
    )

    engine_src = (ROOT / "services" / "billing-service" / "app" / "fnb_orders_engine.py").read_text(encoding="utf-8")
    assert "r.guest_id" not in engine_src
    assert "CAST(:tids AS uuid[])" in engine_src
    assert "CAST(:mids AS uuid[])" in engine_src

    # Ensure no DDL statement accidentally contains :param placeholders (e.g. colons inside JSON defaults)
    pg_dialect = postgresql.dialect()
    for mod_name, ddl_seq in (
        ("phase10", phase10_schema.PHASE10_DDL),
        ("phase28", phase28_fnb_schema.ALL_PHASE28_FNB_DDL),
        ("phase29", phase29_finance_schema.ALL_PHASE29_FINANCE_DDL),
        ("phase30", phase30_billing_invoicing_schema.PHASE30_BILLING_DDL),
    ):
        for idx, stmt in enumerate(ddl_seq):
            params = text(stmt).compile(dialect=pg_dialect).params
            assert not params, f"{mod_name}[{idx}] unexpectedly binds params {list(params.keys())}"

    async def _run() -> None:
        executed: list[str] = []
        phase10_called = {"v": False}

        async def _fake_phase10(_session):
            phase10_called["v"] = True

        monkeypatch.setattr(phase10_schema, "ensure_phase10_schema", _fake_phase10)

        class _SchemaProbeSession:
            async def execute(self, stmt, params=None):
                sql = " ".join(str(stmt).split())
                executed.append(sql)
                if "to_regclass('fnb.outlets')" in sql:
                    return _FakeR3Result([{"v": False}])
                return _FakeR3Result([])

        await phase28_fnb_schema.ensure_phase28_fnb_schema(_SchemaProbeSession())
        assert phase10_called["v"] is True
        assert any("pg_advisory_xact_lock(282801)" in s for s in executed)

        # Unhandled errors must still carry CORS headers instead of turning into browser 'Failed to fetch'
        probe_app = FastAPI()

        @probe_app.get("/boom")
        async def _boom():
            raise RuntimeError("db column missing")

        vercel_adapter.attach_production_cors(probe_app)
        transport = httpx.ASGITransport(app=probe_app, raise_app_exceptions=False)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as cli:
            r = await cli.get("/boom", headers={"Origin": "https://vorwik.com"})
            assert r.status_code == 500
            assert r.headers.get("access-control-allow-origin") == "https://vorwik.com"
            assert "Internal server error" in r.json()["detail"]

    asyncio.run(_run())
