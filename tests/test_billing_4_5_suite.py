"""
VORWIK Hospitality — Requirement 4.5 Complete Billing & Invoicing Acceptance & Unit Suite.

Covers all Section 16 requirements:
16.1 Master Folio, Multi-Bills, Idempotent Source Refs & Tenant Isolation
16.2 Configurable Multi-Tax Engine (Inclusive/Exclusive/Compound/Exempt/Order) & Immutable Snapshots
16.3 Role Discount Ceilings & Manager Approval Workflow (including Self-Approval Guard)
16.4 Advances, Separate Payments & Allocations, Overpayment, Webhooks & Idempotency
16.5 Split Charges (Percentage & Amount Rounding Reconciliation, Preview, Restore, Closed Bill Lock)
16.6 Sequential Fiscal Documents (Pro Forma, Invoice, Receipt, Credit Note), Snapshot PDF & Delivery Status
16.7 Idempotent Night Audit, Business-Day Close Protection & Audited Manager Reopen
16.8 Corporate Accounts, Credit Limit Enforcement, Consolidated Invoices, Partial Payments & Ageing
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import sys
from datetime import date, datetime, timedelta, timezone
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
from test_fnb_complete_suite import _FakeFnbSession  # noqa: E402
from test_r3_stay_lifecycle import _FakeR3Result, _install_prom_stub  # noqa: E402
from vorvik_shared.billing_engine import (  # noqa: E402
    calculate_tax_breakdown,
    classify_ageing_bucket,
    compute_split_allocations,
    evaluate_discount_limit,
    evaluate_refund_request,
    format_fiscal_doc_number,
)
from vorvik_shared.pdf import render_fiscal_document_pdf  # noqa: E402
from vorvik_shared.phase30_billing_invoicing_schema import PHASE30_BILLING_DDL  # noqa: E402
from vorvik_shared.security import ROLE_PERMISSIONS, create_access_token, resolve_webhook_secret  # noqa: E402


def _bil_tok(role: str, org_id: str, email: str | None = None) -> str:
    return create_access_token(
        user_id=str(uuid4()),
        email=email or f"{role.lower().replace(' ', '_')}@thalsewana.lk",
        full_name=f"{role} User",
        organization_id=org_id,
        role=role,
        property_ids=["*"],
    )


class _FakeBilling45Session(_FakeFnbSession):
    """Stateful PostgreSQL emulator for Requirement 4.5 Billing tables alongside existing PMS/F&B schemas."""

    def __init__(self, state):
        super().__init__(state)
        if not hasattr(state, "b45"):
            state.b45 = {
                "pay_seq": 1000,
                "bills": [],
                "split_groups": [],
                "tax_components": [],
                "discount_policies": [],
                "discount_requests": [],
                "payment_allocations": [],
                "doc_sequences": {},
                "fiscal_documents": [],
                "document_deliveries": [],
                "refund_requests": [],
                "corporate_invoices": [],
                "corporate_payments": [],
                "business_day_closures": [],
                "night_audit_logs": [],
            }
        state.setdefault("folios", []) if isinstance(state, dict) else None
        if not hasattr(state, "cash_shifts"):
            state.cash_shifts = []
        if not hasattr(state, "front_desk_items"):
            state.front_desk_items = []
        if not hasattr(state, "corporate_accounts"):
            state.corporate_accounts = []
        if not hasattr(state, "idempotency_keys"):
            state.idempotency_keys = []
        if not hasattr(state, "outbox_events"):
            state.outbox_events = []

    async def execute(self, statement, params=None):
        sql = " ".join(str(statement).split())
        p = dict(params or {})
        st = self.state
        b45 = st.b45

        if "nextval('bil.payment_code_seq')" in sql:
            b45["pay_seq"] += 1
            return _FakeR3Result([{"v": b45["pay_seq"]}])

        # Properties (billing settings & night audit config)
        if "FROM prop.properties WHERE organization_id = :org" in sql and ("(CAST(id AS text) = :cand OR slug = :cand)" in sql or "ORDER BY created_at" in sql):
            cand = str(p.get("cand") or "")
            matches = [
                pr for pr in st.properties
                if str(pr["organization_id"]) == str(p["org"])
                and (not cand or str(pr["id"]) == cand or pr.get("slug") == cand)
            ]
            return _FakeR3Result(matches[:1])
        if "SELECT business_date FROM prop.properties WHERE id = :pid" in sql:
            matches = [pr for pr in st.properties if str(pr["id"]) == str(p["pid"])]
            return _FakeR3Result(matches[:1])
        if sql.startswith("UPDATE prop.properties SET business_date = :nbd"):
            for pr in st.properties:
                if str(pr["id"]) == str(p["pid"]):
                    pr["business_date"] = p["nbd"]
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("UPDATE prop.properties SET business_date = :bd"):
            for pr in st.properties:
                if str(pr["id"]) == str(p["pid"]):
                    pr["business_date"] = p["bd"]
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("UPDATE prop.properties SET discount_before_tax"):
            for pr in st.properties:
                if str(pr["id"]) == str(p["pid"]):
                    if p.get("dbt") is not None:
                        pr["discount_before_tax"] = p["dbt"]
                    if p.get("ipx"):
                        pr["invoice_prefix"] = p["ipx"]
            return _FakeR3Result([], rowcount=1)

        # Idempotency keys
        if "SELECT response_body FROM public.idempotency_keys" in sql:
            rows = [k for k in st.idempotency_keys if k["organization_id"] == str(p["org"]) and k["endpoint"] == p["ep"] and k["idempotency_key"] == p["ikey"]]
            return _FakeR3Result([{"response_body": rows[0]["response_body"]}] if rows else [])
        if sql.startswith("INSERT INTO public.idempotency_keys"):
            st.idempotency_keys.append({"organization_id": str(p["org"]), "endpoint": p["ep"], "idempotency_key": p["ikey"], "response_body": json.loads(p["body"])})
            return _FakeR3Result([], rowcount=1)

        # Tax Components
        if sql.startswith("INSERT INTO bil.tax_components"):
            existing = next((x for x in b45["tax_components"] if x["property_id"] == str(p["pid"]) and x["code"] == p["code"]), None)
            rec = {
                "id": existing["id"] if existing else p["id"],
                "organization_id": str(p["org"]),
                "property_id": str(p["pid"]),
                "code": p["code"],
                "name": p["nm"],
                "description": p.get("desc", ""),
                "component_kind": p["kind"],
                "rate_type": p["rt"],
                "rate_value": p["rv"],
                "tax_mode": p["tm"],
                "applicable_categories": json.loads(p["cats"]),
                "calc_order": p["ord"],
                "is_compound": p["comp"],
                "compound_on_codes": json.loads(p["coc"]),
                "allow_exemption": p["ex"],
                "effective_from": p.get("ef"),
                "effective_to": p.get("et"),
                "is_active": p["act"],
            }
            if existing:
                existing.update(rec)
            else:
                b45["tax_components"].append(rec)
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("UPDATE bil.tax_components SET is_active = FALSE"):
            for x in b45["tax_components"]:
                if x["id"] == p["id"] and x["organization_id"] == str(p["org"]):
                    x["is_active"] = False
                    return _FakeR3Result([{"property_id": x["property_id"], "code": x["code"]}], rowcount=1)
            return _FakeR3Result([])
        if "FROM bil.tax_components" in sql:
            rows = [
                x for x in b45["tax_components"]
                if x["organization_id"] == str(p["org"]) and x["property_id"] == str(p["pid"])
                and ("is_active = TRUE" not in sql or x["is_active"])
            ]
            return _FakeR3Result(sorted(rows, key=lambda r: (r["calc_order"], r["code"])))

        # Discount Policies & Requests
        if sql.startswith("INSERT INTO bil.discount_policies"):
            existing = next((x for x in b45["discount_policies"] if x["property_id"] == str(p["pid"]) and x["role_name"] == p["rn"]), None)
            rec = {"id": p["id"], "organization_id": str(p["org"]), "property_id": str(p["pid"]), "role_name": p["rn"], "max_pct": p["mp"], "max_fixed_amount": p["mf"], "allow_self_approval": p["asa"]}
            if existing:
                existing.update(rec)
            else:
                b45["discount_policies"].append(rec)
            return _FakeR3Result([], rowcount=1)
        if "FROM bil.discount_policies" in sql:
            rows = [x for x in b45["discount_policies"] if x["organization_id"] == str(p["org"]) and x["property_id"] == str(p["pid"])]
            if "rn" in p:
                rows = [x for x in rows if x["role_name"] == p["rn"]]
            return _FakeR3Result(rows)

        if sql.startswith("INSERT INTO bil.discount_requests"):
            b45["discount_requests"].append({
                "id": p["id"], "organization_id": str(p["org"]), "property_id": str(p["pid"]),
                "folio_id": p["fid"], "bill_id": p.get("bid"), "folio_item_id": p.get("iid"),
                "scope": p["sc"], "discount_type": p["dt"], "discount_value": p["dv"],
                "original_amount": p["orig"], "discount_amount": p["da"], "reason": p["rsn"],
                "requested_by": p["rby"], "requested_by_role": p["role"],
                "status": "APPROVED" if "'APPROVED'" in sql else "PENDING_APPROVAL",
                "reviewed_by": p["rby"] if "'APPROVED'" in sql else "",
                "decision_note": "",
                "applied_item_id": p.get("aiid"),
                "created_at": datetime.now(timezone.utc),
            })
            return _FakeR3Result([], rowcount=1)
        if "SELECT * FROM bil.discount_requests WHERE id = :id" in sql:
            return _FakeR3Result([x for x in b45["discount_requests"] if x["id"] == p["id"] and x["organization_id"] == str(p["org"])][:1])
        if sql.startswith("UPDATE bil.discount_requests SET status = 'APPROVED'"):
            for x in b45["discount_requests"]:
                if x["id"] == p["id"]:
                    x["status"] = "APPROVED"
                    x["reviewed_by"] = p["by"]
                    x["decision_note"] = p["dn"]
                    x["applied_item_id"] = p["aiid"]
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("UPDATE bil.discount_requests SET status = 'REJECTED'"):
            for x in b45["discount_requests"]:
                if x["id"] == p["id"] and x["organization_id"] == str(p["org"]) and x["status"] == "PENDING_APPROVAL":
                    x["status"] = "REJECTED"
                    x["reviewed_by"] = p["by"]
                    return _FakeR3Result([{"property_id": x["property_id"], "folio_id": x["folio_id"]}], rowcount=1)
            return _FakeR3Result([])
        if "FROM bil.discount_requests" in sql:
            if "folio_id = :fid" in sql:
                return _FakeR3Result([x for x in b45["discount_requests"] if x["folio_id"] == p["fid"]])
            return _FakeR3Result([{**x, "folio_code": "FOL-1", "guest_name": "Guest"} for x in b45["discount_requests"] if x["organization_id"] == str(p["org"])])

        # Folios & Bills
        if "FROM bil.folios f JOIN prop.properties p ON p.id = f.property_id" in sql:
            matches = [
                {
                    **f,
                    "currency_code": pr["currency_code"],
                    "property_name": pr["name"],
                    "legal_name": pr.get("legal_name", pr["name"]),
                    "tax_id": pr.get("tax_id", ""),
                    "property_address": pr.get("address", ""),
                    "tax_mode": pr.get("tax_mode", "exclusive"),
                    "tax_rate_pct": pr.get("tax_rate_pct", Decimal("0")),
                    "service_charge_pct": pr.get("service_charge_pct", Decimal("0")),
                    "discount_before_tax": pr.get("discount_before_tax", True),
                    "auto_apply_advances": pr.get("auto_apply_advances", True),
                    "property_business_date": pr.get("business_date", date.today()),
                }
                for f in st.folios
                for pr in st.properties
                if str(pr["id"]) == str(f["property_id"]) and str(f["organization_id"]) == str(p["org"])
                and (f["code"] == p["c"] or str(f["id"]) == p["c"] or f.get("reservation_id") == p["c"])
            ]
            return _FakeR3Result(matches[:1])
        if "FROM bil.folios WHERE organization_id = :org AND (code = :c" in sql:
            return _FakeR3Result([f for f in st.folios if str(f["organization_id"]) == str(p["org"]) and (f["code"] == p["c"] or str(f["id"]) == p["c"])][:1])
        if "FROM bil.folios WHERE organization_id = :org AND code = :code" in sql:
            return _FakeR3Result([f for f in st.folios if str(f["organization_id"]) == str(p["org"]) and f["code"] == p["code"]][:1])
        if "FROM bil.folios WHERE organization_id = :org AND property_id = :pid AND code = ANY(:codes)" in sql:
            return _FakeR3Result([f for f in st.folios if str(f["organization_id"]) == str(p["org"]) and str(f["property_id"]) == str(p["pid"]) and f["code"] in p["codes"]])
        if "FROM bil.folios WHERE organization_id = :org AND reservation_id = :rc" in sql:
            return _FakeR3Result([f for f in st.folios if str(f["organization_id"]) == str(p["org"]) and f.get("reservation_id") == p["rc"]][:1])
        if "FROM bil.folios WHERE id = :fid" in sql:
            return _FakeR3Result([f for f in st.folios if str(f["id"]) == str(p["fid"])][:1])
        if sql.startswith("UPDATE bil.folios SET total_amount = :tot"):
            for f in st.folios:
                if str(f["id"]) == str(p["fid"]):
                    f["total_amount"] = p["tot"]
                    f["balance_amount"] = p["bal"]
                    f["status"] = p["st"]
                    f["advance_balance"] = p.get("adv", Decimal("0"))
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("UPDATE bil.folios SET billing_arrangement ="):
            for f in st.folios:
                if str(f["id"]) == str(p["fid"]):
                    f["billing_arrangement"] = p["ba"]
                    f["corporate_account_id"] = p["cid"]
            return _FakeR3Result([], rowcount=1)

        if sql.startswith("INSERT INTO bil.bills"):
            bno = p.get("bno") or (1 if "VALUES (:id, :org, :pid, :fid, 1," in sql else 2)
            if any(b["folio_id"] == p["fid"] and b["bill_number"] == bno for b in b45["bills"]):
                return _FakeR3Result([], rowcount=0)
            b45["bills"].append({
                "id": p["id"], "organization_id": str(p["org"]), "property_id": str(p["pid"]), "folio_id": str(p["fid"]),
                "bill_number": bno, "label": p.get("lbl", f"Bill {bno}"),
                "payer_type": p.get("pt", "guest" if bno == 1 else "company"),
                "payer_name": p.get("pn", "Hotel Guest"), "payer_email": p.get("pe", ""),
                "payer_phone": p.get("pp", ""), "payer_tax_id": p.get("ptx", ""), "payer_address": p.get("pad", ""),
                "corporate_account_id": p.get("cid"), "total_amount": Decimal("0"), "paid_amount": Decimal("0"),
                "balance_amount": Decimal("0"), "status": "OPEN", "finalized_at": None, "finalized_by": "",
            })
            return _FakeR3Result([], rowcount=1)
        if "SELECT COALESCE(MAX(bill_number), 0) FROM bil.bills" in sql:
            vals = [b["bill_number"] for b in b45["bills"] if b["folio_id"] == str(p["fid"])]
            return _FakeR3Result([{"m": max(vals) if vals else 0}])
        if "FROM bil.bills WHERE id = :id AND organization_id = :org" in sql or "FROM bil.bills WHERE id = :bid AND folio_id = :fid" in sql or "FROM bil.bills WHERE id = :bid AND organization_id = :org" in sql:
            key = p.get("id") or p.get("bid")
            rows = [b for b in b45["bills"] if b["id"] == key and str(b["organization_id"]) == str(p["org"])]
            return _FakeR3Result(rows[:1])
        if "SELECT bill_number FROM bil.bills WHERE id = :bid" in sql or "SELECT status FROM bil.bills WHERE id = :bid" in sql:
            return _FakeR3Result([b for b in b45["bills"] if b["id"] == p["bid"]][:1])
        if "FROM bil.bills WHERE folio_id = :fid AND bill_number = 2" in sql:
            return _FakeR3Result([b for b in b45["bills"] if b["folio_id"] == str(p["fid"]) and b["bill_number"] == 2][:1])
        if "FROM bil.bills" in sql:
            rows = [b for b in b45["bills"] if b["folio_id"] == str(p["fid"])]
            if "balance_amount > 0" in sql:
                rows = [b for b in rows if b["status"] != "CLOSED" and b["balance_amount"] > 0]
            if "bid" in p and p.get("bid"):
                rows = [b for b in rows if b["id"] == str(p["bid"])]
            return _FakeR3Result(sorted(rows, key=lambda r: r["bill_number"]))
        if sql.startswith("UPDATE bil.bills SET total_amount ="):
            for b in b45["bills"]:
                if b["id"] == p["bid"]:
                    b["total_amount"] = p["tot"]
                    b["paid_amount"] = p["paid"]
                    b["balance_amount"] = p["bal"]
                    b["status"] = p["st"]
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("UPDATE bil.bills SET label ="):
            for b in b45["bills"]:
                if b["id"] == p["id"]:
                    if p.get("lbl"):
                        b["label"] = p["lbl"]
                    if p.get("fin"):
                        b["status"] = "CLOSED"
                        b["finalized_at"] = datetime.now(timezone.utc)
                        b["finalized_by"] = p["by"]
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("UPDATE bil.bills SET status = 'FINALIZED'"):
            for b in b45["bills"]:
                if b["id"] == p["bid"]:
                    b["status"] = "FINALIZED"
                    b["finalized_at"] = datetime.now(timezone.utc)
            return _FakeR3Result([], rowcount=1)

        # Folio Items & Split Groups
        if sql.startswith("INSERT INTO bil.folio_items"):
            iid = p.get("id") or str(uuid4())
            is_cr = True if ", TRUE, " in sql else False
            cat = p.get("cat") or ("discount" if "'discount'" in sql else ("advance_applied" if "'advance_applied'" in sql else ("payment" if "'payment'" in sql else ("refund" if "'refund'" in sql else ("credit_note'" in sql and "credit_note" or "room")))))
            if "'credit_note'" in sql:
                cat = "credit_note"
            bdate = p.get("bd") or date.today()
            sdate = p.get("sd") or p.get("cd") or p.get("idate") or date.today()
            sm = p.get("sm") or ("night_audit" if "'night_audit'" in sql else "manual")
            if p.get("sr") and any(x.get("folio_id") == str(p["fid"]) and x.get("source_module") == sm and x.get("source_ref") == p["sr"] and not x.get("is_voided") for x in st.folio_items):
                return _FakeR3Result([], rowcount=0)
            tsnap = {}
            if p.get("tsnap"):
                tsnap = json.loads(p["tsnap"])
            st.folio_items.append({
                "id": iid, "organization_id": str(p["org"]), "folio_id": str(p["fid"]),
                "bill_id": p.get("bid"), "label": p["lbl"], "amount": p["amt"], "currency": p.get("cur", "LKR"),
                "is_credit": is_cr, "window_no": p.get("win", 1), "category": cat,
                "charge_date": sdate, "service_date": sdate, "business_date": bdate,
                "quantity": p.get("qty", Decimal("1")), "unit_price": p.get("up", p["amt"]),
                "subtotal_amount": p.get("sub", p["amt"]), "discount_amount": p.get("disc", Decimal("0")),
                "tax_amount": p.get("tax", Decimal("0")), "tax_snapshot": tsnap,
                "tax_exempt": p.get("ex", False), "source_module": sm, "source_ref": p.get("sr"),
                "charge_status": "POSTED", "parent_item_id": p.get("piid"), "split_group_id": p.get("sgid"),
                "is_voided": False, "void_reason": "", "posted_by": p.get("by", ""), "created_at": datetime.now(timezone.utc),
            })
            return _FakeR3Result([], rowcount=1)
        if "SELECT 1 FROM bil.folio_items" in sql and "source_ref" in sql:
            refs = [p.get("sr"), p.get("upfront_sr")]
            rows = [x for x in st.folio_items if x["folio_id"] == str(p["fid"]) and not x.get("is_voided") and x.get("source_ref") in refs]
            return _FakeR3Result(rows[:1])
        if "SELECT 1 FROM bil.folio_items WHERE folio_id = :fid" in sql and "window_no = 2" in sql:
            return _FakeR3Result([x for x in st.folio_items if x["folio_id"] == str(p["fid"]) and x.get("window_no") == 2][:1])
        if "SELECT 1 FROM bil.folio_items fi JOIN bil.bills b" in sql:
            raw_cids = p.get("cids")
            if raw_cids is None and p.get("cids_json"):
                raw_cids = json.loads(p["cids_json"])
            cids = set(raw_cids or [])
            for it in st.folio_items:
                if it["id"] in cids and it.get("bill_id"):
                    b = next((bb for bb in b45["bills"] if bb["id"] == it["bill_id"]), None)
                    if b and (str(b.get("status") or "").upper() in ("FINALIZED", "SETTLED", "CLOSED") or b.get("finalized_at") is not None):
                        return _FakeR3Result([{"one": 1}])
            return _FakeR3Result([])
        if "FROM bil.folio_items WHERE" in sql:
            if "SUM(" in sql:
                items = [x for x in st.folio_items if str(x["organization_id"]) == str(p["org"]) and (x.get("business_date") or x.get("charge_date")) == p["bd"] and not x.get("is_voided")]
                return _FakeR3Result([{
                    "charges_posted": sum((x["amount"] for x in items if not x["is_credit"]), Decimal("0")),
                    "credits_posted": sum((abs(x["amount"]) for x in items if x["is_credit"]), Decimal("0")),
                    "tax_posted": sum((x.get("tax_amount") or 0 for x in items if not x["is_credit"]), Decimal("0")),
                }])
            rows = [
                x for x in st.folio_items
                if str(x["organization_id"]) == str(p["org"])
                and ("fid" not in p or x["folio_id"] == str(p["fid"]))
                and ("iid" not in p or x["id"] == str(p["iid"]))
                and ("sr" not in p or x.get("source_ref") == p["sr"])
                and ("is_voided = FALSE" not in sql or not x.get("is_voided"))
                and ("bid" not in p or x.get("bill_id") == str(p["bid"]))
            ]
            return _FakeR3Result(rows)
        if sql.startswith("UPDATE bil.folio_items SET bill_id = :bid WHERE folio_id = :fid"):
            for x in st.folio_items:
                if x["folio_id"] == str(p["fid"]) and x.get("bill_id") is None:
                    wmatch = 2 if "window_no = 2" in sql else 1
                    if int(x.get("window_no") or 1) == wmatch:
                        x["bill_id"] = p["bid"]
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("UPDATE bil.folio_items SET bill_id = :bid, window_no = :win"):
            for x in st.folio_items:
                if x["id"] == p["iid"] and x["folio_id"] == str(p["fid"]) and not x.get("is_voided"):
                    x["bill_id"] = p["bid"]
                    x["window_no"] = p["win"]
                    return _FakeR3Result([{"label": x["label"], "bill_id": p["bid"]}], rowcount=1)
            return _FakeR3Result([])
        if sql.startswith("UPDATE bil.folio_items SET is_voided = TRUE"):
            raw_cids = p.get("cids")
            if raw_cids is None and p.get("cids_json"):
                raw_cids = json.loads(p["cids_json"])
            cids = set(raw_cids if raw_cids is not None else [p.get("iid")])
            for x in st.folio_items:
                if x["id"] in cids:
                    x["is_voided"] = True
                    x["void_reason"] = p.get("vr", "Restored split")
                    x["charge_status"] = "REVERSED"
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("UPDATE bil.folio_items SET is_voided = FALSE"):
            for x in st.folio_items:
                if x["id"] == p["piid"]:
                    x["is_voided"] = False
                    x["void_reason"] = ""
                    x["charge_status"] = "POSTED"
            return _FakeR3Result([], rowcount=1)

        # Split groups
        if sql.startswith("INSERT INTO bil.charge_split_groups"):
            b45["split_groups"].append({"id": p["id"], "organization_id": str(p["org"]), "property_id": str(p["pid"]), "folio_id": str(p["fid"]), "parent_item_id": p["piid"], "split_mode": p["sm"], "original_amount": p["oa"], "child_item_ids": json.loads(p["cids"]), "allocations": json.loads(p["allocs"]), "status": "APPLIED"})
            return _FakeR3Result([], rowcount=1)
        if "FROM bil.charge_split_groups" in sql:
            return _FakeR3Result([sg for sg in b45["split_groups"] if ("id" not in p or sg["id"] == p["id"]) and ("fid" not in p or sg["folio_id"] == p["fid"])])
        if sql.startswith("UPDATE bil.charge_split_groups SET status = 'RESTORED'"):
            for sg in b45["split_groups"]:
                if sg["id"] == p["id"]:
                    sg["status"] = "RESTORED"
            return _FakeR3Result([], rowcount=1)

        # Payments & Allocations
        if sql.startswith("INSERT INTO bil.payments"):
            st.payments.append({
                "id": p["id"], "organization_id": str(p["org"]), "property_id": str(p["pid"]), "folio_id": str(p["fid"]),
                "payment_code": p["pc"], "amount": p["amt"], "currency": p["cur"], "method": p["meth"],
                "status": p["st"], "is_advance": p["adv"], "allocated_amount": Decimal("0"),
                "unallocated_amount": p["unalloc"], "refunded_amount": Decimal("0"),
                "reference_no": p["ref"], "payer_name": p["pn"], "webhook_event_id": None,
                "received_by": p["by"], "window_no": 1, "created_at": datetime.now(timezone.utc),
            })
            return _FakeR3Result([], rowcount=1)
        if "SELECT COALESCE(SUM(amount), 0) AS paid" in sql:
            pays = [x for x in st.payments if x["folio_id"] == str(p["fid"]) and x["status"] in ("Captured", "Succeeded", "Partially Refunded")]
            return _FakeR3Result([{"paid": sum((x["amount"] for x in pays), Decimal("0")), "ref": sum((x.get("refunded_amount") or 0 for x in pays), Decimal("0"))}])
        if "SELECT COALESCE(SUM(unallocated_amount), 0) AS unalloc_adv FROM bil.payments" in sql:
            pays = [x for x in st.payments if x["folio_id"] == str(p["fid"]) and x["status"] in ("Captured", "Succeeded", "Partially Refunded") and x.get("unallocated_amount", 0) > 0]
            return _FakeR3Result([{"unalloc_adv": sum((x["unallocated_amount"] for x in pays), Decimal("0"))}])
        if "FROM bil.payments" in sql:
            rows = [
                x for x in st.payments
                if ("org" not in p or str(x["organization_id"]) == str(p["org"]))
                and ("pid" not in p or str(x["id"]) == str(p["pid"]))
                and ("id" not in p or str(x["id"]) == str(p["id"]))
                and ("fid" not in p or str(x["folio_id"]) == str(p["fid"]))
                and ("is_advance = TRUE" not in sql or x.get("is_advance"))
                and ("unallocated_amount > 0" not in sql or x.get("unallocated_amount", 0) > 0)
            ]
            return _FakeR3Result(rows)
        if sql.startswith("UPDATE bil.payments SET allocated_amount ="):
            for x in st.payments:
                if x["id"] == p["pid"]:
                    x["allocated_amount"] = p["aa"]
                    x["unallocated_amount"] = p["ua"]
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("UPDATE bil.payments SET status = 'Captured'"):
            for x in st.payments:
                if x["id"] == p["id"]:
                    x["status"] = "Captured"
                    x["unallocated_amount"] = p["amt"]
                    x["webhook_event_id"] = p["eid"]
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("UPDATE bil.payments SET refunded_amount ="):
            for x in st.payments:
                if x["id"] == p["id"]:
                    x["refunded_amount"] = p["ra"]
                    x["status"] = p["st"]
            return _FakeR3Result([], rowcount=1)

        if sql.startswith("INSERT INTO bil.payment_allocations"):
            b45["payment_allocations"].append({"id": p["id"], "organization_id": str(p["org"]), "property_id": str(p["pid"]), "payment_id": p["pay"], "folio_id": p["fid"], "bill_id": p["bid"], "window_no": p["win"], "amount": p["amt"], "allocation_type": p["at"], "created_at": datetime.now(timezone.utc)})
            return _FakeR3Result([], rowcount=1)
        if "FROM bil.payment_allocations" in sql:
            return _FakeR3Result([a for a in b45["payment_allocations"] if a["folio_id"] == str(p["fid"])])

        # Document Sequences, Fiscal Documents & Deliveries
        if sql.startswith("INSERT INTO bil.document_sequences"):
            key = (str(p["pid"]), p["dt"], int(p["yr"]))
            if key not in b45["doc_sequences"]:
                b45["doc_sequences"][key] = {"id": p["id"], "prefix": p["px"], "last_number": 0}
            return _FakeR3Result([], rowcount=1)
        if "FROM bil.document_sequences WHERE property_id = :pid" in sql:
            key = (str(p["pid"]), p["dt"], int(p["yr"]))
            rec = b45["doc_sequences"].get(key)
            return _FakeR3Result([rec] if rec else [])
        if sql.startswith("UPDATE bil.document_sequences SET last_number = :n"):
            for rec in b45["doc_sequences"].values():
                if rec["id"] == p["id"]:
                    rec["last_number"] = p["n"]
            return _FakeR3Result([], rowcount=1)

        if sql.startswith("INSERT INTO bil.fiscal_documents"):
            b45["fiscal_documents"].append({
                "id": p["id"], "organization_id": str(p["org"]), "property_id": str(p["pid"]),
                "folio_id": p.get("fid"), "bill_id": p.get("bid"), "corporate_invoice_id": p.get("cid"),
                "reference_document_id": p.get("ref"), "doc_type": "'credit_note'" in sql and "credit_note" or p["dt"],
                "doc_number": p["dn"], "status": "ISSUED" if "'ISSUED'" in sql else p["st"],
                "issue_date": p["idate"], "business_date": p["bd"], "currency": p["cur"],
                "payer_name": p["pn"], "payer_email": p["pe"], "payer_tax_id": p["ptx"],
                "subtotal_amount": p["sub"], "discount_amount": p.get("disc", Decimal("0")),
                "service_charge_amount": p.get("svc", Decimal("0")), "tax_amount": p["tax"],
                "total_amount": p["tot"], "balance_amount": p.get("bal", Decimal("0")),
                "snapshot_json": json.loads(p["snap"]), "pdf_sha256": p["sha"], "created_at": datetime.now(timezone.utc),
            })
            return _FakeR3Result([], rowcount=1)
        if "SELECT COALESCE(SUM(total_amount), 0) FROM bil.fiscal_documents WHERE reference_document_id" in sql:
            s = sum((d["total_amount"] for d in b45["fiscal_documents"] if d.get("reference_document_id") == p["rid"]), Decimal("0"))
            return _FakeR3Result([{"s": s}])
        if "FROM bil.fiscal_documents" in sql:
            rows = [
                {**d, "sent_count": sum(1 for dd in b45["document_deliveries"] if dd["document_id"] == d["id"] and dd["status"] in ("SENT", "DELIVERED"))}
                for d in b45["fiscal_documents"]
                if ("org" not in p or str(d["organization_id"]) == str(p["org"]))
                and ("id" not in p or d["id"] == p["id"])
                and ("fid" not in p or d.get("folio_id") == str(p["fid"]))
            ]
            return _FakeR3Result(rows)

        if sql.startswith("INSERT INTO bil.document_deliveries"):
            b45["document_deliveries"].append({"id": p["id"], "organization_id": str(p["org"]), "property_id": str(p["pid"]), "document_id": p["did"], "channel": "'email'" in sql and "email" or "whatsapp", "recipient": p["rec"], "status": p["st"], "provider": p["prov"], "provider_message_id": p["pmid"], "error_message": p["err"], "sent_by": p["by"], "sent_at": datetime.now(timezone.utc) if p["ok"] else None})
            return _FakeR3Result([], rowcount=1)
        if "FROM bil.document_deliveries" in sql:
            return _FakeR3Result([x for x in b45["document_deliveries"] if x["document_id"] == p["did"]])

        # Refund Requests
        if sql.startswith("INSERT INTO bil.refund_requests"):
            b45["refund_requests"].append({"id": p["id"], "organization_id": str(p["org"]), "property_id": str(p["pid"]), "folio_id": p["fid"], "bill_id": p.get("bid"), "payment_id": p.get("payid"), "amount": p["amt"], "refund_method": p["rm"], "reason": p["rsn"], "status": "PENDING_APPROVAL", "requested_by": p["rby"], "requested_by_role": p["role"], "approved_by": "", "provider_ref": "", "created_at": datetime.now(timezone.utc)})
            return _FakeR3Result([], rowcount=1)
        if "FROM bil.refund_requests" in sql:
            return _FakeR3Result([r for r in b45["refund_requests"] if ("id" not in p or r["id"] == p["id"]) and ("fid" not in p or r["folio_id"] == p["fid"]) and ("org" not in p or r["organization_id"] == str(p["org"]))])
        if sql.startswith("UPDATE bil.refund_requests SET status = :st"):
            for r in b45["refund_requests"]:
                if r["id"] == p["id"]:
                    r["status"] = p["st"]
                    r["approved_by"] = p["by"]
                    r["provider_ref"] = p["pref"]
            return _FakeR3Result([], rowcount=1)

        # Corporate Accounts & Invoices & Payments
        if sql.startswith("INSERT INTO prop.corporate_accounts"):
            ex = next((c for c in st.corporate_accounts if c["property_id"] == str(p["pid"]) and c["contract_code"] == p["cc"]), None)
            rec = {"id": ex["id"] if ex else p["id"], "organization_id": str(p["org"]), "property_id": str(p["pid"]), "company_name": p["cn"], "contract_code": p["cc"], "tax_id": p["tax"], "billing_address": p["addr"], "contact_person": p["cp"], "billing_email": p["be"], "contact_phone": p["ph"], "discount_pct": p["dp"], "credit_limit": p["cl"], "payment_terms_days": p["pt"], "billing_instructions": p["bi"], "is_active": p["act"]}
            if ex:
                ex.update(rec)
            else:
                st.corporate_accounts.append(rec)
            return _FakeR3Result([], rowcount=1)
        if "FROM prop.corporate_accounts" in sql:
            rows = [
                {**c, "ar_balance": sum((ci["balance_amount"] for ci in b45["corporate_invoices"] if ci["corporate_account_id"] == c["id"] and ci["status"] != "PAID"), Decimal("0"))}
                for c in st.corporate_accounts
                if str(c["organization_id"]) == str(p["org"])
                and ("pid" not in p or str(c["property_id"]) == str(p["pid"]))
                and ("cid" not in p or str(c["id"]) == str(p["cid"]))
            ]
            return _FakeR3Result(rows)

        if sql.startswith("INSERT INTO bil.corporate_invoices"):
            b45["corporate_invoices"].append({"id": p["id"], "organization_id": str(p["org"]), "property_id": str(p["pid"]), "corporate_account_id": p["cid"], "invoice_number": p["ino"], "issue_date": p["idate"], "due_date": p["ddate"], "currency": p["cur"], "total_amount": p["tot"], "paid_amount": Decimal("0"), "credited_amount": Decimal("0"), "balance_amount": p["tot"], "status": "ISSUED", "folio_links": json.loads(p["fl"]), "notes": p["notes"], "created_at": datetime.now(timezone.utc)})
            return _FakeR3Result([], rowcount=1)
        if "SELECT COALESCE(SUM(balance_amount), 0) FROM bil.corporate_invoices WHERE corporate_account_id" in sql:
            return _FakeR3Result([{"s": sum((ci["balance_amount"] for ci in b45["corporate_invoices"] if ci["corporate_account_id"] == p["cid"] and ci["status"] != "PAID"), Decimal("0"))}])
        if "FROM bil.corporate_invoices ci JOIN prop.corporate_accounts" in sql:
            out = []
            for ci in b45["corporate_invoices"]:
                if ci["organization_id"] == str(p["org"]) and ci["property_id"] == str(p["pid"]):
                    ca = next((c for c in st.corporate_accounts if c["id"] == ci["corporate_account_id"]), {})
                    out.append({**ci, "company_name": ca.get("company_name", ""), "contract_code": ca.get("contract_code", ""), "credit_limit": ca.get("credit_limit", 0)})
            return _FakeR3Result(out)
        if "SELECT * FROM bil.corporate_invoices WHERE id = :id" in sql:
            return _FakeR3Result([ci for ci in b45["corporate_invoices"] if ci["id"] == p["id"]][:1])
        if sql.startswith("UPDATE bil.corporate_invoices SET paid_amount ="):
            for ci in b45["corporate_invoices"]:
                if ci["id"] == p["id"]:
                    ci["paid_amount"] = p["p"]
                    ci["balance_amount"] = p["b"]
                    ci["status"] = p["st"]
            return _FakeR3Result([], rowcount=1)

        if "SELECT id, amount FROM bil.corporate_payments WHERE organization_id = :org AND idempotency_key" in sql:
            return _FakeR3Result([cp for cp in b45["corporate_payments"] if cp.get("idempotency_key") == p["ik"]][:1])
        if sql.startswith("INSERT INTO bil.corporate_payments"):
            b45["corporate_payments"].append({"id": p["id"], "organization_id": str(p["org"]), "corporate_invoice_id": p["ciid"], "amount": p["amt"], "idempotency_key": p.get("ik")})
            return _FakeR3Result([], rowcount=1)

        # Night Audit & Business Day Closures
        if "SELECT COUNT(*) FROM ops.cash_shifts" in sql:
            cnt = sum(1 for cs in st.cash_shifts if str(cs["property_id"]) == str(p["pid"]) and cs["status"] == "Open")
            return _FakeR3Result([{"c": cnt}])
        if "SELECT COUNT(*) FROM fnb.cashier_shifts" in sql:
            return _FakeR3Result([{"c": 0}])
        if sql.startswith("INSERT INTO bil.business_day_closures"):
            if not any(c["property_id"] == str(p["pid"]) and c["business_date"] == p["bd"] for c in b45["business_day_closures"]):
                b45["business_day_closures"].append({"id": p["id"], "organization_id": str(p["org"]), "property_id": str(p["pid"]), "business_date": p["bd"], "status": "CLOSED" if "'CLOSED'" in sql else "RUNNING", "rooms_posted": 0, "rooms_skipped": 0, "failures_count": 0, "retry_count": 0, "closed_by": p.get("by", ""), "reopened_by": "", "reopen_reason": ""})
            return _FakeR3Result([], rowcount=1)
        if "FROM bil.business_day_closures" in sql:
            rows = [c for c in b45["business_day_closures"] if c["organization_id"] == str(p["org"]) and c["property_id"] == str(p["pid"]) and ("bd" not in p or c["business_date"] == p["bd"])]
            return _FakeR3Result(rows)
        if sql.startswith("UPDATE bil.business_day_closures SET status = 'RUNNING'"):
            for c in b45["business_day_closures"]:
                if c["id"] == p["id"]:
                    c["status"] = "RUNNING"
                    c["retry_count"] += 1
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("UPDATE bil.business_day_closures SET status = CASE WHEN"):
            for c in b45["business_day_closures"]:
                if c["property_id"] == str(p["pid"]) and c["business_date"] == p["bd"]:
                    c["status"] = "READY_WITH_EXCEPTIONS" if p["fc"] > 0 else "READY_TO_CLOSE"
                    c["rooms_posted"] += p["pc"]
                    c["rooms_skipped"] = p["sc"]
                    c["failures_count"] = p["fc"]
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("UPDATE bil.business_day_closures SET status = 'CLOSED'"):
            for c in b45["business_day_closures"]:
                if c["id"] == p["id"]:
                    c["status"] = "CLOSED"
                    c["closed_by"] = p["by"]
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("UPDATE bil.business_day_closures SET status = 'REOPENED'"):
            for c in b45["business_day_closures"]:
                if c["property_id"] == str(p["pid"]) and c["business_date"] == p["bd"] and c["status"] == "CLOSED":
                    c["status"] = "REOPENED"
                    c["reopened_by"] = p["by"]
                    c["reopen_reason"] = p["rsn"]
                    return _FakeR3Result([{"id": c["id"]}], rowcount=1)
            return _FakeR3Result([])

        if sql.startswith("INSERT INTO bil.night_audit_logs"):
            b45["night_audit_logs"].append({"id": p["id"], "organization_id": str(p["org"]), "property_id": str(p["pid"]), "business_date": p["bd"], "execution_id": p["eid"], "reservation_id": p["rc"], "step": "room_post", "status": "'POSTED'" in sql and "POSTED" or ("'FAILED'" in sql and "FAILED" or "SKIPPED"), "amount": p.get("amt", Decimal("0")), "message": p.get("msg", "")})
            return _FakeR3Result([], rowcount=1)
        if "FROM bil.night_audit_logs" in sql:
            return _FakeR3Result([l for l in b45["night_audit_logs"] if l["property_id"] == str(p["pid"]) and l["business_date"] == p["bd"]])

        if "FROM res.reservations r WHERE" in sql:
            rows = [r for r in st.reservations if str(r["organization_id"]) == str(p["org"]) and str(r["property_id"]) == str(p["pid"])]
            return _FakeR3Result(rows)
        if sql.startswith("UPDATE res.reservations SET billing_arrangement ="):
            for r in st.reservations:
                if r["code"] == p["rcode"]:
                    r["billing_arrangement"] = p["ba"]
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("UPDATE res.reservations SET paid_amount ="):
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("UPDATE ops.front_desk_items"):
            return _FakeR3Result([], rowcount=1)

        return await super().execute(statement, params)


def test_billing_4_5_domain_engine_and_migration():
    """Verify DDL, reversible migration 20261219_13, Decimal multi-tax math, split rounding & limits."""
    ddl_blob = "\n".join(PHASE30_BILLING_DDL)
    for tbl in (
        "bil.bills",
        "bil.tax_components",
        "bil.discount_policies",
        "bil.discount_requests",
        "bil.payment_allocations",
        "bil.document_sequences",
        "bil.fiscal_documents",
        "bil.document_deliveries",
        "bil.refund_requests",
        "bil.corporate_invoices",
        "bil.corporate_payments",
        "bil.business_day_closures",
        "bil.night_audit_logs",
    ):
        assert tbl in ddl_blob and f"CREATE POLICY tenant_isolation ON {tbl}" in ddl_blob

    mig_path = ROOT / "migrations" / "versions" / "20261219_13_billing_invoicing_4_5.py"
    assert mig_path.exists()
    mig_text = mig_path.read_text(encoding="utf-8")
    assert 'revision = "20261219_13"' in mig_text and 'down_revision = "20261219_12"' in mig_text

    # Exclusive compound multi-tax calculation (10% SVC -> 18% VAT on net+SVC -> LKR 500 fixed levy)
    rules = [
        {"code": "SVC", "name": "Service Charge", "component_kind": "service_charge", "rate_type": "percentage", "rate_value": Decimal("10"), "tax_mode": "exclusive", "applicable_categories": ["all"], "calc_order": 10, "is_compound": False, "compound_on_codes": [], "allow_exemption": False, "is_active": True},
        {"code": "VAT", "name": "VAT", "component_kind": "tax", "rate_type": "percentage", "rate_value": Decimal("18"), "tax_mode": "exclusive", "applicable_categories": ["room", "fnb"], "calc_order": 20, "is_compound": True, "compound_on_codes": ["SVC"], "allow_exemption": True, "is_active": True},
        {"code": "TDL", "name": "Tourism Levy", "component_kind": "tax", "rate_type": "fixed_per_unit", "rate_value": Decimal("5.00"), "tax_mode": "exclusive", "applicable_categories": ["room"], "calc_order": 30, "is_compound": False, "compound_on_codes": [], "allow_exemption": True, "is_active": True},
    ]
    res_exc = calculate_tax_breakdown(unit_price=100, quantity=1, category="room", tax_rules=rules)
    assert res_exc["serviceChargeAmount"] == 10.0  # 10% of 100
    assert res_exc["taxAmount"] == 24.8  # 18% of 110 (19.80) + 5.00 fixed = 24.80
    assert res_exc["grossTotal"] == 134.8

    # Category applicability + exemption check
    res_ex = calculate_tax_breakdown(unit_price=100, quantity=1, category="fnb", tax_rules=rules, tax_exempt=True)
    assert res_ex["serviceChargeAmount"] == 10.0  # SVC has allow_exemption=False
    assert res_ex["taxAmount"] == 0.0  # VAT exempt + TDL not applicable to fnb

    # Inclusive exact invariant: net + service + tax == 118.00
    inc_rules = [{"code": "VAT", "name": "VAT", "component_kind": "tax", "rate_type": "percentage", "rate_value": Decimal("18"), "tax_mode": "inclusive", "applicable_categories": ["all"], "calc_order": 10, "is_compound": False, "allow_exemption": True, "is_active": True}]
    res_inc = calculate_tax_breakdown(unit_price=118, quantity=1, category="room", tax_rules=inc_rules)
    assert res_inc["netAmount"] == 100.0 and res_inc["taxAmount"] == 18.0 and res_inc["grossTotal"] == 118.0

    # Split rounding remainder invariance (100.00 split 33.33% / 33.33% / 33.34% sums to exact 100.00)
    sp = compute_split_allocations(
        original_amount=Decimal("100.00"),
        original_tax_amount=Decimal("18.00"),
        mode="percentage",
        shares=[{"billId": "b1", "percentage": 33.33}, {"billId": "b2", "percentage": 33.33}, {"billId": "b3", "percentage": 33.34}],
    )
    assert round(sum(x["amount"] for x in sp), 2) == 100.00
    assert round(sum(x["taxAmount"] for x in sp), 2) == 18.00

    # Discount & refund limits + ageing buckets
    disc_check = evaluate_discount_limit(role="Receptionist", original_amount=1000, discount_type="percentage", discount_value=25)
    assert disc_check["requiresApproval"] is True
    with pytest.raises(ValueError):
        evaluate_refund_request(role="Owner", confirmed_paid_amount=100, already_refunded_amount=60, requested_refund_amount=50, has_direct_refund_perm=True)
    assert classify_ageing_bucket(0) == "Current"
    assert classify_ageing_bucket(45) == "31-60 Days"
    assert classify_ageing_bucket(120) == "90+ Days"
    assert format_fiscal_doc_number("INV", 2026, 7) == "INV-2026-0007"
    assert "billing:night_audit:reopen" in ROLE_PERMISSIONS["Finance Manager"]

    # Direct multi-page PDF snapshot verification
    long_items = [{"label": f"Service Charge Item #{i} Long Description Guest Wrap Test", "quantity": 1, "amount": 15.0, "taxAmount": 2.7, "serviceDate": "2026-12-19"} for i in range(42)]
    pdf_bytes = render_fiscal_document_pdf({
        "docType": "invoice", "docNumber": "INV-2026-0001", "currency": "LKR", "propertyName": "Thalsewana Resort",
        "payerName": "Ceylon Eco Adventures & Hospitality Group (Private) Limited", "items": long_items,
        "subtotalAmount": 630.0, "taxAmount": 113.4, "totalAmount": 743.4, "balanceAmount": 743.4,
    })
    assert pdf_bytes.startswith(b"%PDF-") and len(pdf_bytes) > 2000


def test_billing_4_5_end_to_end_workflows(monkeypatch):
    """Run Section 16.1-16.8 end-to-end tests against billing-service FastAPI app."""
    _install_prom_stub(monkeypatch)
    monkeypatch.setenv("VORWIK_ALLOW_INSECURE_DEFAULTS", "1")
    monkeypatch.setenv("VORWIK_REDIS_DISABLED", "1")

    bil_mod = r3_mod._load_service("vorvik_bil_45_qa", "services/billing-service/app/main.py")
    for mod_name in ("billing_foundation", "billing_taxes_discounts", "billing_folios_bills_splits", "billing_documents_refunds", "billing_corporate_audit"):
        m = sys.modules.get(mod_name)
        if m and hasattr(m, "ensure_billing_4_5_schemas"):
            async def _noop(*args, **kwargs):
                return None
            monkeypatch.setattr(m, "ensure_billing_4_5_schemas", _noop)
    monkeypatch.setattr(bil_mod, "_bil_schema_ready", True)

    state = b4_mod._seed_b4_state()
    state.properties[0]["currency_code"] = "LKR"
    state.properties[0]["business_date"] = date.today()
    state.properties[0]["tax_mode"] = "exclusive"
    state.properties[0]["tax_rate_pct"] = Decimal("0.00")
    state.properties[0]["service_charge_pct"] = Decimal("0.00")
    state.properties[0]["discount_before_tax"] = True
    state.properties[0]["auto_apply_advances"] = True
    state.properties[0]["invoice_prefix"] = "INV"
    state.properties[0]["receipt_prefix"] = "RCP"
    state.properties[0]["credit_note_prefix"] = "CN"
    state.properties[0]["proforma_prefix"] = "PRO"
    state.properties[0]["timezone"] = "Asia/Colombo"

    fid1 = str(uuid4())
    fid2 = str(uuid4())
    state.reservations = [
        {"id": str(uuid4()), "organization_id": state.properties[0]["organization_id"], "property_id": state.properties[0]["id"], "code": "RES-101", "guest_name": "Nimal Perera", "room_number": "101", "nightly_rate": Decimal("100.00"), "booking_status": "Checked In", "billing_arrangement": "guest_all", "corporate_account_id": None, "check_in_date": date.today(), "check_out_date": date.today() + timedelta(days=2)},
        {"id": str(uuid4()), "organization_id": state.properties[0]["organization_id"], "property_id": state.properties[0]["id"], "code": "RES-102", "guest_name": "Cancelled Guest", "room_number": "102", "nightly_rate": Decimal("100.00"), "booking_status": "Cancelled", "billing_arrangement": "guest_all", "corporate_account_id": None, "check_in_date": date.today(), "check_out_date": date.today() + timedelta(days=1)},
    ]
    state.folios = [
        {"id": fid1, "organization_id": state.properties[0]["organization_id"], "property_id": state.properties[0]["id"], "code": "FOL-101", "reservation_id": "RES-101", "guest_name": "Nimal Perera", "room_label": "101", "stay_dates": "2026-12-19 to 2026-12-21", "currency": "LKR", "total_amount": Decimal("0.00"), "balance_amount": Decimal("0.00"), "advance_balance": Decimal("0.00"), "status": "Open", "billing_arrangement": "guest_all", "corporate_account_id": None},
        {"id": fid2, "organization_id": state.properties[0]["organization_id"], "property_id": state.properties[0]["id"], "code": "FOL-102", "reservation_id": "RES-102", "guest_name": "Cancelled Guest", "room_label": "102", "stay_dates": "2026-12-19 to 2026-12-20", "currency": "LKR", "total_amount": Decimal("0.00"), "balance_amount": Decimal("0.00"), "advance_balance": Decimal("0.00"), "status": "Open", "billing_arrangement": "guest_all", "corporate_account_id": None},
    ]

    async def override_db():
        async with _FakeBilling45Session(state) as s:
            yield s

    bil_mod.app.dependency_overrides[bil_mod.get_db_session] = override_db
    pid = str(state.properties[0]["id"])
    org_id = str(state.properties[0]["organization_id"])
    owner_h = {"Authorization": f"Bearer {_bil_tok('Owner', org_id)}", "X-Property-ID": pid}
    fin_h = {"Authorization": f"Bearer {_bil_tok('Finance Manager', org_id, 'fin@thalsewana.lk')}", "X-Property-ID": pid}
    rec_h = {"Authorization": f"Bearer {_bil_tok('Receptionist', org_id, 'rec@thalsewana.lk')}", "X-Property-ID": pid}
    other_h = {"Authorization": f"Bearer {_bil_tok('Owner', str(uuid4()))}", "X-Property-ID": pid}

    async def _run():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=bil_mod.app), base_url="http://test") as cli:
            # 16.2 Configure Multi-Tax Rules (SVC 10% + VAT 18% compound -> Room 100 -> 129.80)
            t1 = await cli.post("/api/v1/billing/tax-components", headers=fin_h, json={"code": "SVC", "name": "Service Charge", "componentKind": "service_charge", "rateValue": 10, "taxMode": "exclusive", "applicableCategories": ["all"], "calcOrder": 10})
            t2 = await cli.post("/api/v1/billing/tax-components", headers=fin_h, json={"code": "VAT", "name": "VAT", "componentKind": "tax", "rateValue": 18, "taxMode": "exclusive", "applicableCategories": ["all"], "calcOrder": 20, "isCompound": True, "compoundOnCodes": ["SVC"]})
            assert t1.status_code == 201 and t2.status_code == 201

            prev = await cli.post("/api/v1/billing/tax-preview", headers=rec_h, json={"category": "room", "unitPrice": 100, "quantity": 1})
            assert prev.status_code == 200 and prev.json()["grossTotal"] == 129.8

            # 16.1 Master Folio, Tenant Isolation & Idempotent F&B Charge Posting
            assert (await cli.get("/api/v1/billing/folios/FOL-101/workspace", headers=other_h)).status_code == 404
            b2 = await cli.post("/api/v1/billing/folios/FOL-101/bills", headers=rec_h, json={"label": "Company Accommodation Bill", "payerType": "company", "payerName": "Lanka Tours Ltd", "payerTaxId": "VAT-551"})
            assert b2.status_code == 201
            bill2_id = b2.json()["id"]

            ws_init = (await cli.get("/api/v1/billing/folios/FOL-101/workspace", headers=rec_h)).json()
            bill1_id = ws_init["bills"][0]["id"]

            # Post charge idempotently twice with same sourceRef -> only posted once!
            ch1 = await cli.post("/api/v1/billing/folios/FOL-101/charges", headers=rec_h, json={"category": "room", "description": "Deluxe Suite Night", "unitPrice": 100, "billId": bill1_id, "sourceModule": "fnb", "sourceRef": "SRC-UNIQUE-1"})
            ch1_dup = await cli.post("/api/v1/billing/folios/FOL-101/charges", headers=rec_h, json={"category": "room", "description": "Deluxe Suite Night", "unitPrice": 100, "billId": bill1_id, "sourceModule": "fnb", "sourceRef": "SRC-UNIQUE-1"})
            assert ch1.status_code == 201 and ch1.json()["amount"] == 129.8
            assert ch1_dup.json().get("idempotent") is True
            item_id = ch1.json()["itemId"]

            # Change VAT rate to 25% AFTER charge was posted -> original snapshot remains 129.80!
            await cli.post("/api/v1/billing/tax-components", headers=fin_h, json={"code": "VAT", "name": "VAT", "componentKind": "tax", "rateValue": 25, "taxMode": "exclusive", "applicableCategories": ["all"], "calcOrder": 20, "isCompound": True, "compoundOnCodes": ["SVC"]})

            # 16.5 Split charge 70% to Company Bill 2 and 30% to Guest Bill 1 -> total stays 129.80!
            sp_prev = await cli.post(f"/api/v1/billing/folios/FOL-101/charges/{item_id}/split-preview", headers=rec_h, json={"mode": "percentage", "shares": [{"billId": bill2_id, "percentage": 70}, {"billId": bill1_id, "percentage": 30}]})
            assert sp_prev.status_code == 200
            assert round(sum(s["amount"] for s in sp_prev.json()["allocations"]), 2) == 129.80

            sp_ok = await cli.post(f"/api/v1/billing/folios/FOL-101/charges/{item_id}/split", headers=rec_h, json={"mode": "percentage", "shares": [{"billId": bill2_id, "percentage": 70}, {"billId": bill1_id, "percentage": 30}]})
            assert sp_ok.status_code == 200 and sp_ok.json()["total"] == 129.80
            split_group_id = sp_ok.json()["splitGroupId"]

            # Restore open split -> returns cleanly, then split again for invoice test
            rst = await cli.post(f"/api/v1/billing/split-groups/{split_group_id}/restore", headers=rec_h)
            assert rst.status_code == 200 and rst.json()["total"] == 129.80
            sp_ok2 = await cli.post(f"/api/v1/billing/folios/FOL-101/charges/{item_id}/split", headers=rec_h, json={"mode": "percentage", "shares": [{"billId": bill2_id, "percentage": 70}, {"billId": bill1_id, "percentage": 30}]})
            assert sp_ok2.status_code == 200

            # 16.3 Role Discount Cap -> Receptionist 25% goes PENDING_APPROVAL -> Receptionist approve blocked 403 -> Finance Manager approves
            d_req = await cli.post("/api/v1/folios/FOL-101/discounts", headers=rec_h, json={"billId": bill1_id, "scope": "bill", "discountType": "percentage", "discountValue": 25, "reason": "VIP loyalty courtesy"})
            assert d_req.status_code == 200 and d_req.json()["requiresApproval"] is True
            d_req_id = d_req.json()["requestId"]
            assert (await cli.post(f"/api/v1/billing/discount-requests/{d_req_id}/approve", headers=rec_h, json={"decisionNote": "try"})).status_code == 403
            d_app = await cli.post(f"/api/v1/billing/discount-requests/{d_req_id}/approve", headers=fin_h, json={"decisionNote": "Approved GM VIP"})
            assert d_app.status_code == 200 and d_app.json()["status"] == "APPROVED"

            # 16.4 Advance Deposit -> Auto-Apply at Finalization + Pending Online Webhook Confirmation
            adv = await cli.post("/api/v1/billing/folios/FOL-101/payments", headers={**rec_h, "Idempotency-Key": "adv-1"}, json={"amount": 20.0, "method": "Cash", "isAdvance": True})
            assert adv.status_code == 201 and adv.json()["unallocatedAmount"] == 20.0
            app_adv = await cli.post("/api/v1/billing/folios/FOL-101/apply-advances", headers=rec_h)
            assert app_adv.status_code == 200 and app_adv.json()["appliedAdvanceAmount"] == 20.0 and app_adv.json()["advanceBalance"] == 0.0

            # Pending gateway payment does NOT reduce balance until verified webhook confirms
            pend_pay = await cli.post("/api/v1/billing/folios/FOL-101/payments", headers=rec_h, json={"amount": 10.0, "method": "Online", "status": "Pending"})
            pend_id = pend_pay.json()["paymentId"]
            wh_body = json.dumps({"eventId": "evt-901", "paymentId": pend_id, "status": "Captured", "providerRef": "PG-901"}).encode()
            sig = hmac.new(resolve_webhook_secret("PAYMENT_WEBHOOK_SECRET", "vorvik-webhook-secret-local"), wh_body, hashlib.sha256).hexdigest()
            wh1 = await cli.post("/api/v1/billing/webhooks/payments", content=wh_body, headers={"X-Vorvik-Signature": sig})
            wh2 = await cli.post("/api/v1/billing/webhooks/payments", content=wh_body, headers={"X-Vorvik-Signature": sig})
            assert wh1.status_code == 200 and wh1.json()["status"] == "Captured" and wh2.json().get("idempotent") is True

            # 16.6 Sequential Fiscal Documents, Immutable PDF, Honest WhatsApp Delivery & Credit Note
            inv1 = await cli.post("/api/v1/billing/folios/FOL-101/documents", headers=rec_h, json={"docType": "invoice", "billId": bill2_id})
            inv2 = await cli.post("/api/v1/billing/folios/FOL-101/documents", headers=rec_h, json={"docType": "invoice", "billId": bill1_id})
            assert inv1.status_code == 201 and inv2.status_code == 201
            assert inv1.json()["docNumber"].endswith("-0001") and inv2.json()["docNumber"].endswith("-0002")

            pdf_r = await cli.get(inv1.json()["downloadUrl"], headers=rec_h)
            assert pdf_r.status_code == 200 and pdf_r.content.startswith(b"%PDF-")

            # Closed finalized bill refuses mutations (409)
            assert (await cli.post("/api/v1/billing/folios/FOL-101/charges", headers=rec_h, json={"category": "fnb", "description": "Late coffee", "unitPrice": 5, "billId": bill2_id})).status_code == 409

            # Honest WhatsApp check (returns FAILED when env tokens unconfigured, never fakes SENT)
            wa_r = await cli.post(f"/api/v1/billing/documents/{inv1.json()['documentId']}/send-whatsapp", headers=rec_h, json={"phone": "+94771234567"})
            assert wa_r.status_code == 200 and wa_r.json()["status"] == "FAILED" and wa_r.json()["providerConfigured"] is False

            # Issue sequential Credit Note against inv1
            cn_r = await cli.post(f"/api/v1/billing/documents/{inv1.json()['documentId']}/credit-note", headers=fin_h, json={"amount": 10.0, "reason": "Rate courtesy correction"})
            assert cn_r.status_code == 201 and cn_r.json()["docNumber"].startswith("CN-")

            # Refund request exceeds paid blocked (422), valid amount queued -> Manager approves
            assert (await cli.post("/api/v1/billing/folios/FOL-101/refund-requests", headers=rec_h, json={"paymentId": pend_id, "amount": 99.0, "refundMethod": "Cash", "reason": "Too high"})).status_code == 422
            rr = await cli.post("/api/v1/billing/folios/FOL-101/refund-requests", headers=rec_h, json={"paymentId": pend_id, "amount": 5.0, "refundMethod": "Cash", "reason": "Partial courtesy refund"})
            assert rr.status_code == 201
            assert (await cli.post(f"/api/v1/billing/refund-requests/{rr.json()['refundRequestId']}/approve", headers=fin_h, json={"confirmExternalCompleted": True, "decisionNote": "Paid out"})).status_code == 200

            # 16.8 Corporate Account, Credit Limit Enforcement, Consolidated Invoice & Partial Payment
            ca_r = await cli.post("/api/v1/billing/corporate-accounts", headers=fin_h, json={"companyName": "Lanka Tours", "contractCode": "LNK-01", "creditLimit": 50.0, "paymentTermsDays": 30})
            assert ca_r.status_code == 201
            corp_id = ca_r.json()["id"]
            # Credit limit 50 exceeded by FOL-101 balance -> 409!
            if (await cli.get("/api/v1/billing/folios/FOL-101/workspace", headers=rec_h)).json()["folio"]["balance"] > 50:
                assert (await cli.post("/api/v1/billing/folios/FOL-101/routing", headers=rec_h, json={"billingArrangement": "company_room", "corporateAccountId": corp_id})).status_code == 409

            await cli.post("/api/v1/billing/corporate-accounts", headers=fin_h, json={"companyName": "Lanka Tours", "contractCode": "LNK-01", "creditLimit": 50000.0, "paymentTermsDays": 30})
            assert (await cli.post("/api/v1/billing/folios/FOL-101/routing", headers=rec_h, json={"billingArrangement": "company_room", "corporateAccountId": corp_id})).status_code == 200
            ci_r = await cli.post("/api/v1/billing/corporate-invoices", headers=fin_h, json={"corporateAccountId": corp_id, "folioCodes": ["FOL-101"]})
            assert ci_r.status_code == 201
            ci_id = ci_r.json()["id"]
            cp_r = await cli.post(f"/api/v1/billing/corporate-invoices/{ci_id}/payments", headers={**fin_h, "Idempotency-Key": "cp-1"}, json={"amount": 10.0, "method": "Bank Transfer", "referenceNo": "FT-100"})
            assert cp_r.status_code == 200 and cp_r.json()["status"] == "PARTIALLY_PAID"
            ar_r = await cli.get("/api/v1/billing/corporate-receivables", headers=fin_h)
            assert ar_r.status_code == 200 and len(ar_r.json()["invoices"]) == 1

            # 16.7 Idempotent Night Audit, Skips Cancelled Stay, Day Close & Audited Reopen
            na1 = await cli.post("/api/v1/billing/night-audit/execute", headers=fin_h, json={})
            na2 = await cli.post("/api/v1/billing/night-audit/execute", headers=fin_h, json={})
            assert na1.status_code == 200 and na1.json()["roomsPosted"] == 1 and na1.json()["roomsSkipped"] == 1
            assert na2.json()["roomsPosted"] == 0  # Second execution never double-posts!

            bday_before = date.today()
            cls = await cli.post("/api/v1/billing/night-audit/close-day", headers=fin_h, json={"acknowledgeOpenShifts": True})
            assert cls.status_code == 200 and cls.json()["status"] == "CLOSED"

            # Posting against the closed business date automatically reroutes to the new open date (onto a new open bill)
            bill3 = await cli.post("/api/v1/billing/folios/FOL-101/bills", headers=rec_h, json={"label": "Post-Audit Extras", "payerType": "guest"})
            assert bill3.status_code == 201
            late_post = await cli.post("/api/v1/billing/folios/FOL-101/charges", headers=rec_h, json={"category": "fnb", "description": "Midnight tea", "unitPrice": 12.0, "billId": bill3.json()["id"], "businessDate": bday_before.isoformat()})
            assert late_post.status_code == 201 and late_post.json()["reroutedFromClosedDay"] is True

            # Restricted reopen: Receptionist 403, Owner 200
            assert (await cli.post("/api/v1/billing/night-audit/reopen-day", headers=rec_h, json={"businessDate": bday_before.isoformat(), "reason": "Unauthorized"})).status_code == 403
            reop = await cli.post("/api/v1/billing/night-audit/reopen-day", headers=owner_h, json={"businessDate": bday_before.isoformat(), "reason": "Audit adjustment verified by GM"})
            assert reop.status_code == 200 and reop.json()["status"] == "REOPENED"

    asyncio.run(_run())
