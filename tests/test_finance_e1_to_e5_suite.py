"""
VORWIK Finance & Accounts (E1-E5 & Exports) Acceptance Suite — Part 14 & Part 15 Verification.
"""

from __future__ import annotations

import asyncio
import base64
import io
import json
import sys
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest
from openpyxl import load_workbook

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "packages" / "vorvik-shared"))
sys.path.insert(0, str(ROOT / "tests"))

import test_b4_rate_management as b4_mod  # noqa: E402
import test_r3_stay_lifecycle as r3_mod  # noqa: E402
from test_fnb_complete_suite import _FakeFnbSession  # noqa: E402
from test_r3_stay_lifecycle import _FakeR3Result, _install_prom_stub, _tok  # noqa: E402
from vorvik_shared.finance_domain import (  # noqa: E402
    build_csv_bytes,
    build_xlsx_bytes,
    check_expense_self_approval,
    compute_budget_utilization,
    compute_cash_reconciliation,
    sanitize_csv_cell,
    validate_expense_transition,
    validate_grn_quantities,
    validate_po_transition,
)
from vorvik_shared.phase29_finance_schema import ALL_PHASE29_FINANCE_DDL  # noqa: E402
from vorvik_shared.security import ROLE_PERMISSIONS, create_access_token  # noqa: E402


def _fin_tok(role: str, org_id: str, email: str | None = None, user_id: str | None = None) -> str:
    return create_access_token(
        user_id=user_id or str(uuid4()),
        email=email or f"{role.lower().replace(' ', '_')}@thalsewana.lk",
        full_name=f"{role} User",
        organization_id=org_id,
        role=role,
        property_ids=["*"],
    )

TINY_PNG_B64 = (
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
)
TINY_PNG_DATA_URI = f"data:image/png;base64,{TINY_PNG_B64}"


class _FakeFinanceSession(_FakeFnbSession):
    """Stateful PostgreSQL emulator for Finance & Accounts (E1-E5, Exports) alongside existing PMS/F&B tables."""

    def __init__(self, state):
        super().__init__(state)
        if not hasattr(state, "fin"):
            state.fin = {
                "expense_seq": 2000,
                "exp_pay_seq": 5000,
                "cash_mov_seq": 7000,
                "grn_seq": 4000,
                "export_seq": 9000,
                "settings": [],
                "categories": [],
                "expenses": [],
                "attachments": [],
                "approvals": [],
                "exp_payments": [],
                "budgets": [],
                "budget_alerts": [],
                "cash_movements": [],
                "cash_reconciliations": [],
                "purchase_orders": [],
                "grns": [],
                "grn_items": [],
                "export_jobs": [],
            }
        state.fnb.setdefault("suppliers", [])
        state.fnb.setdefault("stock_movements", [])
        state.fnb.setdefault("payments", [])

    async def execute(self, statement, params=None):
        sql = " ".join(str(statement).split())
        p = dict(params or {})
        st = self.state
        fnb = st.fnb
        fin = st.fin

        # Sequences
        for seq_name, key in (
            ("bil.expense_seq", "expense_seq"),
            ("bil.exp_pay_seq", "exp_pay_seq"),
            ("bil.cash_mov_seq", "cash_mov_seq"),
            ("fnb.grn_seq", "grn_seq"),
            ("bil.export_seq", "export_seq"),
        ):
            if f"nextval('{seq_name}')" in sql:
                fin[key] += 1
                return _FakeR3Result([{"v": fin[key]}])

        # Finance settings
        if "FROM bil.finance_settings WHERE property_id = :pid AND organization_id = :org" in sql:
            rows = [s for s in fin["settings"] if s["property_id"] == str(p["pid"]) and s["organization_id"] == str(p["org"])]
            return _FakeR3Result(rows[:1])
        if sql.startswith("INSERT INTO bil.finance_settings"):
            if not any(s["property_id"] == str(p["pid"]) for s in fin["settings"]):
                fin["settings"].append(
                    {
                        "property_id": str(p["pid"]),
                        "organization_id": str(p["org"]),
                        "allow_self_expense_approval": False,
                        "self_approval_max_amount": Decimal("0.00"),
                        "small_expense_threshold": Decimal("100.00"),
                        "high_value_threshold": Decimal("1000.00"),
                        "budget_warn_thresholds": [75, 90, 100],
                        "allow_po_over_delivery": False,
                    }
                )
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("UPDATE bil.finance_settings SET"):
            for s in fin["settings"]:
                if s["property_id"] == str(p["pid"]):
                    s["allow_self_expense_approval"] = p["self_app"]
                    s["self_approval_max_amount"] = p["self_max"]
                    s["small_expense_threshold"] = p["sm_t"]
                    s["high_value_threshold"] = p["hv_t"]
                    s["budget_warn_thresholds"] = json.loads(p["bwt"])
                    s["allow_po_over_delivery"] = p["over_d"]
            return _FakeR3Result([], rowcount=1)

        # Expense Categories
        if "SELECT COUNT(*) FROM bil.expense_categories" in sql:
            cnt = sum(1 for c in fin["categories"] if c["organization_id"] == str(p["org"]) and c["property_id"] == str(p["pid"]))
            return _FakeR3Result([{"c": cnt}])
        if sql.startswith("INSERT INTO bil.expense_categories"):
            dup = next((c for c in fin["categories"] if c["property_id"] == str(p["pid"]) and c["name"].lower() == p["nm"].lower()), None)
            if dup:
                if "ON CONFLICT" in sql:
                    return _FakeR3Result([], rowcount=0)
                raise ValueError("duplicate category")
            fin["categories"].append({"id": p["id"], "organization_id": str(p["org"]), "property_id": str(p["pid"]), "code": p["cd"], "name": p["nm"], "department": p["dept"], "description": p.get("desc", ""), "is_active": True})
            return _FakeR3Result([], rowcount=1)
        if "FROM bil.expense_categories WHERE organization_id = :org AND property_id = :pid" in sql:
            rows = [c for c in fin["categories"] if c["organization_id"] == str(p["org"]) and c["property_id"] == str(p["pid"]) and ("is_active = TRUE" not in sql or c["is_active"])]
            return _FakeR3Result(rows)

        # Expenses
        if "SELECT * FROM bil.expenses WHERE organization_id = :org AND idempotency_key = :ik" in sql:
            rows = [e for e in fin["expenses"] if e["organization_id"] == str(p["org"]) and e.get("idempotency_key") == p["ik"]]
            return _FakeR3Result(rows[:1])
        if sql.startswith("INSERT INTO bil.expenses"):
            fin["expenses"].append(
                {
                    "id": p["id"],
                    "organization_id": str(p["org"]),
                    "property_id": str(p["pid"]),
                    "code": p["code"],
                    "title": p["title"],
                    "category": p["cat"],
                    "department": p["dept"],
                    "outlet_id": p.get("oid"),
                    "vendor": p.get("ven", ""),
                    "description": p.get("desc", ""),
                    "bill_month": p["bm"],
                    "bill_date": p["bd"],
                    "due_date": p.get("dd"),
                    "amount": Decimal(str(p["amt"])),
                    "currency": p["cur"],
                    "supplier_id": p.get("sid"),
                    "supplier_invoice_no": p.get("sinv", ""),
                    "register_id": p.get("rid"),
                    "status": "Unpaid",
                    "approval_status": p["ast"],
                    "payment_status": "UNPAID",
                    "paid_amount": Decimal("0.00"),
                    "payment_method": p.get("pm", "Cash"),
                    "reference_no": "",
                    "internal_notes": p.get("inotes", ""),
                    "submitted_by": p["sub_by"],
                    "submitted_at": p.get("sub_at"),
                    "approved_by": "",
                    "approved_at": None,
                    "rejected_by": "",
                    "rejected_at": None,
                    "rejection_reason": "",
                    "clarification_notes": "",
                    "recorded_by": p["rec_by"],
                    "idempotency_key": p.get("ikey"),
                    "paid_at": None,
                    "created_at": datetime.now(timezone.utc),
                }
            )
            return _FakeR3Result([], rowcount=1)
        if "SELECT * FROM bil.expenses WHERE id = :id" in sql:
            rows = [e for e in fin["expenses"] if e["id"] == p["id"]]
            return _FakeR3Result(rows[:1])
        if "SELECT * FROM bil.expenses WHERE organization_id = :org AND (CAST(id AS text) = :eid OR code = :eid)" in sql:
            rows = [e for e in fin["expenses"] if e["organization_id"] == str(p["org"]) and (e["id"] == p["eid"] or e["code"] == p["eid"])]
            return _FakeR3Result(rows[:1])
        if "SELECT id, property_id, submitted_by, recorded_by FROM bil.expenses" in sql:
            rows = [e for e in fin["expenses"] if e["organization_id"] == str(p["org"]) and (e["id"] == p["eid"] or e["code"] == p["eid"])]
            return _FakeR3Result(rows[:1])
        if "SELECT * FROM bil.expenses WHERE organization_id = :org AND property_id = :pid" in sql and "pend_cnt" not in sql:
            rows = []
            for e in fin["expenses"]:
                if e["organization_id"] != str(p["org"]) or e["property_id"] != str(p["pid"]):
                    continue
                if p.get("df") and e["bill_date"] < p["df"]:
                    continue
                if p.get("dt") and e["bill_date"] > p["dt"]:
                    continue
                if p.get("st") and e["approval_status"] != p["st"]:
                    continue
                rows.append(e)
            return _FakeR3Result(rows)
        if "FROM bil.expenses e WHERE" in sql:
            rows = []
            for e in fin["expenses"]:
                if e["organization_id"] != str(p["org"]) or e["property_id"] != str(p["pid"]):
                    continue
                if "me" in p and (e.get("submitted_by") or e.get("recorded_by") or "").lower() != p["me"]:
                    continue
                if p.get("ast") and e["approval_status"] != p["ast"]:
                    continue
                if p.get("cat") and e["category"] != p["cat"]:
                    continue
                if p.get("dfrom") and e["bill_date"] < p["dfrom"]:
                    continue
                if p.get("dto") and e["bill_date"] > p["dto"]:
                    continue
                rows.append(e)
            return _FakeR3Result(rows)
        if "FROM bil.expenses WHERE organization_id = :org AND property_id = :pid" in sql and "pend_cnt" in sql:
            exps = [e for e in fin["expenses"] if e["organization_id"] == str(p["org"]) and e["property_id"] == str(p["pid"])]
            if "me" in p and "recorded_by)) = :me" in sql:
                exps = [e for e in exps if (e.get("submitted_by") or e.get("recorded_by") or "").lower() == p["me"]]
            return _FakeR3Result(
                [
                    {
                        "total_exp": sum((e["amount"] for e in exps if e["approval_status"] not in ("REJECTED", "CANCELLED")), Decimal("0")),
                        "pend_cnt": sum(1 for e in exps if e["approval_status"] in ("PENDING_APPROVAL", "CLARIFICATION_REQUESTED")),
                        "pend_amt": sum((e["amount"] for e in exps if e["approval_status"] in ("PENDING_APPROVAL", "CLARIFICATION_REQUESTED")), Decimal("0")),
                        "unp_cnt": sum(1 for e in exps if e["approval_status"] == "APPROVED" and e["payment_status"] != "PAID"),
                        "unp_amt": sum((e["amount"] - e["paid_amount"] for e in exps if e["approval_status"] == "APPROVED" and e["payment_status"] != "PAID"), Decimal("0")),
                        "paid_amt": sum((e["paid_amount"] for e in exps), Decimal("0")),
                        "month_exp": sum((e["amount"] for e in exps if e["bill_month"] == p["cym"] and e["approval_status"] not in ("REJECTED", "CANCELLED")), Decimal("0")),
                    }
                ]
            )
        if sql.startswith("UPDATE bil.expenses SET approval_status ="):
            for e in fin["expenses"]:
                if e["id"] == p["id"]:
                    if "'APPROVED'" in sql:
                        e["approval_status"] = "APPROVED"
                        e["approved_by"] = p["by"]
                        e["approved_at"] = p["ts"]
                    elif "'REJECTED'" in sql:
                        e["approval_status"] = "REJECTED"
                        e["rejected_by"] = p["by"]
                        e["rejected_at"] = p["ts"]
                        e["rejection_reason"] = p["rsn"]
                    elif "'PENDING_APPROVAL'" in sql:
                        e["approval_status"] = "PENDING_APPROVAL"
                    elif "'CANCELLED'" in sql:
                        e["approval_status"] = "CANCELLED"
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("UPDATE bil.expenses SET paid_amount = :pd"):
            for e in fin["expenses"]:
                if e["id"] == p["id"]:
                    e["paid_amount"] = p["pd"]
                    e["payment_status"] = p["pst"]
                    e["status"] = p["lst"]
                    e["payment_method"] = p["pm"]
                    e["reference_no"] = p["ref"]
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("UPDATE bil.expenses SET title = :title"):
            for e in fin["expenses"]:
                if e["id"] == p["id"]:
                    e["title"] = p["title"]
                    e["amount"] = p["amt"]
            return _FakeR3Result([], rowcount=1)

        # Expense Attachments, Approvals & Payments
        if sql.startswith("INSERT INTO bil.expense_attachments"):
            fin["attachments"].append({"id": p["id"], "organization_id": str(p["org"]), "property_id": str(p["pid"]), "expense_id": p["eid"], "file_name": p["fn"], "mime_type": p["mt"], "file_size_bytes": p["sz"], "storage_backend": p["sb"], "object_key": p["ok"], "uploaded_by": p["by"], "created_at": datetime.now(timezone.utc)})
            return _FakeR3Result([], rowcount=1)
        if "FROM bil.expense_attachments" in sql:
            if "WHERE a.id = :aid" in sql or "WHERE id = :aid" in sql:
                rows = []
                for a in fin["attachments"]:
                    if a["id"] == p["aid"] and a["organization_id"] == str(p["org"]):
                        exp = next((e for e in fin["expenses"] if e["id"] == a["expense_id"]), {})
                        rows.append({**a, "submitted_by": exp.get("submitted_by", ""), "recorded_by": exp.get("recorded_by", "")})
                return _FakeR3Result(rows[:1])
            rows = [a for a in fin["attachments"] if a["expense_id"] == p["eid"]]
            return _FakeR3Result(rows)
        if sql.startswith("INSERT INTO bil.expense_approvals"):
            fin["approvals"].append({"id": p["id"], "expense_id": p["eid"], "previous_status": p.get("prev", ""), "new_status": p["nst"], "action": p["act"], "actor_email": p["em"], "actor_role": p["rl"], "comment": p["cmt"], "policy_exception": p.get("pex", False), "created_at": datetime.now(timezone.utc)})
            return _FakeR3Result([], rowcount=1)
        if "FROM bil.expense_approvals" in sql:
            return _FakeR3Result([a for a in fin["approvals"] if a["expense_id"] == p["eid"]])
        if "FROM bil.expense_payments WHERE organization_id = :org AND idempotency_key = :ik" in sql:
            return _FakeR3Result([x for x in fin["exp_payments"] if x["organization_id"] == str(p["org"]) and x.get("idempotency_key") == p["ik"]][:1])
        if sql.startswith("INSERT INTO bil.expense_payments"):
            fin["exp_payments"].append({"id": p["id"], "organization_id": str(p["org"]), "expense_id": p["eid"], "payment_code": p["pc"], "amount": p["amt"], "payment_method": p["pm"], "reference_no": p["ref"], "idempotency_key": p.get("ikey"), "paid_by": p["by"], "paid_at": datetime.now(timezone.utc)})
            return _FakeR3Result([], rowcount=1)
        if "FROM bil.expense_payments WHERE organization_id = :org AND expense_id = :eid" in sql:
            return _FakeR3Result([x for x in fin["exp_payments"] if x["expense_id"] == p["eid"]])

        # Budgets & Alerts
        if sql.startswith("INSERT INTO bil.expense_budgets"):
            dup = next((b for b in fin["budgets"] if b["property_id"] == str(p["pid"]) and b["category"] == p["cat"] and b["department"] == p["dept"] and b["period_key"] == p["pk"]), None)
            if dup:
                raise ValueError("duplicate budget")
            fin["budgets"].append({"id": p["id"], "organization_id": str(p["org"]), "property_id": str(p["pid"]), "category": p["cat"], "department": p["dept"], "budget_year": p["byear"], "budget_month": p["bmon"], "period_key": p["pk"], "budget_amount": p["amt"], "currency": p["cur"], "warn_thresholds": json.loads(p["thr"]), "is_active": True, "created_by": p["by"]})
            return _FakeR3Result([], rowcount=1)
        if "FROM bil.expense_budgets" in sql:
            rows = [b for b in fin["budgets"] if b["organization_id"] == str(p["org"]) and b["property_id"] == str(p["pid"]) and b["period_key"] == p["pk"] and (not p.get("cat") or b["category"] == p["cat"])]
            return _FakeR3Result(rows)
        if "app_amt" in sql and "FROM bil.expenses" in sql:
            exps = [e for e in fin["expenses"] if e["organization_id"] == str(p["org"]) and e["property_id"] == str(p["pid"]) and e["category"] == p["cat"] and e["bill_month"] == p["pk"] and (not p.get("bdept") or e["department"] == p["bdept"])]
            return _FakeR3Result(
                [
                    {
                        "app_amt": sum((e["amount"] for e in exps if e["approval_status"] == "APPROVED"), Decimal("0")),
                        "pend_amt": sum((e["amount"] for e in exps if e["approval_status"] in ("PENDING_APPROVAL", "CLARIFICATION_REQUESTED")), Decimal("0")),
                        "paid_amt": sum((e["paid_amount"] for e in exps if e["approval_status"] == "APPROVED"), Decimal("0")),
                    }
                ]
            )
        if sql.startswith("INSERT INTO bil.budget_alerts"):
            dup = next((a for a in fin["budget_alerts"] if a["budget_id"] == p["bid"] and a["threshold_pct"] == p["thr"]), None)
            if dup:
                return _FakeR3Result([])
            fin["budget_alerts"].append({"id": p["id"], "organization_id": str(p["org"]), "property_id": str(p["pid"]), "budget_id": p["bid"], "period_key": p["pk"], "threshold_pct": p["thr"], "utilization_pct": p["pct"], "message": p["msg"], "acknowledged": False, "triggered_at": datetime.now(timezone.utc)})
            return _FakeR3Result([{"id": p["id"]}])
        if "FROM bil.budget_alerts" in sql:
            return _FakeR3Result([a for a in fin["budget_alerts"] if a["organization_id"] == str(p["org"]) and a["period_key"] == p["pk"]])

        # Cash Registers, Shifts, Movements & Reconciliations
        if sql.startswith("INSERT INTO fnb.cash_registers"):
            fnb["registers"].append({"id": p["id"], "code": p["cd"], "name": p["nm"], "department": p.get("dept", "Restaurant"), "location": p.get("loc", ""), "outlet_id": p.get("oid"), "organization_id": str(p["org"]), "property_id": str(p["pid"]), "is_active": True})
            return _FakeR3Result([], rowcount=1)
        if "FROM fnb.cash_registers r" in sql or "SELECT * FROM fnb.cash_registers WHERE id = :id" in sql:
            if "WHERE id = :id" in sql:
                return _FakeR3Result([r for r in fnb["registers"] if r["id"] == p["id"] and r["organization_id"] == str(p["org"])][:1])
            out = []
            for r in fnb["registers"]:
                if r["organization_id"] == str(p["org"]) and r["property_id"] == str(p["pid"]):
                    osh = next((s for s in fnb["shifts"] if s["register_id"] == r["id"] and s["status"] == "OPEN"), None)
                    out.append({**r, "outlet_name": "", "open_shift_id": osh["id"] if osh else None, "open_shift_code": osh["shift_code"] if osh else "", "current_balance": osh["expected_cash"] if osh else Decimal("0"), "open_cashier": osh["cashier_name"] if osh else ""})
            return _FakeR3Result(out)
        if "SELECT shift_code FROM fnb.cashier_shifts WHERE register_id = :rid" in sql:
            return _FakeR3Result([s for s in fnb["shifts"] if s["register_id"] == p["rid"] and s["status"] == "OPEN"][:1])
        if sql.startswith("INSERT INTO fnb.cashier_shifts"):
            fnb["shifts"].append(
                {
                    "id": p["id"],
                    "organization_id": str(p["org"]),
                    "property_id": str(p["pid"]),
                    "register_id": p["rid"],
                    "outlet_id": p.get("oid"),
                    "department": p.get("dept", "Restaurant"),
                    "shift_code": p["sc"],
                    "cashier_email": p.get("ce", ""),
                    "cashier_name": p.get("cn", ""),
                    "status": "OPEN",
                    "reconciliation_status": "UNRECONCILED",
                    "opening_balance": p["ob"],
                    "cash_sales": Decimal("0"),
                    "card_sales": Decimal("0"),
                    "bank_transfer_sales": Decimal("0"),
                    "room_charge_sales": Decimal("0"),
                    "cash_paid_out": Decimal("0"),
                    "cash_refunds": Decimal("0"),
                    "cash_adjustments": Decimal("0"),
                    "cash_transfers": Decimal("0"),
                    "expected_cash": p["ob"],
                    "actual_cash": None,
                    "variance": None,
                    "closing_notes": "",
                    "reviewed_by": "",
                    "opened_at": datetime.now(timezone.utc),
                    "closed_at": None,
                }
            )
            return _FakeR3Result([], rowcount=1)
        if "FROM fnb.cashier_shifts s JOIN fnb.cash_registers cr" in sql:
            out = []
            for s in fnb["shifts"]:
                if s["organization_id"] == str(p["org"]):
                    if "sid" in p and s["id"] != p["sid"] and s["shift_code"] != p["sid"]:
                        continue
                    cr = next((r for r in fnb["registers"] if r["id"] == s["register_id"]), {})
                    out.append({**s, "register_code": cr.get("code", ""), "register_name": cr.get("name", ""), "reg_dept": cr.get("department", "Reception")})
            return _FakeR3Result(out)
        if "SELECT * FROM fnb.cashier_shifts WHERE organization_id = :org" in sql or "SELECT * FROM fnb.cashier_shifts WHERE id = :sid" in sql or "SELECT * FROM fnb.cashier_shifts WHERE register_id = :rid" in sql:
            rows = [s for s in fnb["shifts"] if ("sid" in p and (s["id"] == p["sid"] or s["shift_code"] == p["sid"])) or ("rid" in p and s["register_id"] == p["rid"] and s["status"] == "OPEN")]
            return _FakeR3Result(rows[:1])
        if "UPDATE fnb.cashier_shifts SET cash_paid_out = cash_paid_out + :amt" in sql:
            for s in fnb["shifts"]:
                if s["id"] == p["sid"]:
                    s["cash_paid_out"] += p["amt"]
                    s["expected_cash"] -= p["amt"]
            return _FakeR3Result([], rowcount=1)
        if "UPDATE fnb.cashier_shifts SET cash_sales = cash_sales + :cs" in sql:
            for s in fnb["shifts"]:
                if s["id"] == p["sid"]:
                    s["cash_sales"] += p["cs"]
                    s["cash_paid_out"] += p["po"]
                    s["cash_refunds"] += p["rf"]
                    s["cash_transfers"] += p["tr"]
                    s["cash_adjustments"] += p["ad"]
                    s["expected_cash"] += p["dlt"]
            return _FakeR3Result([], rowcount=1)
        if "UPDATE fnb.cashier_shifts SET status = 'CLOSED', expected_cash = :exp" in sql:
            for s in fnb["shifts"]:
                if s["id"] == p["id"]:
                    s["status"] = "CLOSED"
                    s["expected_cash"] = p["exp"]
                    s["actual_cash"] = p["act"]
                    s["variance"] = p["var"]
                    s["reconciliation_status"] = p["rst"]
                    s["closed_at"] = datetime.now(timezone.utc)
            return _FakeR3Result([], rowcount=1)
        if "UPDATE fnb.cashier_shifts SET cash_adjustments = cash_adjustments + :adj" in sql:
            for s in fnb["shifts"]:
                if s["id"] == p["id"]:
                    s["cash_adjustments"] += p["adj"]
                    s["expected_cash"] = p["exp"]
                    s["variance"] = p["var"]
                    s["reconciliation_status"] = p["rst"]
                    s["reviewed_by"] = p["by"]
            return _FakeR3Result([], rowcount=1)
        if "FROM bil.cash_movements WHERE organization_id = :org AND idempotency_key = :ik" in sql:
            return _FakeR3Result([m for m in fin["cash_movements"] if m.get("idempotency_key") == p["ik"]][:1])
        if sql.startswith("INSERT INTO bil.cash_movements"):
            direction = p.get("dir") or ("OUT" if "'OUT'" in sql else "IN")
            mov_type = p.get("mt") or ("opening_float" if "'opening_float'" in sql else "adjustment")
            fin["cash_movements"].append({"id": p["id"], "organization_id": str(p["org"]), "property_id": str(p["pid"]), "register_id": p.get("rid"), "shift_id": p["sid"], "movement_code": p["mc"], "direction": direction, "movement_type": mov_type, "amount": p["amt"], "currency": p["cur"], "reference_type": p.get("rt", "shift"), "reference_id": p.get("ri") or p.get("ref", ""), "description": p["desc"], "cashier_email": p.get("em", ""), "idempotency_key": p.get("ikey"), "created_at": datetime.now(timezone.utc)})
            return _FakeR3Result([], rowcount=1)
        if "FROM bil.cash_movements" in sql:
            rows = [m for m in fin["cash_movements"] if m["organization_id"] == str(p["org"]) and ("sid" not in p or m["shift_id"] == p["sid"])]
            return _FakeR3Result([{**m, "shift_code": "SHF"} for m in rows])
        if sql.startswith("INSERT INTO bil.cash_reconciliations"):
            fin["cash_reconciliations"].append({"id": p["id"], "organization_id": str(p["org"]), "property_id": str(p["pid"]), "shift_id": p["sid"], "action_type": p.get("at", "close_count"), "expected_cash": p["exp"], "actual_cash": p["act"], "variance": p["var"], "reconciliation_state": p["rst"], "adjustment_delta": p.get("adj", Decimal("0")), "reason": p["rsn"], "actor_email": p["em"], "created_at": datetime.now(timezone.utc)})
            return _FakeR3Result([], rowcount=1)
        if "FROM bil.cash_reconciliations" in sql:
            return _FakeR3Result([{**r, "shift_code": "SHF"} for r in fin["cash_reconciliations"] if r["organization_id"] == str(p["org"]) and ("sid" not in p or r["shift_id"] == p["sid"])])

        # Suppliers, Purchase Orders, GRNs & Inventory
        if sql.startswith("INSERT INTO fnb.suppliers"):
            fnb["suppliers"].append({"id": p["id"], "organization_id": str(p["org"]), "property_id": str(p["pid"]), "supplier_code": p.get("sc", ""), "name": p["nm"], "category": p.get("cat", "General"), "contact_name": p["cn"], "phone": p["ph"], "email": p["em"], "tax_number": p.get("tax", ""), "external_accounting_id": p.get("ext", ""), "accounting_code": p.get("acc", ""), "payment_terms": p["pt"], "default_currency": p.get("cur", "USD"), "notes": p.get("notes", ""), "is_active": True})
            return _FakeR3Result([], rowcount=1)
        if "FROM fnb.suppliers WHERE id = :sid AND organization_id = :org" in sql:
            return _FakeR3Result([s for s in fnb["suppliers"] if s["id"] == p["sid"] and s["organization_id"] == str(p["org"])][:1])
        if "FROM fnb.suppliers WHERE" in sql:
            return _FakeR3Result([s for s in fnb["suppliers"] if s["organization_id"] == str(p["org"]) and s["property_id"] == str(p["pid"])])
        if sql.startswith("INSERT INTO fnb.purchase_orders"):
            fin["purchase_orders"].append({"id": p["id"], "organization_id": str(p["org"]), "property_id": str(p["pid"]), "po_number": p["pn"], "supplier_id": p["sid"], "supplier_name": p["sn"], "department": p.get("dept", "Kitchen & F&B"), "destination_location": p.get("loc", "Main Kitchen"), "order_date": p.get("od", date.today()), "expected_delivery_date": p.get("ed"), "currency": p.get("cur", "USD"), "subtotal": p.get("sub", p["tot"]), "discount_total": p.get("disc", Decimal("0")), "tax_total": p.get("tax", Decimal("0")), "total_cost": p["tot"], "status": p["st"], "supplier_confirmed": False, "items": json.loads(p["items"]), "notes": p.get("notes", ""), "created_by": p.get("cby", p.get("by", "")), "approved_by": "", "approved_at": None, "rejected_by": "", "rejection_reason": "", "sent_at": None, "received_at": None, "amendment_history": [], "created_at": datetime.now(timezone.utc)})
            return _FakeR3Result([], rowcount=1)
        if "FROM fnb.purchase_orders WHERE organization_id = :org AND (CAST(id AS text) = :poid OR po_number = :poid)" in sql:
            return _FakeR3Result([x for x in fin["purchase_orders"] if x["organization_id"] == str(p["org"]) and (x["id"] == p["poid"] or x["po_number"] == p["poid"])][:1])
        if "SELECT * FROM fnb.purchase_orders WHERE id = :id" in sql:
            return _FakeR3Result([x for x in fin["purchase_orders"] if x["id"] == p["id"]][:1])
        if "FROM fnb.purchase_orders WHERE" in sql:
            return _FakeR3Result([x for x in fin["purchase_orders"] if x["organization_id"] == str(p["org"]) and ("sid" not in p or x["supplier_id"] == p["sid"])])
        if sql.startswith("UPDATE fnb.purchase_orders SET status = :st, items ="):
            for x in fin["purchase_orders"]:
                if x["id"] == p["id"]:
                    x["status"] = p["st"]
                    x["items"] = json.loads(p["items"])
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("UPDATE fnb.purchase_orders SET status = :st"):
            for x in fin["purchase_orders"]:
                if x["id"] == p["id"]:
                    x["status"] = p["st"]
                    if p["st"] == "APPROVED":
                        x["approved_by"] = p.get("by", "")
            return _FakeR3Result([], rowcount=1)

        if "FROM fnb.goods_received_notes WHERE organization_id = :org AND idempotency_key = :ik" in sql:
            return _FakeR3Result([g for g in fin["grns"] if g["organization_id"] == str(p["org"]) and g.get("idempotency_key") == p["ik"]][:1])
        if sql.startswith("INSERT INTO fnb.goods_received_notes"):
            fin["grns"].append({"id": p["id"], "organization_id": str(p["org"]), "property_id": str(p["pid"]), "purchase_order_id": p["poid"], "po_number": p["ponum"], "supplier_id": p.get("sid"), "supplier_name": p["sn"], "grn_number": p["grn"], "destination_location": p["loc"], "delivery_note_no": p["dnn"], "supplier_invoice_ref": p["sinv"], "delivery_date": p["dd"], "status": "POSTED", "receiving_notes": p.get("notes", ""), "attachment_url": p.get("att", ""), "idempotency_key": p.get("ikey"), "received_by": p["by"], "created_at": datetime.now(timezone.utc)})
            return _FakeR3Result([], rowcount=1)
        if sql.startswith("INSERT INTO fnb.goods_received_items"):
            fin["grn_items"].append({"id": p["id"], "organization_id": str(p["org"]), "grn_id": p["gid"], "purchase_order_id": p["poid"], "inventory_item_id": p["iid"], "item_name": p["nm"], "unit": p["u"], "ordered_qty": p["oq"], "received_qty": p["rq"], "accepted_qty": p["aq"], "rejected_qty": p["rejq"], "damaged_qty": p["dmq"], "missing_qty": p["mq"], "unit_cost": p["uc"], "stock_movement_id": p.get("mid"), "notes": p.get("notes", "")})
            return _FakeR3Result([], rowcount=1)
        if "FROM fnb.goods_received_notes" in sql:
            return _FakeR3Result([g for g in fin["grns"] if g["organization_id"] == str(p["org"]) and ("sid" not in p or g["supplier_id"] == p["sid"])])
        if "UPDATE kit.inventory_items SET current_stock = :ns, last_unit_cost = :uc" in sql:
            for i in st.inventory_items:
                if i["id"] == p["iid"]:
                    i["current_stock"] = p["ns"]
                    i["last_unit_cost"] = p["uc"]
                    i["storage_location"] = p["loc"]
            return _FakeR3Result([], rowcount=1)
        if "FROM kit.inventory_items WHERE organization_id = :org AND property_id = :pid" in sql:
            return _FakeR3Result([i for i in st.inventory_items if str(i["organization_id"]) == str(p["org"])])

        # E4 Overview & Income-Expenses Analytics
        if "AS room_net" in sql and "FROM res.reservations" in sql:
            res_rows = [r for r in st.reservations if str(r["organization_id"]) == str(p["org"]) and r["booking_status"] not in ("Cancelled", "No-Show") and p["df"] <= r.get("check_in_date", date.today()) <= p["dt"]]
            return _FakeR3Result([{"room_net": sum((Decimal(str(r.get("total_amount", 0))) - Decimal(str(r.get("tax_amount", 0))) for r in res_rows), Decimal("0")), "room_tax": sum((Decimal(str(r.get("tax_amount", 0))) for r in res_rows), Decimal("0")), "room_disc": Decimal("0")}])
        if "AS anc_net" in sql and "FROM bil.folio_items" in sql:
            return _FakeR3Result([{"anc_net": Decimal("0"), "anc_tax": Decimal("0")}])
        if "AS src_cat" in sql and "FROM fnb.orders" in sql:
            grouped: dict[str, dict[str, Any]] = {}
            for o in fnb["orders"]:
                if o["organization_id"] == str(p["org"]) and o["order_status"] != "CANCELLED":
                    cat = "Room Service" if o["order_type"] == "room_service" else "Restaurant & Cafe Sales"
                    g = grouped.setdefault(cat, {"src_cat": cat, "net_amt": Decimal("0"), "svc_amt": Decimal("0"), "disc_amt": Decimal("0"), "tax_amt": Decimal("0"), "ref_amt": Decimal("0")})
                    g["net_amt"] += Decimal(str(o["subtotal"] or 0))
                    g["tax_amt"] += Decimal(str(o["tax_total"] or 0))
            return _FakeR3Result(list(grouped.values()))
        if "AS fnb_cash" in sql and "FROM fnb.payments" in sql:
            cash = sum((Decimal(str(x["amount"])) for x in fnb["payments"] if x["organization_id"] == str(p["org"]) and x["payment_method"] != "Room Charge"), Decimal("0"))
            return _FakeR3Result([{"fnb_cash": cash, "fnb_ref": Decimal("0")}])
        if "AS pms_cash" in sql and "FROM bil.payments" in sql:
            return _FakeR3Result([{"pms_cash": Decimal("0"), "pms_ref": Decimal("0")}])
        if "GROUP BY category, COALESCE(department, 'General')" in sql:
            rows = []
            for e in fin["expenses"]:
                if e["organization_id"] == str(p["org"]) and e["approval_status"] == "APPROVED" and p["df"] <= e["bill_date"] <= p["dt"]:
                    rows.append({"category": e["category"], "department": e["department"], "amt": e["amount"], "paid_amt": e["paid_amount"]})
            return _FakeR3Result(rows)
        if "SELECT bill_date AS d" in sql or "SELECT check_in_date AS d" in sql or "SELECT DATE(created_at) AS d" in sql:
            return _FakeR3Result([])
        if "ABS(COALESCE(variance, 0)) > 0.01" in sql:
            return _FakeR3Result([s for s in fnb["shifts"] if s["status"] == "CLOSED" and abs(float(s.get("variance") or 0)) > 0.01])
        if "SELECT code, title, category, amount, currency" in sql:
            return _FakeR3Result(fin["expenses"][:8])
        if "SELECT COALESCE(SUM(budget_amount), 0) FROM bil.expense_budgets" in sql:
            return _FakeR3Result([{"s": sum((b["budget_amount"] for b in fin["budgets"] if b["period_key"] == p["pk"]), Decimal("0"))}])
        if "SELECT id, code, title, amount, paid_amount, approval_status" in sql:
            return _FakeR3Result([e for e in fin["expenses"] if e.get("supplier_id") == p["sid"]])
        if "SELECT * FROM fnb.stock_movements" in sql:
            return _FakeR3Result(fnb["movements"])

        # Exports
        if sql.startswith("INSERT INTO bil.finance_export_jobs"):
            fin["export_jobs"].append({"id": p["id"], "organization_id": str(p["org"]), "property_id": str(p["pid"]), "export_code": p["ec"], "export_type": p["et"], "export_format": p["ef"], "status": "COMPLETED", "row_count": p["rc"], "file_name": p["fn"], "mime_type": p["mt"], "storage_backend": p["sb"], "object_key": p["ok"], "requested_by": p["by"], "created_at": datetime.now(timezone.utc)})
            return _FakeR3Result([], rowcount=1)
        if "FROM bil.finance_export_jobs WHERE organization_id = :org AND (CAST(id AS text) = :eid" in sql:
            return _FakeR3Result([j for j in fin["export_jobs"] if j["organization_id"] == str(p["org"]) and (j["id"] == p["eid"] or j["export_code"] == p["eid"])][:1])
        if "FROM bil.finance_export_jobs WHERE organization_id = :org AND property_id = :pid" in sql:
            return _FakeR3Result([j for j in fin["export_jobs"] if j["organization_id"] == str(p["org"])])

        return await super().execute(statement, params)


def test_finance_domain_math_security_and_migration():
    """Verify Finance E1-E5 state machines, self-approval policy, budget math, reconciliation, GRN validation, CSV/XLSX builders & DDL."""
    assert validate_expense_transition("DRAFT", "PENDING_APPROVAL") == "PENDING_APPROVAL"
    assert validate_expense_transition("PENDING_APPROVAL", "APPROVED") == "APPROVED"
    with pytest.raises(ValueError):
        validate_expense_transition("REJECTED", "APPROVED")

    with pytest.raises(PermissionError):
        check_expense_self_approval(
            submitter_email="alice@thalsewana.lk",
            approver_email="alice@thalsewana.lk",
            allow_self_approval=False,
        )
    assert (
        check_expense_self_approval(
            submitter_email="alice@thalsewana.lk",
            approver_email="alice@thalsewana.lk",
            allow_self_approval=True,
            high_value_threshold=Decimal("500"),
            amount=Decimal("200"),
        )
        is True
    )

    bud = compute_budget_utilization(
        budget_amount=Decimal("1000"),
        approved_amount=Decimal("920"),
        pending_amount=Decimal("150"),
    )
    assert bud["utilizationPct"] == 92.0 and bud["remainingAmount"] == 80.0
    assert bud["crossedThresholds"] == [75, 90]

    rec_short = compute_cash_reconciliation(
        opening_balance=Decimal("100"),
        cash_in=Decimal("50"),
        cash_out=Decimal("20"),
        cash_refunds=Decimal("0"),
        cash_adjustments=Decimal("0"),
        actual_cash=Decimal("120"),
    )
    assert rec_short["expectedCash"] == Decimal("130.00")
    assert rec_short["variance"] == Decimal("-10.00")
    assert rec_short["reconciliationState"] == "SHORTAGE"

    rec_over = compute_cash_reconciliation(
        opening_balance=Decimal("100"),
        cash_in=Decimal("50"),
        cash_out=Decimal("20"),
        cash_refunds=Decimal("0"),
        cash_adjustments=Decimal("0"),
        actual_cash=Decimal("140"),
    )
    assert rec_over["reconciliationState"] == "OVERAGE" and rec_over["variance"] == Decimal("10.00")

    assert validate_po_transition("DRAFT", "PENDING_APPROVAL") == "PENDING_APPROVAL"
    with pytest.raises(ValueError):
        validate_grn_quantities(
            ordered_qty=Decimal("10"),
            previously_received_qty=Decimal("5"),
            received_qty=Decimal("6"),
            accepted_qty=Decimal("6"),
            allow_over_delivery=False,
        )

    assert sanitize_csv_cell("=CMD|' /C calc'!A0") == "'=CMD|' /C calc'!A0"
    csv_bytes = build_csv_bytes(["Title", "Amount"], [["=HACK", Decimal("123.45")]])
    assert b"'=HACK,123.45" in csv_bytes

    xlsx_bytes = build_xlsx_bytes(
        sheets=[{"name": "Expenses", "title": "Expenses", "headers": ["Code", "Amount"], "rows": [["EXP-1", Decimal("250.50")]]}],
        property_name="Thalsewana Resort",
    )
    wb = load_workbook(io.BytesIO(xlsx_bytes))
    assert "Expenses" in wb.sheetnames
    assert wb["Expenses"].cell(row=5, column=2).value == 250.5

    assert "finance:expenses:submit" in ROLE_PERMISSIONS["Regular Staff"]
    assert "finance:expenses:approve" not in ROLE_PERMISSIONS["Regular Staff"]
    assert "finance:exports:run" in ROLE_PERMISSIONS["Accountant"]
    ddl = "\n".join(ALL_PHASE29_FINANCE_DDL)
    assert "CREATE TABLE IF NOT EXISTS bil.expense_budgets" in ddl
    assert "CREATE TABLE IF NOT EXISTS fnb.goods_received_notes" in ddl
    assert "ENABLE ROW LEVEL SECURITY" in ddl
    mig = (ROOT / "migrations" / "versions" / "20261219_12_finance_expenses_cash_procurement.py").read_text(encoding="utf-8")
    assert 'revision = "20261219_12"' in mig and 'down_revision = "20261219_11"' in mig


def test_finance_e1_to_e5_acceptance_suite(monkeypatch, tmp_path):
    """Run all Part 15 Finance & Accounts acceptance scenarios (E1-E5 + Exports) end-to-end."""
    _install_prom_stub(monkeypatch)
    monkeypatch.setenv("VORWIK_ALLOW_INSECURE_DEFAULTS", "1")
    monkeypatch.setenv("VORWIK_REDIS_DISABLED", "1")
    monkeypatch.setenv("VORWIK_MEDIA_DIR", str(tmp_path / "media"))
    if "fpdf" not in sys.modules:
        monkeypatch.setitem(sys.modules, "fpdf", SimpleNamespace(FPDF=object))

    bil_mod = r3_mod._load_service("vorvik_bil_fin_qa", "services/billing-service/app/main.py")
    fin_e = sys.modules["finance_expenses_budgets"]
    fin_p = sys.modules["finance_cash_procurement_reports"]
    fnb_f = sys.modules["fnb_foundation"]
    fnb_o = sys.modules["vorvik_billing_fnb_orders"]
    fnb_b = sys.modules["vorvik_billing_fnb_billing"]

    async def _noop(*args, **kwargs):
        return None

    for mod in (bil_mod, fin_e, fin_p, fnb_f, fnb_o, fnb_b):
        for fn in ("init_billing_schema", "ensure_finance_schemas", "ensure_phase10_schema", "ensure_phase28_fnb_schema", "dispatch_fnb_expo_push"):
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
    monkeypatch.setattr(vs_db, "AsyncSessionLocal", lambda: _FakeFinanceSession(state))
    state.inventory_items = []
    state.properties[0]["slug"] = "thalsewana"
    state.properties[0]["currency_code"] = "LKR"
    state.properties[0]["service_charge_pct"] = Decimal("0.00")
    state.reservations = [
        {
            "id": str(uuid4()),
            "organization_id": state.properties[0]["organization_id"],
            "property_id": state.properties[0]["id"],
            "code": "RES-FIN-1",
            "room_number": state.rooms[0]["room_number"],
            "guest_name": "Kasun Silva",
            "booking_status": "Checked In",
            "check_in_date": date.today(),
            "total_amount": Decimal("330.00"),
            "tax_amount": Decimal("30.00"),
        }
    ]
    state.folios = [
        {
            "id": str(uuid4()),
            "organization_id": state.properties[0]["organization_id"],
            "property_id": state.properties[0]["id"],
            "code": "FOL-FIN-1",
            "reservation_id": "RES-FIN-1",
            "currency": "LKR",
            "total_amount": Decimal("330.00"),
            "balance_amount": Decimal("330.00"),
            "status": "Open",
        }
    ]

    async def override_db():
        async with _FakeFinanceSession(state) as s:
            yield s

    bil_mod.app.dependency_overrides[bil_mod.get_db_session] = override_db
    prop_id = str(state.properties[0]["id"])
    org_id = str(state.properties[0]["organization_id"])
    owner_hdrs = {"Authorization": f"Bearer {_fin_tok('Owner', org_id)}", "X-Property-ID": prop_id}
    staff_hdrs = {"Authorization": f"Bearer {_fin_tok('Regular Staff', org_id, email='kasun.staff@thalsewana.lk')}", "X-Property-ID": prop_id}
    mgr_hdrs = {"Authorization": f"Bearer {_fin_tok('Finance Manager', org_id, email='nimali.fin@thalsewana.lk')}", "X-Property-ID": prop_id}
    other_org_hdrs = {"Authorization": f"Bearer {_fin_tok('Owner', str(uuid4()))}", "X-Property-ID": prop_id}

    async def _run():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=bil_mod.app), base_url="http://test") as cli:
            ym = date.today().strftime("%Y-%m")
            byear, bmon = int(ym[:4]), int(ym[5:7])

            # --- E2 Budget Setup (1000.00 Food Supplies budget) ---
            bud_res = await cli.post("/api/v1/finance/budgets", headers=mgr_hdrs, json={"category": "Food Supplies", "department": "Kitchen & F&B", "budgetYear": byear, "budgetMonth": bmon, "budgetAmount": 1000.0})
            assert bud_res.status_code == 201

            # --- E1: Staff creates expense + uploads private PNG receipt + Manager approves ---
            bad_amt = await cli.post("/api/v1/finance/expenses", headers=staff_hdrs, json={"title": "Bad", "category": "Food Supplies", "amount": -5})
            assert bad_amt.status_code == 422

            exp_r1 = await cli.post(
                "/api/v1/finance/expenses",
                headers={**staff_hdrs, "Idempotency-Key": "e1-exp-1"},
                json={"title": "Fresh Seafood Delivery", "category": "Food Supplies", "department": "Kitchen & F&B", "amount": 800.0, "submitImmediately": True},
            )
            assert exp_r1.status_code == 201, exp_r1.text
            exp1 = exp_r1.json()
            assert exp1["approvalStatus"] == "PENDING_APPROVAL" and exp1["paymentStatus"] == "UNPAID" and exp1["currency"] == "LKR"

            att_r = await cli.post(f"/api/v1/finance/expenses/{exp1['id']}/attachments", headers=staff_hdrs, json={"fileName": "bill.png", "dataUri": TINY_PNG_DATA_URI})
            assert att_r.status_code == 201
            # Tenant isolation on expense & receipt
            assert (await cli.get(f"/api/v1/finance/expenses/{exp1['id']}", headers=other_org_hdrs)).status_code == 404
            assert (await cli.get(att_r.json()["url"])).status_code == 200  # valid HMAC signed URL

            # --- E2: Self-approval blocked -> Manager approves -> 75% Budget Alert triggers -> Separate Payment ---
            self_try = await cli.post(
                "/api/v1/finance/expenses",
                headers=mgr_hdrs,
                json={"title": "Self Submitted Bill", "category": "Utilities", "amount": 100.0, "submitImmediately": True},
            )
            assert self_try.status_code == 201
            self_exp = self_try.json()
            deny_self = await cli.post(f"/api/v1/finance/expenses/{self_exp['id']}/approve", headers=mgr_hdrs, json={"comment": "self"})
            assert deny_self.status_code == 403
            # Reject self_exp by Owner -> excluded from budgets!
            rej_res = await cli.post(f"/api/v1/finance/expenses/{self_exp['id']}/reject", headers=owner_hdrs, json={"reason": "Duplicate invoice"})
            assert rej_res.status_code == 200 and rej_res.json()["approvalStatus"] == "REJECTED"

            # Check pending vs approved in budget utilization BEFORE approval
            util_before = (await cli.get(f"/api/v1/finance/budgets/utilization?period_key={ym}", headers=mgr_hdrs)).json()
            assert util_before["items"][0]["approvedAmount"] == 0.0
            assert util_before["items"][0]["pendingAmount"] == 800.0

            # Manager approves Staff's 800.00 expense (triggers 75% threshold!)
            app_res = await cli.post(f"/api/v1/finance/expenses/{exp1['id']}/approve", headers=mgr_hdrs, json={"comment": "Verified seafood receipt"})
            assert app_res.status_code == 200
            assert app_res.json()["approvalStatus"] == "APPROVED"
            assert app_res.json()["paymentStatus"] == "UNPAID"  # approval != paid!
            assert any(a["thresholdPct"] == 75 for a in app_res.json()["triggeredBudgetAlerts"])

            util_after = (await cli.get(f"/api/v1/finance/budgets/utilization?period_key={ym}", headers=mgr_hdrs)).json()
            assert util_after["items"][0]["approvedAmount"] == 800.0
            assert util_after["items"][0]["remainingAmount"] == 200.0

            # --- E3: Cash Register, Open Shift, Cash Movements, Idempotency & Reconciliation (Shortage & Overage) ---
            reg_r = await cli.post("/api/v1/finance/cash-registers", headers=mgr_hdrs, json={"code": "REC-1", "name": "Front Desk Register", "department": "Reception"})
            assert reg_r.status_code == 201
            reg_id = reg_r.json()["id"]

            sh_r = await cli.post(f"/api/v1/finance/cash-registers/{reg_id}/shifts", headers=mgr_hdrs, json={"openingBalance": 100.0})
            assert sh_r.status_code == 201
            sh_id = sh_r.json()["id"]

            # Record cash sale (+50) & cash out (-20) with duplicate idempotency protection
            m1 = await cli.post(f"/api/v1/finance/cash-shifts/{sh_id}/cash-movements", headers={**mgr_hdrs, "Idempotency-Key": "cmov-1"}, json={"direction": "IN", "movementType": "cash_sale", "amount": 50.0, "description": "Walk-in room cash"})
            m1_dup = await cli.post(f"/api/v1/finance/cash-shifts/{sh_id}/cash-movements", headers={**mgr_hdrs, "Idempotency-Key": "cmov-1"}, json={"direction": "IN", "movementType": "cash_sale", "amount": 50.0, "description": "Walk-in room cash"})
            assert m1.status_code == 201 and m1_dup.json().get("idempotent") is True
            assert m1.json()["expectedCash"] == 150.0

            m2 = await cli.post(f"/api/v1/finance/cash-shifts/{sh_id}/cash-movements", headers=mgr_hdrs, json={"direction": "OUT", "movementType": "petty_cash_expense", "amount": 20.0, "description": "Tuk-tuk courier"})
            assert m2.status_code == 201 and m2.json()["expectedCash"] == 130.0

            # Close shift with Shortage (actual 120 vs expected 130 -> -10 SHORTAGE)
            cls = await cli.post(f"/api/v1/finance/cash-shifts/{sh_id}/close", headers=mgr_hdrs, json={"actualCash": 120.0, "closingNotes": "Short by 10"})
            assert cls.status_code == 200 and cls.json()["variance"] == -10.0 and cls.json()["reconciliationStatus"] == "SHORTAGE"
            # Closed shift refuses direct movements (409)
            assert (await cli.post(f"/api/v1/finance/cash-shifts/{sh_id}/cash-movements", headers=mgr_hdrs, json={"direction": "OUT", "movementType": "cash_withdrawal", "amount": 5.0, "description": "Late"})).status_code == 409

            # Manager audited review
            rec_r = await cli.post(f"/api/v1/finance/cash-shifts/{sh_id}/reconcile", headers=mgr_hdrs, json={"actionType": "manager_review", "reason": "Cashier acknowledged 10 shortage"})
            assert rec_r.status_code == 200 and rec_r.json()["reconciliationStatus"] == "REVIEWED"

            # Pay the approved expense idempotently
            pay_r1 = await cli.post(f"/api/v1/finance/expenses/{exp1['id']}/payments", headers={**mgr_hdrs, "Idempotency-Key": "pay-1"}, json={"amount": 800.0, "paymentMethod": "Bank Transfer", "referenceNo": "FT-8821"})
            pay_r2 = await cli.post(f"/api/v1/finance/expenses/{exp1['id']}/payments", headers={**mgr_hdrs, "Idempotency-Key": "pay-1"}, json={"amount": 800.0, "paymentMethod": "Bank Transfer", "referenceNo": "FT-8821"})
            assert pay_r1.status_code == 200 and pay_r1.json()["paymentStatus"] == "PAID" and pay_r2.json().get("idempotent") is True

            # --- E5: Suppliers, PO Lifecycle, Partial & Multiple GRNs -> Accepted-Only Stock Update ---
            sup_r = await cli.post("/api/v1/finance/suppliers", headers=mgr_hdrs, json={"name": "Jaffna Agro Farms", "category": "Food", "taxNumber": "VAT-9910", "accountingCode": "2010-SUP"})
            assert sup_r.status_code == 201
            sup_id = sup_r.json()["id"]

            ing_r = await cli.post("/api/v1/fnb/ingredients", headers=owner_hdrs, json={"ingredientName": "Rice Samba", "unit": "kg", "currentStock": 5.0, "minParLevel": 3.0, "lastUnitCost": 4.0})
            ing_id = ing_r.json()["id"]

            po_r = await cli.post(
                "/api/v1/finance/purchase-orders",
                headers=mgr_hdrs,
                json={"supplierId": sup_id, "destinationLocation": "Main Kitchen", "submitImmediately": True, "items": [{"inventoryItemId": ing_id, "itemName": "Rice Samba", "unit": "kg", "quantity": 20, "unitPrice": 4.0}]},
            )
            assert po_r.status_code == 201 and po_r.json()["status"] == "PENDING_APPROVAL"
            po_id = po_r.json()["id"]
            assert (await cli.post(f"/api/v1/finance/purchase-orders/{po_id}/approve", headers=mgr_hdrs, json={})).status_code == 200
            # Cannot edit approved PO directly (409)
            assert (await cli.patch(f"/api/v1/finance/purchase-orders/{po_id}", headers=mgr_hdrs, json={"notes": "Tamper"})).status_code == 409

            # Partial GRN #1: 12 received, 10 accepted (+10 kg), 2 rejected (0 stock added for rejected!)
            grn1 = await cli.post(
                f"/api/v1/finance/purchase-orders/{po_id}/receive",
                headers={**owner_hdrs, "Idempotency-Key": "grn-1"},
                json={"deliveryNoteNo": "DN-01", "items": [{"inventoryItemId": ing_id, "receivedQty": 12, "acceptedQty": 10, "rejectedQty": 2}]},
            )
            grn1_dup = await cli.post(
                f"/api/v1/finance/purchase-orders/{po_id}/receive",
                headers={**owner_hdrs, "Idempotency-Key": "grn-1"},
                json={"deliveryNoteNo": "DN-01", "items": [{"inventoryItemId": ing_id, "receivedQty": 12, "acceptedQty": 10, "rejectedQty": 2}]},
            )
            assert grn1.status_code == 201 and grn1.json()["poStatus"] == "PARTIALLY_RECEIVED"
            assert grn1_dup.json().get("idempotent") is True
            rice = next(i for i in state.inventory_items if i["id"] == ing_id)
            assert float(rice["current_stock"]) == pytest.approx(15.0, abs=0.001)  # 5 + 10 (not +12!)

            # Multiple delivery GRN #2 on same PO: remaining 8 received & accepted
            grn2 = await cli.post(
                f"/api/v1/finance/purchase-orders/{po_id}/receive",
                headers={**owner_hdrs, "Idempotency-Key": "grn-2"},
                json={"deliveryNoteNo": "DN-02", "items": [{"inventoryItemId": ing_id, "receivedQty": 8, "acceptedQty": 8}]},
            )
            assert grn2.status_code == 201 and grn2.json()["poStatus"] == "RECEIVED"
            assert float(rice["current_stock"]) == pytest.approx(23.0, abs=0.001)  # 15 + 8

            sup_det = await cli.get(f"/api/v1/finance/suppliers/{sup_id}", headers=mgr_hdrs)
            assert sup_det.status_code == 200 and len(sup_det.json()["purchaseOrders"]) == 1 and len(sup_det.json()["goodsReceived"]) == 2

            # --- E4: Income & Expense Overview (Taxes Excluded, No Double Counting) ---
            state.fnb["orders"].append({"id": str(uuid4()), "organization_id": state.properties[0]["organization_id"], "property_id": state.properties[0]["id"], "outlet_id": None, "order_number": "FNB-91", "order_type": "room_service", "order_status": "COMPLETED", "subtotal": Decimal("20.00"), "modifier_total": Decimal("0"), "discount_total": Decimal("0"), "tax_total": Decimal("2.00"), "service_charge_total": Decimal("0"), "refunded_amount": Decimal("0"), "created_at": datetime.now(timezone.utc)})
            rep = await cli.get(f"/api/v1/finance/reports/income-expenses?date_from={date.today().isoformat()}&date_to={date.today().isoformat()}", headers=mgr_hdrs)
            assert rep.status_code == 200
            rep_j = rep.json()
            assert rep_j["netRecordedIncome"] == 320.0  # 300 Room Net + 20 F&B Net
            assert rep_j["taxesCollectedSeparately"] == 32.0  # 30 Room Tax + 2 F&B Tax (excluded!)
            assert rep_j["recordedExpenses"] == 800.0  # Rejected expense excluded!
            assert rep_j["operatingResult"] == -480.0

            # --- Part 8: CSV & XLSX Exports + Tenant & RBAC Security ---
            assert (await cli.post("/api/v1/finance/exports", headers=staff_hdrs, json={"exportType": "expenses", "exportFormat": "csv"})).status_code == 403
            ex_csv = await cli.post("/api/v1/finance/exports", headers=mgr_hdrs, json={"exportType": "expenses", "exportFormat": "csv"})
            ex_xlsx = await cli.post("/api/v1/finance/exports", headers=mgr_hdrs, json={"exportType": "expenses", "exportFormat": "xlsx"})
            assert ex_csv.status_code == 201 and ex_xlsx.status_code == 201

            dl_csv = await cli.get(ex_csv.json()["downloadUrl"], headers=mgr_hdrs)
            assert dl_csv.status_code == 200 and "Fresh Seafood Delivery" in dl_csv.text
            dl_xlsx = await cli.get(ex_xlsx.json()["downloadUrl"], headers=mgr_hdrs)
            assert dl_xlsx.status_code == 200
            wb = load_workbook(io.BytesIO(dl_xlsx.content))
            assert "Expenses" in wb.sheetnames and "Category Breakdown" in wb.sheetnames
            # Cross-tenant export download blocked
            assert (await cli.get(ex_csv.json()["downloadUrl"], headers=other_org_hdrs)).status_code == 404

    asyncio.run(_run())
