"""VORWIK Finance & Accounts Router Part 1: E1 Daily Expense Management, Receipt Attachments & E2 Approvals/Budgets."""

from __future__ import annotations

import json
import re
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, Response, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.database import get_db_session, set_tenant_rls_context
from vorvik_shared.finance_domain import (
    DEFAULT_EXPENSE_CATEGORIES,
    EXPENSE_PAYMENT_METHODS,
    check_expense_self_approval,
    compute_budget_utilization,
    d2,
    validate_expense_transition,
)
from vorvik_shared.media_storage import (
    decode_and_validate_receipt_payload,
    load_accommodation_image,
    sign_finance_attachment_access,
    store_finance_attachment,
    verify_finance_attachment_signature,
)
from vorvik_shared.phase7_schema import ensure_phase7_schema
from vorvik_shared.phase10_schema import ensure_phase10_schema
from vorvik_shared.phase28_fnb_schema import ensure_phase28_fnb_schema
from vorvik_shared.phase29_finance_schema import ensure_phase29_finance_schema
from vorvik_shared.security import TenantContext, require_auth, require_permission

from fnb_foundation import client_ip, dispatch_fnb_expo_push, emit_fnb_event, resolve_fnb_property

router = APIRouter(tags=["finance-expenses-budgets"])


# ---------------------------------------------------------------------------
# Pydantic Schemas
# ---------------------------------------------------------------------------
class FinanceSettingsUpdateRequest(BaseModel):
    propertyId: str | None = None
    allowSelfExpenseApproval: bool | None = None
    selfApprovalMaxAmount: float | None = Field(default=None, ge=0)
    smallExpenseThreshold: float | None = Field(default=None, ge=0)
    highValueThreshold: float | None = Field(default=None, ge=0)
    budgetWarnThresholds: list[int] | None = None
    allowPoOverDelivery: bool | None = None


class ExpenseCategoryCreateRequest(BaseModel):
    propertyId: str | None = None
    code: str = Field(default="", max_length=32)
    name: str = Field(min_length=2, max_length=80)
    department: str = Field(default="General", max_length=64)
    description: str = Field(default="", max_length=240)


class ExpenseCategoryUpdateRequest(BaseModel):
    name: str | None = Field(default=None, min_length=2, max_length=80)
    department: str | None = Field(default=None, max_length=64)
    description: str | None = Field(default=None, max_length=240)
    isActive: bool | None = None


class FinanceExpenseCreateRequest(BaseModel):
    propertyId: str | None = None
    title: str = Field(min_length=2, max_length=180)
    description: str = Field(default="", max_length=1000)
    category: str = Field(min_length=2, max_length=80)
    department: str = Field(default="General", max_length=64)
    outletId: str | None = None
    expenseDate: date | None = None
    dueDate: date | None = None
    amount: float = Field(gt=0)
    currency: str | None = Field(default=None, max_length=8)
    supplierId: str | None = None
    vendor: str = Field(default="", max_length=160)
    supplierInvoiceNo: str = Field(default="", max_length=120)
    paymentMethod: str = Field(default="Cash", max_length=48)
    registerId: str | None = None
    internalNotes: str = Field(default="", max_length=500)
    submitImmediately: bool = True
    idempotencyKey: str | None = Field(default=None, max_length=160)


class FinanceExpenseUpdateRequest(BaseModel):
    title: str | None = Field(default=None, min_length=2, max_length=180)
    description: str | None = Field(default=None, max_length=1000)
    category: str | None = Field(default=None, min_length=2, max_length=80)
    department: str | None = Field(default=None, max_length=64)
    outletId: str | None = None
    expenseDate: date | None = None
    dueDate: date | None = None
    amount: float | None = Field(default=None, gt=0)
    supplierId: str | None = None
    vendor: str | None = Field(default=None, max_length=160)
    supplierInvoiceNo: str | None = Field(default=None, max_length=120)
    paymentMethod: str | None = Field(default=None, max_length=48)
    internalNotes: str | None = Field(default=None, max_length=500)


class ExpenseDecisionRequest(BaseModel):
    comment: str = Field(default="", max_length=400)
    reason: str = Field(default="", max_length=300)


class ExpensePaymentCreateRequest(BaseModel):
    amount: float = Field(gt=0)
    paymentMethod: str = Field(default="Bank Transfer", max_length=48)
    referenceNo: str = Field(default="", max_length=120)
    registerId: str | None = None
    shiftId: str | None = None
    notes: str = Field(default="", max_length=240)
    idempotencyKey: str | None = Field(default=None, max_length=160)


class ExpenseAttachmentUploadRequest(BaseModel):
    fileName: str = Field(default="receipt.jpg", max_length=180)
    mimeType: str | None = Field(default=None, max_length=64)
    dataUri: str = Field(min_length=16)


class BudgetUpsertRequest(BaseModel):
    propertyId: str | None = None
    category: str = Field(min_length=2, max_length=80)
    department: str = Field(default="", max_length=64)
    budgetYear: int = Field(ge=2020, le=2100)
    budgetMonth: int = Field(ge=1, le=12)
    budgetAmount: float = Field(ge=0)
    currency: str | None = Field(default=None, max_length=8)
    warnThresholds: list[int] = Field(default=[75, 90, 100])


class BudgetPatchRequest(BaseModel):
    budgetAmount: float | None = Field(default=None, ge=0)
    warnThresholds: list[int] | None = None
    isActive: bool | None = None


# ---------------------------------------------------------------------------
# Internal Helpers
# ---------------------------------------------------------------------------
async def ensure_finance_schemas(session: AsyncSession) -> None:
    await ensure_phase7_schema(session)
    await ensure_phase10_schema(session)
    await ensure_phase28_fnb_schema(session)
    await ensure_phase29_finance_schema(session)


async def _ensure_default_categories(session: AsyncSession, org_id: str, prop_id: str, actor_email: str) -> None:
    cnt = (
        await session.execute(
            text("SELECT COUNT(*) FROM bil.expense_categories WHERE organization_id = :org AND property_id = :pid"),
            {"org": org_id, "pid": prop_id},
        )
    ).scalar() or 0
    if int(cnt) > 0:
        return
    for cat in DEFAULT_EXPENSE_CATEGORIES:
        await session.execute(
            text(
                "INSERT INTO bil.expense_categories (id, organization_id, property_id, code, name, department, created_by) "
                "VALUES (:id, :org, :pid, :cd, :nm, :dept, :by) ON CONFLICT (property_id, name) DO NOTHING"
            ),
            {
                "id": str(uuid4()),
                "org": org_id,
                "pid": prop_id,
                "cd": cat["code"],
                "nm": cat["name"],
                "dept": cat["department"],
                "by": actor_email or "system",
            },
        )


async def _get_or_init_settings(session: AsyncSession, org_id: str, prop_id: str) -> dict[str, Any]:
    row = (
        await session.execute(
            text("SELECT * FROM bil.finance_settings WHERE property_id = :pid AND organization_id = :org"),
            {"pid": prop_id, "org": org_id},
        )
    ).mappings().first()
    if row:
        return dict(row)
    await session.execute(
        text(
            "INSERT INTO bil.finance_settings (property_id, organization_id) VALUES (:pid, :org) "
            "ON CONFLICT (property_id) DO NOTHING"
        ),
        {"pid": prop_id, "org": org_id},
    )
    row = (
        await session.execute(
            text("SELECT * FROM bil.finance_settings WHERE property_id = :pid AND organization_id = :org"),
            {"pid": prop_id, "org": org_id},
        )
    ).mappings().first()
    return dict(row) if row else {
        "property_id": prop_id,
        "organization_id": org_id,
        "allow_self_expense_approval": False,
        "self_approval_max_amount": Decimal("0.00"),
        "small_expense_threshold": Decimal("100.00"),
        "high_value_threshold": Decimal("1000.00"),
        "budget_warn_thresholds": [75, 90, 100],
        "allow_po_over_delivery": False,
    }


def _can_view_all_expenses(ctx: TenantContext) -> bool:
    return (
        ctx.has_permission("finance:read")
        or ctx.has_permission("finance:expenses:approve")
        or ctx.has_permission("finance:expenses:pay")
        or ctx.has_permission("audit:read")
    )


async def _evaluate_and_record_budget_alerts(
    session: AsyncSession,
    *,
    org_id: str,
    prop_id: str,
    category: str,
    department: str,
    period_key: str,
) -> list[dict[str, Any]]:
    """Recompute utilization for matching active monthly budgets and emit threshold alerts idempotently."""
    budgets = (
        await session.execute(
            text(
                "SELECT * FROM bil.expense_budgets "
                "WHERE organization_id = :org AND property_id = :pid AND period_key = :pk "
                "  AND category = :cat AND is_active = TRUE AND (department = '' OR department = :dept)"
            ),
            {"org": org_id, "pid": prop_id, "pk": period_key, "cat": category, "dept": department or ""},
        )
    ).mappings().all()

    alerts_triggered: list[dict[str, Any]] = []
    for b in budgets:
        dept_filter = " AND department = :bdept" if (b["department"] or "") else ""
        b_params: dict[str, Any] = {
            "org": org_id,
            "pid": prop_id,
            "cat": b["category"],
            "pk": period_key,
            "bdept": b["department"],
        }
        agg = (
            await session.execute(
                text(
                    f"""
                    SELECT
                        COALESCE(SUM(amount) FILTER (WHERE COALESCE(approval_status, 'APPROVED') = 'APPROVED'), 0) AS app_amt,
                        COALESCE(SUM(amount) FILTER (WHERE COALESCE(approval_status, 'APPROVED') IN ('PENDING_APPROVAL', 'CLARIFICATION_REQUESTED')), 0) AS pend_amt
                    FROM bil.expenses
                    WHERE organization_id = :org AND property_id = :pid AND category = :cat AND bill_month = :pk {dept_filter}
                    """
                ),
                b_params,
            )
        ).mappings().first()

        thresholds = tuple(int(x) for x in (b.get("warn_thresholds") or [75, 90, 100]))
        util = compute_budget_utilization(
            budget_amount=Decimal(str(b["budget_amount"])),
            approved_amount=Decimal(str(agg["app_amt"] if agg else 0)),
            pending_amount=Decimal(str(agg["pend_amt"] if agg else 0)),
            warn_thresholds=thresholds,
        )
        for thr in util["crossedThresholds"]:
            aid = str(uuid4())
            scope = f"{b['category']}" + (f" ({b['department']})" if b["department"] else "")
            msg = (
                f"Budget alert {thr}% reached for {scope} in {period_key}: "
                f"{b['currency']} {util['approvedAmount']:,.2f} / {util['budgetAmount']:,.2f} ({util['utilizationPct']}%)"
            )
            ins = (
                await session.execute(
                    text(
                        """
                        INSERT INTO bil.budget_alerts (
                            id, organization_id, property_id, budget_id, period_key,
                            threshold_pct, approved_spent, budget_amount, utilization_pct, message
                        )
                        VALUES (:id, :org, :pid, :bid, :pk, :thr, :app, :bud, :pct, :msg)
                        ON CONFLICT (budget_id, threshold_pct) DO NOTHING
                        RETURNING id
                        """
                    ),
                    {
                        "id": aid,
                        "org": org_id,
                        "pid": prop_id,
                        "bid": str(b["id"]),
                        "pk": period_key,
                        "thr": int(thr),
                        "app": d2(util["approvedAmount"]),
                        "bud": d2(util["budgetAmount"]),
                        "pct": Decimal(str(util["utilizationPct"])),
                        "msg": msg[:300],
                    },
                )
            ).first()
            if ins:
                alerts_triggered.append({"id": aid, "thresholdPct": thr, "message": msg, "utilizationPct": util["utilizationPct"]})
                await emit_fnb_event(
                    session,
                    org_id=org_id,
                    prop_id=prop_id,
                    event_type="finance.budget_alert",
                    payload={"budgetId": str(b["id"]), "category": b["category"], "thresholdPct": thr, "message": msg},
                )
    return alerts_triggered


async def _serialize_expense(session: AsyncSession, org_id: str, exp_row: dict[str, Any]) -> dict[str, Any]:
    eid = str(exp_row["id"])
    prop_id = str(exp_row["property_id"])
    atts = (
        await session.execute(
            text("SELECT * FROM bil.expense_attachments WHERE organization_id = :org AND expense_id = :eid ORDER BY created_at DESC"),
            {"org": org_id, "eid": eid},
        )
    ).mappings().all()
    apprs = (
        await session.execute(
            text("SELECT * FROM bil.expense_approvals WHERE organization_id = :org AND expense_id = :eid ORDER BY created_at ASC"),
            {"org": org_id, "eid": eid},
        )
    ).mappings().all()
    pays = (
        await session.execute(
            text("SELECT * FROM bil.expense_payments WHERE organization_id = :org AND expense_id = :eid ORDER BY paid_at ASC"),
            {"org": org_id, "eid": eid},
        )
    ).mappings().all()

    amt = float(exp_row["amount"] or 0)
    paid_amt = float(exp_row.get("paid_amount") or 0)
    # Backward compatibility with legacy bil.expenses status='Paid'
    legacy_st = (exp_row.get("status") or "Unpaid").strip()
    pay_st = exp_row.get("payment_status") or ("PAID" if legacy_st.lower() == "paid" else "UNPAID")
    app_st = exp_row.get("approval_status") or "APPROVED"
    if legacy_st.lower() == "paid" and paid_amt == 0 and amt > 0:
        paid_amt = amt

    return {
        "id": eid,
        "code": exp_row["code"],
        "title": exp_row.get("title") or exp_row.get("description") or exp_row["category"],
        "description": exp_row.get("description") or "",
        "category": exp_row["category"],
        "department": exp_row.get("department") or "General",
        "outletId": str(exp_row["outlet_id"]) if exp_row.get("outlet_id") else None,
        "expenseDate": exp_row["bill_date"].isoformat() if exp_row.get("bill_date") else "",
        "billMonth": exp_row["bill_month"],
        "dueDate": exp_row["due_date"].isoformat() if exp_row.get("due_date") else None,
        "amount": round(amt, 2),
        "paidAmount": round(paid_amt, 2),
        "balanceDue": round(max(0.0, amt - paid_amt), 2),
        "currency": exp_row.get("currency") or "USD",
        "supplierId": str(exp_row["supplier_id"]) if exp_row.get("supplier_id") else None,
        "vendor": exp_row.get("vendor") or "",
        "supplierInvoiceNo": exp_row.get("supplier_invoice_no") or "",
        "paymentMethod": exp_row.get("payment_method") or "",
        "referenceNo": exp_row.get("reference_no") or "",
        "registerId": str(exp_row["register_id"]) if exp_row.get("register_id") else None,
        "approvalStatus": app_st,
        "paymentStatus": pay_st,
        "submittedBy": exp_row.get("submitted_by") or exp_row.get("recorded_by") or "",
        "submittedAt": exp_row["submitted_at"].isoformat() if exp_row.get("submitted_at") else (exp_row["created_at"].isoformat() if exp_row.get("created_at") else None),
        "approvedBy": exp_row.get("approved_by") or "",
        "approvedAt": exp_row["approved_at"].isoformat() if exp_row.get("approved_at") else None,
        "rejectedBy": exp_row.get("rejected_by") or "",
        "rejectedAt": exp_row["rejected_at"].isoformat() if exp_row.get("rejected_at") else None,
        "rejectionReason": exp_row.get("rejection_reason") or "",
        "clarificationNotes": exp_row.get("clarification_notes") or "",
        "internalNotes": exp_row.get("internal_notes") or "",
        "createdAt": exp_row["created_at"].isoformat() if exp_row.get("created_at") else None,
        "attachments": [
            {
                "id": str(a["id"]),
                "fileName": a["file_name"],
                "mimeType": a["mime_type"],
                "fileSizeBytes": int(a["file_size_bytes"] or 0),
                "url": sign_finance_attachment_access(str(a["id"]), org_id, prop_id, "expenses"),
                "uploadedBy": a["uploaded_by"],
                "createdAt": a["created_at"].isoformat() if a.get("created_at") else None,
            }
            for a in atts
        ],
        "approvalHistory": [
            {
                "id": str(h["id"]),
                "previousStatus": h["previous_status"],
                "newStatus": h["new_status"],
                "action": h["action"],
                "actorEmail": h["actor_email"],
                "actorRole": h["actor_role"],
                "comment": h["comment"],
                "policyException": bool(h.get("policy_exception", False)),
                "createdAt": h["created_at"].isoformat() if h.get("created_at") else None,
            }
            for h in apprs
        ],
        "payments": [
            {
                "id": str(p["id"]),
                "paymentCode": p["payment_code"],
                "amount": float(p["amount"]),
                "paymentMethod": p["payment_method"],
                "referenceNo": p["reference_no"],
                "paidBy": p["paid_by"],
                "paidAt": p["paid_at"].isoformat() if p.get("paid_at") else None,
            }
            for p in pays
        ],
    }


# ---------------------------------------------------------------------------
# Governance Settings & Expense Categories
# ---------------------------------------------------------------------------
@router.get("/api/v1/finance/settings")
async def get_finance_settings(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("finance:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    s = await _get_or_init_settings(session, str(ctx.organization_id), str(prop["id"]))
    await session.commit()
    return {
        "propertyId": str(prop["id"]),
        "currency": prop["currency_code"] or "USD",
        "allowSelfExpenseApproval": bool(s.get("allow_self_expense_approval", False)),
        "selfApprovalMaxAmount": float(s.get("self_approval_max_amount") or 0),
        "smallExpenseThreshold": float(s.get("small_expense_threshold") or 100),
        "highValueThreshold": float(s.get("high_value_threshold") or 1000),
        "budgetWarnThresholds": list(s.get("budget_warn_thresholds") or [75, 90, 100]),
        "allowPoOverDelivery": bool(s.get("allow_po_over_delivery", False)),
    }


@router.patch("/api/v1/finance/settings")
async def update_finance_settings(
    body: FinanceSettingsUpdateRequest,
    ctx: TenantContext = Depends(require_permission("finance:settings:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, body.propertyId)
    org_id, prop_id = str(ctx.organization_id), str(prop["id"])
    cur = await _get_or_init_settings(session, org_id, prop_id)

    await session.execute(
        text(
            """
            UPDATE bil.finance_settings
            SET allow_self_expense_approval = :self_app,
                self_approval_max_amount = :self_max,
                small_expense_threshold = :sm_t,
                high_value_threshold = :hv_t,
                budget_warn_thresholds = CAST(:bwt AS jsonb),
                allow_po_over_delivery = :over_d,
                updated_by = :by,
                updated_at = NOW()
            WHERE property_id = :pid AND organization_id = :org
            """
        ),
        {
            "pid": prop_id,
            "org": org_id,
            "self_app": body.allowSelfExpenseApproval if body.allowSelfExpenseApproval is not None else cur["allow_self_expense_approval"],
            "self_max": d2(body.selfApprovalMaxAmount) if body.selfApprovalMaxAmount is not None else cur["self_approval_max_amount"],
            "sm_t": d2(body.smallExpenseThreshold) if body.smallExpenseThreshold is not None else cur["small_expense_threshold"],
            "hv_t": d2(body.highValueThreshold) if body.highValueThreshold is not None else cur["high_value_threshold"],
            "bwt": json.dumps(body.budgetWarnThresholds if body.budgetWarnThresholds is not None else cur["budget_warn_thresholds"]),
            "over_d": body.allowPoOverDelivery if body.allowPoOverDelivery is not None else cur["allow_po_over_delivery"],
            "by": ctx.email,
        },
    )
    await session.commit()
    return await get_finance_settings(property_id=prop_id, ctx=ctx, session=session)


@router.get("/api/v1/finance/expense-categories")
async def list_expense_categories(
    property_id: str | None = Query(default=None),
    include_inactive: bool = Query(default=False),
    ctx: TenantContext = Depends(require_permission("finance:expenses:submit")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    org_id, prop_id = str(ctx.organization_id), str(prop["id"])
    await _ensure_default_categories(session, org_id, prop_id, ctx.email)

    active_clause = "" if include_inactive else " AND is_active = TRUE"
    rows = (
        await session.execute(
            text(f"SELECT * FROM bil.expense_categories WHERE organization_id = :org AND property_id = :pid {active_clause} ORDER BY name ASC"),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()
    await session.commit()
    return [
        {
            "id": str(r["id"]),
            "code": r["code"],
            "name": r["name"],
            "department": r["department"],
            "description": r["description"],
            "isActive": bool(r["is_active"]),
        }
        for r in rows
    ]


@router.post("/api/v1/finance/expense-categories", status_code=status.HTTP_201_CREATED)
async def create_expense_category(
    body: ExpenseCategoryCreateRequest,
    ctx: TenantContext = Depends(require_permission("finance:budgets:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, body.propertyId)
    org_id, prop_id = str(ctx.organization_id), str(prop["id"])
    cid = str(uuid4())
    code = (body.code.strip().upper() or re.sub(r"[^A-Z0-9]+", "_", body.name.strip().upper()))[:32]
    try:
        await session.execute(
            text(
                "INSERT INTO bil.expense_categories (id, organization_id, property_id, code, name, department, description, created_by) "
                "VALUES (:id, :org, :pid, :cd, :nm, :dept, :desc, :by)"
            ),
            {
                "id": cid,
                "org": org_id,
                "pid": prop_id,
                "cd": code,
                "nm": body.name.strip(),
                "dept": body.department.strip() or "General",
                "desc": body.description.strip(),
                "by": ctx.email,
            },
        )
        await session.commit()
    except Exception as exc:
        await session.rollback()
        raise HTTPException(status_code=409, detail="Expense category already exists for this property") from exc
    return {"id": cid, "code": code, "name": body.name.strip(), "department": body.department.strip() or "General", "isActive": True}


@router.patch("/api/v1/finance/expense-categories/{category_id}")
async def update_expense_category(
    category_id: str,
    body: ExpenseCategoryUpdateRequest,
    ctx: TenantContext = Depends(require_permission("finance:budgets:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    row = (
        await session.execute(
            text("SELECT * FROM bil.expense_categories WHERE id = :id AND organization_id = :org"),
            {"id": category_id, "org": org_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Expense category not found")
    ctx.assert_tenant_scope(org_id, str(row["property_id"]))
    await session.execute(
        text(
            "UPDATE bil.expense_categories SET name = :nm, department = :dept, description = :desc, "
            "is_active = :act, updated_at = NOW() WHERE id = :id"
        ),
        {
            "id": category_id,
            "nm": body.name.strip() if body.name is not None else row["name"],
            "dept": body.department.strip() if body.department is not None else row["department"],
            "desc": body.description.strip() if body.description is not None else row["description"],
            "act": body.isActive if body.isActive is not None else row["is_active"],
        },
    )
    await session.commit()
    return {"id": category_id, "status": "updated"}


# ---------------------------------------------------------------------------
# E1: Expenses CRUD, Filtering & Lifecycle
# ---------------------------------------------------------------------------
@router.get("/api/v1/finance/expenses")
async def list_finance_expenses(
    property_id: str | None = Query(default=None),
    month: str | None = Query(default=None),
    date_from: date | None = Query(default=None),
    date_to: date | None = Query(default=None),
    category: str | None = Query(default=None),
    department: str | None = Query(default=None),
    supplier_id: str | None = Query(default=None),
    submitted_by: str | None = Query(default=None),
    payment_method: str | None = Query(default=None),
    approval_status: str | None = Query(default=None),
    payment_status: str | None = Query(default=None),
    min_amount: float | None = Query(default=None),
    max_amount: float | None = Query(default=None),
    q: str | None = Query(default=None),
    mine_only: bool = Query(default=False),
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    ctx: TenantContext = Depends(require_permission("finance:expenses:submit")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    org_id, prop_id = str(ctx.organization_id), str(prop["id"])
    curr = prop["currency_code"] or "USD"

    clauses = ["e.organization_id = :org", "e.property_id = :pid"]
    params: dict[str, Any] = {"org": org_id, "pid": prop_id, "lim": limit, "off": offset}

    # Regular staff without finance:read can ONLY view their own submitted expenses
    if mine_only or not _can_view_all_expenses(ctx):
        clauses.append("LOWER(COALESCE(NULLIF(e.submitted_by, ''), e.recorded_by)) = :me")
        params["me"] = ctx.email.lower()
    elif submitted_by:
        clauses.append("LOWER(COALESCE(NULLIF(e.submitted_by, ''), e.recorded_by)) = :sub_by")
        params["sub_by"] = submitted_by.strip().lower()

    if month:
        clauses.append("e.bill_month = :bm")
        params["bm"] = month.strip()
    if date_from:
        clauses.append("e.bill_date >= :dfrom")
        params["dfrom"] = date_from
    if date_to:
        clauses.append("e.bill_date <= :dto")
        params["dto"] = date_to
    if category and category != "All":
        clauses.append("e.category = :cat")
        params["cat"] = category.strip()
    if department and department != "All":
        clauses.append("e.department = :dept")
        params["dept"] = department.strip()
    if supplier_id:
        clauses.append("CAST(e.supplier_id AS text) = :sid")
        params["sid"] = supplier_id
    if payment_method and payment_method != "All":
        clauses.append("e.payment_method = :pm")
        params["pm"] = payment_method.strip()
    if approval_status and approval_status != "All":
        clauses.append("COALESCE(e.approval_status, 'APPROVED') = :ast")
        params["ast"] = approval_status.strip().upper()
    if payment_status and payment_status != "All":
        clauses.append("COALESCE(e.payment_status, 'UNPAID') = :pst")
        params["pst"] = payment_status.strip().upper()
    if min_amount is not None:
        clauses.append("e.amount >= :mina")
        params["mina"] = Decimal(str(min_amount))
    if max_amount is not None:
        clauses.append("e.amount <= :maxa")
        params["maxa"] = Decimal(str(max_amount))
    if q and q.strip():
        clauses.append("(LOWER(e.code) LIKE :q OR LOWER(e.title) LIKE :q OR LOWER(e.description) LIKE :q OR LOWER(e.vendor) LIKE :q OR LOWER(e.supplier_invoice_no) LIKE :q)")
        params["q"] = f"%{q.strip().lower()}%"

    rows = (
        await session.execute(
            text(
                f"""
                SELECT e.* FROM bil.expenses e
                WHERE {' AND '.join(clauses)}
                ORDER BY e.bill_date DESC, e.created_at DESC
                LIMIT :lim OFFSET :off
                """
            ),
            params,
        )
    ).mappings().all()

    cur_ym = date.today().strftime("%Y-%m")
    # Compute property KPI summary respecting caller visibility
    vis_clause = "AND LOWER(COALESCE(NULLIF(submitted_by, ''), recorded_by)) = :me" if (mine_only or not _can_view_all_expenses(ctx)) else ""
    sum_row = (
        await session.execute(
            text(
                f"""
                SELECT
                    COALESCE(SUM(amount) FILTER (WHERE COALESCE(approval_status, 'APPROVED') NOT IN ('REJECTED','CANCELLED')), 0) AS total_exp,
                    COUNT(*) FILTER (WHERE COALESCE(approval_status, 'APPROVED') IN ('PENDING_APPROVAL','CLARIFICATION_REQUESTED')) AS pend_cnt,
                    COALESCE(SUM(amount) FILTER (WHERE COALESCE(approval_status, 'APPROVED') IN ('PENDING_APPROVAL','CLARIFICATION_REQUESTED')), 0) AS pend_amt,
                    COUNT(*) FILTER (WHERE COALESCE(approval_status, 'APPROVED') = 'APPROVED' AND COALESCE(payment_status, 'UNPAID') <> 'PAID') AS unp_cnt,
                    COALESCE(SUM(amount - COALESCE(paid_amount, 0)) FILTER (WHERE COALESCE(approval_status, 'APPROVED') = 'APPROVED' AND COALESCE(payment_status, 'UNPAID') <> 'PAID'), 0) AS unp_amt,
                    COALESCE(SUM(COALESCE(paid_amount, 0)) FILTER (WHERE COALESCE(payment_status, 'UNPAID') IN ('PAID','PARTIALLY_PAID')), 0) AS paid_amt,
                    COALESCE(SUM(amount) FILTER (WHERE bill_month = :cym AND COALESCE(approval_status, 'APPROVED') NOT IN ('REJECTED','CANCELLED')), 0) AS month_exp
                FROM bil.expenses
                WHERE organization_id = :org AND property_id = :pid {vis_clause}
                """
            ),
            {"org": org_id, "pid": prop_id, "cym": cur_ym, "me": ctx.email.lower()},
        )
    ).mappings().first()

    items = [await _serialize_expense(session, org_id, dict(r)) for r in rows]
    return {
        "currency": curr,
        "paymentMethods": list(EXPENSE_PAYMENT_METHODS),
        "summary": {
            "totalExpenses": round(float(sum_row["total_exp"] or 0), 2) if sum_row else 0.0,
            "pendingApprovalCount": int(sum_row["pend_cnt"] or 0) if sum_row else 0,
            "pendingApprovalAmount": round(float(sum_row["pend_amt"] or 0), 2) if sum_row else 0.0,
            "approvedUnpaidCount": int(sum_row["unp_cnt"] or 0) if sum_row else 0,
            "approvedUnpaidAmount": round(float(sum_row["unp_amt"] or 0), 2) if sum_row else 0.0,
            "paidAmount": round(float(sum_row["paid_amt"] or 0), 2) if sum_row else 0.0,
            "currentMonthExpenses": round(float(sum_row["month_exp"] or 0), 2) if sum_row else 0.0,
        },
        "items": items,
    }


@router.post("/api/v1/finance/expenses", status_code=status.HTTP_201_CREATED)
async def create_finance_expense(
    body: FinanceExpenseCreateRequest,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ctx: TenantContext = Depends(require_permission("finance:expenses:submit")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, body.propertyId)
    org_id, prop_id = str(ctx.organization_id), str(prop["id"])
    ikey = idempotency_key or body.idempotencyKey
    if ikey:
        dup = (
            await session.execute(
                text("SELECT * FROM bil.expenses WHERE organization_id = :org AND idempotency_key = :ik"),
                {"org": org_id, "ik": ikey},
            )
        ).mappings().first()
        if dup:
            out = await _serialize_expense(session, org_id, dict(dup))
            return {**out, "idempotent": True}

    vendor_name = body.vendor.strip()
    if body.supplierId:
        sup = (
            await session.execute(
                text("SELECT id, name FROM fnb.suppliers WHERE id = :sid AND organization_id = :org AND property_id = :pid"),
                {"sid": body.supplierId, "org": org_id, "pid": prop_id},
            )
        ).mappings().first()
        if not sup:
            raise HTTPException(status_code=404, detail="Selected supplier not found for property")
        if not vendor_name:
            vendor_name = sup["name"]

    exp_date = body.expenseDate or date.today()
    bill_month = exp_date.strftime("%Y-%m")
    amt = d2(body.amount)
    curr = (body.currency or prop["currency_code"] or "USD").strip().upper()[:8]
    seq = (await session.execute(text("SELECT nextval('bil.expense_seq')"))).scalar() or 2001
    code = f"EXP-{bill_month.replace('-', '')}-{seq}"
    exp_id = str(uuid4())
    app_st = "PENDING_APPROVAL" if body.submitImmediately else "DRAFT"
    now = datetime.now(timezone.utc)

    await session.execute(
        text(
            """
            INSERT INTO bil.expenses (
                id, organization_id, property_id, code, title, category, department, outlet_id,
                vendor, description, bill_month, bill_date, due_date, amount, currency,
                supplier_id, supplier_invoice_no, register_id, status, approval_status, payment_status,
                paid_amount, payment_method, internal_notes, submitted_by, submitted_at,
                recorded_by, idempotency_key
            )
            VALUES (
                :id, :org, :pid, :code, :title, :cat, :dept, :oid,
                :ven, :desc, :bm, :bd, :dd, :amt, :cur,
                :sid, :sinv, :rid, 'Unpaid', :ast, 'UNPAID',
                0.00, :pm, :inotes, :sub_by, :sub_at,
                :rec_by, :ikey
            )
            """
        ),
        {
            "id": exp_id,
            "org": org_id,
            "pid": prop_id,
            "code": code,
            "title": body.title.strip(),
            "cat": body.category.strip(),
            "dept": body.department.strip() or "General",
            "oid": body.outletId,
            "ven": vendor_name,
            "desc": body.description.strip(),
            "bm": bill_month,
            "bd": exp_date,
            "dd": body.dueDate,
            "amt": amt,
            "cur": curr,
            "sid": body.supplierId,
            "sinv": body.supplierInvoiceNo.strip(),
            "rid": body.registerId,
            "ast": app_st,
            "pm": body.paymentMethod.strip(),
            "inotes": body.internalNotes.strip(),
            "sub_by": ctx.email,
            "sub_at": now if body.submitImmediately else None,
            "rec_by": ctx.email,
            "ikey": ikey,
        },
    )
    await session.execute(
        text(
            "INSERT INTO bil.expense_approvals (id, organization_id, property_id, expense_id, previous_status, new_status, action, actor_email, actor_role, comment) "
            "VALUES (:id, :org, :pid, :eid, '', :nst, :act, :em, :rl, :cmt)"
        ),
        {
            "id": str(uuid4()),
            "org": org_id,
            "pid": prop_id,
            "eid": exp_id,
            "nst": app_st,
            "act": "submit" if body.submitImmediately else "create_draft",
            "em": ctx.email,
            "rl": ctx.role,
            "cmt": body.title.strip(),
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="finance.expense_created",
        entity_ref=code,
        metadata={"title": body.title.strip(), "category": body.category.strip(), "amount": float(amt), "approvalStatus": app_st},
        ip_address=client_ip(request),
    )
    await session.commit()

    row = (await session.execute(text("SELECT * FROM bil.expenses WHERE id = :id"), {"id": exp_id})).mappings().first()
    return await _serialize_expense(session, org_id, dict(row))


@router.get("/api/v1/finance/expenses/{expense_id}")
async def get_finance_expense_detail(
    expense_id: str,
    ctx: TenantContext = Depends(require_permission("finance:expenses:submit")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    row = (
        await session.execute(
            text("SELECT * FROM bil.expenses WHERE organization_id = :org AND (CAST(id AS text) = :eid OR code = :eid)"),
            {"org": org_id, "eid": expense_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Expense not found")
    ctx.assert_tenant_scope(org_id, str(row["property_id"]))
    submitter = (row.get("submitted_by") or row.get("recorded_by") or "").lower()
    if not _can_view_all_expenses(ctx) and submitter != ctx.email.lower():
        raise HTTPException(status_code=403, detail="You can only view your own submitted expenses")
    return await _serialize_expense(session, org_id, dict(row))


@router.patch("/api/v1/finance/expenses/{expense_id}")
async def update_draft_finance_expense(
    expense_id: str,
    body: FinanceExpenseUpdateRequest,
    ctx: TenantContext = Depends(require_permission("finance:expenses:submit")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    row = (
        await session.execute(
            text("SELECT * FROM bil.expenses WHERE organization_id = :org AND (CAST(id AS text) = :eid OR code = :eid) FOR UPDATE"),
            {"org": org_id, "eid": expense_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Expense not found")
    ctx.assert_tenant_scope(org_id, str(row["property_id"]))

    app_st = (row.get("approval_status") or "APPROVED").upper()
    if app_st not in ("DRAFT", "CLARIFICATION_REQUESTED"):
        raise HTTPException(status_code=409, detail=f"Posted/decided expense ({app_st}) is immutable and cannot be edited directly")
    submitter = (row.get("submitted_by") or row.get("recorded_by") or "").lower()
    if submitter != ctx.email.lower() and not ctx.has_permission("finance:expenses:approve"):
        raise HTTPException(status_code=403, detail="Only the submitter or an approver may edit this draft")

    edate = body.expenseDate or row["bill_date"]
    await session.execute(
        text(
            """
            UPDATE bil.expenses
            SET title = :title, description = :desc, category = :cat, department = :dept,
                outlet_id = :oid, bill_date = :bd, bill_month = :bm, due_date = :dd,
                amount = :amt, supplier_id = :sid, vendor = :ven, supplier_invoice_no = :sinv,
                payment_method = :pm, internal_notes = :inotes, updated_at = NOW()
            WHERE id = :id
            """
        ),
        {
            "id": str(row["id"]),
            "title": body.title.strip() if body.title is not None else row["title"],
            "desc": body.description.strip() if body.description is not None else row["description"],
            "cat": body.category.strip() if body.category is not None else row["category"],
            "dept": body.department.strip() if body.department is not None else row["department"],
            "oid": body.outletId if body.outletId is not None else row["outlet_id"],
            "bd": edate,
            "bm": edate.strftime("%Y-%m"),
            "dd": body.dueDate if body.dueDate is not None else row["due_date"],
            "amt": d2(body.amount) if body.amount is not None else row["amount"],
            "sid": body.supplierId if body.supplierId is not None else row["supplier_id"],
            "ven": body.vendor.strip() if body.vendor is not None else row["vendor"],
            "sinv": body.supplierInvoiceNo.strip() if body.supplierInvoiceNo is not None else row["supplier_invoice_no"],
            "pm": body.paymentMethod.strip() if body.paymentMethod is not None else row["payment_method"],
            "inotes": body.internalNotes.strip() if body.internalNotes is not None else row["internal_notes"],
        },
    )
    await session.commit()
    updated = (await session.execute(text("SELECT * FROM bil.expenses WHERE id = :id"), {"id": str(row["id"])})).mappings().first()
    return await _serialize_expense(session, org_id, dict(updated))


async def _transition_expense_approval(
    session: AsyncSession,
    *,
    ctx: TenantContext,
    request: Request,
    expense_id: str,
    target_status: str,
    action_label: str,
    comment: str,
    reason: str = "",
) -> dict[str, Any]:
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)

    row = (
        await session.execute(
            text("SELECT * FROM bil.expenses WHERE organization_id = :org AND (CAST(id AS text) = :eid OR code = :eid) FOR UPDATE"),
            {"org": org_id, "eid": expense_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Expense not found")
    prop_id = str(row["property_id"])
    ctx.assert_tenant_scope(org_id, prop_id)

    cur_st = (row.get("approval_status") or "DRAFT").upper()
    if target_status == "CANCELLED" and (row.get("payment_status") or "UNPAID") in ("PAID", "PARTIALLY_PAID"):
        raise HTTPException(status_code=409, detail="Cannot cancel an expense that already has recorded payments")

    try:
        new_st = validate_expense_transition(cur_st, target_status)
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc

    policy_exception = False
    if new_st in ("APPROVED", "REJECTED"):
        settings = await _get_or_init_settings(session, org_id, prop_id)
        submitter = row.get("submitted_by") or row.get("recorded_by") or ""
        try:
            policy_exception = check_expense_self_approval(
                submitter_email=submitter,
                approver_email=ctx.email,
                allow_self_approval=bool(settings.get("allow_self_expense_approval", False)),
                high_value_threshold=Decimal(str(settings.get("self_approval_max_amount") or 0)) if settings.get("allow_self_expense_approval") else None,
                amount=Decimal(str(row["amount"])),
            )
        except PermissionError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc

    if new_st == "REJECTED" and len((reason or comment).strip()) < 3:
        raise HTTPException(status_code=422, detail="A rejection reason (minimum 3 characters) is required")

    now = datetime.now(timezone.utc)
    if new_st == "PENDING_APPROVAL":
        await session.execute(
            text("UPDATE bil.expenses SET approval_status = 'PENDING_APPROVAL', submitted_at = COALESCE(submitted_at, NOW()), updated_at = NOW() WHERE id = :id"),
            {"id": str(row["id"])},
        )
    elif new_st == "APPROVED":
        await session.execute(
            text("UPDATE bil.expenses SET approval_status = 'APPROVED', approved_by = :by, approved_at = :ts, updated_at = NOW() WHERE id = :id"),
            {"id": str(row["id"]), "by": ctx.email, "ts": now},
        )
    elif new_st == "REJECTED":
        await session.execute(
            text("UPDATE bil.expenses SET approval_status = 'REJECTED', rejected_by = :by, rejected_at = :ts, rejection_reason = :rsn, updated_at = NOW() WHERE id = :id"),
            {"id": str(row["id"]), "by": ctx.email, "ts": now, "rsn": (reason or comment).strip()},
        )
    elif new_st == "CLARIFICATION_REQUESTED":
        await session.execute(
            text("UPDATE bil.expenses SET approval_status = 'CLARIFICATION_REQUESTED', clarification_notes = :cn, updated_at = NOW() WHERE id = :id"),
            {"id": str(row["id"]), "cn": (comment or reason).strip()},
        )
    elif new_st == "CANCELLED":
        await session.execute(
            text("UPDATE bil.expenses SET approval_status = 'CANCELLED', rejection_reason = :rsn, updated_at = NOW() WHERE id = :id"),
            {"id": str(row["id"]), "rsn": (reason or comment or "Cancelled").strip()},
        )

    await session.execute(
        text(
            "INSERT INTO bil.expense_approvals (id, organization_id, property_id, expense_id, previous_status, new_status, action, actor_email, actor_role, comment, policy_exception) "
            "VALUES (:id, :org, :pid, :eid, :prev, :nst, :act, :em, :rl, :cmt, :pex)"
        ),
        {
            "id": str(uuid4()),
            "org": org_id,
            "pid": prop_id,
            "eid": str(row["id"]),
            "prev": cur_st,
            "nst": new_st,
            "act": action_label,
            "em": ctx.email,
            "rl": ctx.role,
            "cmt": (reason or comment).strip()[:400],
            "pex": policy_exception,
        },
    )

    budget_alerts: list[dict[str, Any]] = []
    if new_st == "APPROVED":
        budget_alerts = await _evaluate_and_record_budget_alerts(
            session,
            org_id=org_id,
            prop_id=prop_id,
            category=row["category"],
            department=row.get("department") or "",
            period_key=row["bill_month"],
        )

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action=f"finance.expense_{action_label}",
        entity_ref=row["code"],
        metadata={"previousStatus": cur_st, "newStatus": new_st, "policyException": policy_exception, "budgetAlerts": budget_alerts},
        reason=(reason or comment).strip()[:300],
        ip_address=client_ip(request),
    )
    await session.commit()

    updated = (await session.execute(text("SELECT * FROM bil.expenses WHERE id = :id"), {"id": str(row["id"])})).mappings().first()
    payload = await _serialize_expense(session, org_id, dict(updated))
    payload["triggeredBudgetAlerts"] = budget_alerts
    return payload


@router.post("/api/v1/finance/expenses/{expense_id}/submit")
async def submit_finance_expense(
    expense_id: str,
    request: Request,
    ctx: TenantContext = Depends(require_permission("finance:expenses:submit")),
    session: AsyncSession = Depends(get_db_session),
):
    return await _transition_expense_approval(
        session, ctx=ctx, request=request, expense_id=expense_id, target_status="PENDING_APPROVAL", action_label="submit", comment="Submitted for approval"
    )


@router.post("/api/v1/finance/expenses/{expense_id}/approve")
async def approve_finance_expense(
    expense_id: str,
    body: ExpenseDecisionRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("finance:expenses:approve")),
    session: AsyncSession = Depends(get_db_session),
):
    res = await _transition_expense_approval(
        session, ctx=ctx, request=request, expense_id=expense_id, target_status="APPROVED", action_label="approve", comment=body.comment, reason=body.reason
    )
    if res.get("triggeredBudgetAlerts"):
        try:
            await dispatch_fnb_expo_push(
                session,
                org_id=str(ctx.organization_id),
                title="VORWIK Budget Threshold Alert",
                body=res["triggeredBudgetAlerts"][0]["message"],
                data={"type": "budget_alert"},
            )
        except Exception:
            pass
    return res


@router.post("/api/v1/finance/expenses/{expense_id}/reject")
async def reject_finance_expense(
    expense_id: str,
    body: ExpenseDecisionRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("finance:expenses:approve")),
    session: AsyncSession = Depends(get_db_session),
):
    return await _transition_expense_approval(
        session, ctx=ctx, request=request, expense_id=expense_id, target_status="REJECTED", action_label="reject", comment=body.comment, reason=body.reason
    )


@router.post("/api/v1/finance/expenses/{expense_id}/clarify")
async def request_expense_clarification(
    expense_id: str,
    body: ExpenseDecisionRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("finance:expenses:approve")),
    session: AsyncSession = Depends(get_db_session),
):
    return await _transition_expense_approval(
        session, ctx=ctx, request=request, expense_id=expense_id, target_status="CLARIFICATION_REQUESTED", action_label="clarify", comment=body.comment or body.reason, reason=body.reason
    )


@router.post("/api/v1/finance/expenses/{expense_id}/cancel")
async def cancel_finance_expense(
    expense_id: str,
    body: ExpenseDecisionRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("finance:expenses:submit")),
    session: AsyncSession = Depends(get_db_session),
):
    return await _transition_expense_approval(
        session, ctx=ctx, request=request, expense_id=expense_id, target_status="CANCELLED", action_label="cancel", comment=body.comment, reason=body.reason
    )


@router.post("/api/v1/finance/expenses/{expense_id}/payments")
async def pay_finance_expense(
    expense_id: str,
    body: ExpensePaymentCreateRequest,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ctx: TenantContext = Depends(require_permission("finance:expenses:pay")),
    session: AsyncSession = Depends(get_db_session),
):
    """Separate payment settlement event after approval. Updates cash shift ledger if paid from register."""
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    ikey = idempotency_key or body.idempotencyKey

    row = (
        await session.execute(
            text("SELECT * FROM bil.expenses WHERE organization_id = :org AND (CAST(id AS text) = :eid OR code = :eid) FOR UPDATE"),
            {"org": org_id, "eid": expense_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Expense not found")
    eid = str(row["id"])
    prop_id = str(row["property_id"])
    ctx.assert_tenant_scope(org_id, prop_id)

    if ikey:
        prev = (
            await session.execute(
                text("SELECT payment_code, amount FROM bil.expense_payments WHERE organization_id = :org AND idempotency_key = :ik"),
                {"org": org_id, "ik": ikey},
            )
        ).mappings().first()
        if prev:
            out = await _serialize_expense(session, org_id, dict(row))
            return {**out, "idempotent": True}

    if (row.get("approval_status") or "APPROVED").upper() != "APPROVED":
        raise HTTPException(status_code=409, detail="Expense must be APPROVED before payment can be recorded")

    total_amt = d2(row["amount"])
    already_paid = d2(row.get("paid_amount") or 0)
    rem = d2(total_amt - already_paid)
    pay_amt = d2(body.amount)
    if rem <= Decimal("0.00"):
        raise HTTPException(status_code=409, detail="Expense is already fully PAID")
    if pay_amt > rem + Decimal("0.01"):
        raise HTTPException(status_code=422, detail=f"Payment amount ({pay_amt}) exceeds remaining balance ({rem})")

    pseq = (await session.execute(text("SELECT nextval('bil.exp_pay_seq')"))).scalar() or 5001
    pcode = f"EPAY-{pseq}"
    pid_pay = str(uuid4())
    pm = body.paymentMethod.strip()
    reg_id = body.registerId or (str(row["register_id"]) if row.get("register_id") else None)
    shift_id = body.shiftId

    # If paying cash/petty cash from a register or open shift, atomically record immutable cash movement
    if pm.lower() in ("cash", "petty cash"):
        if shift_id:
            sh = (
                await session.execute(
                    text("SELECT * FROM fnb.cashier_shifts WHERE id = :sid AND organization_id = :org FOR UPDATE"),
                    {"sid": shift_id, "org": org_id},
                )
            ).mappings().first()
            if not sh or sh["status"] != "OPEN":
                raise HTTPException(status_code=409, detail="Selected cashier shift is not OPEN")
            reg_id = str(sh["register_id"])
        elif reg_id:
            sh = (
                await session.execute(
                    text("SELECT * FROM fnb.cashier_shifts WHERE register_id = :rid AND organization_id = :org AND status = 'OPEN' ORDER BY opened_at DESC LIMIT 1 FOR UPDATE"),
                    {"rid": reg_id, "org": org_id},
                )
            ).mappings().first()
            if not sh:
                raise HTTPException(status_code=409, detail="No OPEN cashier shift found for selected register")
            shift_id = str(sh["id"])

        if shift_id and reg_id:
            cseq = (await session.execute(text("SELECT nextval('bil.cash_mov_seq')"))).scalar() or 7001
            await session.execute(
                text(
                    "INSERT INTO bil.cash_movements (id, organization_id, property_id, register_id, shift_id, movement_code, direction, movement_type, amount, currency, reference_type, reference_id, description, cashier_email, idempotency_key) "
                    "VALUES (:id, :org, :pid, :rid, :sid, :mc, 'OUT', 'petty_cash_expense', :amt, :cur, 'expense_payment', :refid, :desc, :em, :ikey)"
                ),
                {
                    "id": str(uuid4()),
                    "org": org_id,
                    "pid": prop_id,
                    "rid": reg_id,
                    "sid": shift_id,
                    "mc": f"CMOV-{cseq}",
                    "amt": pay_amt,
                    "cur": row.get("currency") or "USD",
                    "refid": pcode,
                    "desc": f"Expense {row['code']}: {row.get('title') or row['category']}"[:290],
                    "em": ctx.email,
                    "ikey": f"exp_cash:{ikey}" if ikey else f"exp_cash:{pid_pay}",
                },
            )
            await session.execute(
                text("UPDATE fnb.cashier_shifts SET cash_paid_out = cash_paid_out + :amt, expected_cash = expected_cash - :amt WHERE id = :sid"),
                {"amt": pay_amt, "sid": shift_id},
            )

    await session.execute(
        text(
            "INSERT INTO bil.expense_payments (id, organization_id, property_id, expense_id, payment_code, amount, payment_method, reference_no, register_id, shift_id, notes, idempotency_key, paid_by) "
            "VALUES (:id, :org, :pid, :eid, :pc, :amt, :pm, :ref, :rid, :sid, :notes, :ikey, :by)"
        ),
        {
            "id": pid_pay,
            "org": org_id,
            "pid": prop_id,
            "eid": eid,
            "pc": pcode,
            "amt": pay_amt,
            "pm": pm,
            "ref": body.referenceNo.strip(),
            "rid": reg_id,
            "sid": shift_id,
            "notes": body.notes.strip(),
            "ikey": ikey,
            "by": ctx.email,
        },
    )

    new_paid = min(total_amt, d2(already_paid + pay_amt))
    new_pay_st = "PAID" if new_paid >= total_amt else "PARTIALLY_PAID"
    legacy_st = "Paid" if new_pay_st == "PAID" else "Unpaid"
    await session.execute(
        text(
            "UPDATE bil.expenses SET paid_amount = :pd, payment_status = :pst, status = :lst, "
            "payment_method = :pm, reference_no = :ref, paid_at = CASE WHEN :pst = 'PAID' THEN NOW() ELSE paid_at END, updated_at = NOW() "
            "WHERE id = :id"
        ),
        {"id": eid, "pd": new_paid, "pst": new_pay_st, "lst": legacy_st, "pm": pm, "ref": body.referenceNo.strip() or pcode},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="finance.expense_paid",
        entity_ref=row["code"],
        metadata={"paymentCode": pcode, "amount": float(pay_amt), "paymentStatus": new_pay_st, "paymentMethod": pm},
        ip_address=client_ip(request),
    )
    await session.commit()

    updated = (await session.execute(text("SELECT * FROM bil.expenses WHERE id = :id"), {"id": eid})).mappings().first()
    return await _serialize_expense(session, org_id, dict(updated))


# ---------------------------------------------------------------------------
# E1: Private Receipt Upload, Preview & Signed Download
# ---------------------------------------------------------------------------
@router.post("/api/v1/finance/expenses/{expense_id}/attachments", status_code=status.HTTP_201_CREATED)
async def upload_expense_receipt_attachment(
    expense_id: str,
    body: ExpenseAttachmentUploadRequest,
    ctx: TenantContext = Depends(require_permission("finance:expenses:submit")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    row = (
        await session.execute(
            text("SELECT id, property_id, submitted_by, recorded_by FROM bil.expenses WHERE organization_id = :org AND (CAST(id AS text) = :eid OR code = :eid)"),
            {"org": org_id, "eid": expense_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Expense not found")
    prop_id = str(row["property_id"])
    ctx.assert_tenant_scope(org_id, prop_id)

    submitter = (row.get("submitted_by") or row.get("recorded_by") or "").lower()
    if submitter != ctx.email.lower() and not _can_view_all_expenses(ctx):
        raise HTTPException(status_code=403, detail="Unauthorized to attach receipts to another user's expense")

    raw_bytes, mime_type, ext = decode_and_validate_receipt_payload(
        declared_mime=body.mimeType, data_uri=body.dataUri
    )
    att_id = str(uuid4())
    safe_name = re.sub(r"[^A-Za-z0-9._-]", "_", body.fileName.strip() or f"receipt.{ext}")[:160]
    backend, obj_key = await store_finance_attachment(
        attachment_id=att_id,
        organization_id=org_id,
        property_id=prop_id,
        folder="receipts",
        raw_bytes=raw_bytes,
        mime_type=mime_type,
        ext=ext,
    )
    await session.execute(
        text(
            "INSERT INTO bil.expense_attachments (id, organization_id, property_id, expense_id, file_name, mime_type, file_size_bytes, storage_backend, object_key, uploaded_by) "
            "VALUES (:id, :org, :pid, :eid, :fn, :mt, :sz, :sb, :ok, :by)"
        ),
        {
            "id": att_id,
            "org": org_id,
            "pid": prop_id,
            "eid": str(row["id"]),
            "fn": safe_name,
            "mt": mime_type,
            "sz": len(raw_bytes),
            "sb": backend,
            "ok": obj_key,
            "by": ctx.email,
        },
    )
    await session.commit()
    return {
        "id": att_id,
        "fileName": safe_name,
        "mimeType": mime_type,
        "fileSizeBytes": len(raw_bytes),
        "url": sign_finance_attachment_access(att_id, org_id, prop_id, "expenses"),
    }


@router.get("/api/v1/finance/expenses/attachments/{attachment_id}/file")
async def download_expense_receipt_attachment(
    attachment_id: str,
    exp: int | None = Query(default=None),
    org: str | None = Query(default=None),
    sig: str | None = Query(default=None),
    request: Request = None,
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    # Require EITHER valid HMAC signed link OR valid authenticated session with permission
    auth_ctx: TenantContext | None = None
    if request and (request.headers.get("authorization") or "").lower().startswith("bearer "):
        try:
            from vorvik_shared.security import decode_access_token
            auth_ctx = decode_access_token(request.headers["authorization"].split(" ", 1)[1].strip())
        except Exception:
            auth_ctx = None

    row: dict[str, Any] | None = None
    if auth_ctx is not None:
        await set_tenant_rls_context(session, auth_ctx.organization_id)
        r = (
            await session.execute(
                text(
                    "SELECT a.*, e.submitted_by, e.recorded_by FROM bil.expense_attachments a "
                    "JOIN bil.expenses e ON e.id = a.expense_id "
                    "WHERE a.id = :aid AND a.organization_id = :org"
                ),
                {"aid": attachment_id, "org": str(auth_ctx.organization_id)},
            )
        ).mappings().first()
        if not r:
            raise HTTPException(status_code=404, detail="Receipt attachment not found")
        auth_ctx.assert_tenant_scope(str(auth_ctx.organization_id), str(r["property_id"]))
        sub = (r.get("submitted_by") or r.get("recorded_by") or "").lower()
        if not _can_view_all_expenses(auth_ctx) and sub != auth_ctx.email.lower():
            raise HTTPException(status_code=403, detail="Unauthorized to access this receipt")
        row = dict(r)
    elif exp and org and sig:
        await set_tenant_rls_context(session, org)
        r = (
            await session.execute(
                text("SELECT * FROM bil.expense_attachments WHERE id = :aid AND organization_id = :org"),
                {"aid": attachment_id, "org": org},
            )
        ).mappings().first()
        if not r or not verify_finance_attachment_signature(attachment_id, org, str(r["property_id"]), exp, sig, "expenses"):
            raise HTTPException(status_code=403, detail="Invalid or expired private receipt signature")
        row = dict(r)
    else:
        raise HTTPException(status_code=401, detail="Authentication required for private receipt attachment")

    raw = await load_accommodation_image(row["storage_backend"], row["object_key"])
    return Response(
        content=raw,
        media_type=row["mime_type"],
        headers={"Content-Disposition": f'inline; filename="{row["file_name"]}"', "Cache-Control": "private, max-age=300"},
    )


# ---------------------------------------------------------------------------
# E2: Monthly Budgets, Utilization & Alerts
# ---------------------------------------------------------------------------
@router.get("/api/v1/finance/budgets")
async def list_monthly_budgets(
    property_id: str | None = Query(default=None),
    period_key: str | None = Query(default=None),
    category: str | None = Query(default=None),
    department: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("finance:read")),
    session: AsyncSession = Depends(get_db_session),
):
    return await get_budget_utilization(
        property_id=property_id,
        period_key=period_key,
        category=category,
        department=department,
        ctx=ctx,
        session=session,
    )


@router.post("/api/v1/finance/budgets", status_code=status.HTTP_201_CREATED)
async def create_monthly_budget(
    body: BudgetUpsertRequest,
    ctx: TenantContext = Depends(require_permission("finance:budgets:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, body.propertyId)
    org_id, prop_id = str(ctx.organization_id), str(prop["id"])
    period_key = f"{body.budgetYear:04d}-{body.budgetMonth:02d}"
    curr = (body.currency or prop["currency_code"] or "USD").strip().upper()[:8]
    bid = str(uuid4())
    amt = d2(body.budgetAmount)
    thrs = sorted({int(t) for t in (body.warnThresholds or [75, 90, 100]) if 1 <= int(t) <= 200}) or [75, 90, 100]

    try:
        await session.execute(
            text(
                "INSERT INTO bil.expense_budgets (id, organization_id, property_id, category, department, budget_year, budget_month, period_key, budget_amount, currency, warn_thresholds, created_by, updated_by) "
                "VALUES (:id, :org, :pid, :cat, :dept, :byear, :bmon, :pk, :amt, :cur, CAST(:thr AS jsonb), :by, :by)"
            ),
            {
                "id": bid,
                "org": org_id,
                "pid": prop_id,
                "cat": body.category.strip(),
                "dept": body.department.strip(),
                "byear": body.budgetYear,
                "bmon": body.budgetMonth,
                "pk": period_key,
                "amt": amt,
                "cur": curr,
                "thr": json.dumps(thrs),
                "by": ctx.email,
            },
        )
    except Exception as exc:
        await session.rollback()
        raise HTTPException(
            status_code=409,
            detail=f"An active monthly budget already exists for {body.category} ({body.department or 'All Depts'}) in {period_key}",
        ) from exc

    await _evaluate_and_record_budget_alerts(
        session, org_id=org_id, prop_id=prop_id, category=body.category.strip(), department=body.department.strip(), period_key=period_key
    )
    await session.commit()
    return {"id": bid, "category": body.category.strip(), "department": body.department.strip(), "periodKey": period_key, "budgetAmount": float(amt), "currency": curr}


@router.patch("/api/v1/finance/budgets/{budget_id}")
async def update_monthly_budget(
    budget_id: str,
    body: BudgetPatchRequest,
    ctx: TenantContext = Depends(require_permission("finance:budgets:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    row = (
        await session.execute(
            text("SELECT * FROM bil.expense_budgets WHERE id = :id AND organization_id = :org"),
            {"id": budget_id, "org": org_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Monthly budget not found")
    prop_id = str(row["property_id"])
    ctx.assert_tenant_scope(org_id, prop_id)

    await session.execute(
        text(
            "UPDATE bil.expense_budgets SET budget_amount = :amt, warn_thresholds = CAST(:thr AS jsonb), "
            "is_active = :act, updated_by = :by, updated_at = NOW() WHERE id = :id"
        ),
        {
            "id": budget_id,
            "amt": d2(body.budgetAmount) if body.budgetAmount is not None else row["budget_amount"],
            "thr": json.dumps(body.warnThresholds if body.warnThresholds is not None else row["warn_thresholds"]),
            "act": body.isActive if body.isActive is not None else row["is_active"],
            "by": ctx.email,
        },
    )
    await _evaluate_and_record_budget_alerts(
        session, org_id=org_id, prop_id=prop_id, category=row["category"], department=row["department"], period_key=row["period_key"]
    )
    await session.commit()
    return {"id": budget_id, "status": "updated"}


@router.get("/api/v1/finance/budgets/utilization")
async def get_budget_utilization(
    property_id: str | None = Query(default=None),
    period_key: str | None = Query(default=None),
    category: str | None = Query(default=None),
    department: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("finance:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    org_id, prop_id = str(ctx.organization_id), str(prop["id"])
    pk = (period_key or date.today().strftime("%Y-%m")).strip()

    clauses = ["organization_id = :org", "property_id = :pid", "period_key = :pk", "is_active = TRUE"]
    params: dict[str, Any] = {"org": org_id, "pid": prop_id, "pk": pk}
    if category and category != "All":
        clauses.append("category = :cat")
        params["cat"] = category.strip()
    if department and department != "All":
        clauses.append("department = :dept")
        params["dept"] = department.strip()

    rows = (
        await session.execute(
            text(f"SELECT * FROM bil.expense_budgets WHERE {' AND '.join(clauses)} ORDER BY category ASC, department ASC"),
            params,
        )
    ).mappings().all()

    items = []
    tot_budget = Decimal("0.00")
    tot_approved = Decimal("0.00")
    tot_pending = Decimal("0.00")
    tot_paid = Decimal("0.00")
    for b in rows:
        dept_filter = " AND department = :bdept" if (b["department"] or "") else ""
        agg = (
            await session.execute(
                text(
                    f"""
                    SELECT
                        COALESCE(SUM(amount) FILTER (WHERE COALESCE(approval_status, 'APPROVED') = 'APPROVED'), 0) AS app_amt,
                        COALESCE(SUM(amount) FILTER (WHERE COALESCE(approval_status, 'APPROVED') IN ('PENDING_APPROVAL','CLARIFICATION_REQUESTED')), 0) AS pend_amt,
                        COALESCE(SUM(COALESCE(paid_amount, 0)) FILTER (WHERE COALESCE(approval_status, 'APPROVED') = 'APPROVED'), 0) AS paid_amt
                    FROM bil.expenses
                    WHERE organization_id = :org AND property_id = :pid AND category = :cat AND bill_month = :pk {dept_filter}
                    """
                ),
                {"org": org_id, "pid": prop_id, "cat": b["category"], "pk": pk, "bdept": b["department"]},
            )
        ).mappings().first()
        app_d = d2(agg["app_amt"] if agg else 0)
        pend_d = d2(agg["pend_amt"] if agg else 0)
        paid_d = d2(agg["paid_amt"] if agg else 0)
        bud_d = d2(b["budget_amount"])
        tot_budget += bud_d
        tot_approved += app_d
        tot_pending += pend_d
        tot_paid += paid_d

        thrs = tuple(int(x) for x in (b.get("warn_thresholds") or [75, 90, 100]))
        calc = compute_budget_utilization(
            budget_amount=bud_d, approved_amount=app_d, pending_amount=pend_d, warn_thresholds=thrs
        )
        items.append(
            {
                "id": str(b["id"]),
                "category": b["category"],
                "department": b["department"] or "All Departments",
                "periodKey": b["period_key"],
                "currency": b["currency"],
                "paidAmount": float(paid_d),
                "warnThresholds": list(thrs),
                **calc,
            }
        )

    alerts = (
        await session.execute(
            text("SELECT * FROM bil.budget_alerts WHERE organization_id = :org AND property_id = :pid AND period_key = :pk ORDER BY triggered_at DESC LIMIT 50"),
            {"org": org_id, "pid": prop_id, "pk": pk},
        )
    ).mappings().all()

    return {
        "currency": prop["currency_code"] or "USD",
        "periodKey": pk,
        "summary": {
            "totalBudget": float(tot_budget),
            "approvedSpent": float(tot_approved),
            "pendingCommitment": float(tot_pending),
            "paidSpent": float(tot_paid),
            "remaining": float(d2(tot_budget - tot_approved)),
            "utilizationPct": float((tot_approved / tot_budget * Decimal("100.0")).quantize(Decimal("0.1"))) if tot_budget > Decimal("0.00") else 0.0,
        },
        "items": items,
        "alerts": [
            {
                "id": str(a["id"]),
                "budgetId": str(a["budget_id"]),
                "thresholdPct": int(a["threshold_pct"]),
                "utilizationPct": float(a["utilization_pct"]),
                "message": a["message"],
                "acknowledged": bool(a["acknowledged"]),
                "triggeredAt": a["triggered_at"].isoformat() if a.get("triggered_at") else None,
            }
            for a in alerts
        ],
    }


@router.post("/api/v1/finance/budget-alerts/{alert_id}/acknowledge")
async def acknowledge_budget_alert(
    alert_id: str,
    ctx: TenantContext = Depends(require_permission("finance:budgets:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    res = await session.execute(
        text("UPDATE bil.budget_alerts SET acknowledged = TRUE WHERE id = :id AND organization_id = :org"),
        {"id": alert_id, "org": str(ctx.organization_id)},
    )
    if res.rowcount == 0:
        raise HTTPException(status_code=404, detail="Budget alert not found")
    await session.commit()
    return {"id": alert_id, "acknowledged": True}
