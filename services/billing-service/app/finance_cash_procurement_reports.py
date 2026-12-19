"""VORWIK Finance & Accounts Router Part 2: E3 Cash Reconciliation, E5 Procurement/GRN, E4 Income vs Expenses & Exports."""

from __future__ import annotations

import json
import re
from datetime import date, datetime, timedelta, timezone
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
    STOCK_STORAGE_LOCATIONS,
    build_csv_bytes,
    build_xlsx_bytes,
    compute_cash_reconciliation,
    d2,
    d4,
    validate_grn_quantities,
    validate_po_transition,
)
from vorvik_shared.fnb_domain import convert_recipe_qty_to_stock_unit, q2
from vorvik_shared.media_storage import (
    decode_and_validate_receipt_payload,
    load_accommodation_image,
    sign_finance_attachment_access,
    store_finance_attachment,
)
from vorvik_shared.security import TenantContext, require_permission

from fnb_foundation import client_ip, resolve_fnb_property
from finance_expenses_budgets import _get_or_init_settings, ensure_finance_schemas

router = APIRouter(tags=["finance-cash-procurement-reports"])


# ---------------------------------------------------------------------------
# Pydantic Schemas
# ---------------------------------------------------------------------------
class FinanceRegisterCreateRequest(BaseModel):
    propertyId: str | None = None
    code: str = Field(min_length=2, max_length=32)
    name: str = Field(min_length=2, max_length=100)
    department: str = Field(default="Reception", max_length=64)
    outletId: str | None = None
    location: str = Field(default="", max_length=100)


class FinanceShiftOpenRequest(BaseModel):
    openingBalance: float = Field(default=0.0, ge=0)
    department: str | None = Field(default=None, max_length=64)
    notes: str = Field(default="", max_length=300)


class CashMovementCreateRequest(BaseModel):
    direction: str = Field(pattern="^(IN|OUT)$")
    movementType: str = Field(min_length=2, max_length=32)
    amount: float = Field(gt=0)
    referenceType: str = Field(default="", max_length=32)
    referenceId: str = Field(default="", max_length=120)
    targetRegisterId: str | None = None
    description: str = Field(min_length=2, max_length=300)
    idempotencyKey: str | None = Field(default=None, max_length=160)


class FinanceShiftCloseRequest(BaseModel):
    actualCash: float = Field(ge=0)
    closingNotes: str = Field(default="", max_length=400)
    idempotencyKey: str | None = Field(default=None, max_length=160)


class FinanceShiftReconcileRequest(BaseModel):
    actionType: str = Field(default="manager_review", pattern="^(manager_review|approved_adjustment)$")
    adjustmentDelta: float = Field(default=0.0)
    reason: str = Field(min_length=3, max_length=300)


class FinanceSupplierCreateRequest(BaseModel):
    propertyId: str | None = None
    supplierCode: str = Field(default="", max_length=32)
    name: str = Field(min_length=2, max_length=160)
    category: str = Field(default="General", max_length=64)
    contactName: str = Field(default="", max_length=120)
    phone: str = Field(default="", max_length=48)
    email: str = Field(default="", max_length=160)
    address: str = Field(default="", max_length=240)
    city: str = Field(default="", max_length=80)
    country: str = Field(default="", max_length=80)
    taxNumber: str = Field(default="", max_length=64)
    externalAccountingId: str = Field(default="", max_length=80)
    accountingCode: str = Field(default="", max_length=64)
    paymentTerms: str = Field(default="Net 15", max_length=80)
    defaultCurrency: str | None = Field(default=None, max_length=8)
    notes: str = Field(default="", max_length=1000)


class FinanceSupplierPatchRequest(BaseModel):
    name: str | None = Field(default=None, min_length=2, max_length=160)
    category: str | None = Field(default=None, max_length=64)
    contactName: str | None = Field(default=None, max_length=120)
    phone: str | None = Field(default=None, max_length=48)
    email: str | None = Field(default=None, max_length=160)
    address: str | None = Field(default=None, max_length=240)
    city: str | None = Field(default=None, max_length=80)
    country: str | None = Field(default=None, max_length=80)
    taxNumber: str | None = Field(default=None, max_length=64)
    externalAccountingId: str | None = Field(default=None, max_length=80)
    accountingCode: str | None = Field(default=None, max_length=64)
    paymentTerms: str | None = Field(default=None, max_length=80)
    defaultCurrency: str | None = Field(default=None, max_length=8)
    notes: str | None = Field(default=None, max_length=1000)
    isActive: bool | None = None


class PurchaseOrderLineInput(BaseModel):
    inventoryItemId: str
    itemName: str = Field(min_length=1, max_length=160)
    unit: str = Field(default="kg", max_length=24)
    quantity: float = Field(gt=0)
    unitPrice: float = Field(ge=0)
    discountAmount: float = Field(default=0.0, ge=0)
    taxAmount: float = Field(default=0.0, ge=0)


class FinancePoCreateRequest(BaseModel):
    propertyId: str | None = None
    supplierId: str
    department: str = Field(default="Kitchen & F&B", max_length=64)
    destinationLocation: str = Field(default="Main Kitchen", max_length=80)
    orderDate: date | None = None
    expectedDeliveryDate: date | None = None
    currency: str | None = Field(default=None, max_length=8)
    notes: str = Field(default="", max_length=500)
    submitImmediately: bool = False
    items: list[PurchaseOrderLineInput] = Field(min_length=1)


class FinancePoUpdateRequest(BaseModel):
    department: str | None = Field(default=None, max_length=64)
    destinationLocation: str | None = Field(default=None, max_length=80)
    expectedDeliveryDate: date | None = None
    notes: str | None = Field(default=None, max_length=500)
    items: list[PurchaseOrderLineInput] | None = None
    amendmentReason: str = Field(default="", max_length=240)


class PoDecisionRequest(BaseModel):
    reason: str = Field(default="", max_length=300)
    supplierConfirmed: bool | None = None


class GrnLineInput(BaseModel):
    inventoryItemId: str
    receivedQty: float = Field(ge=0)
    acceptedQty: float = Field(ge=0)
    rejectedQty: float = Field(default=0.0, ge=0)
    damagedQty: float = Field(default=0.0, ge=0)
    notes: str = Field(default="", max_length=240)


class GoodsReceiveRequest(BaseModel):
    destinationLocation: str | None = Field(default=None, max_length=80)
    deliveryNoteNo: str = Field(default="", max_length=80)
    supplierInvoiceRef: str = Field(default="", max_length=120)
    deliveryDate: date | None = None
    receivingNotes: str = Field(default="", max_length=500)
    attachmentDataUri: str | None = None
    attachmentFileName: str = Field(default="delivery_note.jpg", max_length=180)
    idempotencyKey: str | None = Field(default=None, max_length=160)
    items: list[GrnLineInput] = Field(min_length=1)


class ExportCreateRequest(BaseModel):
    propertyId: str | None = None
    exportType: str = Field(min_length=2, max_length=48)
    exportFormat: str = Field(default="csv", pattern="^(csv|xlsx)$")
    dateFrom: date | None = None
    dateTo: date | None = None
    month: str | None = None
    department: str | None = None
    category: str | None = None
    supplierId: str | None = None
    statusFilter: str | None = None
    registerId: str | None = None
    outletId: str | None = None


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _compute_po_totals(items: list[PurchaseOrderLineInput]) -> tuple[Decimal, Decimal, Decimal, Decimal, list[dict[str, Any]]]:
    sub = Decimal("0.00")
    disc = Decimal("0.00")
    tax = Decimal("0.00")
    clean_lines: list[dict[str, Any]] = []
    for it in items:
        qty_d = d4(it.quantity)
        up_d = d2(it.unitPrice)
        line_disc = d2(it.discountAmount)
        line_tax = d2(it.taxAmount)
        line_sub = d2(qty_d * up_d)
        sub += line_sub
        disc += line_disc
        tax += line_tax
        clean_lines.append(
            {
                "inventoryItemId": it.inventoryItemId,
                "itemName": it.itemName.strip(),
                "unit": it.unit.strip(),
                "quantity": float(qty_d),
                "unitPrice": float(up_d),
                "unitCost": float(up_d),
                "discountAmount": float(line_disc),
                "taxAmount": float(line_tax),
                "lineTotal": float(d2(line_sub - line_disc + line_tax)),
                "receivedQty": 0.0,
                "acceptedQty": 0.0,
            }
        )
    tot = d2(max(Decimal("0.00"), sub - disc + tax))
    return sub, disc, tax, tot, clean_lines


def _serialize_po(r: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": str(r["id"]),
        "poNumber": r["po_number"],
        "supplierId": str(r["supplier_id"]) if r.get("supplier_id") else None,
        "supplierName": r["supplier_name"],
        "department": r.get("department") or "Kitchen & F&B",
        "destinationLocation": r.get("destination_location") or "Main Kitchen",
        "orderDate": r["order_date"].isoformat() if r.get("order_date") else None,
        "expectedDeliveryDate": r["expected_delivery_date"].isoformat() if r.get("expected_delivery_date") else None,
        "currency": r.get("currency") or "USD",
        "subtotal": float(r.get("subtotal") or r["total_cost"] or 0),
        "discountTotal": float(r.get("discount_total") or 0),
        "taxTotal": float(r.get("tax_total") or 0),
        "totalCost": float(r["total_cost"] or 0),
        "status": r["status"],
        "supplierConfirmed": bool(r.get("supplier_confirmed", False)),
        "items": list(r["items"] or []),
        "notes": r.get("notes") or "",
        "createdBy": r.get("created_by") or "",
        "approvedBy": r.get("approved_by") or "",
        "approvedAt": r["approved_at"].isoformat() if r.get("approved_at") else None,
        "rejectedBy": r.get("rejected_by") or "",
        "rejectionReason": r.get("rejection_reason") or "",
        "sentAt": r["sent_at"].isoformat() if r.get("sent_at") else None,
        "receivedAt": r["received_at"].isoformat() if r.get("received_at") else None,
        "amendmentHistory": list(r.get("amendment_history") or []),
        "createdAt": r["created_at"].isoformat() if r.get("created_at") else None,
    }


def _serialize_shift(r: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": str(r["id"]),
        "shiftCode": r["shift_code"],
        "registerId": str(r["register_id"]),
        "registerCode": r.get("register_code") or "",
        "registerName": r.get("register_name") or "",
        "department": r.get("department") or r.get("reg_dept") or "Restaurant",
        "outletId": str(r["outlet_id"]) if r.get("outlet_id") else None,
        "cashierEmail": r["cashier_email"],
        "cashierName": r["cashier_name"],
        "status": r["status"],
        "reconciliationStatus": r.get("reconciliation_status") or "UNRECONCILED",
        "openingBalance": float(r["opening_balance"] or 0),
        "cashSales": float(r["cash_sales"] or 0),
        "cardSales": float(r["card_sales"] or 0),
        "bankTransferSales": float(r["bank_transfer_sales"] or 0),
        "roomChargeSales": float(r["room_charge_sales"] or 0),
        "cashPaidOut": float(r.get("cash_paid_out") or 0),
        "cashRefunds": float(r["cash_refunds"] or 0),
        "cashAdjustments": float(r["cash_adjustments"] or 0),
        "cashTransfers": float(r.get("cash_transfers") or 0),
        "expectedCash": float(r["expected_cash"] or 0),
        "actualCash": float(r["actual_cash"]) if r.get("actual_cash") is not None else None,
        "variance": float(r["variance"]) if r.get("variance") is not None else None,
        "closingNotes": r.get("closing_notes") or "",
        "reviewedBy": r.get("reviewed_by") or "",
        "reviewedAt": r["reviewed_at"].isoformat() if r.get("reviewed_at") else None,
        "reviewNotes": r.get("review_notes") or "",
        "openedAt": r["opened_at"].isoformat() if r.get("opened_at") else None,
        "closedAt": r["closed_at"].isoformat() if r.get("closed_at") else None,
    }


# ---------------------------------------------------------------------------
# E3: Hotel-Wide Cash Registers, Shifts, Movements & Reconciliation
# ---------------------------------------------------------------------------
@router.get("/api/v1/finance/cash-registers")
async def list_finance_cash_registers(
    property_id: str | None = Query(default=None),
    department: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("finance:cash:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    org_id, prop_id = str(ctx.organization_id), str(prop["id"])
    dept_clause = " AND COALESCE(r.department, 'Restaurant') = :dept" if (department and department != "All") else ""
    rows = (
        await session.execute(
            text(
                f"""
                SELECT r.*, COALESCE(o.name, '') AS outlet_name,
                       sh.id AS open_shift_id, sh.shift_code AS open_shift_code,
                       sh.expected_cash AS current_balance, sh.cashier_name AS open_cashier
                FROM fnb.cash_registers r
                LEFT JOIN fnb.outlets o ON o.id = r.outlet_id
                LEFT JOIN LATERAL (
                    SELECT id, shift_code, expected_cash, cashier_name
                    FROM fnb.cashier_shifts s
                    WHERE s.register_id = r.id AND s.status = 'OPEN'
                    ORDER BY s.opened_at DESC LIMIT 1
                ) sh ON TRUE
                WHERE r.organization_id = :org AND r.property_id = :pid AND r.is_active = TRUE {dept_clause}
                ORDER BY r.department ASC, r.code ASC
                """
            ),
            {"org": org_id, "pid": prop_id, "dept": (department or "").strip()},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "code": r["code"],
            "name": r["name"],
            "department": r.get("department") or "Restaurant",
            "outletId": str(r["outlet_id"]) if r.get("outlet_id") else None,
            "outletName": r["outlet_name"],
            "location": r["location"],
            "hasOpenShift": bool(r.get("open_shift_id")),
            "openShiftId": str(r["open_shift_id"]) if r.get("open_shift_id") else None,
            "openShiftCode": r.get("open_shift_code") or "",
            "openCashier": r.get("open_cashier") or "",
            "currentBalance": float(r["current_balance"] or 0),
        }
        for r in rows
    ]


@router.post("/api/v1/finance/cash-registers", status_code=status.HTTP_201_CREATED)
async def create_finance_cash_register(
    body: FinanceRegisterCreateRequest,
    ctx: TenantContext = Depends(require_permission("finance:cash:reconcile")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, body.propertyId)
    org_id, prop_id = str(ctx.organization_id), str(prop["id"])
    rid = str(uuid4())
    code = body.code.strip().upper()[:32]
    try:
        await session.execute(
            text(
                "INSERT INTO fnb.cash_registers (id, organization_id, property_id, outlet_id, code, name, department, location) "
                "VALUES (:id, :org, :pid, :oid, :cd, :nm, :dept, :loc)"
            ),
            {
                "id": rid,
                "org": org_id,
                "pid": prop_id,
                "oid": body.outletId,
                "cd": code,
                "nm": body.name.strip(),
                "dept": body.department.strip() or "Reception",
                "loc": body.location.strip(),
            },
        )
        await session.commit()
    except Exception as exc:
        await session.rollback()
        raise HTTPException(status_code=409, detail=f"Cash register code '{code}' already exists on this property") from exc
    return {"id": rid, "code": code, "name": body.name.strip(), "department": body.department.strip() or "Reception"}


@router.get("/api/v1/finance/cash-registers/{register_id}")
async def get_finance_cash_register_detail(
    register_id: str,
    ctx: TenantContext = Depends(require_permission("finance:cash:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    reg = (
        await session.execute(
            text("SELECT * FROM fnb.cash_registers WHERE id = :id AND organization_id = :org"),
            {"id": register_id, "org": org_id},
        )
    ).mappings().first()
    if not reg:
        raise HTTPException(status_code=404, detail="Cash register not found")
    ctx.assert_tenant_scope(org_id, str(reg["property_id"]))

    shifts = (
        await session.execute(
            text(
                "SELECT s.*, cr.code AS register_code, cr.name AS register_name, cr.department AS reg_dept "
                "FROM fnb.cashier_shifts s JOIN fnb.cash_registers cr ON cr.id = s.register_id "
                "WHERE s.register_id = :rid AND s.organization_id = :org ORDER BY s.opened_at DESC LIMIT 30"
            ),
            {"rid": register_id, "org": org_id},
        )
    ).mappings().all()
    open_sh = next((_serialize_shift(dict(s)) for s in shifts if s["status"] == "OPEN"), None)
    return {
        "register": {
            "id": str(reg["id"]),
            "code": reg["code"],
            "name": reg["name"],
            "department": reg.get("department") or "Restaurant",
            "location": reg["location"],
            "currentBalance": open_sh["expectedCash"] if open_sh else 0.0,
        },
        "openShift": open_sh,
        "shifts": [_serialize_shift(dict(s)) for s in shifts],
    }


@router.get("/api/v1/finance/cash-shifts")
async def list_finance_cash_shifts(
    property_id: str | None = Query(default=None),
    register_id: str | None = Query(default=None),
    status_filter: str | None = Query(default=None),
    reconciliation_status: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("finance:cash:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    org_id, prop_id = str(ctx.organization_id), str(prop["id"])
    clauses = ["s.organization_id = :org", "s.property_id = :pid"]
    params: dict[str, Any] = {"org": org_id, "pid": prop_id}
    if register_id:
        clauses.append("CAST(s.register_id AS text) = :rid")
        params["rid"] = register_id
    if status_filter and status_filter != "All":
        clauses.append("s.status = :st")
        params["st"] = status_filter.strip().upper()
    if reconciliation_status and reconciliation_status != "All":
        clauses.append("COALESCE(s.reconciliation_status, 'UNRECONCILED') = :rst")
        params["rst"] = reconciliation_status.strip().upper()
    rows = (
        await session.execute(
            text(
                f"""
                SELECT s.*, cr.code AS register_code, cr.name AS register_name, cr.department AS reg_dept
                FROM fnb.cashier_shifts s
                JOIN fnb.cash_registers cr ON cr.id = s.register_id
                WHERE {' AND '.join(clauses)}
                ORDER BY s.opened_at DESC LIMIT 100
                """
            ),
            params,
        )
    ).mappings().all()
    return [_serialize_shift(dict(r)) for r in rows]


@router.get("/api/v1/finance/cash-shifts/{shift_id}")
async def get_finance_cash_shift_detail(
    shift_id: str,
    ctx: TenantContext = Depends(require_permission("finance:cash:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    row = (
        await session.execute(
            text(
                "SELECT s.*, cr.code AS register_code, cr.name AS register_name, cr.department AS reg_dept "
                "FROM fnb.cashier_shifts s JOIN fnb.cash_registers cr ON cr.id = s.register_id "
                "WHERE s.organization_id = :org AND (CAST(s.id AS text) = :sid OR s.shift_code = :sid)"
            ),
            {"org": org_id, "sid": shift_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Cashier shift not found")
    ctx.assert_tenant_scope(org_id, str(row["property_id"]))
    sid_uuid = str(row["id"])

    movements = (
        await session.execute(
            text("SELECT * FROM bil.cash_movements WHERE organization_id = :org AND shift_id = :sid ORDER BY created_at DESC"),
            {"org": org_id, "sid": sid_uuid},
        )
    ).mappings().all()
    recs = (
        await session.execute(
            text("SELECT * FROM bil.cash_reconciliations WHERE organization_id = :org AND shift_id = :sid ORDER BY created_at DESC"),
            {"org": org_id, "sid": sid_uuid},
        )
    ).mappings().all()

    return {
        "shift": _serialize_shift(dict(row)),
        "movements": [
            {
                "id": str(m["id"]),
                "movementCode": m["movement_code"],
                "direction": m["direction"],
                "movementType": m["movement_type"],
                "amount": float(m["amount"]),
                "currency": m["currency"],
                "referenceType": m["reference_type"],
                "referenceId": m["reference_id"],
                "description": m["description"],
                "cashierEmail": m["cashier_email"],
                "createdAt": m["created_at"].isoformat() if m.get("created_at") else None,
            }
            for m in movements
        ],
        "reconciliations": [
            {
                "id": str(rec["id"]),
                "actionType": rec["action_type"],
                "expectedCash": float(rec["expected_cash"]),
                "actualCash": float(rec["actual_cash"]),
                "variance": float(rec["variance"]),
                "reconciliationState": rec["reconciliation_state"],
                "adjustmentDelta": float(rec["adjustment_delta"]),
                "reason": rec["reason"],
                "actorEmail": rec["actor_email"],
                "createdAt": rec["created_at"].isoformat() if rec.get("created_at") else None,
            }
            for rec in recs
        ],
    }


@router.post("/api/v1/finance/cash-registers/{register_id}/shifts", status_code=status.HTTP_201_CREATED)
async def open_finance_cash_shift(
    register_id: str,
    body: FinanceShiftOpenRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("finance:cash:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    reg = (
        await session.execute(
            text("SELECT * FROM fnb.cash_registers WHERE id = :id AND organization_id = :org AND is_active = TRUE FOR UPDATE"),
            {"id": register_id, "org": org_id},
        )
    ).mappings().first()
    if not reg:
        raise HTTPException(status_code=404, detail="Cash register not found")
    prop_id = str(reg["property_id"])
    ctx.assert_tenant_scope(org_id, prop_id)

    open_dup = (
        await session.execute(
            text("SELECT shift_code FROM fnb.cashier_shifts WHERE register_id = :rid AND organization_id = :org AND status = 'OPEN'"),
            {"rid": register_id, "org": org_id},
        )
    ).first()
    if open_dup:
        raise HTTPException(status_code=409, detail=f"Register {reg['code']} already has an OPEN shift ({open_dup[0]})")

    prop_cur = (
        await session.execute(text("SELECT currency_code FROM prop.properties WHERE id = :pid"), {"pid": prop_id})
    ).scalar() or "USD"

    sseq = (await session.execute(text("SELECT nextval('fnb.shift_seq')"))).scalar() or 1001
    scode = f"SHF-{sseq}"
    sid = str(uuid4())
    ob = d2(body.openingBalance)
    dept = (body.department or reg.get("department") or "Reception").strip()

    await session.execute(
        text(
            "INSERT INTO fnb.cashier_shifts (id, organization_id, property_id, register_id, outlet_id, department, shift_code, cashier_email, cashier_name, opening_balance, expected_cash, closing_notes) "
            "VALUES (:id, :org, :pid, :rid, :oid, :dept, :sc, :ce, :cn, :ob, :ob, :notes)"
        ),
        {
            "id": sid,
            "org": org_id,
            "pid": prop_id,
            "rid": register_id,
            "oid": reg.get("outlet_id"),
            "dept": dept,
            "sc": scode,
            "ce": ctx.email,
            "cn": ctx.full_name,
            "ob": ob,
            "notes": body.notes.strip(),
        },
    )
    if ob >= Decimal("0.00"):
        cseq = (await session.execute(text("SELECT nextval('bil.cash_mov_seq')"))).scalar() or 7001
        await session.execute(
            text(
                "INSERT INTO bil.cash_movements (id, organization_id, property_id, register_id, shift_id, movement_code, direction, movement_type, amount, currency, reference_type, reference_id, description, cashier_email) "
                "VALUES (:id, :org, :pid, :rid, :sid, :mc, 'IN', 'opening_float', :amt, :cur, 'shift', :ref, :desc, :em)"
            ),
            {
                "id": str(uuid4()),
                "org": org_id,
                "pid": prop_id,
                "rid": register_id,
                "sid": sid,
                "mc": f"CMOV-{cseq}",
                "amt": ob,
                "cur": prop_cur,
                "ref": scode,
                "desc": f"Opening cash float for {reg['name']} ({scode})",
                "em": ctx.email,
            },
        )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="finance.cash_shift_opened",
        entity_ref=scode,
        metadata={"register": reg["code"], "department": dept, "openingBalance": float(ob)},
        ip_address=client_ip(request),
    )
    await session.commit()
    return {"id": sid, "shiftCode": scode, "registerId": register_id, "department": dept, "status": "OPEN", "openingBalance": float(ob), "expectedCash": float(ob)}


@router.post("/api/v1/finance/cash-shifts/{shift_id}/cash-movements", status_code=status.HTTP_201_CREATED)
async def record_cash_movement(
    shift_id: str,
    body: CashMovementCreateRequest,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ctx: TenantContext = Depends(require_permission("finance:cash:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    ikey = idempotency_key or body.idempotencyKey

    sh = (
        await session.execute(
            text("SELECT * FROM fnb.cashier_shifts WHERE organization_id = :org AND (CAST(id AS text) = :sid OR shift_code = :sid) FOR UPDATE"),
            {"org": org_id, "sid": shift_id},
        )
    ).mappings().first()
    if not sh:
        raise HTTPException(status_code=404, detail="Cashier shift not found")
    prop_id = str(sh["property_id"])
    ctx.assert_tenant_scope(org_id, prop_id)

    if ikey:
        dup = (
            await session.execute(
                text("SELECT * FROM bil.cash_movements WHERE organization_id = :org AND idempotency_key = :ik"),
                {"org": org_id, "ik": ikey},
            )
        ).mappings().first()
        if dup:
            return {
                "id": str(dup["id"]),
                "movementCode": dup["movement_code"],
                "direction": dup["direction"],
                "movementType": dup["movement_type"],
                "amount": float(dup["amount"]),
                "expectedCash": float(sh["expected_cash"]),
                "idempotent": True,
            }

    if sh["status"] != "OPEN":
        raise HTTPException(status_code=409, detail="Closed cashier shift is immutable. Use manager reconciliation adjustment if correction is needed.")

    amt = d2(body.amount)
    mtype = body.movementType.strip().lower()
    if mtype == "cash_adjustment" and not ctx.has_permission("finance:cash:reconcile"):
        raise HTTPException(status_code=403, detail="Cash adjustments require finance:cash:reconcile permission")

    prop_cur = (
        await session.execute(text("SELECT currency_code FROM prop.properties WHERE id = :pid"), {"pid": prop_id})
    ).scalar() or "USD"

    cseq = (await session.execute(text("SELECT nextval('bil.cash_mov_seq')"))).scalar() or 7001
    mcode = f"CMOV-{cseq}"
    mid = str(uuid4())
    await session.execute(
        text(
            "INSERT INTO bil.cash_movements (id, organization_id, property_id, register_id, shift_id, movement_code, direction, movement_type, amount, currency, reference_type, reference_id, description, cashier_email, idempotency_key) "
            "VALUES (:id, :org, :pid, :rid, :sid, :mc, :dir, :mt, :amt, :cur, :rt, :ri, :desc, :em, :ikey)"
        ),
        {
            "id": mid,
            "org": org_id,
            "pid": prop_id,
            "rid": str(sh["register_id"]),
            "sid": str(sh["id"]),
            "mc": mcode,
            "dir": body.direction,
            "mt": mtype,
            "amt": amt,
            "cur": prop_cur,
            "rt": body.referenceType.strip(),
            "ri": body.referenceId.strip(),
            "desc": body.description.strip(),
            "em": ctx.email,
            "ikey": ikey,
        },
    )

    delta = amt if body.direction == "IN" else -amt
    cash_sales_add = amt if (body.direction == "IN" and mtype in ("cash_sale", "cash_deposit")) else Decimal("0.00")
    paid_out_add = amt if (body.direction == "OUT" and mtype in ("petty_cash_expense", "cash_withdrawal")) else Decimal("0.00")
    refund_add = amt if (body.direction == "OUT" and mtype == "cash_refund") else Decimal("0.00")
    transfer_delta = delta if mtype == "register_transfer" else Decimal("0.00")
    adj_delta = delta if mtype == "cash_adjustment" else Decimal("0.00")

    # Optional register transfer into another register's open shift
    if mtype == "register_transfer" and body.targetRegisterId and body.direction == "OUT":
        target_sh = (
            await session.execute(
                text("SELECT * FROM fnb.cashier_shifts WHERE register_id = :rid AND organization_id = :org AND status = 'OPEN' LIMIT 1 FOR UPDATE"),
                {"rid": body.targetRegisterId, "org": org_id},
            )
        ).mappings().first()
        if not target_sh:
            raise HTTPException(status_code=409, detail="Destination register has no OPEN shift to receive transfer")
        cseq2 = (await session.execute(text("SELECT nextval('bil.cash_mov_seq')"))).scalar() or 7002
        await session.execute(
            text(
                "INSERT INTO bil.cash_movements (id, organization_id, property_id, register_id, shift_id, movement_code, direction, movement_type, amount, currency, reference_type, reference_id, description, cashier_email) "
                "VALUES (:id, :org, :pid, :rid, :sid, :mc, 'IN', 'register_transfer', :amt, :cur, 'shift_transfer', :ref, :desc, :em)"
            ),
            {
                "id": str(uuid4()),
                "org": org_id,
                "pid": prop_id,
                "rid": body.targetRegisterId,
                "sid": str(target_sh["id"]),
                "mc": f"CMOV-{cseq2}",
                "amt": amt,
                "cur": prop_cur,
                "ref": mcode,
                "desc": f"Transfer IN from shift {sh['shift_code']}: {body.description.strip()}"[:290],
                "em": ctx.email,
            },
        )
        await session.execute(
            text("UPDATE fnb.cashier_shifts SET cash_transfers = cash_transfers + :amt, expected_cash = expected_cash + :amt WHERE id = :sid"),
            {"amt": amt, "sid": str(target_sh["id"])},
        )

    await session.execute(
        text(
            "UPDATE fnb.cashier_shifts SET cash_sales = cash_sales + :cs, cash_paid_out = cash_paid_out + :po, "
            "cash_refunds = cash_refunds + :rf, cash_transfers = cash_transfers + :tr, cash_adjustments = cash_adjustments + :ad, "
            "expected_cash = expected_cash + :dlt WHERE id = :sid"
        ),
        {"cs": cash_sales_add, "po": paid_out_add, "rf": refund_add, "tr": transfer_delta, "ad": adj_delta, "dlt": delta, "sid": str(sh["id"])},
    )
    new_expected = d2(Decimal(str(sh["expected_cash"])) + delta)
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="finance.cash_movement",
        entity_ref=mcode,
        metadata={"shiftCode": sh["shift_code"], "direction": body.direction, "movementType": mtype, "amount": float(amt)},
        ip_address=client_ip(request),
    )
    await session.commit()
    return {"id": mid, "movementCode": mcode, "direction": body.direction, "movementType": mtype, "amount": float(amt), "expectedCash": float(new_expected)}


@router.post("/api/v1/finance/cash-shifts/{shift_id}/close")
async def close_finance_cash_shift(
    shift_id: str,
    body: FinanceShiftCloseRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("finance:cash:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)

    sh = (
        await session.execute(
            text("SELECT * FROM fnb.cashier_shifts WHERE organization_id = :org AND (CAST(id AS text) = :sid OR shift_code = :sid) FOR UPDATE"),
            {"org": org_id, "sid": shift_id},
        )
    ).mappings().first()
    if not sh:
        raise HTTPException(status_code=404, detail="Cashier shift not found")
    prop_id = str(sh["property_id"])
    ctx.assert_tenant_scope(org_id, prop_id)
    if sh["status"] == "CLOSED":
        raise HTTPException(status_code=409, detail="Cashier shift is already CLOSED")

    expected = d2(
        Decimal(str(sh["opening_balance"] or 0))
        + Decimal(str(sh["cash_sales"] or 0))
        - Decimal(str(sh.get("cash_paid_out") or 0))
        - Decimal(str(sh["cash_refunds"] or 0))
        + Decimal(str(sh["cash_adjustments"] or 0))
        + Decimal(str(sh.get("cash_transfers") or 0))
    )
    rec = compute_cash_reconciliation(
        opening_balance=Decimal(str(sh["opening_balance"] or 0)),
        cash_in=Decimal(str(sh["cash_sales"] or 0)),
        cash_out=Decimal(str(sh.get("cash_paid_out") or 0)),
        cash_refunds=Decimal(str(sh["cash_refunds"] or 0)),
        cash_adjustments=Decimal(str(sh["cash_adjustments"] or 0)) + Decimal(str(sh.get("cash_transfers") or 0)),
        actual_cash=Decimal(str(body.actualCash)),
    )
    await session.execute(
        text(
            "UPDATE fnb.cashier_shifts SET status = 'CLOSED', expected_cash = :exp, actual_cash = :act, "
            "variance = :var, reconciliation_status = :rst, closing_notes = :notes, closed_at = NOW() WHERE id = :id"
        ),
        {
            "id": str(sh["id"]),
            "exp": expected,
            "act": rec["actualCash"],
            "var": rec["variance"],
            "rst": rec["reconciliationState"],
            "notes": body.closingNotes.strip(),
        },
    )
    await session.execute(
        text(
            "INSERT INTO bil.cash_reconciliations (id, organization_id, property_id, register_id, shift_id, action_type, expected_cash, actual_cash, variance, reconciliation_state, adjustment_delta, reason, actor_email) "
            "VALUES (:id, :org, :pid, :rid, :sid, 'close_count', :exp, :act, :var, :rst, 0.00, :rsn, :em)"
        ),
        {
            "id": str(uuid4()),
            "org": org_id,
            "pid": prop_id,
            "rid": str(sh["register_id"]),
            "sid": str(sh["id"]),
            "exp": expected,
            "act": rec["actualCash"],
            "var": rec["variance"],
            "rst": rec["reconciliationState"],
            "rsn": body.closingNotes.strip() or "Shift blind closing count",
            "em": ctx.email,
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="finance.cash_shift_closed",
        entity_ref=sh["shift_code"],
        metadata={"expectedCash": float(expected), "actualCash": float(rec["actualCash"]), "variance": float(rec["variance"]), "state": rec["reconciliationState"]},
        ip_address=client_ip(request),
    )
    await session.commit()
    return {
        "id": str(sh["id"]),
        "shiftCode": sh["shift_code"],
        "status": "CLOSED",
        "expectedCash": float(expected),
        "actualCash": float(rec["actualCash"]),
        "variance": float(rec["variance"]),
        "reconciliationStatus": rec["reconciliationState"],
    }


@router.post("/api/v1/finance/cash-shifts/{shift_id}/reconcile")
async def reconcile_or_adjust_closed_shift(
    shift_id: str,
    body: FinanceShiftReconcileRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("finance:cash:reconcile")),
    session: AsyncSession = Depends(get_db_session),
):
    """Manager review & auditable post-close adjustment correction without overwriting original closing history."""
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)

    sh = (
        await session.execute(
            text("SELECT * FROM fnb.cashier_shifts WHERE organization_id = :org AND (CAST(id AS text) = :sid OR shift_code = :sid) FOR UPDATE"),
            {"org": org_id, "sid": shift_id},
        )
    ).mappings().first()
    if not sh:
        raise HTTPException(status_code=404, detail="Cashier shift not found")
    prop_id = str(sh["property_id"])
    ctx.assert_tenant_scope(org_id, prop_id)
    if sh["status"] != "CLOSED":
        raise HTTPException(status_code=409, detail="Shift must be CLOSED before manager reconciliation")

    adj = d2(body.adjustmentDelta) if body.actionType == "approved_adjustment" else Decimal("0.00")
    new_expected = d2(Decimal(str(sh["expected_cash"] or 0)) + adj)
    actual = d2(sh["actual_cash"] or 0)
    new_var = d2(actual - new_expected)
    new_state = "REVIEWED" if body.actionType == "manager_review" else ("BALANCED" if new_var == Decimal("0.00") else ("SHORTAGE" if new_var < Decimal("0.00") else "OVERAGE"))

    if adj != Decimal("0.00"):
        cseq = (await session.execute(text("SELECT nextval('bil.cash_mov_seq')"))).scalar() or 7001
        await session.execute(
            text(
                "INSERT INTO bil.cash_movements (id, organization_id, property_id, register_id, shift_id, movement_code, direction, movement_type, amount, currency, reference_type, reference_id, description, cashier_email) "
                "VALUES (:id, :org, :pid, :rid, :sid, :mc, :dir, 'closing_adjustment', :amt, 'USD', 'reconciliation', :ref, :desc, :em)"
            ),
            {
                "id": str(uuid4()),
                "org": org_id,
                "pid": prop_id,
                "rid": str(sh["register_id"]),
                "sid": str(sh["id"]),
                "mc": f"CMOV-{cseq}",
                "dir": "IN" if adj > Decimal("0.00") else "OUT",
                "amt": abs(adj),
                "ref": sh["shift_code"],
                "desc": f"Approved reconciliation adjustment: {body.reason.strip()}"[:290],
                "em": ctx.email,
            },
        )

    await session.execute(
        text(
            "UPDATE fnb.cashier_shifts SET cash_adjustments = cash_adjustments + :adj, expected_cash = :exp, variance = :var, "
            "reconciliation_status = :rst, reviewed_by = :by, reviewed_at = NOW(), review_notes = :notes WHERE id = :id"
        ),
        {"id": str(sh["id"]), "adj": adj, "exp": new_expected, "var": new_var, "rst": new_state, "by": ctx.email, "notes": body.reason.strip()},
    )
    await session.execute(
        text(
            "INSERT INTO bil.cash_reconciliations (id, organization_id, property_id, register_id, shift_id, action_type, expected_cash, actual_cash, variance, reconciliation_state, adjustment_delta, reason, actor_email) "
            "VALUES (:id, :org, :pid, :rid, :sid, :at, :exp, :act, :var, :rst, :adj, :rsn, :em)"
        ),
        {
            "id": str(uuid4()),
            "org": org_id,
            "pid": prop_id,
            "rid": str(sh["register_id"]),
            "sid": str(sh["id"]),
            "at": body.actionType,
            "exp": new_expected,
            "act": actual,
            "var": new_var,
            "rst": new_state,
            "adj": adj,
            "rsn": body.reason.strip(),
            "em": ctx.email,
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="finance.cash_shift_reconciled",
        entity_ref=sh["shift_code"],
        metadata={"actionType": body.actionType, "adjustmentDelta": float(adj), "variance": float(new_var), "state": new_state},
        reason=body.reason.strip(),
        ip_address=client_ip(request),
    )
    await session.commit()
    return {"shiftCode": sh["shift_code"], "expectedCash": float(new_expected), "actualCash": float(actual), "variance": float(new_var), "reconciliationStatus": new_state}


# ---------------------------------------------------------------------------
# E5: Property-Wide Supplier Directory, Purchase Orders, GRNs & Stock Locations
# ---------------------------------------------------------------------------
@router.get("/api/v1/finance/suppliers")
async def list_finance_suppliers(
    property_id: str | None = Query(default=None),
    category: str | None = Query(default=None),
    include_inactive: bool = Query(default=False),
    ctx: TenantContext = Depends(require_permission("finance:procurement:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    org_id, prop_id = str(ctx.organization_id), str(prop["id"])
    clauses = ["organization_id = :org", "property_id = :pid"]
    params: dict[str, Any] = {"org": org_id, "pid": prop_id}
    if not include_inactive:
        clauses.append("is_active = TRUE")
    if category and category != "All":
        clauses.append("COALESCE(category, 'General') = :cat")
        params["cat"] = category.strip()

    rows = (
        await session.execute(
            text(f"SELECT * FROM fnb.suppliers WHERE {' AND '.join(clauses)} ORDER BY name ASC"),
            params,
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "supplierCode": r.get("supplier_code") or "",
            "name": r["name"],
            "category": r.get("category") or "General",
            "contactName": r.get("contact_name") or "",
            "phone": r.get("phone") or "",
            "email": r.get("email") or "",
            "address": r.get("address") or "",
            "city": r.get("city") or "",
            "country": r.get("country") or "",
            "taxNumber": r.get("tax_number") or "",
            "externalAccountingId": r.get("external_accounting_id") or "",
            "accountingCode": r.get("accounting_code") or "",
            "paymentTerms": r.get("payment_terms") or "Net 15",
            "defaultCurrency": r.get("default_currency") or prop["currency_code"] or "USD",
            "notes": r.get("notes") or "",
            "isActive": bool(r.get("is_active", True)),
        }
        for r in rows
    ]


@router.post("/api/v1/finance/suppliers", status_code=status.HTTP_201_CREATED)
async def create_finance_supplier(
    body: FinanceSupplierCreateRequest,
    ctx: TenantContext = Depends(require_permission("finance:procurement:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, body.propertyId)
    org_id, prop_id = str(ctx.organization_id), str(prop["id"])
    sid = str(uuid4())
    scode = (body.supplierCode.strip().upper() or f"SUP-{sid[:6].upper()}")[:32]
    curr = (body.defaultCurrency or prop["currency_code"] or "USD").strip().upper()[:8]
    await session.execute(
        text(
            """
            INSERT INTO fnb.suppliers (
                id, organization_id, property_id, supplier_code, name, category,
                contact_name, phone, email, address, city, country, tax_number,
                external_accounting_id, accounting_code, payment_terms, default_currency, notes
            )
            VALUES (
                :id, :org, :pid, :sc, :nm, :cat,
                :cn, :ph, :em, :adr, :cty, :ctr, :tax,
                :ext, :acc, :pt, :cur, :notes
            )
            """
        ),
        {
            "id": sid,
            "org": org_id,
            "pid": prop_id,
            "sc": scode,
            "nm": body.name.strip(),
            "cat": body.category.strip() or "General",
            "cn": body.contactName.strip(),
            "ph": body.phone.strip(),
            "em": body.email.strip(),
            "adr": body.address.strip(),
            "cty": body.city.strip(),
            "ctr": body.country.strip(),
            "tax": body.taxNumber.strip(),
            "ext": body.externalAccountingId.strip(),
            "acc": body.accountingCode.strip(),
            "pt": body.paymentTerms.strip(),
            "cur": curr,
            "notes": body.notes.strip(),
        },
    )
    await session.commit()
    return {"id": sid, "supplierCode": scode, "name": body.name.strip(), "category": body.category.strip() or "General"}


@router.get("/api/v1/finance/suppliers/{supplier_id}")
async def get_finance_supplier_detail(
    supplier_id: str,
    ctx: TenantContext = Depends(require_permission("finance:procurement:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    s = (
        await session.execute(
            text("SELECT * FROM fnb.suppliers WHERE id = :sid AND organization_id = :org"),
            {"sid": supplier_id, "org": org_id},
        )
    ).mappings().first()
    if not s:
        raise HTTPException(status_code=404, detail="Supplier not found")
    ctx.assert_tenant_scope(org_id, str(s["property_id"]))

    pos = (
        await session.execute(
            text("SELECT * FROM fnb.purchase_orders WHERE organization_id = :org AND supplier_id = :sid ORDER BY created_at DESC LIMIT 50"),
            {"org": org_id, "sid": supplier_id},
        )
    ).mappings().all()
    grns = (
        await session.execute(
            text("SELECT * FROM fnb.goods_received_notes WHERE organization_id = :org AND supplier_id = :sid ORDER BY created_at DESC LIMIT 50"),
            {"org": org_id, "sid": supplier_id},
        )
    ).mappings().all()
    exps = (
        await session.execute(
            text("SELECT id, code, title, amount, paid_amount, approval_status, payment_status, bill_date, supplier_invoice_no FROM bil.expenses WHERE organization_id = :org AND supplier_id = :sid ORDER BY bill_date DESC LIMIT 50"),
            {"org": org_id, "sid": supplier_id},
        )
    ).mappings().all()

    return {
        "supplier": {
            "id": str(s["id"]),
            "supplierCode": s.get("supplier_code") or "",
            "name": s["name"],
            "category": s.get("category") or "General",
            "contactName": s.get("contact_name") or "",
            "phone": s.get("phone") or "",
            "email": s.get("email") or "",
            "address": s.get("address") or "",
            "city": s.get("city") or "",
            "country": s.get("country") or "",
            "taxNumber": s.get("tax_number") or "",
            "externalAccountingId": s.get("external_accounting_id") or "",
            "accountingCode": s.get("accounting_code") or "",
            "paymentTerms": s.get("payment_terms") or "Net 15",
            "defaultCurrency": s.get("default_currency") or "USD",
            "notes": s.get("notes") or "",
            "isActive": bool(s.get("is_active", True)),
        },
        "purchaseOrders": [_serialize_po(dict(p)) for p in pos],
        "goodsReceived": [
            {
                "id": str(g["id"]),
                "grnNumber": g["grn_number"],
                "poNumber": g["po_number"],
                "deliveryDate": g["delivery_date"].isoformat() if g.get("delivery_date") else None,
                "deliveryNoteNo": g["delivery_note_no"],
                "supplierInvoiceRef": g["supplier_invoice_ref"],
                "receivedBy": g["received_by"],
            }
            for g in grns
        ],
        "expenses": [
            {
                "id": str(e["id"]),
                "code": e["code"],
                "title": e["title"],
                "amount": float(e["amount"]),
                "paidAmount": float(e.get("paid_amount") or 0),
                "approvalStatus": e["approval_status"],
                "paymentStatus": e["payment_status"],
                "expenseDate": e["bill_date"].isoformat() if e.get("bill_date") else None,
                "supplierInvoiceNo": e.get("supplier_invoice_no") or "",
            }
            for e in exps
        ],
    }


@router.patch("/api/v1/finance/suppliers/{supplier_id}")
async def update_finance_supplier(
    supplier_id: str,
    body: FinanceSupplierPatchRequest,
    ctx: TenantContext = Depends(require_permission("finance:procurement:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    s = (
        await session.execute(
            text("SELECT * FROM fnb.suppliers WHERE id = :sid AND organization_id = :org"),
            {"sid": supplier_id, "org": org_id},
        )
    ).mappings().first()
    if not s:
        raise HTTPException(status_code=404, detail="Supplier not found")
    ctx.assert_tenant_scope(org_id, str(s["property_id"]))

    await session.execute(
        text(
            """
            UPDATE fnb.suppliers
            SET name = :nm, category = :cat, contact_name = :cn, phone = :ph, email = :em,
                address = :adr, city = :cty, country = :ctr, tax_number = :tax,
                external_accounting_id = :ext, accounting_code = :acc, payment_terms = :pt,
                default_currency = :cur, notes = :notes, is_active = :act, updated_at = NOW()
            WHERE id = :id
            """
        ),
        {
            "id": supplier_id,
            "nm": body.name.strip() if body.name is not None else s["name"],
            "cat": body.category.strip() if body.category is not None else s["category"],
            "cn": body.contactName.strip() if body.contactName is not None else s["contact_name"],
            "ph": body.phone.strip() if body.phone is not None else s["phone"],
            "em": body.email.strip() if body.email is not None else s["email"],
            "adr": body.address.strip() if body.address is not None else s["address"],
            "cty": body.city.strip() if body.city is not None else s["city"],
            "ctr": body.country.strip() if body.country is not None else s["country"],
            "tax": body.taxNumber.strip() if body.taxNumber is not None else s["tax_number"],
            "ext": body.externalAccountingId.strip() if body.externalAccountingId is not None else s["external_accounting_id"],
            "acc": body.accountingCode.strip() if body.accountingCode is not None else s["accounting_code"],
            "pt": body.paymentTerms.strip() if body.paymentTerms is not None else s["payment_terms"],
            "cur": body.defaultCurrency.strip().upper()[:8] if body.defaultCurrency is not None else s["default_currency"],
            "notes": body.notes.strip() if body.notes is not None else s["notes"],
            "act": body.isActive if body.isActive is not None else s["is_active"],
        },
    )
    await session.commit()
    return {"id": supplier_id, "status": "updated"}


@router.get("/api/v1/finance/purchase-orders")
async def list_finance_purchase_orders(
    property_id: str | None = Query(default=None),
    status_filter: str | None = Query(default=None),
    supplier_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("finance:procurement:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    org_id, prop_id = str(ctx.organization_id), str(prop["id"])
    clauses = ["organization_id = :org", "property_id = :pid"]
    params: dict[str, Any] = {"org": org_id, "pid": prop_id}
    if status_filter and status_filter != "All":
        clauses.append("UPPER(status) = :st")
        params["st"] = status_filter.strip().upper()
    if supplier_id:
        clauses.append("CAST(supplier_id AS text) = :sid")
        params["sid"] = supplier_id
    rows = (
        await session.execute(
            text(f"SELECT * FROM fnb.purchase_orders WHERE {' AND '.join(clauses)} ORDER BY created_at DESC LIMIT 100"),
            params,
        )
    ).mappings().all()
    return [_serialize_po(dict(r)) for r in rows]


@router.post("/api/v1/finance/purchase-orders", status_code=status.HTTP_201_CREATED)
async def create_finance_purchase_order(
    body: FinancePoCreateRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("finance:procurement:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, body.propertyId)
    org_id, prop_id = str(ctx.organization_id), str(prop["id"])

    sup = (
        await session.execute(
            text("SELECT id, name, default_currency FROM fnb.suppliers WHERE id = :sid AND organization_id = :org AND property_id = :pid"),
            {"sid": body.supplierId, "org": org_id, "pid": prop_id},
        )
    ).mappings().first()
    if not sup:
        raise HTTPException(status_code=404, detail="Supplier not found on property")

    sub, disc, tax, tot, lines = _compute_po_totals(body.items)
    seq = (await session.execute(text("SELECT nextval('fnb.po_seq')"))).scalar() or 3001
    pnum = f"PO-{seq}"
    poid = str(uuid4())
    curr = (body.currency or sup.get("default_currency") or prop["currency_code"] or "USD").strip().upper()[:8]
    po_status = "PENDING_APPROVAL" if body.submitImmediately else "DRAFT"

    await session.execute(
        text(
            """
            INSERT INTO fnb.purchase_orders (
                id, organization_id, property_id, po_number, supplier_id, supplier_name,
                department, destination_location, order_date, expected_delivery_date,
                currency, subtotal, discount_total, tax_total, total_cost, status,
                items, notes, submitted_by, submitted_at, created_by
            )
            VALUES (
                :id, :org, :pid, :pn, :sid, :sn,
                :dept, :loc, :od, :ed,
                :cur, :sub, :disc, :tax, :tot, :st,
                CAST(:items AS jsonb), :notes, :sby, :sat, :cby
            )
            """
        ),
        {
            "id": poid,
            "org": org_id,
            "pid": prop_id,
            "pn": pnum,
            "sid": body.supplierId,
            "sn": sup["name"],
            "dept": body.department.strip() or "Kitchen & F&B",
            "loc": body.destinationLocation.strip() or "Main Kitchen",
            "od": body.orderDate or date.today(),
            "ed": body.expectedDeliveryDate,
            "cur": curr,
            "sub": sub,
            "disc": disc,
            "tax": tax,
            "tot": tot,
            "st": po_status,
            "items": json.dumps(lines),
            "notes": body.notes.strip(),
            "sby": ctx.email if body.submitImmediately else "",
            "sat": datetime.now(timezone.utc) if body.submitImmediately else None,
            "cby": ctx.email,
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="finance.po_created",
        entity_ref=pnum,
        metadata={"supplier": sup["name"], "status": po_status, "total": float(tot)},
        ip_address=client_ip(request),
    )
    await session.commit()
    row = (await session.execute(text("SELECT * FROM fnb.purchase_orders WHERE id = :id"), {"id": poid})).mappings().first()
    return _serialize_po(dict(row))


@router.get("/api/v1/finance/purchase-orders/{po_id}")
async def get_finance_purchase_order_detail(
    po_id: str,
    ctx: TenantContext = Depends(require_permission("finance:procurement:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    po = (
        await session.execute(
            text("SELECT * FROM fnb.purchase_orders WHERE organization_id = :org AND (CAST(id AS text) = :poid OR po_number = :poid)"),
            {"org": org_id, "poid": po_id},
        )
    ).mappings().first()
    if not po:
        raise HTTPException(status_code=404, detail="Purchase order not found")
    ctx.assert_tenant_scope(org_id, str(po["property_id"]))

    grns = (
        await session.execute(
            text("SELECT * FROM fnb.goods_received_notes WHERE organization_id = :org AND purchase_order_id = :poid ORDER BY created_at DESC"),
            {"org": org_id, "poid": str(po["id"])},
        )
    ).mappings().all()
    return {
        "purchaseOrder": _serialize_po(dict(po)),
        "goodsReceivedNotes": [
            {
                "id": str(g["id"]),
                "grnNumber": g["grn_number"],
                "deliveryDate": g["delivery_date"].isoformat() if g.get("delivery_date") else None,
                "deliveryNoteNo": g["delivery_note_no"],
                "supplierInvoiceRef": g["supplier_invoice_ref"],
                "receivedBy": g["received_by"],
                "receivingNotes": g["receiving_notes"],
            }
            for g in grns
        ],
    }


@router.patch("/api/v1/finance/purchase-orders/{po_id}")
async def update_draft_finance_po(
    po_id: str,
    body: FinancePoUpdateRequest,
    ctx: TenantContext = Depends(require_permission("finance:procurement:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    po = (
        await session.execute(
            text("SELECT * FROM fnb.purchase_orders WHERE organization_id = :org AND (CAST(id AS text) = :poid OR po_number = :poid) FOR UPDATE"),
            {"org": org_id, "poid": po_id},
        )
    ).mappings().first()
    if not po:
        raise HTTPException(status_code=404, detail="Purchase order not found")
    ctx.assert_tenant_scope(org_id, str(po["property_id"]))

    cur_st = (po["status"] or "DRAFT").upper()
    if cur_st != "DRAFT":
        raise HTTPException(status_code=409, detail=f"Purchase order in status '{po['status']}' cannot be edited directly. Use /amend with approval authority.")

    sub, disc, tax, tot, lines = (
        _compute_po_totals(body.items)
        if body.items
        else (
            Decimal(str(po.get("subtotal") or po["total_cost"] or 0)),
            Decimal(str(po.get("discount_total") or 0)),
            Decimal(str(po.get("tax_total") or 0)),
            Decimal(str(po["total_cost"] or 0)),
            list(po["items"] or []),
        )
    )
    await session.execute(
        text(
            "UPDATE fnb.purchase_orders SET department = :dept, destination_location = :loc, expected_delivery_date = :ed, "
            "notes = :notes, subtotal = :sub, discount_total = :disc, tax_total = :tax, total_cost = :tot, items = CAST(:items AS jsonb) WHERE id = :id"
        ),
        {
            "id": str(po["id"]),
            "dept": body.department.strip() if body.department is not None else po.get("department", "Kitchen & F&B"),
            "loc": body.destinationLocation.strip() if body.destinationLocation is not None else po.get("destination_location", "Main Kitchen"),
            "ed": body.expectedDeliveryDate if body.expectedDeliveryDate is not None else po.get("expected_delivery_date"),
            "notes": body.notes.strip() if body.notes is not None else po.get("notes", ""),
            "sub": sub,
            "disc": disc,
            "tax": tax,
            "tot": tot,
            "items": json.dumps(lines),
        },
    )
    await session.commit()
    updated = (await session.execute(text("SELECT * FROM fnb.purchase_orders WHERE id = :id"), {"id": str(po["id"])})).mappings().first()
    return _serialize_po(dict(updated))


async def _transition_po(
    session: AsyncSession,
    *,
    ctx: TenantContext,
    request: Request,
    po_id: str,
    target_status: str,
    reason: str = "",
    supplier_confirmed: bool | None = None,
) -> dict[str, Any]:
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    po = (
        await session.execute(
            text("SELECT * FROM fnb.purchase_orders WHERE organization_id = :org AND (CAST(id AS text) = :poid OR po_number = :poid) FOR UPDATE"),
            {"org": org_id, "poid": po_id},
        )
    ).mappings().first()
    if not po:
        raise HTTPException(status_code=404, detail="Purchase order not found")
    prop_id = str(po["property_id"])
    ctx.assert_tenant_scope(org_id, prop_id)
    try:
        new_st = validate_po_transition(po["status"], target_status)
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc

    if new_st == "REJECTED" and len(reason.strip()) < 3:
        raise HTTPException(status_code=422, detail="Rejection reason (min 3 characters) is required")

    sets = ["status = :st"]
    params: dict[str, Any] = {"id": str(po["id"]), "st": new_st}
    if new_st == "PENDING_APPROVAL":
        sets.extend(["submitted_by = :by", "submitted_at = NOW()"])
        params["by"] = ctx.email
    elif new_st == "APPROVED":
        sets.extend(["approved_by = :by", "approved_at = NOW()"])
        params["by"] = ctx.email
    elif new_st == "REJECTED":
        sets.extend(["rejected_by = :by", "rejected_at = NOW()", "rejection_reason = :rsn"])
        params["by"] = ctx.email
        params["rsn"] = reason.strip()
    elif new_st == "SENT":
        sets.append("sent_at = NOW()")
        if supplier_confirmed is not None:
            sets.append("supplier_confirmed = :sc")
            params["sc"] = supplier_confirmed
    elif new_st == "CANCELLED":
        sets.append("rejection_reason = :rsn")
        params["rsn"] = reason.strip() or "Cancelled"

    await session.execute(text(f"UPDATE fnb.purchase_orders SET {', '.join(sets)} WHERE id = :id"), params)
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action=f"finance.po_{new_st.lower()}",
        entity_ref=po["po_number"],
        metadata={"previousStatus": po["status"], "newStatus": new_st},
        reason=reason.strip(),
        ip_address=client_ip(request),
    )
    await session.commit()
    updated = (await session.execute(text("SELECT * FROM fnb.purchase_orders WHERE id = :id"), {"id": str(po["id"])})).mappings().first()
    return _serialize_po(dict(updated))


@router.post("/api/v1/finance/purchase-orders/{po_id}/submit")
async def submit_finance_po(
    po_id: str,
    request: Request,
    ctx: TenantContext = Depends(require_permission("finance:procurement:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    return await _transition_po(session, ctx=ctx, request=request, po_id=po_id, target_status="PENDING_APPROVAL")


@router.post("/api/v1/finance/purchase-orders/{po_id}/approve")
async def approve_finance_po(
    po_id: str,
    body: PoDecisionRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("finance:procurement:approve")),
    session: AsyncSession = Depends(get_db_session),
):
    return await _transition_po(session, ctx=ctx, request=request, po_id=po_id, target_status="APPROVED", reason=body.reason)


@router.post("/api/v1/finance/purchase-orders/{po_id}/reject")
async def reject_finance_po(
    po_id: str,
    body: PoDecisionRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("finance:procurement:approve")),
    session: AsyncSession = Depends(get_db_session),
):
    return await _transition_po(session, ctx=ctx, request=request, po_id=po_id, target_status="REJECTED", reason=body.reason)


@router.post("/api/v1/finance/purchase-orders/{po_id}/send")
async def send_finance_po(
    po_id: str,
    body: PoDecisionRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("finance:procurement:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    return await _transition_po(session, ctx=ctx, request=request, po_id=po_id, target_status="SENT", reason=body.reason, supplier_confirmed=body.supplierConfirmed)


@router.post("/api/v1/finance/purchase-orders/{po_id}/close")
async def close_finance_po(
    po_id: str,
    body: PoDecisionRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("finance:procurement:approve")),
    session: AsyncSession = Depends(get_db_session),
):
    return await _transition_po(session, ctx=ctx, request=request, po_id=po_id, target_status="CLOSED", reason=body.reason)


@router.post("/api/v1/finance/purchase-orders/{po_id}/receive", status_code=status.HTTP_201_CREATED)
async def receive_purchase_order_via_grn(
    po_id: str,
    body: GoodsReceiveRequest,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ctx: TenantContext = Depends(require_permission("finance:procurement:receive")),
    session: AsyncSession = Depends(get_db_session),
):
    """
    Create an immutable Goods Received Note (GRN) against an APPROVED/SENT/PARTIALLY_RECEIVED PO.
    Supports partial/multiple deliveries, rejected & damaged items, and increases existing kit.inventory_items
    & fnb.stock_movements ONLY by accepted quantities. Never duplicates stock on retry.
    """
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    ikey = idempotency_key or body.idempotencyKey

    po = (
        await session.execute(
            text("SELECT * FROM fnb.purchase_orders WHERE organization_id = :org AND (CAST(id AS text) = :poid OR po_number = :poid) FOR UPDATE"),
            {"org": org_id, "poid": po_id},
        )
    ).mappings().first()
    if not po:
        raise HTTPException(status_code=404, detail="Purchase order not found")
    poid_uuid = str(po["id"])
    prop_id = str(po["property_id"])
    ctx.assert_tenant_scope(org_id, prop_id)

    if ikey:
        dup = (
            await session.execute(
                text("SELECT * FROM fnb.goods_received_notes WHERE organization_id = :org AND idempotency_key = :ik"),
                {"org": org_id, "ik": ikey},
            )
        ).mappings().first()
        if dup:
            return {"id": str(dup["id"]), "grnNumber": dup["grn_number"], "poNumber": po["po_number"], "poStatus": po["status"], "idempotent": True}

    cur_po_st = (po["status"] or "").upper()
    if cur_po_st not in ("APPROVED", "SENT", "PARTIALLY_RECEIVED", "ORDERED"):
        raise HTTPException(status_code=409, detail=f"Purchase order '{po['po_number']}' in status '{po['status']}' cannot receive goods")

    settings = await _get_or_init_settings(session, org_id, prop_id)
    allow_over = bool(settings.get("allow_po_over_delivery", False))
    dest_loc = (body.destinationLocation or po.get("destination_location") or "Main Kitchen").strip()
    po_lines = [dict(l) for l in list(po["items"] or [])]
    po_line_map = {str(l["inventoryItemId"]): l for l in po_lines}

    grn_id = str(uuid4())
    gseq = (await session.execute(text("SELECT nextval('fnb.grn_seq')"))).scalar() or 4001
    grn_num = f"GRN-{gseq}"

    att_url = ""
    if body.attachmentDataUri:
        raw_bytes, mime_type, ext = decode_and_validate_receipt_payload(data_uri=body.attachmentDataUri)
        att_id = str(uuid4())
        await store_finance_attachment(
            attachment_id=att_id,
            organization_id=org_id,
            property_id=prop_id,
            folder="grn",
            raw_bytes=raw_bytes,
            mime_type=mime_type,
            ext=ext,
        )
        att_url = sign_finance_attachment_access(att_id, org_id, prop_id, "grn")

    await session.execute(
        text(
            """
            INSERT INTO fnb.goods_received_notes (
                id, organization_id, property_id, purchase_order_id, po_number,
                supplier_id, supplier_name, grn_number, destination_location,
                delivery_note_no, supplier_invoice_ref, delivery_date, status,
                receiving_notes, attachment_url, idempotency_key, received_by
            )
            VALUES (
                :id, :org, :pid, :poid, :ponum,
                :sid, :sn, :grn, :loc,
                :dnn, :sinv, :dd, 'POSTED',
                :notes, :att, :ikey, :by
            )
            """
        ),
        {
            "id": grn_id,
            "org": org_id,
            "pid": prop_id,
            "poid": poid_uuid,
            "ponum": po["po_number"],
            "sid": str(po["supplier_id"]) if po.get("supplier_id") else None,
            "sn": po["supplier_name"],
            "grn": grn_num,
            "loc": dest_loc,
            "dnn": body.deliveryNoteNo.strip(),
            "sinv": body.supplierInvoiceRef.strip(),
            "dd": body.deliveryDate or date.today(),
            "notes": body.receivingNotes.strip(),
            "att": att_url,
            "ikey": ikey,
            "by": ctx.email,
        },
    )

    grn_items_out: list[dict[str, Any]] = []
    for line_in in body.items:
        po_line = po_line_map.get(line_in.inventoryItemId)
        if not po_line:
            raise HTTPException(status_code=422, detail=f"Item {line_in.inventoryItemId} is not present on PO {po['po_number']}")
        ord_q = d4(po_line["quantity"])
        prev_q = d4(po_line.get("receivedQty") or 0)
        try:
            validated = validate_grn_quantities(
                ordered_qty=ord_q,
                previously_received_qty=prev_q,
                received_qty=Decimal(str(line_in.receivedQty)),
                accepted_qty=Decimal(str(line_in.acceptedQty)),
                rejected_qty=Decimal(str(line_in.rejectedQty)),
                damaged_qty=Decimal(str(line_in.damagedQty)),
                allow_over_delivery=allow_over,
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

        inv = (
            await session.execute(
                text("SELECT * FROM kit.inventory_items WHERE id = :iid AND organization_id = :org AND property_id = :pid FOR UPDATE"),
                {"iid": line_in.inventoryItemId, "org": org_id, "pid": prop_id},
            )
        ).mappings().first()
        if not inv:
            raise HTTPException(status_code=404, detail=f"Inventory item {line_in.inventoryItemId} not found")

        grn_item_id = str(uuid4())
        mov_id: str | None = None
        acc_qty = validated["acceptedQty"]
        unit_cost = d2(po_line.get("unitPrice") or po_line.get("unitCost") or inv["last_unit_cost"] or 0)

        # ONLY accepted quantities increase physical stock & create purchase stock_movements!
        if acc_qty > Decimal("0"):
            po_unit = str(po_line.get("unit") or inv["unit"])
            stock_delta = convert_recipe_qty_to_stock_unit(acc_qty, po_unit, inv["unit"])
            before_stock = d4(inv["current_stock"] or 0)
            after_stock = d4(before_stock + stock_delta)
            await session.execute(
                text(
                    "UPDATE kit.inventory_items SET current_stock = :ns, last_unit_cost = :uc, storage_location = :loc, updated_at = NOW() "
                    "WHERE id = :iid"
                ),
                {"iid": str(inv["id"]), "ns": after_stock, "uc": unit_cost if unit_cost > 0 else inv["last_unit_cost"], "loc": dest_loc},
            )
            mov_id = str(uuid4())
            await session.execute(
                text(
                    """
                    INSERT INTO fnb.stock_movements (
                        id, organization_id, property_id, inventory_item_id, ingredient_name,
                        movement_type, quantity_delta, unit, stock_before, stock_after,
                        unit_cost, storage_location, reference_code, grn_id, grn_item_id, reason, actor_email
                    )
                    VALUES (
                        :id, :org, :pid, :iid, :nm,
                        'purchase', :dlt, :u, :sb, :sa,
                        :uc, :loc, :rc, :gid, :giid, :rsn, :by
                    )
                    """
                ),
                {
                    "id": mov_id,
                    "org": org_id,
                    "pid": prop_id,
                    "iid": str(inv["id"]),
                    "nm": inv["ingredient_name"],
                    "dlt": stock_delta,
                    "u": inv["unit"],
                    "sb": before_stock,
                    "sa": after_stock,
                    "uc": unit_cost,
                    "loc": dest_loc,
                    "rc": grn_num,
                    "gid": grn_id,
                    "giid": grn_item_id,
                    "rsn": f"GRN {grn_num} for {po['po_number']} ({po['supplier_name']})"[:235],
                    "by": ctx.email,
                },
            )

        await session.execute(
            text(
                """
                INSERT INTO fnb.goods_received_items (
                    id, organization_id, grn_id, purchase_order_id, inventory_item_id, item_name,
                    unit, ordered_qty, received_qty, accepted_qty, rejected_qty, damaged_qty,
                    missing_qty, unit_cost, stock_movement_id, notes
                )
                VALUES (
                    :id, :org, :gid, :poid, :iid, :nm,
                    :u, :oq, :rq, :aq, :rejq, :dmq,
                    :mq, :uc, :mid, :notes
                )
                """
            ),
            {
                "id": grn_item_id,
                "org": org_id,
                "gid": grn_id,
                "poid": poid_uuid,
                "iid": str(inv["id"]),
                "nm": inv["ingredient_name"],
                "u": str(po_line.get("unit") or inv["unit"]),
                "oq": ord_q,
                "rq": validated["receivedQty"],
                "aq": acc_qty,
                "rejq": validated["rejectedQty"],
                "dmq": validated["damagedQty"],
                "mq": validated["missingQty"],
                "uc": unit_cost,
                "mid": mov_id,
                "notes": line_in.notes.strip(),
            },
        )
        po_line["receivedQty"] = float(d4(prev_q + validated["receivedQty"]))
        po_line["acceptedQty"] = float(d4(Decimal(str(po_line.get("acceptedQty") or 0)) + acc_qty))
        grn_items_out.append(
            {
                "id": grn_item_id,
                "inventoryItemId": str(inv["id"]),
                "itemName": inv["ingredient_name"],
                "orderedQty": float(ord_q),
                "receivedQty": float(validated["receivedQty"]),
                "acceptedQty": float(acc_qty),
                "rejectedQty": float(validated["rejectedQty"]),
                "damagedQty": float(validated["damagedQty"]),
                "missingQty": float(validated["missingQty"]),
                "stockMovementId": mov_id,
            }
        )

    all_fulfilled = all(d4(l.get("receivedQty") or 0) >= d4(l["quantity"]) for l in po_lines)
    new_po_status = "RECEIVED" if all_fulfilled else "PARTIALLY_RECEIVED"
    await session.execute(
        text(
            "UPDATE fnb.purchase_orders SET status = :st, items = CAST(:items AS jsonb), "
            "received_by = :by, received_at = CASE WHEN :st = 'RECEIVED' THEN NOW() ELSE received_at END WHERE id = :id"
        ),
        {"id": poid_uuid, "st": new_po_status, "items": json.dumps(po_lines), "by": ctx.email},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="finance.grn_posted",
        entity_ref=grn_num,
        metadata={"poNumber": po["po_number"], "poStatus": new_po_status, "location": dest_loc, "lineCount": len(grn_items_out)},
        ip_address=client_ip(request),
    )
    await session.commit()
    return {
        "id": grn_id,
        "grnNumber": grn_num,
        "poId": poid_uuid,
        "poNumber": po["po_number"],
        "poStatus": new_po_status,
        "destinationLocation": dest_loc,
        "items": grn_items_out,
    }


@router.get("/api/v1/finance/goods-received")
async def list_goods_received_notes(
    property_id: str | None = Query(default=None),
    purchase_order_id: str | None = Query(default=None),
    supplier_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("finance:procurement:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    org_id, prop_id = str(ctx.organization_id), str(prop["id"])
    clauses = ["organization_id = :org", "property_id = :pid"]
    params: dict[str, Any] = {"org": org_id, "pid": prop_id}
    if purchase_order_id:
        clauses.append("CAST(purchase_order_id AS text) = :poid")
        params["poid"] = purchase_order_id
    if supplier_id:
        clauses.append("CAST(supplier_id AS text) = :sid")
        params["sid"] = supplier_id
    rows = (
        await session.execute(
            text(f"SELECT * FROM fnb.goods_received_notes WHERE {' AND '.join(clauses)} ORDER BY created_at DESC LIMIT 100"),
            params,
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "grnNumber": r["grn_number"],
            "purchaseOrderId": str(r["purchase_order_id"]),
            "poNumber": r["po_number"],
            "supplierId": str(r["supplier_id"]) if r.get("supplier_id") else None,
            "supplierName": r["supplier_name"],
            "destinationLocation": r["destination_location"],
            "deliveryNoteNo": r["delivery_note_no"],
            "supplierInvoiceRef": r["supplier_invoice_ref"],
            "deliveryDate": r["delivery_date"].isoformat() if r.get("delivery_date") else None,
            "status": r["status"],
            "receivedBy": r["received_by"],
            "createdAt": r["created_at"].isoformat() if r.get("created_at") else None,
        }
        for r in rows
    ]


@router.get("/api/v1/finance/goods-received/{grn_id}")
async def get_goods_received_detail(
    grn_id: str,
    ctx: TenantContext = Depends(require_permission("finance:procurement:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    grn = (
        await session.execute(
            text("SELECT * FROM fnb.goods_received_notes WHERE organization_id = :org AND (CAST(id AS text) = :gid OR grn_number = :gid)"),
            {"org": org_id, "gid": grn_id},
        )
    ).mappings().first()
    if not grn:
        raise HTTPException(status_code=404, detail="Goods received note not found")
    ctx.assert_tenant_scope(org_id, str(grn["property_id"]))
    items = (
        await session.execute(
            text("SELECT * FROM fnb.goods_received_items WHERE grn_id = :gid AND organization_id = :org ORDER BY created_at ASC"),
            {"gid": str(grn["id"]), "org": org_id},
        )
    ).mappings().all()
    return {
        "grn": {
            "id": str(grn["id"]),
            "grnNumber": grn["grn_number"],
            "poNumber": grn["po_number"],
            "supplierName": grn["supplier_name"],
            "destinationLocation": grn["destination_location"],
            "deliveryNoteNo": grn["delivery_note_no"],
            "supplierInvoiceRef": grn["supplier_invoice_ref"],
            "deliveryDate": grn["delivery_date"].isoformat() if grn.get("delivery_date") else None,
            "receivingNotes": grn["receiving_notes"],
            "attachmentUrl": grn["attachment_url"],
            "receivedBy": grn["received_by"],
        },
        "items": [
            {
                "id": str(it["id"]),
                "inventoryItemId": str(it["inventory_item_id"]),
                "itemName": it["item_name"],
                "unit": it["unit"],
                "orderedQty": float(it["ordered_qty"]),
                "receivedQty": float(it["received_qty"]),
                "acceptedQty": float(it["accepted_qty"]),
                "rejectedQty": float(it["rejected_qty"]),
                "damagedQty": float(it["damaged_qty"]),
                "missingQty": float(it["missing_qty"]),
                "unitCost": float(it["unit_cost"]),
                "stockMovementId": str(it["stock_movement_id"]) if it.get("stock_movement_id") else None,
                "notes": it["notes"],
            }
            for it in items
        ],
    }


@router.get("/api/v1/finance/inventory")
async def get_hotel_wide_inventory_overview(
    property_id: str | None = Query(default=None),
    storage_location: str | None = Query(default=None),
    alert_only: bool = Query(default=False),
    ctx: TenantContext = Depends(require_permission("finance:procurement:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    org_id, prop_id = str(ctx.organization_id), str(prop["id"])
    clauses = ["organization_id = :org", "property_id = :pid"]
    params: dict[str, Any] = {"org": org_id, "pid": prop_id}
    if storage_location and storage_location != "All":
        clauses.append("COALESCE(storage_location, 'Main Store') = :loc")
        params["loc"] = storage_location.strip()
    if alert_only:
        clauses.append("(current_stock <= min_par_level OR (expiry_date IS NOT NULL AND expiry_date <= CURRENT_DATE + INTERVAL '7 days'))")
    rows = (
        await session.execute(
            text(f"SELECT * FROM kit.inventory_items WHERE {' AND '.join(clauses)} ORDER BY ingredient_name ASC"),
            params,
        )
    ).mappings().all()
    today = date.today()
    items = []
    for r in rows:
        exp_d = r.get("expiry_date")
        expiring = bool(exp_d and exp_d <= today + timedelta(days=7))
        cur_s = float(r["current_stock"] or 0)
        par_s = float(r["min_par_level"] or 0)
        alert = "out_of_stock" if cur_s <= 0 else ("low" if cur_s <= par_s else ("expiring" if expiring else "healthy"))
        items.append(
            {
                "id": str(r["id"]),
                "sku": r.get("sku") or "",
                "itemName": r["ingredient_name"],
                "category": r["category"],
                "unit": r["unit"],
                "storageLocation": r.get("storage_location") or "Main Store",
                "currentStock": cur_s,
                "minParLevel": par_s,
                "lastUnitCost": float(r["last_unit_cost"] or 0),
                "stockValuation": round(cur_s * float(r["last_unit_cost"] or 0), 2),
                "expiryDate": exp_d.isoformat() if exp_d else None,
                "alertStatus": alert,
            }
        )
    return {
        "currency": prop["currency_code"] or "USD",
        "storageLocations": list(STOCK_STORAGE_LOCATIONS),
        "items": items,
    }


# ---------------------------------------------------------------------------
# E4: Financial Overview & Income-vs-Expense Reports (Zero Double Counting)
# ---------------------------------------------------------------------------
async def _compute_income_expense_dataset(
    session: AsyncSession,
    *,
    org_id: str,
    prop: dict[str, Any],
    d_from: date,
    d_to: date,
    department: str | None = None,
    outlet_id: str | None = None,
    expense_category: str | None = None,
    income_category: str | None = None,
) -> dict[str, Any]:
    prop_id = str(prop["id"])
    curr = prop["currency_code"] or "USD"

    # 1. Room Revenue (recognized by stay check_in_date excluding Cancelled/No-Show; taxes tracked separately!)
    res_row = (
        await session.execute(
            text(
                """
                SELECT
                    COALESCE(SUM(COALESCE(NULLIF(total_amount, 0), nightly_rate * nights + tax_amount) - COALESCE(tax_amount, 0)), 0) AS room_net,
                    COALESCE(SUM(COALESCE(tax_amount, 0)), 0) AS room_tax,
                    COALESCE(SUM(COALESCE(discount_amount, 0)), 0) AS room_disc
                FROM res.reservations
                WHERE organization_id = :org AND property_id = :pid
                  AND booking_status NOT IN ('Cancelled', 'No-Show')
                  AND check_in_date >= :df AND check_in_date <= :dt
                """
            ),
            {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to},
        )
    ).mappings().first()

    # 2. Ancillary Non-Room & Non-F&B Folio Charges (prevents double-counting F&B Room Service & Night Audit room lines)
    folio_anc_row = (
        await session.execute(
            text(
                """
                SELECT
                    COALESCE(SUM(fi.amount) FILTER (WHERE fi.is_credit = FALSE AND fi.amount > 0), 0) AS anc_net,
                    COALESCE(SUM(COALESCE(fi.tax_amount, 0)) FILTER (WHERE fi.is_credit = FALSE), 0) AS anc_tax
                FROM bil.folio_items fi
                JOIN bil.folios f ON f.id = fi.folio_id
                WHERE fi.organization_id = :org AND f.property_id = :pid
                  AND fi.is_voided = FALSE
                  AND COALESCE(fi.category, '') NOT IN ('room', 'room_charge', 'fnb', 'tax')
                  AND COALESCE(fi.charge_date, CURRENT_DATE) >= :df AND COALESCE(fi.charge_date, CURRENT_DATE) <= :dt
                """
            ),
            {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to},
        )
    ).mappings().first()

    # 3. F&B Orders Earned Revenue (grouped by Restaurant/Cafe/Takeaway vs Bar vs Room Service; excludes taxes & refunds)
    out_filter = " AND o.outlet_id = :oid" if outlet_id else ""
    fnb_rows = (
        await session.execute(
            text(
                f"""
                SELECT
                    CASE
                        WHEN o.order_type = 'room_service' THEN 'Room Service'
                        WHEN COALESCE(out.outlet_type, '') = 'bar' THEN 'Bar Sales'
                        ELSE 'Restaurant & Cafe Sales'
                    END AS src_cat,
                    COALESCE(SUM(GREATEST(0, o.subtotal + o.modifier_total - o.discount_total)), 0) AS net_amt,
                    COALESCE(SUM(o.service_charge_total), 0) AS svc_amt,
                    COALESCE(SUM(o.discount_total), 0) AS disc_amt,
                    COALESCE(SUM(o.tax_total), 0) AS tax_amt,
                    COALESCE(SUM(o.refunded_amount), 0) AS ref_amt
                FROM fnb.orders o
                LEFT JOIN fnb.outlets out ON out.id = o.outlet_id
                WHERE o.organization_id = :org AND o.property_id = :pid
                  AND o.order_status <> 'CANCELLED'
                  AND DATE(o.created_at) >= :df AND DATE(o.created_at) <= :dt
                  {out_filter}
                GROUP BY 1
                """
            ),
            {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to, "oid": outlet_id},
        )
    ).mappings().all()

    # 4. Separate Cash Received Metric (Payments date ≠ Income recognition date!)
    fnb_cash_row = (
        await session.execute(
            text(
                "SELECT COALESCE(SUM(amount) FILTER (WHERE status <> 'REFUNDED'), 0) AS fnb_cash, "
                "       COALESCE(SUM(refunded_amount), 0) AS fnb_ref "
                "FROM fnb.payments WHERE organization_id = :org AND property_id = :pid "
                "AND payment_method <> 'Room Charge' AND DATE(created_at) >= :df AND DATE(created_at) <= :dt"
            ),
            {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to},
        )
    ).mappings().first()
    pms_cash_row = (
        await session.execute(
            text(
                "SELECT COALESCE(SUM(p.amount) FILTER (WHERE p.status NOT IN ('Refunded', 'Failed') AND p.amount > 0), 0) AS pms_cash, "
                "       COALESCE(SUM(ABS(p.amount)) FILTER (WHERE p.amount < 0 OR p.status = 'Refunded'), 0) AS pms_ref "
                "FROM bil.payments p JOIN bil.folios f ON f.id = p.folio_id "
                "WHERE p.organization_id = :org AND f.property_id = :pid "
                "AND DATE(p.created_at) >= :df AND DATE(p.created_at) <= :dt"
            ),
            {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to},
        )
    ).mappings().first()

    # 5. Approved Operating Expenses Breakdown (never includes REJECTED / CANCELLED / DRAFT / PENDING_APPROVAL)
    exp_clauses = [
        "organization_id = :org",
        "property_id = :pid",
        "COALESCE(approval_status, 'APPROVED') = 'APPROVED'",
        "bill_date >= :df",
        "bill_date <= :dt",
    ]
    exp_params: dict[str, Any] = {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to}
    if department and department != "All":
        exp_clauses.append("COALESCE(department, 'General') = :dept")
        exp_params["dept"] = department.strip()
    if expense_category and expense_category != "All":
        exp_clauses.append("category = :cat")
        exp_params["cat"] = expense_category.strip()
    if outlet_id:
        exp_clauses.append("outlet_id = :oid")
        exp_params["oid"] = outlet_id

    exp_by_cat = (
        await session.execute(
            text(
                f"SELECT category, COALESCE(department, 'General') AS department, COALESCE(SUM(amount), 0) AS amt, COALESCE(SUM(COALESCE(paid_amount, 0)), 0) AS paid_amt "
                f"FROM bil.expenses WHERE {' AND '.join(exp_clauses)} GROUP BY category, COALESCE(department, 'General') ORDER BY amt DESC"
            ),
            exp_params,
        )
    ).mappings().all()

    room_net = d2(res_row["room_net"] if res_row else 0)
    room_tax = d2(res_row["room_tax"] if res_row else 0)
    room_disc = d2(res_row["room_disc"] if res_row else 0)
    anc_net = d2(folio_anc_row["anc_net"] if folio_anc_row else 0)
    anc_tax = d2(folio_anc_row["anc_tax"] if folio_anc_row else 0)

    income_by_source: dict[str, Decimal] = {}
    if not department or department in ("All", "Rooms / Accommodation", "Front Desk"):
        if room_net > 0:
            income_by_source["Room Revenue"] = room_net
        if anc_net > 0:
            income_by_source["Other Services & Ancillary"] = anc_net

    fnb_tax = Decimal("0.00")
    fnb_disc = Decimal("0.00")
    fnb_ref = Decimal("0.00")
    for fr in fnb_rows:
        cat_lbl = fr["src_cat"]
        if department and department not in ("All", "Kitchen & F&B", "Bar") and cat_lbl != "Room Service":
            continue
        net_v = d2(Decimal(str(fr["net_amt"] or 0)) + Decimal(str(fr["svc_amt"] or 0)) - Decimal(str(fr["ref_amt"] or 0)))
        income_by_source[cat_lbl] = d2(income_by_source.get(cat_lbl, Decimal("0.00")) + net_v)
        fnb_tax += d2(fr["tax_amt"])
        fnb_disc += d2(fr["disc_amt"])
        fnb_ref += d2(fr["ref_amt"])

    if income_category and income_category != "All":
        income_by_source = {k: v for k, v in income_by_source.items() if k == income_category}

    net_recorded_income = d2(sum(income_by_source.values(), Decimal("0.00")))
    taxes_collected = d2(room_tax + anc_tax + fnb_tax)
    discounts_total = d2(room_disc + fnb_disc)
    refunds_total = d2(fnb_ref + (Decimal(str(pms_cash_row["pms_ref"] or 0)) if pms_cash_row else Decimal("0.00")))
    gross_income = d2(net_recorded_income + discounts_total + refunds_total)
    recorded_expenses = d2(sum((Decimal(str(r["amt"])) for r in exp_by_cat), Decimal("0.00")))
    operating_result = d2(net_recorded_income - recorded_expenses)
    cash_received = d2(
        (Decimal(str(fnb_cash_row["fnb_cash"] or 0)) if fnb_cash_row else Decimal("0.00"))
        + (Decimal(str(pms_cash_row["pms_cash"] or 0)) if pms_cash_row else Decimal("0.00"))
    )

    # Category summary for expenses
    cat_agg: dict[str, float] = {}
    for r in exp_by_cat:
        cat_agg[r["category"]] = round(cat_agg.get(r["category"], 0.0) + float(r["amt"] or 0), 2)

    return {
        "currency": curr,
        "dateFrom": d_from.isoformat(),
        "dateTo": d_to.isoformat(),
        "grossIncome": float(gross_income),
        "discountsTotal": float(discounts_total),
        "refundsTotal": float(refunds_total),
        "taxesCollectedSeparately": float(taxes_collected),
        "netRecordedIncome": float(net_recorded_income),
        "recordedExpenses": float(recorded_expenses),
        "operatingResult": float(operating_result),
        "cashReceivedSeparateMetric": float(cash_received),
        "disclaimer": "Management operating view (Income minus approved operational expenses; taxes excluded from income and distinct from statutory profit/EBITDA).",
        "incomeByDepartment": [{"department": k, "amount": float(v)} for k, v in income_by_source.items()],
        "expensesByCategory": [{"category": k, "amount": v} for k, v in sorted(cat_agg.items(), key=lambda x: x[1], reverse=True)],
    }


@router.get("/api/v1/finance/overview")
async def get_finance_overview_dashboard(
    property_id: str | None = Query(default=None),
    month: str | None = Query(default=None),
    date_from: date | None = Query(default=None),
    date_to: date | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("finance:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    org_id, prop_id = str(ctx.organization_id), str(prop["id"])
    today = date.today()
    ym = (month or today.strftime("%Y-%m")).strip()
    y, m = int(ym.split("-")[0]), int(ym.split("-")[1])
    m_start = date(y, m, 1)
    m_end = (date(y + 1, 1, 1) - timedelta(days=1)) if m == 12 else (date(y, m + 1, 1) - timedelta(days=1))
    d_from = date_from or m_start
    d_to = date_to or m_end

    today_stats = await _compute_income_expense_dataset(session, org_id=org_id, prop=prop, d_from=today, d_to=today)
    period_stats = await _compute_income_expense_dataset(session, org_id=org_id, prop=prop, d_from=d_from, d_to=d_to)

    # Pending approvals, approved unpaid bills, reconciliation warnings & budget alerts
    pending_row = (
        await session.execute(
            text(
                "SELECT COUNT(*) AS pend_cnt, COALESCE(SUM(amount), 0) AS pend_amt, "
                "       COUNT(*) FILTER (WHERE COALESCE(approval_status, 'APPROVED') = 'APPROVED' AND COALESCE(payment_status, 'UNPAID') <> 'PAID') AS unp_cnt, "
                "       COALESCE(SUM(amount - COALESCE(paid_amount, 0)) FILTER (WHERE COALESCE(approval_status, 'APPROVED') = 'APPROVED' AND COALESCE(payment_status, 'UNPAID') <> 'PAID'), 0) AS unp_amt "
                "FROM bil.expenses WHERE organization_id = :org AND property_id = :pid AND COALESCE(approval_status, 'APPROVED') IN ('PENDING_APPROVAL','CLARIFICATION_REQUESTED','APPROVED')"
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().first()

    shift_warns = (
        await session.execute(
            text(
                "SELECT shift_code, variance, reconciliation_status, closed_at FROM fnb.cashier_shifts "
                "WHERE organization_id = :org AND property_id = :pid AND status = 'CLOSED' AND ABS(COALESCE(variance, 0)) > 0.01 ORDER BY closed_at DESC LIMIT 10"
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()

    recent_exp = (
        await session.execute(
            text(
                "SELECT code, title, category, amount, currency, bill_date, approval_status, payment_status FROM bil.expenses "
                "WHERE organization_id = :org AND property_id = :pid ORDER BY created_at DESC LIMIT 8"
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()

    budget_row = (
        await session.execute(
            text("SELECT COALESCE(SUM(budget_amount), 0) FROM bil.expense_budgets WHERE organization_id = :org AND property_id = :pid AND period_key = :pk AND is_active = TRUE"),
            {"org": org_id, "pid": prop_id, "pk": ym},
        )
    ).scalar() or 0

    bud_tot = float(budget_row)
    bud_util_pct = round((period_stats["recordedExpenses"] / bud_tot) * 100.0, 1) if bud_tot > 0 else 0.0

    # Time series across period (daily buckets)
    series_rows = (
        await session.execute(
            text(
                "SELECT bill_date AS d, COALESCE(SUM(amount), 0) AS exp_amt "
                "FROM bil.expenses WHERE organization_id = :org AND property_id = :pid AND COALESCE(approval_status, 'APPROVED') = 'APPROVED' AND bill_date >= :df AND bill_date <= :dt "
                "GROUP BY bill_date ORDER BY bill_date ASC"
            ),
            {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to},
        )
    ).mappings().all()
    rev_series = (
        await session.execute(
            text(
                "SELECT check_in_date AS d, COALESCE(SUM(COALESCE(NULLIF(total_amount, 0), nightly_rate * nights + tax_amount) - COALESCE(tax_amount, 0)), 0) AS rev_amt "
                "FROM res.reservations WHERE organization_id = :org AND property_id = :pid AND booking_status NOT IN ('Cancelled','No-Show') AND check_in_date >= :df AND check_in_date <= :dt "
                "GROUP BY check_in_date ORDER BY check_in_date ASC"
            ),
            {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to},
        )
    ).mappings().all()
    fnb_series = (
        await session.execute(
            text(
                "SELECT DATE(created_at) AS d, COALESCE(SUM(GREATEST(0, subtotal + modifier_total - discount_total + service_charge_total - refunded_amount)), 0) AS fnb_amt "
                "FROM fnb.orders WHERE organization_id = :org AND property_id = :pid AND order_status <> 'CANCELLED' AND DATE(created_at) >= :df AND DATE(created_at) <= :dt "
                "GROUP BY DATE(created_at) ORDER BY DATE(created_at) ASC"
            ),
            {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to},
        )
    ).mappings().all()

    timeline_map: dict[str, dict[str, float]] = {}
    for r in rev_series:
        k = r["d"].isoformat()
        timeline_map.setdefault(k, {"income": 0.0, "expenses": 0.0})["income"] += float(r["rev_amt"] or 0)
    for r in fnb_series:
        k = r["d"].isoformat()
        timeline_map.setdefault(k, {"income": 0.0, "expenses": 0.0})["income"] += float(r["fnb_amt"] or 0)
    for r in series_rows:
        k = r["d"].isoformat()
        timeline_map.setdefault(k, {"income": 0.0, "expenses": 0.0})["expenses"] += float(r["exp_amt"] or 0)

    return {
        "currency": prop["currency_code"] or "USD",
        "period": {"from": d_from.isoformat(), "to": d_to.isoformat(), "month": ym},
        "today": {
            "income": today_stats["netRecordedIncome"],
            "expenses": today_stats["recordedExpenses"],
            "operatingResult": today_stats["operatingResult"],
        },
        "monthly": period_stats,
        "budgetSummary": {
            "totalBudget": round(bud_tot, 2),
            "approvedSpent": period_stats["recordedExpenses"],
            "utilizationPct": bud_util_pct,
        },
        "pendingApprovals": {
            "count": int(pending_row["pend_cnt"] or 0) if pending_row else 0,
            "amount": round(float(pending_row["pend_amt"] or 0), 2) if pending_row else 0.0,
        },
        "unpaidApprovedExpenses": {
            "count": int(pending_row["unp_cnt"] or 0) if pending_row else 0,
            "amount": round(float(pending_row["unp_amt"] or 0), 2) if pending_row else 0.0,
        },
        "cashReconciliationWarnings": [
            {"shiftCode": w["shift_code"], "variance": float(w["variance"]), "state": w["reconciliation_status"]}
            for w in shift_warns
        ],
        "timeSeries": [
            {"date": k, "income": round(v["income"], 2), "expenses": round(v["expenses"], 2)}
            for k, v in sorted(timeline_map.items())
        ],
        "recentTransactions": [
            {
                "code": e["code"],
                "title": e["title"] or e["category"],
                "category": e["category"],
                "amount": float(e["amount"]),
                "currency": e["currency"],
                "date": e["bill_date"].isoformat() if e.get("bill_date") else "",
                "approvalStatus": e["approval_status"],
                "paymentStatus": e["payment_status"],
            }
            for e in recent_exp
        ],
    }


@router.get("/api/v1/finance/reports/income-expenses")
async def report_income_vs_expenses(
    property_id: str | None = Query(default=None),
    date_from: date | None = Query(default=None),
    date_to: date | None = Query(default=None),
    department: str | None = Query(default=None),
    outlet_id: str | None = Query(default=None),
    expense_category: str | None = Query(default=None),
    income_category: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("finance:reports:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    today = date.today()
    d_from = date_from or date(today.year, today.month, 1)
    d_to = date_to or today
    return await _compute_income_expense_dataset(
        session,
        org_id=str(ctx.organization_id),
        prop=prop,
        d_from=d_from,
        d_to=d_to,
        department=department,
        outlet_id=outlet_id,
        expense_category=expense_category,
        income_category=income_category,
    )


@router.get("/api/v1/finance/reports/cash")
async def report_cash_management(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("finance:reports:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    org_id, prop_id = str(ctx.organization_id), str(prop["id"])
    shifts = await list_finance_cash_shifts(property_id=prop_id, ctx=ctx, session=session)
    by_cashier: dict[str, dict[str, Any]] = {}
    for s in shifts:
        c = by_cashier.setdefault(s["cashierName"], {"cashierName": s["cashierName"], "shiftCount": 0, "cashSales": 0.0, "totalVariance": 0.0})
        c["shiftCount"] += 1
        c["cashSales"] = round(c["cashSales"] + s["cashSales"], 2)
        if s["variance"] is not None:
            c["totalVariance"] = round(c["totalVariance"] + s["variance"], 2)
    return {"currency": prop["currency_code"] or "USD", "shifts": shifts, "cashierPerformance": list(by_cashier.values())}


@router.get("/api/v1/finance/reports/procurement")
async def report_procurement(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("finance:reports:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    org_id, prop_id = str(ctx.organization_id), str(prop["id"])
    pos = (
        await session.execute(
            text("SELECT supplier_name, status, COUNT(*) AS cnt, COALESCE(SUM(total_cost), 0) AS tot FROM fnb.purchase_orders WHERE organization_id = :org AND property_id = :pid GROUP BY supplier_name, status ORDER BY tot DESC"),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()
    grn_cnt = (
        await session.execute(
            text("SELECT COUNT(*) FROM fnb.goods_received_notes WHERE organization_id = :org AND property_id = :pid"),
            {"org": org_id, "pid": prop_id},
        )
    ).scalar() or 0
    return {
        "currency": prop["currency_code"] or "USD",
        "grnCount": int(grn_cnt),
        "bySupplierStatus": [{"supplierName": r["supplier_name"], "status": r["status"], "count": int(r["cnt"]), "total": float(r["tot"])} for r in pos],
    }


# ---------------------------------------------------------------------------
# Part 8: Filtered Real CSV & Excel (.xlsx) Exports + Job History
# ---------------------------------------------------------------------------
@router.get("/api/v1/finance/exports")
async def list_finance_export_jobs(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("finance:exports:run")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    rows = (
        await session.execute(
            text("SELECT * FROM bil.finance_export_jobs WHERE organization_id = :org AND property_id = :pid ORDER BY created_at DESC LIMIT 50"),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "exportCode": r["export_code"],
            "exportType": r["export_type"],
            "exportFormat": r["export_format"],
            "status": r["status"],
            "rowCount": int(r["row_count"] or 0),
            "fileName": r["file_name"],
            "downloadUrl": f"/api/v1/finance/exports/{r['id']}/download",
            "requestedBy": r["requested_by"],
            "createdAt": r["created_at"].isoformat() if r.get("created_at") else None,
        }
        for r in rows
    ]


@router.post("/api/v1/finance/exports", status_code=status.HTTP_201_CREATED)
async def generate_finance_export(
    body: ExportCreateRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("finance:exports:run")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, body.propertyId)
    org_id, prop_id = str(ctx.organization_id), str(prop["id"])
    today = date.today()
    d_from = body.dateFrom or date(today.year, today.month, 1)
    d_to = body.dateTo or today
    etype = body.exportType.strip().lower()
    fmt = body.exportFormat.strip().lower()

    headers: list[str] = []
    rows_data: list[list[Any]] = []
    sheets: list[dict[str, Any]] = []

    if etype == "expenses":
        clauses = ["organization_id = :org", "property_id = :pid", "bill_date >= :df", "bill_date <= :dt"]
        p: dict[str, Any] = {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to}
        if body.category and body.category != "All":
            clauses.append("category = :cat")
            p["cat"] = body.category
        if body.department and body.department != "All":
            clauses.append("department = :dept")
            p["dept"] = body.department
        if body.supplierId:
            clauses.append("CAST(supplier_id AS text) = :sid")
            p["sid"] = body.supplierId
        if body.statusFilter and body.statusFilter != "All":
            clauses.append("COALESCE(approval_status, 'APPROVED') = :st")
            p["st"] = body.statusFilter.upper()
        recs = (await session.execute(text(f"SELECT * FROM bil.expenses WHERE {' AND '.join(clauses)} ORDER BY bill_date DESC"), p)).mappings().all()
        headers = ["Code", "Date", "Title", "Category", "Department", "Vendor", "Supplier Invoice", "Amount", "Paid Amount", "Currency", "Payment Method", "Approval Status", "Payment Status", "Submitted By", "Approved By"]
        cat_sum: dict[str, Decimal] = {}
        tot_amt = Decimal("0.00")
        for r in recs:
            amt_d = d2(r["amount"])
            tot_amt += amt_d
            cat_sum[r["category"]] = cat_sum.get(r["category"], Decimal("0.00")) + amt_d
            rows_data.append([r["code"], r["bill_date"], r.get("title") or r["category"], r["category"], r.get("department") or "General", r.get("vendor") or "", r.get("supplier_invoice_no") or "", amt_d, d2(r.get("paid_amount") or 0), r["currency"], r.get("payment_method") or "", r.get("approval_status") or "APPROVED", r.get("payment_status") or "UNPAID", r.get("submitted_by") or r.get("recorded_by") or "", r.get("approved_by") or ""])
        sheets = [
            {"name": "Expenses", "title": "Operational Expense Ledger", "subtitle": f"Period {d_from} to {d_to}", "headers": headers, "rows": rows_data, "totalsRow": ["TOTAL", "", "", "", "", "", "", tot_amt, "", prop["currency_code"], "", "", "", "", ""]},
            {"name": "Category Breakdown", "title": "Expenses by Category", "subtitle": f"Period {d_from} to {d_to}", "headers": ["Category", "Total Amount"], "rows": [[k, v] for k, v in sorted(cat_sum.items(), key=lambda x: x[1], reverse=True)], "totalsRow": ["TOTAL", tot_amt]},
        ]
    elif etype == "expense_approvals":
        recs = (await session.execute(text("SELECT ea.*, e.code, e.title FROM bil.expense_approvals ea JOIN bil.expenses e ON e.id = ea.expense_id WHERE ea.organization_id = :org AND ea.property_id = :pid AND DATE(ea.created_at) >= :df AND DATE(ea.created_at) <= :dt ORDER BY ea.created_at DESC"), {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to})).mappings().all()
        headers = ["Timestamp", "Expense Code", "Title", "Previous Status", "New Status", "Action", "Actor", "Role", "Policy Exception", "Comment"]
        rows_data = [[r["created_at"], r["code"], r["title"], r["previous_status"], r["new_status"], r["action"], r["actor_email"], r["actor_role"], str(bool(r["policy_exception"])), r["comment"]] for r in recs]
    elif etype == "budgets":
        pk = (body.month or d_from.strftime("%Y-%m")).strip()
        recs = (await session.execute(text("SELECT * FROM bil.expense_budgets WHERE organization_id = :org AND property_id = :pid AND period_key = :pk ORDER BY category ASC"), {"org": org_id, "pid": prop_id, "pk": pk})).mappings().all()
        headers = ["Period", "Category", "Department", "Budget Amount", "Currency", "Created By"]
        rows_data = [[r["period_key"], r["category"], r["department"] or "All Departments", d2(r["budget_amount"]), r["currency"], r["created_by"]] for r in recs]
    elif etype == "cash_shifts":
        recs = (await session.execute(text("SELECT s.*, cr.code AS reg_code, cr.name AS reg_name FROM fnb.cashier_shifts s JOIN fnb.cash_registers cr ON cr.id = s.register_id WHERE s.organization_id = :org AND s.property_id = :pid AND DATE(s.opened_at) >= :df AND DATE(s.opened_at) <= :dt ORDER BY s.opened_at DESC"), {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to})).mappings().all()
        headers = ["Shift Code", "Register", "Department", "Cashier", "Status", "Reconciliation", "Opening Balance", "Cash Sales", "Cash Paid Out", "Cash Refunds", "Adjustments", "Expected Cash", "Actual Cash", "Variance", "Opened At", "Closed At"]
        rows_data = [[r["shift_code"], r["reg_name"], r.get("department") or "", r["cashier_name"], r["status"], r.get("reconciliation_status") or "", d2(r["opening_balance"]), d2(r["cash_sales"]), d2(r.get("cash_paid_out") or 0), d2(r["cash_refunds"]), d2(r["cash_adjustments"]), d2(r["expected_cash"]), d2(r["actual_cash"]) if r.get("actual_cash") is not None else "", d2(r["variance"]) if r.get("variance") is not None else "", r["opened_at"], r["closed_at"] or ""] for r in recs]
    elif etype == "cash_movements":
        recs = (await session.execute(text("SELECT cm.*, s.shift_code FROM bil.cash_movements cm JOIN fnb.cashier_shifts s ON s.id = cm.shift_id WHERE cm.organization_id = :org AND cm.property_id = :pid AND DATE(cm.created_at) >= :df AND DATE(cm.created_at) <= :dt ORDER BY cm.created_at DESC"), {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to})).mappings().all()
        headers = ["Movement Code", "Shift Code", "Direction", "Type", "Amount", "Currency", "Ref Type", "Ref ID", "Description", "Cashier", "Timestamp"]
        rows_data = [[r["movement_code"], r["shift_code"], r["direction"], r["movement_type"], d2(r["amount"]), r["currency"], r["reference_type"], r["reference_id"], r["description"], r["cashier_email"], r["created_at"]] for r in recs]
    elif etype == "cash_reconciliations":
        recs = (await session.execute(text("SELECT cr.*, s.shift_code FROM bil.cash_reconciliations cr JOIN fnb.cashier_shifts s ON s.id = cr.shift_id WHERE cr.organization_id = :org AND cr.property_id = :pid AND DATE(cr.created_at) >= :df AND DATE(cr.created_at) <= :dt ORDER BY cr.created_at DESC"), {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to})).mappings().all()
        headers = ["Shift Code", "Action Type", "Expected Cash", "Actual Cash", "Variance", "State", "Adjustment Delta", "Reason", "Actor", "Timestamp"]
        rows_data = [[r["shift_code"], r["action_type"], d2(r["expected_cash"]), d2(r["actual_cash"]), d2(r["variance"]), r["reconciliation_state"], d2(r["adjustment_delta"]), r["reason"], r["actor_email"], r["created_at"]] for r in recs]
    elif etype == "suppliers":
        recs = (await session.execute(text("SELECT * FROM fnb.suppliers WHERE organization_id = :org AND property_id = :pid ORDER BY name ASC"), {"org": org_id, "pid": prop_id})).mappings().all()
        headers = ["Supplier Code", "Name", "Category", "Contact", "Phone", "Email", "Tax Number", "External Accounting ID", "Accounting Code", "Terms", "Currency", "Active"]
        rows_data = [[r.get("supplier_code") or "", r["name"], r.get("category") or "General", r["contact_name"], r["phone"], r["email"], r.get("tax_number") or "", r.get("external_accounting_id") or "", r.get("accounting_code") or "", r["payment_terms"], r.get("default_currency") or prop["currency_code"], str(bool(r["is_active"]))] for r in recs]
    elif etype == "purchase_orders":
        recs = (await session.execute(text("SELECT * FROM fnb.purchase_orders WHERE organization_id = :org AND property_id = :pid AND COALESCE(order_date, DATE(created_at)) >= :df AND COALESCE(order_date, DATE(created_at)) <= :dt ORDER BY created_at DESC"), {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to})).mappings().all()
        headers = ["PO Number", "Order Date", "Supplier", "Department", "Destination Store", "Status", "Subtotal", "Total Cost", "Currency", "Created By", "Approved By"]
        rows_data = [[r["po_number"], r.get("order_date") or r["created_at"].date(), r["supplier_name"], r.get("department") or "", r.get("destination_location") or "", r["status"], d2(r.get("subtotal") or r["total_cost"]), d2(r["total_cost"]), r.get("currency") or prop["currency_code"], r["created_by"], r.get("approved_by") or ""] for r in recs]
    elif etype == "goods_received":
        recs = (await session.execute(text("SELECT * FROM fnb.goods_received_notes WHERE organization_id = :org AND property_id = :pid AND delivery_date >= :df AND delivery_date <= :dt ORDER BY created_at DESC"), {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to})).mappings().all()
        headers = ["GRN Number", "Delivery Date", "PO Number", "Supplier", "Location", "Delivery Note", "Supplier Invoice", "Status", "Received By"]
        rows_data = [[r["grn_number"], r["delivery_date"], r["po_number"], r["supplier_name"], r["destination_location"], r["delivery_note_no"], r["supplier_invoice_ref"], r["status"], r["received_by"]] for r in recs]
    elif etype == "stock_movements":
        recs = (await session.execute(text("SELECT * FROM fnb.stock_movements WHERE organization_id = :org AND property_id = :pid AND DATE(created_at) >= :df AND DATE(created_at) <= :dt ORDER BY created_at DESC"), {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to})).mappings().all()
        headers = ["Timestamp", "Item", "Type", "Delta", "Unit", "Stock Before", "Stock After", "Unit Cost", "Location", "Reference", "Reason", "Actor"]
        rows_data = [[r["created_at"], r["ingredient_name"], r["movement_type"], d4(r["quantity_delta"]), r["unit"], d4(r["stock_before"]), d4(r["stock_after"]), d2(r["unit_cost"]), r["storage_location"], r["reference_code"], r["reason"], r["actor_email"]] for r in recs]
    elif etype in ("income", "income_expenses"):
        ds = await _compute_income_expense_dataset(session, org_id=org_id, prop=prop, d_from=d_from, d_to=d_to, department=body.department, outlet_id=body.outletId, expense_category=body.category)
        headers = ["Section", "Category / Department", "Amount", "Currency"]
        for row_inc in ds["incomeByDepartment"]:
            rows_data.append(["Income", row_inc["department"], Decimal(str(row_inc["amount"])), ds["currency"]])
        if etype == "income_expenses":
            for row_exp in ds["expensesByCategory"]:
                rows_data.append(["Expense", row_exp["category"], Decimal(str(row_exp["amount"])), ds["currency"]])
            rows_data.append(["Summary", "Taxes Collected Separately", Decimal(str(ds["taxesCollectedSeparately"])), ds["currency"]])
            rows_data.append(["Summary", "Cash Received (Separate)", Decimal(str(ds["cashReceivedSeparateMetric"])), ds["currency"]])
            rows_data.append(["Summary", "Operating Result (Net Income - Expenses)", Decimal(str(ds["operatingResult"])), ds["currency"]])
    else:
        raise HTTPException(status_code=422, detail=f"Unsupported export type '{body.exportType}'")

    if not sheets:
        sheets = [{"name": etype[:30], "title": f"VORWIK Finance Export: {etype.replace('_', ' ').title()}", "subtitle": f"Period {d_from} to {d_to}", "headers": headers, "rows": rows_data}]

    eseq = (await session.execute(text("SELECT nextval('bil.export_seq')"))).scalar() or 9001
    ecode = f"EXPJ-{eseq}"
    eid = str(uuid4())

    if fmt == "xlsx":
        payload_bytes = build_xlsx_bytes(sheets=sheets, property_name=prop["name"])
        mime = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        ext = "xlsx"
    else:
        payload_bytes = build_csv_bytes(headers, rows_data)
        mime = "text/csv; charset=utf-8"
        ext = "csv"

    fname = f"vorvik_{etype}_{d_from.isoformat()}_{d_to.isoformat()}.{ext}"
    backend, obj_key = await store_finance_attachment(
        attachment_id=eid,
        organization_id=org_id,
        property_id=prop_id,
        folder="exports",
        raw_bytes=payload_bytes,
        mime_type=mime,
        ext=ext,
    )
    await session.execute(
        text(
            "INSERT INTO bil.finance_export_jobs (id, organization_id, property_id, export_code, export_type, export_format, status, filters_json, row_count, file_name, mime_type, storage_backend, object_key, requested_by, completed_at) "
            "VALUES (:id, :org, :pid, :ec, :et, :ef, 'COMPLETED', CAST(:fj AS jsonb), :rc, :fn, :mt, :sb, :ok, :by, NOW())"
        ),
        {
            "id": eid,
            "org": org_id,
            "pid": prop_id,
            "ec": ecode,
            "et": etype,
            "ef": fmt,
            "fj": json.dumps({"dateFrom": d_from.isoformat(), "dateTo": d_to.isoformat(), "category": body.category, "department": body.department}),
            "rc": len(rows_data),
            "fn": fname,
            "mt": mime,
            "sb": backend,
            "ok": obj_key,
            "by": ctx.email,
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="finance.export_generated",
        entity_ref=ecode,
        metadata={"exportType": etype, "format": fmt, "rowCount": len(rows_data)},
        ip_address=client_ip(request),
    )
    await session.commit()
    return {
        "id": eid,
        "exportCode": ecode,
        "exportType": etype,
        "exportFormat": fmt,
        "status": "COMPLETED",
        "rowCount": len(rows_data),
        "fileName": fname,
        "downloadUrl": f"/api/v1/finance/exports/{eid}/download",
    }


@router.get("/api/v1/finance/exports/{export_id}")
async def get_finance_export_job(
    export_id: str,
    ctx: TenantContext = Depends(require_permission("finance:exports:run")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text("SELECT * FROM bil.finance_export_jobs WHERE organization_id = :org AND (CAST(id AS text) = :eid OR export_code = :eid)"),
            {"org": str(ctx.organization_id), "eid": export_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Export job not found")
    ctx.assert_tenant_scope(str(ctx.organization_id), str(row["property_id"]))
    return {
        "id": str(row["id"]),
        "exportCode": row["export_code"],
        "exportType": row["export_type"],
        "exportFormat": row["export_format"],
        "status": row["status"],
        "rowCount": int(row["row_count"] or 0),
        "fileName": row["file_name"],
        "downloadUrl": f"/api/v1/finance/exports/{row['id']}/download",
    }


@router.get("/api/v1/finance/exports/{export_id}/download")
async def download_finance_export_file(
    export_id: str,
    ctx: TenantContext = Depends(require_permission("finance:exports:run")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_finance_schemas(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text("SELECT * FROM bil.finance_export_jobs WHERE organization_id = :org AND (CAST(id AS text) = :eid OR export_code = :eid)"),
            {"org": str(ctx.organization_id), "eid": export_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Export file not found")
    ctx.assert_tenant_scope(str(ctx.organization_id), str(row["property_id"]))
    raw = await load_accommodation_image(row["storage_backend"], row["object_key"])
    return Response(
        content=raw,
        media_type=row["mime_type"],
        headers={"Content-Disposition": f'attachment; filename="{row["file_name"]}"', "Cache-Control": "private, no-store"},
    )
