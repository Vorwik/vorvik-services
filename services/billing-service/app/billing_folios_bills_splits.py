"""
VORWIK Requirement 4.5 — Master Folio, Multiple Bills & Payers, Split Charges,
Idempotent Source Posting, Advances & Payment Allocations.
"""

from __future__ import annotations

import hashlib
import hmac
import json
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

from fastapi import APIRouter, Depends, Header, HTTPException, Request, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.billing_engine import (
    calculate_tax_breakdown,
    compute_split_allocations,
    d_money,
)
from vorvik_shared.database import get_db_session, set_tenant_rls_context
from vorvik_shared.domain import write_outbox_event
from vorvik_shared.events import trigger_outbox_relay
from vorvik_shared.security import TenantContext, require_permission, resolve_webhook_secret

from billing_foundation import (
    audit_billing_action,
    ensure_billing_4_5_schemas,
    ensure_default_bills_for_folio,
    get_active_tax_rules,
    recompute_master_folio_and_bills,
    resolve_billing_property,
    resolve_open_business_date,
)

router = APIRouter()


class BillCreateRequest(BaseModel):
    label: str = Field(min_length=2, max_length=120)
    payerType: str = Field(default="guest")  # guest | company | institution | other
    payerName: str = Field(default="", max_length=160)
    payerEmail: str = Field(default="", max_length=160)
    payerPhone: str = Field(default="", max_length=64)
    payerTaxId: str = Field(default="", max_length=80)
    payerAddress: str = Field(default="", max_length=500)
    corporateAccountId: str | None = None


class BillUpdateRequest(BaseModel):
    label: str | None = Field(default=None, max_length=120)
    payerType: str | None = None
    payerName: str | None = Field(default=None, max_length=160)
    payerEmail: str | None = Field(default=None, max_length=160)
    payerPhone: str | None = Field(default=None, max_length=64)
    payerTaxId: str | None = Field(default=None, max_length=80)
    payerAddress: str | None = Field(default=None, max_length=500)
    corporateAccountId: str | None = None
    finalize: bool | None = None


class IdempotentChargeCreate(BaseModel):
    category: str = Field(default="fnb")
    description: str = Field(min_length=2, max_length=220)
    quantity: Decimal = Field(default=Decimal("1"), gt=0, le=5000)
    unitPrice: Decimal = Field(gt=0)
    discountAmount: Decimal = Field(default=Decimal("0.00"), ge=0)
    billId: str | None = None
    windowNo: int | None = Field(default=None, ge=1, le=20)
    sourceModule: str = Field(default="manual", max_length=40)
    sourceRef: str | None = Field(default=None, max_length=160)
    serviceDate: date | None = None
    businessDate: date | None = None
    taxExempt: bool = False
    applyTax: bool = True


class MoveBillRequest(BaseModel):
    targetBillId: str


class SplitShareInput(BaseModel):
    billId: str
    percentage: Decimal | None = None
    amount: Decimal | None = None


class ChargeSplitRequest(BaseModel):
    mode: str = Field(default="percentage")  # percentage | amount
    shares: list[SplitShareInput] = Field(min_length=2)


class PaymentAllocationInput(BaseModel):
    billId: str
    amount: Decimal = Field(gt=0)


class BillingPaymentCreate(BaseModel):
    amount: Decimal = Field(gt=0)
    method: str = Field(default="Cash")
    referenceNo: str = Field(default="", max_length=120)
    payerName: str = Field(default="", max_length=160)
    isAdvance: bool = False
    status: str = Field(default="Captured")  # Captured | Pending
    billId: str | None = None
    allocations: list[PaymentAllocationInput] = Field(default_factory=list)


class AllocatePaymentRequest(BaseModel):
    allocations: list[PaymentAllocationInput] = Field(min_length=1)
    allocationType: str = Field(default="payment")  # payment | advance_apply


async def _load_folio_for_workspace(session: AsyncSession, org_id: str, code_or_id: str) -> dict[str, Any]:
    row = (
        await session.execute(
            text(
                """
                SELECT f.*, p.currency_code, p.name AS property_name, p.legal_name,
                       p.tax_id, p.address AS property_address, p.tax_mode,
                       p.tax_rate_pct, p.service_charge_pct,
                       COALESCE(p.discount_before_tax, TRUE) AS discount_before_tax,
                       COALESCE(p.auto_apply_advances, TRUE) AS auto_apply_advances,
                       p.business_date AS property_business_date
                FROM bil.folios f
                JOIN prop.properties p ON p.id = f.property_id
                WHERE f.organization_id = :org AND (f.code = :c OR CAST(f.id AS text) = :c OR f.reservation_id = :c)
                """
            ),
            {"org": org_id, "c": code_or_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Folio not found")
    return dict(row)


async def _pick_bill_for_charge(
    session: AsyncSession,
    *,
    org_id: str,
    folio_id: str,
    bills: list[dict[str, Any]],
    category: str,
    explicit_bill_id: str | None,
    explicit_window_no: int | None,
    billing_arrangement: str,
    routing_rules: dict[str, Any] | None,
) -> dict[str, Any]:
    if explicit_bill_id:
        match = next((b for b in bills if str(b["id"]) == str(explicit_bill_id)), None)
        if not match:
            raise HTTPException(status_code=404, detail="Target bill not found under this folio")
        return match
    if explicit_window_no is not None:
        match = next((b for b in bills if int(b["bill_number"]) == int(explicit_window_no)), None)
        if match:
            return match

    # Automatic reservation corporate/company routing
    cat_low = (category or "room").strip().lower()
    if billing_arrangement in ("company_all", "company_room", "company_categories", "hybrid") and len(bills) > 1:
        comp_bill = next((b for b in bills if b["payer_type"] in ("company", "institution") or int(b["bill_number"]) == 2), None)
        if comp_bill:
            if billing_arrangement == "company_all" and cat_low != "payment":
                return comp_bill
            if billing_arrangement == "company_room" and cat_low in ("room", "tax", "fee", "late_checkout", "early_checkin", "package"):
                return comp_bill
            if billing_arrangement == "company_categories":
                allowed = [str(c).lower() for c in ((routing_rules or {}).get("companyCategories") or ["room"])]
                if cat_low in allowed:
                    return comp_bill
    return bills[0]


@router.get("/api/v1/billing/folios/{code}/workspace")
async def get_folio_workspace(
    code: str,
    ctx: TenantContext = Depends(require_permission("billing:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """Unified Master Folio Workspace: stay summary, multi-bills, itemized charges with tax snapshots, advances, payments & fiscal documents."""
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    folio = await _load_folio_for_workspace(session, ctx.organization_id, code)
    fid = str(folio["id"])
    pid = str(folio["property_id"])
    bills = await ensure_default_bills_for_folio(session, org_id=ctx.organization_id, prop_id=pid, folio_id=fid, guest_name=folio["guest_name"])
    await recompute_master_folio_and_bills(session, org_id=ctx.organization_id, prop_id=pid, folio_id=fid, reservation_id=folio["reservation_id"])
    await session.commit()

    bills = (
        await session.execute(
            text("SELECT * FROM bil.bills WHERE organization_id = :org AND folio_id = :fid ORDER BY bill_number ASC"),
            {"org": ctx.organization_id, "fid": fid},
        )
    ).mappings().all()
    items = (
        await session.execute(
            text("SELECT * FROM bil.folio_items WHERE organization_id = :org AND folio_id = :fid ORDER BY created_at ASC"),
            {"org": ctx.organization_id, "fid": fid},
        )
    ).mappings().all()
    payments = (
        await session.execute(
            text("SELECT * FROM bil.payments WHERE organization_id = :org AND folio_id = :fid ORDER BY created_at DESC"),
            {"org": ctx.organization_id, "fid": fid},
        )
    ).mappings().all()
    allocs = (
        await session.execute(
            text("SELECT * FROM bil.payment_allocations WHERE organization_id = :org AND folio_id = :fid ORDER BY created_at DESC"),
            {"org": ctx.organization_id, "fid": fid},
        )
    ).mappings().all()
    docs = (
        await session.execute(
            text(
                """
                SELECT fd.*,
                       (SELECT COUNT(*) FROM bil.document_deliveries dd WHERE dd.document_id = fd.id AND dd.status IN ('SENT','DELIVERED')) AS sent_count
                FROM bil.fiscal_documents fd
                WHERE fd.organization_id = :org AND fd.folio_id = :fid
                ORDER BY fd.created_at DESC
                """
            ),
            {"org": ctx.organization_id, "fid": fid},
        )
    ).mappings().all()
    refunds = (
        await session.execute(
            text("SELECT * FROM bil.refund_requests WHERE organization_id = :org AND folio_id = :fid ORDER BY created_at DESC"),
            {"org": ctx.organization_id, "fid": fid},
        )
    ).mappings().all()
    disc_reqs = (
        await session.execute(
            text("SELECT * FROM bil.discount_requests WHERE organization_id = :org AND folio_id = :fid ORDER BY created_at DESC"),
            {"org": ctx.organization_id, "fid": fid},
        )
    ).mappings().all()
    splits = (
        await session.execute(
            text("SELECT * FROM bil.charge_split_groups WHERE organization_id = :org AND folio_id = :fid ORDER BY created_at DESC"),
            {"org": ctx.organization_id, "fid": fid},
        )
    ).mappings().all()

    refreshed_folio = await _load_folio_for_workspace(session, ctx.organization_id, folio["code"])
    return {
        "folio": {
            "id": refreshed_folio["code"],
            "uuid": str(refreshed_folio["id"]),
            "propertyId": pid,
            "propertyName": refreshed_folio["property_name"],
            "reservationId": refreshed_folio["reservation_id"],
            "guestName": refreshed_folio["guest_name"],
            "roomLabel": refreshed_folio["room_label"],
            "stayDates": refreshed_folio["stay_dates"],
            "currencyCode": refreshed_folio["currency_code"] or refreshed_folio["currency"],
            "total": float(refreshed_folio["total_amount"]),
            "balance": float(refreshed_folio["balance_amount"]),
            "advanceBalance": float(refreshed_folio.get("advance_balance") or 0),
            "status": refreshed_folio["status"],
            "billingArrangement": refreshed_folio.get("billing_arrangement") or "guest_all",
            "corporateAccountId": str(refreshed_folio["corporate_account_id"]) if refreshed_folio.get("corporate_account_id") else None,
            "propertyBusinessDate": refreshed_folio["property_business_date"].isoformat() if refreshed_folio.get("property_business_date") else date.today().isoformat(),
        },
        "bills": [
            {
                "id": str(b["id"]),
                "billNumber": int(b["bill_number"]),
                "label": b["label"],
                "payerType": b["payer_type"],
                "payerName": b["payer_name"],
                "payerEmail": b["payer_email"],
                "payerPhone": b["payer_phone"],
                "payerTaxId": b["payer_tax_id"],
                "payerAddress": b["payer_address"],
                "corporateAccountId": str(b["corporate_account_id"]) if b.get("corporate_account_id") else None,
                "totalAmount": float(b["total_amount"]),
                "paidAmount": float(b["paid_amount"]),
                "balanceAmount": float(b["balance_amount"]),
                "status": b["status"],
                "finalizedAt": b["finalized_at"].isoformat() if b.get("finalized_at") else None,
            }
            for b in bills
        ],
        "charges": [
            {
                "id": str(it["id"]),
                "billId": str(it["bill_id"]) if it.get("bill_id") else None,
                "label": it["label"],
                "amount": float(it["amount"]),
                "quantity": float(it.get("quantity") or 1),
                "unitPrice": float(it["unit_price"]) if it.get("unit_price") is not None else float(it["amount"]),
                "discountAmount": float(it.get("discount_amount") or 0),
                "taxAmount": float(it.get("tax_amount") or 0),
                "taxSnapshot": it.get("tax_snapshot") or {},
                "taxExempt": bool(it.get("tax_exempt")),
                "isCredit": bool(it["is_credit"]),
                "windowNo": int(it.get("window_no") or 1),
                "category": it.get("category") or "room",
                "sourceModule": it.get("source_module") or "manual",
                "sourceRef": it.get("source_ref") or "",
                "chargeStatus": it.get("charge_status") or "POSTED",
                "serviceDate": it["service_date"].isoformat() if it.get("service_date") else (it["charge_date"].isoformat() if it.get("charge_date") else None),
                "businessDate": it["business_date"].isoformat() if it.get("business_date") else None,
                "chargeDate": it["charge_date"].isoformat() if it.get("charge_date") else None,
                "isVoided": bool(it["is_voided"]),
                "voidReason": it.get("void_reason") or "",
                "parentItemId": str(it["parent_item_id"]) if it.get("parent_item_id") else None,
                "splitGroupId": str(it["split_group_id"]) if it.get("split_group_id") else None,
                "postedBy": it.get("posted_by") or "",
            }
            for it in items
        ],
        "payments": [
            {
                "id": str(p["id"]),
                "paymentCode": p.get("payment_code") or f"PAY-{str(p['id'])[:6].upper()}",
                "amount": float(p["amount"]),
                "allocatedAmount": float(p.get("allocated_amount") or 0),
                "unallocatedAmount": float(p.get("unallocated_amount") or 0),
                "refundedAmount": float(p.get("refunded_amount") or 0),
                "method": p["method"],
                "status": p["status"],
                "isAdvance": bool(p.get("is_advance")),
                "referenceNo": p.get("reference_no") or "",
                "payerName": p.get("payer_name") or "",
                "windowNo": int(p.get("window_no") or 1),
                "receivedBy": p.get("received_by") or "",
                "createdAt": p["created_at"].isoformat() if p.get("created_at") else None,
            }
            for p in payments
        ],
        "allocations": [
            {
                "id": str(a["id"]),
                "paymentId": str(a["payment_id"]),
                "billId": str(a["bill_id"]) if a.get("bill_id") else None,
                "windowNo": int(a["window_no"]),
                "amount": float(a["amount"]),
                "allocationType": a["allocation_type"],
                "createdAt": a["created_at"].isoformat() if a.get("created_at") else None,
            }
            for a in allocs
        ],
        "documents": [
            {
                "id": str(d["id"]),
                "docType": d["doc_type"],
                "docNumber": d["doc_number"],
                "billId": str(d["bill_id"]) if d.get("bill_id") else None,
                "status": d["status"],
                "issueDate": d["issue_date"].isoformat() if d.get("issue_date") else None,
                "payerName": d["payer_name"],
                "totalAmount": float(d["total_amount"]),
                "balanceAmount": float(d["balance_amount"]),
                "sentCount": int(d.get("sent_count") or 0),
                "downloadUrl": f"/api/v1/billing/documents/{d['id']}/pdf",
            }
            for d in docs
        ],
        "refundRequests": [
            {
                "id": str(r["id"]),
                "amount": float(r["amount"]),
                "refundMethod": r["refund_method"],
                "reason": r["reason"],
                "status": r["status"],
                "requestedBy": r["requested_by"],
                "approvedBy": r["approved_by"] or "",
                "creditNoteId": str(r["credit_note_id"]) if r.get("credit_note_id") else None,
            }
            for r in refunds
        ],
        "discountRequests": [
            {
                "id": str(dr["id"]),
                "scope": dr["scope"],
                "discountAmount": float(dr["discount_amount"]),
                "reason": dr["reason"],
                "status": dr["status"],
                "requestedBy": dr["requested_by"],
                "reviewedBy": dr["reviewed_by"] or "",
            }
            for dr in disc_reqs
        ],
        "splitGroups": [
            {
                "id": str(sg["id"]),
                "parentItemId": str(sg["parent_item_id"]),
                "splitMode": sg["split_mode"],
                "originalAmount": float(sg["original_amount"]),
                "status": sg["status"],
                "allocations": sg["allocations"] or [],
            }
            for sg in splits
        ],
    }


@router.post("/api/v1/billing/folios/{code}/bills", status_code=status.HTTP_201_CREATED)
async def create_bill_under_folio(
    code: str,
    body: BillCreateRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    folio = await _load_folio_for_workspace(session, ctx.organization_id, code)
    fid = str(folio["id"])
    pid = str(folio["property_id"])
    await ensure_default_bills_for_folio(session, org_id=ctx.organization_id, prop_id=pid, folio_id=fid, guest_name=folio["guest_name"])

    max_no = (
        await session.execute(text("SELECT COALESCE(MAX(bill_number), 0) FROM bil.bills WHERE folio_id = :fid"), {"fid": fid})
    ).scalar() or 1
    next_no = int(max_no) + 1
    bid = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO bil.bills (
                id, organization_id, property_id, folio_id, bill_number,
                label, payer_type, payer_name, payer_email, payer_phone,
                payer_tax_id, payer_address, corporate_account_id, status
            )
            VALUES (
                :id, :org, :pid, :fid, :bno,
                :lbl, :pt, :pn, :pe, :pp,
                :ptx, :pad, :cid, 'OPEN'
            )
            """
        ),
        {
            "id": bid,
            "org": ctx.organization_id,
            "pid": pid,
            "fid": fid,
            "bno": next_no,
            "lbl": body.label.strip(),
            "pt": body.payerType.strip().lower(),
            "pn": (body.payerName or body.label).strip(),
            "pe": body.payerEmail.strip(),
            "pp": body.payerPhone.strip(),
            "ptx": body.payerTaxId.strip(),
            "pad": body.payerAddress.strip(),
            "cid": body.corporateAccountId,
        },
    )
    await audit_billing_action(
        session,
        ctx=ctx,
        property_id=pid,
        action="billing.bill_created",
        entity_ref=folio["code"],
        metadata={"billId": bid, "billNumber": next_no, "payerName": body.payerName, "payerType": body.payerType},
        ip_address=request.client.host if request.client else "",
    )
    await session.commit()
    return {"id": bid, "billNumber": next_no, "label": body.label.strip(), "payerType": body.payerType, "status": "OPEN"}


@router.patch("/api/v1/billing/bills/{bill_id}")
async def update_or_finalize_bill(
    bill_id: str,
    body: BillUpdateRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    bill = (
        await session.execute(
            text("SELECT * FROM bil.bills WHERE id = :id AND organization_id = :org FOR UPDATE"),
            {"id": bill_id, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not bill:
        raise HTTPException(status_code=404, detail="Bill not found")
    if str(bill["status"]).upper() == "CLOSED":
        raise HTTPException(status_code=409, detail="Closed bills are immutable; use a credit note or reversal.")

    if body.finalize:
        # Auto-apply available advances when finalizing bill if property configured
        folio_row = (
            await session.execute(
                text(
                    """
                    SELECT f.id, f.code, f.reservation_id, COALESCE(p.auto_apply_advances, TRUE) AS auto_apply_advances
                    FROM bil.folios f JOIN prop.properties p ON p.id = f.property_id
                    WHERE f.id = :fid
                    """
                ),
                {"fid": str(bill["folio_id"])},
            )
        ).mappings().first()
        if folio_row and bool(folio_row["auto_apply_advances"]):
            await _auto_apply_advances_internal(session, org_id=ctx.organization_id, prop_id=str(bill["property_id"]), folio_id=str(bill["folio_id"]), bill_id=bill_id, actor_email=ctx.email)

    await session.execute(
        text(
            """
            UPDATE bil.bills
            SET label = COALESCE(:lbl, label),
                payer_type = COALESCE(:pt, payer_type),
                payer_name = COALESCE(:pn, payer_name),
                payer_email = COALESCE(:pe, payer_email),
                payer_phone = COALESCE(:pp, payer_phone),
                payer_tax_id = COALESCE(:ptx, payer_tax_id),
                payer_address = COALESCE(:pad, payer_address),
                corporate_account_id = COALESCE(:cid, corporate_account_id),
                finalized_at = CASE WHEN :fin THEN NOW() ELSE finalized_at END,
                finalized_by = CASE WHEN :fin THEN :by ELSE finalized_by END,
                status = CASE WHEN :fin THEN 'CLOSED' ELSE status END
            WHERE id = :id
            """
        ),
        {
            "lbl": body.label.strip() if body.label else None,
            "pt": body.payerType.strip().lower() if body.payerType else None,
            "pn": body.payerName.strip() if body.payerName else None,
            "pe": body.payerEmail.strip() if body.payerEmail is not None else None,
            "pp": body.payerPhone.strip() if body.payerPhone is not None else None,
            "ptx": body.payerTaxId.strip() if body.payerTaxId is not None else None,
            "pad": body.payerAddress.strip() if body.payerAddress is not None else None,
            "cid": body.corporateAccountId,
            "fin": bool(body.finalize),
            "by": ctx.email,
            "id": bill_id,
        },
    )
    if body.finalize:
        await audit_billing_action(session, ctx=ctx, property_id=str(bill["property_id"]), action="billing.bill_finalized", entity_ref=bill_id, ip_address=request.client.host if request.client else "")
    await session.commit()
    return {"id": bill_id, "finalized": bool(body.finalize)}


@router.post("/api/v1/billing/folios/{code}/charges", status_code=status.HTTP_201_CREATED)
async def post_idempotent_folio_charge(
    code: str,
    body: IdempotentChargeCreate,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Post an operational charge with multi-tax snapshot, idempotent source_ref lock & closed-day protection."""
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    folio = await _load_folio_for_workspace(session, ctx.organization_id, code)
    fid = str(folio["id"])
    pid = str(folio["property_id"])

    if body.sourceRef:
        existing = (
            await session.execute(
                text(
                    """
                    SELECT id, amount, tax_amount, bill_id FROM bil.folio_items
                    WHERE organization_id = :org AND folio_id = :fid AND source_module = :sm AND source_ref = :sr AND is_voided = FALSE
                    LIMIT 1
                    """
                ),
                {"org": ctx.organization_id, "fid": fid, "sm": body.sourceModule, "sr": body.sourceRef},
            )
        ).mappings().first()
        if existing:
            return {"itemId": str(existing["id"]), "folioCode": folio["code"], "amount": float(existing["amount"]), "taxAmount": float(existing["tax_amount"] or 0), "idempotent": True}

    bills = await ensure_default_bills_for_folio(session, org_id=ctx.organization_id, prop_id=pid, folio_id=fid, guest_name=folio["guest_name"])
    target_bill = await _pick_bill_for_charge(
        session,
        org_id=ctx.organization_id,
        folio_id=fid,
        bills=bills,
        category=body.category,
        explicit_bill_id=body.billId,
        explicit_window_no=body.windowNo,
        billing_arrangement=folio.get("billing_arrangement") or "guest_all",
        routing_rules=None,
    )
    if str(target_bill["status"]).upper() in ("FINALIZED", "CLOSED"):
        raise HTTPException(status_code=409, detail="Target bill is finalized/closed; create a new bill or issue a credit note.")

    rules = await get_active_tax_rules(session, ctx.organization_id, pid) if body.applyTax else []
    sdate = body.serviceDate or date.today()
    bdate, rerouted_from_closed = await resolve_open_business_date(session, org_id=ctx.organization_id, prop_id=pid, requested_business_date=body.businessDate)

    if body.applyTax:
        snap = calculate_tax_breakdown(
            unit_price=body.unitPrice,
            quantity=body.quantity,
            category=body.category,
            tax_rules=rules,
            discount_amount=body.discountAmount,
            discount_before_tax=bool(folio.get("discount_before_tax", True)),
            service_date=sdate,
            tax_exempt=body.taxExempt,
            fallback_tax_mode=folio.get("tax_mode") or "exclusive",
            fallback_tax_rate_pct=folio.get("tax_rate_pct") or 0,
            fallback_service_charge_pct=folio.get("service_charge_pct") or 0,
        )
    else:
        sub = d_money(body.unitPrice * body.quantity - body.discountAmount)
        snap = {
            "netAmount": float(sub),
            "serviceChargeAmount": 0.0,
            "taxAmount": 0.0,
            "totalTaxAndService": 0.0,
            "grossTotal": float(sub),
            "taxExempt": True,
            "appliedComponents": [],
        }

    gross = d_money(snap["grossTotal"])
    tot_tax_svc = d_money(snap.get("totalTaxAndService", snap["taxAmount"]))
    item_id = str(uuid4())
    win_no = int(target_bill["bill_number"])
    lbl = f"{body.description.strip()} (x{body.quantity:g})" if body.quantity != 1 else body.description.strip()

    try:
        await session.execute(
            text(
                """
                INSERT INTO bil.folio_items (
                    id, organization_id, folio_id, bill_id, label, amount, currency,
                    is_credit, window_no, category, charge_date, service_date, business_date,
                    quantity, unit_price, subtotal_amount, discount_amount, tax_amount,
                    tax_snapshot, tax_exempt, source_module, source_ref, charge_status, posted_by
                )
                VALUES (
                    :id, :org, :fid, :bid, :lbl, :amt, :cur,
                    FALSE, :win, :cat, :sd, :sd, :bd,
                    :qty, :up, :sub, :disc, :tax,
                    CAST(:tsnap AS jsonb), :ex, :sm, :sr, 'POSTED', :by
                )
                """
            ),
            {
                "id": item_id,
                "org": ctx.organization_id,
                "fid": fid,
                "bid": str(target_bill["id"]),
                "lbl": lbl[:250],
                "amt": gross,
                "cur": (folio.get("currency_code") or folio.get("currency") or "USD")[:3],
                "win": 2 if win_no == 2 else 1,
                "cat": body.category.strip().lower(),
                "sd": sdate,
                "bd": bdate,
                "qty": body.quantity,
                "up": d_money(body.unitPrice),
                "sub": d_money(body.unitPrice * body.quantity),
                "disc": d_money(body.discountAmount),
                "tax": tot_tax_svc,
                "tsnap": json.dumps(snap),
                "ex": body.taxExempt,
                "sm": body.sourceModule,
                "sr": body.sourceRef,
                "by": ctx.email,
            },
        )
    except IntegrityError:
        await session.rollback()
        existing = (
            await session.execute(
                text(
                    """
                    SELECT id, amount, tax_amount FROM bil.folio_items
                    WHERE organization_id = :org AND folio_id = :fid AND source_module = :sm AND source_ref = :sr AND is_voided = FALSE
                    """
                ),
                {"org": ctx.organization_id, "fid": fid, "sm": body.sourceModule, "sr": body.sourceRef},
            )
        ).mappings().first()
        if existing:
            return {"itemId": str(existing["id"]), "folioCode": folio["code"], "amount": float(existing["amount"]), "taxAmount": float(existing["tax_amount"] or 0), "idempotent": True}
        raise

    totals = await recompute_master_folio_and_bills(session, org_id=ctx.organization_id, prop_id=pid, folio_id=fid, reservation_id=folio["reservation_id"])
    await audit_billing_action(
        session,
        ctx=ctx,
        property_id=pid,
        action="billing.charge_posted",
        entity_ref=folio["code"],
        metadata={"itemId": item_id, "billId": str(target_bill["id"]), "sourceModule": body.sourceModule, "sourceRef": body.sourceRef, "businessDate": bdate.isoformat(), "reroutedFromClosedDay": rerouted_from_closed},
        ip_address=request.client.host if request.client else "",
    )
    await session.commit()
    return {
        "itemId": item_id,
        "folioCode": folio["code"],
        "billId": str(target_bill["id"]),
        "businessDate": bdate.isoformat(),
        "reroutedFromClosedDay": rerouted_from_closed,
        "amount": float(gross),
        "taxAmount": float(tot_tax_svc),
        "taxSnapshot": snap,
        "idempotent": False,
        **totals,
    }


async def _bill_has_tax_invoice(session: AsyncSession, org_id: str, fid: str, bill_id: str | None) -> dict[str, Any] | None:
    row = (
        await session.execute(
            text(
                """
                SELECT id, doc_number, doc_type, status
                FROM bil.fiscal_documents
                WHERE organization_id = :org AND folio_id = :fid
                  AND doc_type IN ('invoice', 'corporate_invoice')
                  AND UPPER(COALESCE(status, '')) NOT IN ('DRAFT', 'VOID', 'CANCELLED')
                  AND (bill_id IS NULL OR CAST(bill_id AS text) = :bid)
                ORDER BY created_at DESC
                LIMIT 1
                """
            ),
            {"org": org_id, "fid": fid, "bid": str(bill_id or "")},
        )
    ).mappings().first()
    return dict(row) if row else None


async def _assert_bill_open_for_ordinary_edit(
    session: AsyncSession,
    org_id: str,
    fid: str,
    bill_row: dict[str, Any] | None,
    role_label: str = "Bill",
) -> None:
    if not bill_row:
        return
    st = str(bill_row.get("status") or "OPEN").upper()
    if st != "OPEN" or bill_row.get("finalized_at") is not None:
        effective = "FINALIZED" if (st == "OPEN" and bill_row.get("finalized_at") is not None) else st
        raise HTTPException(
            status_code=409,
            detail=f"{role_label} '{bill_row.get('label', '')}' is {effective}. Ordinary move/split edits are blocked; use Request Billing Correction.",
        )
    inv = await _bill_has_tax_invoice(session, org_id, fid, str(bill_row["id"]))
    if inv:
        raise HTTPException(
            status_code=409,
            detail=f"Tax invoice {inv['doc_number']} has already been issued for {role_label} '{bill_row.get('label', '')}'. Ordinary move/split edits are blocked; use Request Billing Correction.",
        )


@router.post("/api/v1/billing/folios/{code}/charges/{item_id}/move-bill")
async def move_charge_to_bill(
    code: str,
    item_id: str,
    body: MoveBillRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    folio = await _load_folio_for_workspace(session, ctx.organization_id, code)
    fid = str(folio["id"])
    pid = str(folio["property_id"])
    if str(folio.get("status") or "").strip().lower() == "closed":
        raise HTTPException(status_code=409, detail="Folio is CLOSED. Use Request Billing Correction instead of ordinary moves.")

    item = (
        await session.execute(
            text("SELECT * FROM bil.folio_items WHERE id = :iid AND folio_id = :fid AND organization_id = :org AND is_voided = FALSE"),
            {"iid": item_id, "fid": fid, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not item:
        raise HTTPException(status_code=404, detail="Active charge item not found")

    if item.get("bill_id"):
        src_bill = (
            await session.execute(
                text("SELECT * FROM bil.bills WHERE id = :bid AND folio_id = :fid AND organization_id = :org"),
                {"bid": str(item["bill_id"]), "fid": fid, "org": ctx.organization_id},
            )
        ).mappings().first()
        await _assert_bill_open_for_ordinary_edit(session, ctx.organization_id, fid, dict(src_bill) if src_bill else None, "Source bill")

    target = (
        await session.execute(
            text("SELECT * FROM bil.bills WHERE id = :bid AND folio_id = :fid AND organization_id = :org"),
            {"bid": body.targetBillId, "fid": fid, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not target:
        raise HTTPException(status_code=404, detail="Target bill not found under this folio")
    await _assert_bill_open_for_ordinary_edit(session, ctx.organization_id, fid, dict(target), "Target bill")

    win_no = 2 if int(target["bill_number"]) == 2 else 1
    updated = (
        await session.execute(
            text(
                """
                UPDATE bil.folio_items
                SET bill_id = :bid, window_no = :win
                WHERE id = :iid AND folio_id = :fid AND organization_id = :org AND is_voided = FALSE
                RETURNING label, bill_id
                """
            ),
            {"bid": body.targetBillId, "win": win_no, "iid": item_id, "fid": fid, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not updated:
        raise HTTPException(status_code=404, detail="Active charge item not found")

    totals = await recompute_master_folio_and_bills(session, org_id=ctx.organization_id, prop_id=pid, folio_id=fid, reservation_id=folio["reservation_id"])
    await audit_billing_action(
        session,
        ctx=ctx,
        property_id=pid,
        action="billing.charge_moved_bill",
        entity_ref=folio["code"],
        metadata={"itemId": item_id, "targetBillId": body.targetBillId, "label": updated["label"]},
        ip_address=request.client.host if request.client else "",
    )
    await session.commit()
    return {"moved": True, "itemId": item_id, "targetBillId": body.targetBillId, **totals}


async def _prepare_split_plan(session: AsyncSession, org_id: str, fid: str, item_id: str, body: ChargeSplitRequest):
    item = (
        await session.execute(
            text("SELECT * FROM bil.folio_items WHERE id = :iid AND folio_id = :fid AND organization_id = :org AND is_voided = FALSE"),
            {"iid": item_id, "fid": fid, "org": org_id},
        )
    ).mappings().first()
    if not item:
        raise HTTPException(status_code=404, detail="Active charge item not found")
    if item["is_credit"] or Decimal(str(item["amount"])) <= Decimal("0.00"):
        raise HTTPException(status_code=422, detail="Only positive charge items can be split")

    bills = (
        await session.execute(text("SELECT * FROM bil.bills WHERE organization_id = :org AND folio_id = :fid"), {"org": org_id, "fid": fid})
    ).mappings().all()
    bill_map = {str(b["id"]): dict(b) for b in bills}

    if item.get("bill_id"):
        src_bill = bill_map.get(str(item["bill_id"]))
        await _assert_bill_open_for_ordinary_edit(session, org_id, fid, src_bill, "Source bill")

    shares_in: list[dict[str, Any]] = []
    for sh in body.shares:
        b = bill_map.get(str(sh.billId))
        if not b:
            raise HTTPException(status_code=404, detail=f"Target bill {sh.billId} not found under folio")
        await _assert_bill_open_for_ordinary_edit(session, org_id, fid, b, "Target bill")
        shares_in.append({"billId": str(b["id"]), "windowNo": int(b["bill_number"]), "percentage": sh.percentage, "amount": sh.amount})

    try:
        allocs = compute_split_allocations(
            original_amount=item["amount"],
            original_tax_amount=item.get("tax_amount") or 0,
            mode=body.mode,
            shares=shares_in,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return dict(item), allocs


@router.post("/api/v1/billing/folios/{code}/charges/{item_id}/split-preview")
async def preview_charge_split(
    code: str,
    item_id: str,
    body: ChargeSplitRequest,
    ctx: TenantContext = Depends(require_permission("billing:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    folio = await _load_folio_for_workspace(session, ctx.organization_id, code)
    item, allocs = await _prepare_split_plan(session, ctx.organization_id, str(folio["id"]), item_id, body)
    return {
        "itemId": item_id,
        "originalLabel": item["label"],
        "originalAmount": float(item["amount"]),
        "originalTaxAmount": float(item.get("tax_amount") or 0),
        "mode": body.mode,
        "allocations": allocs,
    }


@router.post("/api/v1/billing/folios/{code}/charges/{item_id}/split")
async def confirm_charge_split(
    code: str,
    item_id: str,
    body: ChargeSplitRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Split an eligible charge across bills without creating phantom/duplicate revenue."""
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    folio = await _load_folio_for_workspace(session, ctx.organization_id, code)
    fid = str(folio["id"])
    pid = str(folio["property_id"])
    item, allocs = await _prepare_split_plan(session, ctx.organization_id, fid, item_id, body)

    split_id = str(uuid4())
    # Mark original row superseded (voided with audit reason) and replace with exact reconciled child items
    await session.execute(
        text(
            """
            UPDATE bil.folio_items
            SET is_voided = TRUE, void_reason = :vr, split_group_id = :sgid, charge_status = 'REVERSED'
            WHERE id = :iid AND organization_id = :org
            """
        ),
        {"vr": f"Split into {len(allocs)} bill shares ({body.mode})", "sgid": split_id, "iid": item_id, "org": ctx.organization_id},
    )

    child_ids: list[str] = []
    for idx, al in enumerate(allocs, start=1):
        cid = str(uuid4())
        child_ids.append(cid)
        await session.execute(
            text(
                """
                INSERT INTO bil.folio_items (
                    id, organization_id, folio_id, bill_id, label, amount, currency,
                    is_credit, window_no, category, charge_date, service_date, business_date,
                    quantity, unit_price, subtotal_amount, tax_amount, tax_snapshot,
                    source_module, parent_item_id, split_group_id, charge_status, posted_by
                )
                VALUES (
                    :id, :org, :fid, :bid, :lbl, :amt, :cur,
                    FALSE, :win, :cat, :cd, :sd, :bd,
                    1, :amt, :amt, :tax, CAST(:tsnap AS jsonb),
                    :sm, :piid, :sgid, 'POSTED', :by
                )
                """
            ),
            {
                "id": cid,
                "org": ctx.organization_id,
                "fid": fid,
                "bid": al["billId"],
                "lbl": f"{item['label']} [Split {idx}/{len(allocs)} - {al['percentage']}%]"[:250],
                "amt": d_money(al["amount"]),
                "cur": item["currency"],
                "win": 2 if int(al["windowNo"]) == 2 else 1,
                "cat": item.get("category") or "room",
                "cd": item.get("charge_date") or date.today(),
                "sd": item.get("service_date") or item.get("charge_date") or date.today(),
                "bd": item.get("business_date") or item.get("charge_date") or date.today(),
                "tax": d_money(al["taxAmount"]),
                "tsnap": json.dumps(item.get("tax_snapshot") or {}),
                "sm": item.get("source_module") or "manual",
                "piid": item_id,
                "sgid": split_id,
                "by": ctx.email,
            },
        )

    await session.execute(
        text(
            """
            INSERT INTO bil.charge_split_groups (
                id, organization_id, property_id, folio_id, parent_item_id, split_mode,
                original_amount, original_tax, child_item_ids, allocations, status, created_by
            )
            VALUES (
                :id, :org, :pid, :fid, :piid, :sm,
                :oa, :ot, CAST(:cids AS jsonb), CAST(:allocs AS jsonb), 'APPLIED', :by
            )
            """
        ),
        {
            "id": split_id,
            "org": ctx.organization_id,
            "pid": pid,
            "fid": fid,
            "piid": item_id,
            "sm": body.mode,
            "oa": d_money(item["amount"]),
            "ot": d_money(item.get("tax_amount") or 0),
            "cids": json.dumps(child_ids),
            "allocs": json.dumps(allocs),
            "by": ctx.email,
        },
    )

    totals = await recompute_master_folio_and_bills(session, org_id=ctx.organization_id, prop_id=pid, folio_id=fid, reservation_id=folio["reservation_id"])
    await audit_billing_action(
        session,
        ctx=ctx,
        property_id=pid,
        action="billing.charge_split",
        entity_ref=folio["code"],
        metadata={"splitGroupId": split_id, "parentItemId": item_id, "childItemIds": child_ids, "mode": body.mode},
        ip_address=request.client.host if request.client else "",
    )
    await session.commit()
    return {"splitGroupId": split_id, "childItemIds": child_ids, "allocations": allocs, **totals}


@router.post("/api/v1/billing/split-groups/{split_id}/restore")
async def restore_open_split_group(
    split_id: str,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Restore an open charge split back to the original single item if no child bill is closed."""
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    sg = (
        await session.execute(
            text("SELECT * FROM bil.charge_split_groups WHERE id = :id AND organization_id = :org FOR UPDATE"),
            {"id": split_id, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not sg:
        raise HTTPException(status_code=404, detail="Split group not found")
    if sg["status"] != "APPLIED":
        raise HTTPException(status_code=409, detail=f"Split group is already {sg['status']}")

    fid = str(sg["folio_id"])
    pid = str(sg["property_id"])
    raw_cids = sg["child_item_ids"]
    if isinstance(raw_cids, str):
        try:
            raw_cids = json.loads(raw_cids)
        except Exception:
            raw_cids = []
    child_ids = [str(cid) for cid in (raw_cids or [])]
    if child_ids:
        cids_json = json.dumps(child_ids)
        closed_chk = (
            await session.execute(
                text(
                    """
                    SELECT 1 FROM bil.folio_items fi
                    JOIN bil.bills b ON b.id = fi.bill_id
                    WHERE CAST(fi.id AS text) IN (SELECT jsonb_array_elements_text(CAST(:cids_json AS jsonb)))
                      AND (UPPER(COALESCE(b.status, '')) IN ('FINALIZED', 'SETTLED', 'CLOSED') OR b.finalized_at IS NOT NULL)
                    LIMIT 1
                    """
                ),
                {"cids_json": cids_json},
            )
        ).first()
        if closed_chk:
            raise HTTPException(status_code=409, detail="Cannot restore split after a target bill has been finalized, settled, or closed.")
        await session.execute(
            text(
                """
                UPDATE bil.folio_items
                SET is_voided = TRUE, void_reason = 'Restored split to original charge', charge_status = 'REVERSED'
                WHERE CAST(id AS text) IN (SELECT jsonb_array_elements_text(CAST(:cids_json AS jsonb)))
                  AND organization_id = :org
                """
            ),
            {"cids_json": cids_json, "org": ctx.organization_id},
        )

    await session.execute(
        text(
            """
            UPDATE bil.folio_items
            SET is_voided = FALSE, void_reason = NULL, split_group_id = NULL, charge_status = 'POSTED'
            WHERE id = :piid AND organization_id = :org
            """
        ),
        {"piid": str(sg["parent_item_id"]), "org": ctx.organization_id},
    )
    await session.execute(
        text("UPDATE bil.charge_split_groups SET status = 'RESTORED', restored_by = :by, restored_at = NOW() WHERE id = :id"),
        {"by": ctx.email, "id": split_id},
    )
    folio_row = (await session.execute(text("SELECT reservation_id, code FROM bil.folios WHERE id = :fid"), {"fid": fid})).mappings().first()
    totals = await recompute_master_folio_and_bills(session, org_id=ctx.organization_id, prop_id=pid, folio_id=fid, reservation_id=folio_row["reservation_id"] if folio_row else "")
    await audit_billing_action(
        session,
        ctx=ctx,
        property_id=pid,
        action="billing.charge_split_restored",
        entity_ref=folio_row["code"] if folio_row else split_id,
        metadata={"splitGroupId": split_id, "parentItemId": str(sg["parent_item_id"])},
        ip_address=request.client.host if request.client else "",
    )
    await session.commit()
    return {"restored": True, "splitGroupId": split_id, **totals}


async def _allocate_payment_internal(
    session: AsyncSession,
    *,
    org_id: str,
    prop_id: str,
    payment_id: str,
    folio_id: str,
    allocations: list[dict[str, Any]],
    allocation_type: str,
    actor_email: str,
    idempotency_prefix: str = "",
) -> Decimal:
    pay = (
        await session.execute(
            text("SELECT * FROM bil.payments WHERE id = :pid AND organization_id = :org FOR UPDATE"),
            {"pid": payment_id, "org": org_id},
        )
    ).mappings().first()
    if not pay:
        raise HTTPException(status_code=404, detail="Payment record not found")
    if str(pay["status"]) not in ("Captured", "Succeeded", "Partially Refunded"):
        raise HTTPException(status_code=409, detail=f"Only confirmed payments may be allocated (status: {pay['status']}).")

    unalloc = d_money(pay.get("unallocated_amount") if pay.get("unallocated_amount") is not None else pay["amount"])
    req_sum = d_money(sum((d_money(a["amount"]) for a in allocations), Decimal("0.00")))
    if req_sum <= Decimal("0.00"):
        raise HTTPException(status_code=422, detail="Allocation amount must be positive")
    if req_sum > unalloc:
        raise HTTPException(status_code=409, detail=f"Requested allocation ({req_sum}) exceeds remaining unallocated payment ({unalloc}).")

    for idx, al in enumerate(allocations):
        bid = str(al["billId"])
        amt = d_money(al["amount"])
        bill = (
            await session.execute(
                text("SELECT id, folio_id, bill_number, status FROM bil.bills WHERE id = :bid AND organization_id = :org FOR UPDATE"),
                {"bid": bid, "org": org_id},
            )
        ).mappings().first()
        if not bill or str(bill["folio_id"]) != str(folio_id):
            raise HTTPException(status_code=409, detail="Cross-folio or invalid bill allocation blocked")
        if str(bill["status"]).upper() == "CLOSED":
            raise HTTPException(status_code=409, detail="Cannot allocate funds onto a closed bill")

        win = 2 if int(bill["bill_number"]) == 2 else 1
        ik = f"{idempotency_prefix}:{idx}" if idempotency_prefix else None
        await session.execute(
            text(
                """
                INSERT INTO bil.payment_allocations (
                    id, organization_id, property_id, payment_id, folio_id, bill_id,
                    window_no, amount, allocation_type, idempotency_key, created_by
                )
                VALUES (:id, :org, :pid, :pay, :fid, :bid, :win, :amt, :at, :ik, :by)
                """
            ),
            {"id": str(uuid4()), "org": org_id, "pid": prop_id, "pay": payment_id, "fid": folio_id, "bid": bid, "win": win, "amt": amt, "at": allocation_type, "ik": ik, "by": actor_email},
        )
        # Keep bil.folio_items synchronized cleanly when unallocated advance becomes bill credit
        if allocation_type == "advance_apply":
            await session.execute(
                text(
                    """
                    INSERT INTO bil.folio_items (
                        id, organization_id, folio_id, bill_id, label, amount, currency,
                        is_credit, window_no, category, charge_date, service_date, business_date,
                        source_module, source_ref, posted_by
                    )
                    VALUES (
                        :id, :org, :fid, :bid, :lbl, :amt, :cur,
                        TRUE, :win, 'advance_applied', CURRENT_DATE, CURRENT_DATE, CURRENT_DATE,
                        'advance_allocation', :sr, :by
                    )
                    ON CONFLICT DO NOTHING
                    """
                ),
                {
                    "id": str(uuid4()),
                    "org": org_id,
                    "fid": folio_id,
                    "bid": bid,
                    "lbl": f"Advance Deposit Applied ({pay.get('payment_code') or str(payment_id)[:8]})",
                    "amt": -amt,
                    "cur": pay["currency"],
                    "win": win,
                    "sr": f"adv_alloc:{payment_id}:{bid}:{uuid4().hex[:8]}",
                    "by": actor_email,
                },
            )

    new_alloc = d_money(d_money(pay.get("allocated_amount") or 0) + req_sum)
    new_unalloc = d_money(max(Decimal("0.00"), unalloc - req_sum))
    await session.execute(
        text("UPDATE bil.payments SET allocated_amount = :aa, unallocated_amount = :ua WHERE id = :pid"),
        {"aa": new_alloc, "ua": new_unalloc, "pid": payment_id},
    )
    return req_sum


async def _auto_apply_advances_internal(
    session: AsyncSession,
    *,
    org_id: str,
    prop_id: str,
    folio_id: str,
    bill_id: str | None = None,
    actor_email: str = "system",
) -> Decimal:
    """Automatically allocate remaining unallocated advance deposits to open bill balances without double-counting."""
    advances = (
        await session.execute(
            text(
                """
                SELECT * FROM bil.payments
                WHERE organization_id = :org AND folio_id = :fid
                  AND is_advance = TRUE AND status IN ('Captured', 'Succeeded') AND unallocated_amount > 0
                ORDER BY created_at ASC
                FOR UPDATE
                """
            ),
            {"org": org_id, "fid": folio_id},
        )
    ).mappings().all()
    if not advances:
        return Decimal("0.00")

    bill_query = "SELECT * FROM bil.bills WHERE organization_id = :org AND folio_id = :fid AND status <> 'CLOSED' AND balance_amount > 0"
    params: dict[str, Any] = {"org": org_id, "fid": folio_id}
    if bill_id:
        bill_query += " AND id = :bid"
        params["bid"] = bill_id
    bill_query += " ORDER BY bill_number ASC FOR UPDATE"
    open_bills = (await session.execute(text(bill_query), params)).mappings().all()

    total_applied = Decimal("0.00")
    remaining_bill_bal = {str(b["id"]): d_money(b["balance_amount"]) for b in open_bills}
    for adv in advances:
        avail = d_money(adv["unallocated_amount"])
        if avail <= Decimal("0.00"):
            continue
        batch: list[dict[str, Any]] = []
        for bid, bal in list(remaining_bill_bal.items()):
            if avail <= Decimal("0.00") or bal <= Decimal("0.00"):
                continue
            take = min(avail, bal)
            batch.append({"billId": bid, "amount": take})
            remaining_bill_bal[bid] = d_money(bal - take)
            avail = d_money(avail - take)
        if batch:
            applied = await _allocate_payment_internal(
                session,
                org_id=org_id,
                prop_id=prop_id,
                payment_id=str(adv["id"]),
                folio_id=folio_id,
                allocations=batch,
                allocation_type="advance_apply",
                actor_email=actor_email,
            )
            total_applied = d_money(total_applied + applied)
    return total_applied


@router.post("/api/v1/billing/folios/{code}/payments", status_code=status.HTTP_201_CREATED)
async def create_separate_payment_or_advance(
    code: str,
    body: BillingPaymentCreate,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """
    Create a separate payment or advance deposit record and optionally allocate it
    across one or more bills. Pending online payments never reduce balances until verified.
    """
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    endpoint_tag = f"POST:/api/v1/billing/folios/{code}/payments"
    if idempotency_key:
        cached = (
            await session.execute(
                text("SELECT response_body FROM public.idempotency_keys WHERE organization_id = :org AND endpoint = :ep AND idempotency_key = :ikey"),
                {"org": ctx.organization_id, "ep": endpoint_tag, "ikey": idempotency_key},
            )
        ).first()
        if cached:
            return cached[0]

    folio = await _load_folio_for_workspace(session, ctx.organization_id, code)
    fid = str(folio["id"])
    pid = str(folio["property_id"])
    bills = await ensure_default_bills_for_folio(session, org_id=ctx.organization_id, prop_id=pid, folio_id=fid, guest_name=folio["guest_name"])

    amt = d_money(body.amount)
    st_clean = body.status.strip()
    if st_clean not in ("Captured", "Pending"):
        raise HTTPException(status_code=422, detail="Payment status must be Captured or Pending")

    seq_val = (await session.execute(text("SELECT nextval('bil.payment_code_seq')"))).scalar() or 1001
    pcode = f"PAY-{seq_val}"
    pay_id = str(uuid4())

    shift_id = None
    if st_clean == "Captured":
        try:
            async with session.begin_nested():
                srow = (
                    await session.execute(
                        text("SELECT id FROM ops.cash_shifts WHERE organization_id = :org AND property_id = :pid AND status = 'Open' ORDER BY opened_at DESC LIMIT 1"),
                        {"org": ctx.organization_id, "pid": pid},
                    )
                ).first()
                if srow:
                    shift_id = str(srow[0])
                    m_low = body.method.lower()
                    if "cash" in m_low:
                        await session.execute(text("UPDATE ops.cash_shifts SET cash_collected = cash_collected + :amt, expected_cash = expected_cash + :amt WHERE id = :sid"), {"amt": amt, "sid": shift_id})
                    elif "bank" in m_low or "transfer" in m_low:
                        await session.execute(text("UPDATE ops.cash_shifts SET bank_transfer_collected = bank_transfer_collected + :amt WHERE id = :sid"), {"amt": amt, "sid": shift_id})
                    else:
                        await session.execute(text("UPDATE ops.cash_shifts SET card_pos_collected = card_pos_collected + :amt WHERE id = :sid"), {"amt": amt, "sid": shift_id})
        except Exception:
            shift_id = None

    await session.execute(
        text(
            """
            INSERT INTO bil.payments (
                id, organization_id, property_id, folio_id, payment_code, amount, currency,
                method, status, is_advance, allocated_amount, unallocated_amount,
                idempotency_key, reference_no, payer_name, shift_id, received_by, window_no
            )
            VALUES (
                :id, :org, :pid, :fid, :pc, :amt, :cur,
                :meth, :st, :adv, 0.00, :unalloc,
                :ik, :ref, :pn, :sid, :by, 1
            )
            """
        ),
        {
            "id": pay_id,
            "org": ctx.organization_id,
            "pid": pid,
            "fid": fid,
            "pc": pcode,
            "amt": amt,
            "cur": (folio.get("currency_code") or folio.get("currency") or "USD")[:3],
            "meth": body.method.strip(),
            "st": st_clean,
            "adv": body.isAdvance,
            "unalloc": amt if st_clean == "Captured" else Decimal("0.00"),
            "ik": idempotency_key,
            "ref": body.referenceNo.strip(),
            "pn": (body.payerName or folio["guest_name"]).strip(),
            "sid": shift_id,
            "by": ctx.email,
        },
    )

    alloc_sum = Decimal("0.00")
    if st_clean == "Captured" and not body.isAdvance:
        alloc_plan = [a.model_dump() for a in body.allocations]
        if not alloc_plan:
            target_bill_id = body.billId or str(bills[0]["id"])
            alloc_plan = [{"billId": target_bill_id, "amount": amt}]
        alloc_sum = await _allocate_payment_internal(
            session,
            org_id=ctx.organization_id,
            prop_id=pid,
            payment_id=pay_id,
            folio_id=fid,
            allocations=alloc_plan,
            allocation_type="payment",
            actor_email=ctx.email,
        )
        # Also create matching ledger credit entries on the targeted bill(s)
        for idx, al in enumerate(alloc_plan):
            bid = str(al["billId"])
            aamt = d_money(al["amount"])
            b_match = next((b for b in bills if str(b["id"]) == bid), bills[0])
            win = 2 if int(b_match["bill_number"]) == 2 else 1
            await session.execute(
                text(
                    """
                    INSERT INTO bil.folio_items (
                        id, organization_id, folio_id, bill_id, label, amount, currency,
                        is_credit, window_no, category, charge_date, service_date, business_date,
                        source_module, source_ref, posted_by
                    )
                    VALUES (
                        :id, :org, :fid, :bid, :lbl, :amt, :cur,
                        TRUE, :win, 'payment', CURRENT_DATE, CURRENT_DATE, CURRENT_DATE,
                        'payment', :sr, :by
                    )
                    """
                ),
                {
                    "id": str(uuid4()),
                    "org": ctx.organization_id,
                    "fid": fid,
                    "bid": bid,
                    "lbl": f"Payment {pcode} ({body.method.strip()}{(' · ' + body.referenceNo.strip()) if body.referenceNo.strip() else ''})",
                    "amt": -aamt,
                    "cur": (folio.get("currency_code") or folio.get("currency") or "USD")[:3],
                    "win": win,
                    "sr": f"pay:{pay_id}:{idx}",
                    "by": ctx.email,
                },
            )

    totals = await recompute_master_folio_and_bills(session, org_id=ctx.organization_id, prop_id=pid, folio_id=fid, reservation_id=folio["reservation_id"])
    resp = {
        "paymentId": pay_id,
        "paymentCode": pcode,
        "status": st_clean,
        "isAdvance": body.isAdvance,
        "amount": float(amt),
        "allocatedAmount": float(alloc_sum),
        "unallocatedAmount": float(d_money(amt - alloc_sum)) if st_clean == "Captured" else 0.0,
        **totals,
    }
    if idempotency_key:
        await session.execute(
            text(
                """
                INSERT INTO public.idempotency_keys (organization_id, endpoint, idempotency_key, response_status, response_body)
                VALUES (:org, :ep, :ikey, 201, CAST(:body AS jsonb))
                ON CONFLICT DO NOTHING
                """
            ),
            {"org": ctx.organization_id, "ep": endpoint_tag, "ikey": idempotency_key, "body": json.dumps(resp)},
        )
    await audit_billing_action(
        session,
        ctx=ctx,
        property_id=pid,
        action="billing.advance_received" if body.isAdvance else "billing.payment_created",
        entity_ref=folio["code"],
        metadata={"paymentId": pay_id, "paymentCode": pcode, "amount": float(amt), "status": st_clean, "isAdvance": body.isAdvance},
        ip_address=request.client.host if request.client else "",
    )
    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=UUID(pid),
        aggregate_type="folio",
        aggregate_id=UUID(fid),
        event_type="billing.payment_recorded",
        payload={"folio_code": folio["code"], "payment_code": pcode, "amount": str(amt), "status": st_clean},
    )
    await session.commit()
    trigger_outbox_relay()
    return resp


@router.post("/api/v1/billing/payments/{payment_id}/allocate")
async def allocate_existing_payment_or_advance(
    payment_id: str,
    body: AllocatePaymentRequest,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    pay = (
        await session.execute(
            text("SELECT folio_id, property_id FROM bil.payments WHERE id = :id AND organization_id = :org"),
            {"id": payment_id, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not pay:
        raise HTTPException(status_code=404, detail="Payment not found")
    fid = str(pay["folio_id"])
    pid = str(pay["property_id"])
    applied = await _allocate_payment_internal(
        session,
        org_id=ctx.organization_id,
        prop_id=pid,
        payment_id=payment_id,
        folio_id=fid,
        allocations=[a.model_dump() for a in body.allocations],
        allocation_type=body.allocationType,
        actor_email=ctx.email,
        idempotency_prefix=idempotency_key or "",
    )
    f_row = (await session.execute(text("SELECT reservation_id, code FROM bil.folios WHERE id = :fid"), {"fid": fid})).mappings().first()
    totals = await recompute_master_folio_and_bills(session, org_id=ctx.organization_id, prop_id=pid, folio_id=fid, reservation_id=f_row["reservation_id"] if f_row else "")
    await audit_billing_action(
        session,
        ctx=ctx,
        property_id=pid,
        action="billing.payment_allocated",
        entity_ref=f_row["code"] if f_row else payment_id,
        metadata={"paymentId": payment_id, "appliedAmount": float(applied)},
        ip_address=request.client.host if request.client else "",
    )
    await session.commit()
    return {"allocated": float(applied), **totals}


@router.post("/api/v1/billing/folios/{code}/apply-advances")
async def apply_folio_advances(
    code: str,
    request: Request,
    bill_id: str | None = None,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    folio = await _load_folio_for_workspace(session, ctx.organization_id, code)
    fid = str(folio["id"])
    pid = str(folio["property_id"])
    await ensure_default_bills_for_folio(session, org_id=ctx.organization_id, prop_id=pid, folio_id=fid, guest_name=folio["guest_name"])
    applied = await _auto_apply_advances_internal(session, org_id=ctx.organization_id, prop_id=pid, folio_id=fid, bill_id=bill_id, actor_email=ctx.email)
    totals = await recompute_master_folio_and_bills(session, org_id=ctx.organization_id, prop_id=pid, folio_id=fid, reservation_id=folio["reservation_id"])
    await audit_billing_action(
        session,
        ctx=ctx,
        property_id=pid,
        action="billing.advances_auto_applied",
        entity_ref=folio["code"],
        metadata={"appliedAmount": float(applied)},
        ip_address=request.client.host if request.client else "",
    )
    await session.commit()
    return {"appliedAdvanceAmount": float(applied), **totals}


@router.post("/api/v1/billing/webhooks/payments")
async def verified_payment_gateway_webhook(
    request: Request,
    x_vorvik_signature: str | None = Header(default=None, alias="X-Vorvik-Signature"),
    session: AsyncSession = Depends(get_db_session),
):
    """Idempotent HMAC-verified online payment confirmation / failure webhook."""
    raw_body = await request.body()
    secret = resolve_webhook_secret("PAYMENT_WEBHOOK_SECRET", "vorvik-webhook-secret-local")
    expected = hmac.new(secret, raw_body, hashlib.sha256).hexdigest()
    if not x_vorvik_signature or not hmac.compare_digest(x_vorvik_signature, expected):
        raise HTTPException(status_code=401, detail="Invalid payment webhook signature")

    payload = json.loads(raw_body.decode("utf-8"))
    event_id = str(payload.get("eventId") or "")
    pay_id = str(payload.get("paymentId") or "")
    target_status = str(payload.get("status") or "Captured")
    if not pay_id or not event_id:
        return {"received": True, "verified": True}

    pay = (await session.execute(text("SELECT * FROM bil.payments WHERE id = :id FOR UPDATE"), {"id": pay_id})).mappings().first()
    if not pay:
        raise HTTPException(status_code=404, detail="Payment not found")
    await set_tenant_rls_context(session, str(pay["organization_id"]))
    if pay.get("webhook_event_id") == event_id:
        return {"received": True, "verified": True, "idempotent": True, "status": pay["status"]}

    if target_status in ("Captured", "Succeeded"):
        amt = d_money(pay["amount"])
        await session.execute(
            text(
                """
                UPDATE bil.payments
                SET status = 'Captured', unallocated_amount = :amt, webhook_event_id = :eid,
                    provider_ref = COALESCE(NULLIF(:pref, ''), provider_ref),
                    provider_payload = CAST(:pp AS jsonb)
                WHERE id = :id
                """
            ),
            {"amt": amt, "eid": event_id, "pref": str(payload.get("providerRef") or ""), "pp": json.dumps(payload), "id": pay_id},
        )
        fid = str(pay["folio_id"])
        pid = str(pay["property_id"])
        org_id = str(pay["organization_id"])
        bills = await ensure_default_bills_for_folio(session, org_id=org_id, prop_id=pid, folio_id=fid, guest_name=pay.get("payer_name") or "Guest")
        if not pay.get("is_advance"):
            await _allocate_payment_internal(
                session,
                org_id=org_id,
                prop_id=pid,
                payment_id=pay_id,
                folio_id=fid,
                allocations=[{"billId": str(bills[0]["id"]), "amount": amt}],
                allocation_type="payment",
                actor_email="webhook",
                idempotency_prefix=f"wh:{event_id}",
            )
            await session.execute(
                text(
                    """
                    INSERT INTO bil.folio_items (
                        id, organization_id, folio_id, bill_id, label, amount, currency,
                        is_credit, window_no, category, charge_date, service_date, business_date,
                        source_module, source_ref, posted_by
                    )
                    VALUES (
                        :id, :org, :fid, :bid, :lbl, :amt, :cur,
                        TRUE, 1, 'payment', CURRENT_DATE, CURRENT_DATE, CURRENT_DATE,
                        'payment_webhook', :sr, 'payment-gateway'
                    )
                    ON CONFLICT DO NOTHING
                    """
                ),
                {"id": str(uuid4()), "org": org_id, "fid": fid, "bid": str(bills[0]["id"]), "lbl": f"Online Payment Confirmed ({pay['method']})", "amt": -amt, "cur": pay["currency"], "sr": f"wh:{pay_id}"},
            )
        f_row = (await session.execute(text("SELECT reservation_id FROM bil.folios WHERE id = :fid"), {"fid": fid})).mappings().first()
        await recompute_master_folio_and_bills(session, org_id=org_id, prop_id=pid, folio_id=fid, reservation_id=f_row["reservation_id"] if f_row else "")
        await record_audit_log(
            session,
            organization_id=org_id,
            actor_id=None,
            actor_email="payment-gateway",
            actor_role="System",
            property_id=pid,
            action="billing.payment_verified",
            entity_ref=pay_id,
            old_values={"status": pay.get("status"), "amount": float(amt)},
            new_values={"status": "Captured", "amount": float(amt), "eventId": event_id},
            reason="Verified via signed payment gateway webhook",
        )
    else:
        await session.execute(
            text("UPDATE bil.payments SET status = :st, webhook_event_id = :eid, provider_payload = CAST(:pp AS jsonb) WHERE id = :id"),
            {"st": target_status, "eid": event_id, "pp": json.dumps(payload), "id": pay_id},
        )
    await session.commit()
    return {"received": True, "verified": True, "paymentId": pay_id, "status": target_status}


class VerifyPaymentRequest(BaseModel):
    decision: str = Field(pattern="^(approve|reject)$")
    referenceNo: str = Field(default="", max_length=120)
    reason: str = Field(min_length=3, max_length=300)


@router.post("/api/v1/billing/folios/{code}/payments/{payment_id}/verify")
async def verify_manual_payment_slip(
    code: str,
    payment_id: str,
    body: VerifyPaymentRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:refund")),
    session: AsyncSession = Depends(get_db_session),
):
    """Verify or reject a pending bank transfer / payment slip with mandatory reason & old/new audit diff."""
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    pay = (
        await session.execute(
            text(
                """
                SELECT p.*, f.code AS folio_code, f.reservation_id
                FROM bil.payments p
                JOIN bil.folios f ON f.id = p.folio_id
                WHERE p.organization_id = :org AND (CAST(p.id AS text) = :pid OR p.payment_code = :pid)
                  AND (f.code = :code OR CAST(f.id AS text) = :code)
                FOR UPDATE
                """
            ),
            {"org": ctx.organization_id, "pid": payment_id, "code": code},
        )
    ).mappings().first()
    if not pay:
        raise HTTPException(status_code=404, detail="Payment record not found")
    old_status = str(pay["status"] or "Pending")
    if old_status not in ("Pending", "Awaiting Confirmation", "Submitted", "Under Review", "PENDING"):
        raise HTTPException(status_code=409, detail=f"Payment is already '{old_status}' and cannot be re-verified.")

    new_status = "Captured" if body.decision == "approve" else "Failed"
    amt = d_money(pay["amount"])
    await session.execute(
        text(
            "UPDATE bil.payments SET status = :st, reference_no = COALESCE(NULLIF(:ref, ''), reference_no), "
            "unallocated_amount = CASE WHEN :st = 'Captured' THEN :amt ELSE 0 END WHERE id = :id"
        ),
        {"st": new_status, "ref": body.referenceNo.strip(), "amt": amt, "id": str(pay["id"])},
    )
    if new_status == "Captured" and not pay.get("is_advance"):
        fid = str(pay["folio_id"])
        pid = str(pay["property_id"])
        bills = await ensure_default_bills_for_folio(session, org_id=ctx.organization_id, prop_id=pid, folio_id=fid, guest_name=pay.get("payer_name") or "Guest")
        await _allocate_payment_internal(
            session,
            org_id=ctx.organization_id,
            prop_id=pid,
            payment_id=str(pay["id"]),
            folio_id=fid,
            allocations=[{"billId": str(bills[0]["id"]), "amount": amt}],
            allocation_type="payment",
            actor_email=ctx.email,
            idempotency_prefix=f"verify:{pay['id']}",
        )
        await recompute_master_folio_and_bills(session, org_id=ctx.organization_id, prop_id=pid, folio_id=fid, reservation_id=pay["reservation_id"] or "")

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(pay["property_id"]),
        action="billing.payment_verified" if new_status == "Captured" else "billing.payment_rejected",
        entity_ref=str(pay.get("payment_code") or pay["id"]),
        old_values={"status": old_status, "referenceNo": pay.get("reference_no") or "", "amount": float(amt)},
        new_values={"status": new_status, "referenceNo": body.referenceNo.strip() or (pay.get("reference_no") or ""), "amount": float(amt)},
        reason=body.reason.strip(),
        ip_address=request.client.host if request.client else "",
    )
    await session.commit()
    return {"paymentId": str(pay["id"]), "oldStatus": old_status, "status": new_status, "reason": body.reason.strip()}


class BillingCorrectionReallocateRequest(BaseModel):
    itemId: str = Field(min_length=1)
    targetBillId: str = Field(min_length=1)
    reason: str = Field(min_length=5, max_length=300)
    issueCreditNoteIfInvoiced: bool = True


@router.post("/api/v1/billing/folios/{code}/corrections/reallocate")
async def reallocate_charge_correction(
    code: str,
    body: BillingCorrectionReallocateRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:refund")),
    session: AsyncSession = Depends(get_db_session),
):
    """
    Audited Billing Correction workflow for FINALIZED / SETTLED / CLOSED / Tax-Invoiced bills.
    Never mutates the original posted charge in place:
      1. Posts an immutable negative reversal entry on the source bill.
      2. Posts the corrected charge entry on the target bill.
      3. If a Tax Invoice was already issued for the source bill (and issueCreditNoteIfInvoiced=True),
         issues a linked sequential Credit Note (CN-...) referencing that original tax invoice.
      4. Recalculates master folio & all sub-bill totals and records an old->new audit diff.
    """
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    folio = await _load_folio_for_workspace(session, ctx.organization_id, code)
    fid = str(folio["id"])
    pid = str(folio["property_id"])
    curr = folio.get("currency") or "USD"
    biz_date = await resolve_effective_business_date(session, ctx.organization_id, pid)

    orig = (
        await session.execute(
            text("SELECT * FROM bil.folio_items WHERE id = :iid AND folio_id = :fid AND organization_id = :org AND is_voided = FALSE"),
            {"iid": body.itemId, "fid": fid, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not orig:
        raise HTTPException(status_code=404, detail="Active charge item not found")
    orig_amt = d_money(orig["amount"])
    if orig["is_credit"] or orig_amt <= Decimal("0.00"):
        raise HTTPException(status_code=422, detail="Only positive charge items can be reallocated via billing correction")
    if str(orig.get("bill_id") or "") == str(body.targetBillId):
        raise HTTPException(status_code=422, detail="Target bill must differ from the charge's current bill")

    target_bill = (
        await session.execute(
            text("SELECT * FROM bil.bills WHERE id = :bid AND folio_id = :fid AND organization_id = :org"),
            {"bid": body.targetBillId, "fid": fid, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not target_bill:
        raise HTTPException(status_code=404, detail="Target bill not found under this folio")

    src_bill = None
    if orig.get("bill_id"):
        src_bill = (
            await session.execute(
                text("SELECT * FROM bil.bills WHERE id = :bid AND folio_id = :fid AND organization_id = :org"),
                {"bid": str(orig["bill_id"]), "fid": fid, "org": ctx.organization_id},
            )
        ).mappings().first()

    src_invoice = await _bill_has_tax_invoice(session, ctx.organization_id, fid, str(orig.get("bill_id") or ""))
    clean_reason = body.reason.strip()
    orig_tax = d_money(orig.get("tax_amount") or 0)
    tax_snap = orig.get("tax_snapshot")
    tax_snap_json = json.dumps(tax_snap if isinstance(tax_snap, dict) else {})
    src_win = int(orig.get("window_no") or (int(src_bill["bill_number"]) if src_bill else 1))
    tgt_win = 2 if int(target_bill["bill_number"]) == 2 else 1

    rev_id = str(uuid4())
    corr_id = str(uuid4())
    # 1. Immutable reversal on source bill
    await session.execute(
        text(
            """
            INSERT INTO bil.folio_items (
                id, organization_id, folio_id, bill_id, label, amount, currency,
                is_credit, window_no, category, charge_date, service_date, business_date,
                tax_amount, tax_snapshot, source_module, source_ref, parent_item_id, posted_by
            )
            VALUES (
                :id, :org, :fid, :bid, :lbl, :amt, :cur,
                TRUE, :win, 'correction_reversal', :bd, :sd, :bd,
                :tax, CAST(:ts AS jsonb), 'billing_correction', :sr, :pid_item, :by
            )
            """
        ),
        {
            "id": rev_id,
            "org": ctx.organization_id,
            "fid": fid,
            "bid": str(orig["bill_id"]) if orig.get("bill_id") else None,
            "lbl": f"Correction Reversal: {orig['label']} ({clean_reason[:80]})",
            "amt": -orig_amt,
            "cur": curr,
            "win": src_win,
            "bd": biz_date,
            "sd": orig.get("service_date") or biz_date,
            "tax": -orig_tax,
            "ts": tax_snap_json,
            "sr": f"corr-rev:{orig['id']}:{rev_id[:8]}",
            "pid_item": str(orig["id"]),
            "by": ctx.email,
        },
    )

    # 2. Corrected charge on target bill
    await session.execute(
        text(
            """
            INSERT INTO bil.folio_items (
                id, organization_id, folio_id, bill_id, label, amount, currency,
                is_credit, window_no, category, charge_date, service_date, business_date,
                tax_amount, tax_snapshot, source_module, source_ref, parent_item_id, posted_by
            )
            VALUES (
                :id, :org, :fid, :bid, :lbl, :amt, :cur,
                FALSE, :win, :cat, :bd, :sd, :bd,
                :tax, CAST(:ts AS jsonb), 'billing_correction', :sr, :pid_item, :by
            )
            """
        ),
        {
            "id": corr_id,
            "org": ctx.organization_id,
            "fid": fid,
            "bid": str(target_bill["id"]),
            "lbl": f"Reallocated: {orig['label']}",
            "amt": orig_amt,
            "cur": curr,
            "win": tgt_win,
            "cat": orig.get("category") or "room",
            "bd": biz_date,
            "sd": orig.get("service_date") or biz_date,
            "tax": orig_tax,
            "ts": tax_snap_json,
            "sr": f"corr-add:{orig['id']}:{corr_id[:8]}",
            "pid_item": str(orig["id"]),
            "by": ctx.email,
        },
    )

    # 3. Auto-issue linked Credit Note if a Tax Invoice was already issued on source bill
    cn_number: str | None = None
    cn_id: str | None = None
    if src_invoice and body.issueCreditNoteIfInvoiced:
        cn_id = str(uuid4())
        cn_number = f"CN-{biz_date.strftime('%Y%m%d')}-{cn_id[:6].upper()}"
        cn_snapshot = {
            "originalDocumentId": str(src_invoice["id"]),
            "originalDocumentNumber": src_invoice["doc_number"],
            "reason": clean_reason,
            "reversedItemId": str(orig["id"]),
            "reversalItemId": rev_id,
            "reallocatedToBillId": str(target_bill["id"]),
            "amount": float(orig_amt),
            "taxAmount": float(orig_tax),
            "currency": curr,
        }
        await session.execute(
            text(
                """
                INSERT INTO bil.fiscal_documents (
                    id, organization_id, property_id, folio_id, bill_id,
                    doc_type, doc_number, status, issue_date, business_date,
                    payer_name, currency, subtotal_amount, tax_amount, total_amount,
                    paid_amount, balance_amount, reference_document_id, reason,
                    snapshot_json, issued_by
                )
                VALUES (
                    :id, :org, :pid, :fid, :bid,
                    'credit_note', :num, 'ISSUED', :bd, :bd,
                    :payer, :cur, :sub, :tax, :tot,
                    0.00, 0.00, :ref_doc, :rsn,
                    CAST(:snap AS jsonb), :by
                )
                """
            ),
            {
                "id": cn_id,
                "org": ctx.organization_id,
                "pid": pid,
                "fid": fid,
                "bid": str(orig["bill_id"]) if orig.get("bill_id") else None,
                "num": cn_number,
                "bd": biz_date,
                "payer": (src_bill["payer_name"] if src_bill else None) or folio.get("guest_name") or "Guest",
                "cur": curr,
                "sub": -d_money(orig_amt - orig_tax),
                "tax": -orig_tax,
                "tot": -orig_amt,
                "ref_doc": str(src_invoice["id"]),
                "rsn": clean_reason,
                "snap": json.dumps(cn_snapshot),
                "by": ctx.email,
            },
        )

    totals = await recompute_master_folio_and_bills(
        session,
        org_id=ctx.organization_id,
        prop_id=pid,
        folio_id=fid,
        reservation_id=folio["reservation_id"],
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=pid,
        action="billing.charge_correction_reallocated",
        entity_ref=folio["code"],
        old_values={
            "sourceBillId": str(orig.get("bill_id") or ""),
            "sourceBillNumber": int(src_bill["bill_number"]) if src_bill else src_win,
            "sourceBillStatus": src_bill["status"] if src_bill else folio.get("status"),
            "sourceInvoiceNumber": src_invoice["doc_number"] if src_invoice else None,
            "amount": float(orig_amt),
        },
        new_values={
            "targetBillId": str(target_bill["id"]),
            "targetBillNumber": int(target_bill["bill_number"]),
            "reversalItemId": rev_id,
            "correctedItemId": corr_id,
            "creditNoteNumber": cn_number,
        },
        reason=clean_reason,
        ip_address=request.client.host if request.client else "",
    )
    await session.commit()
    return {
        "corrected": True,
        "originalItemId": str(orig["id"]),
        "reversalItemId": rev_id,
        "correctedItemId": corr_id,
        "targetBillId": str(target_bill["id"]),
        "creditNoteId": cn_id,
        "creditNoteNumber": cn_number,
        "sourceInvoiceNumber": src_invoice["doc_number"] if src_invoice else None,
        **totals,
    }
