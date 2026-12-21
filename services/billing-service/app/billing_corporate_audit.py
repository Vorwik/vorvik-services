"""
VORWIK Requirement 4.5 — I8 (Corporate & Institution Accounts / AR Ageing / Routing)
and I7 (Business-Day Configuration, Idempotent Room-Night Posting, Night Audit & Day-End Close).
"""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.billing_engine import (
    calculate_tax_breakdown,
    classify_ageing_bucket,
    d_money,
)
from vorvik_shared.database import get_db_session, set_tenant_rls_context
from vorvik_shared.security import TenantContext, require_permission

from billing_foundation import (
    allocate_next_fiscal_doc_number,
    audit_billing_action,
    ensure_billing_4_5_schemas,
    ensure_default_bills_for_folio,
    get_active_tax_rules,
    recompute_master_folio_and_bills,
    resolve_billing_property,
)

router = APIRouter()


class CorporateAccountUpsert(BaseModel):
    propertyId: str | None = None
    companyName: str = Field(min_length=2, max_length=160)
    contractCode: str = Field(min_length=2, max_length=40)
    taxId: str = Field(default="", max_length=80)
    billingAddress: str = Field(default="", max_length=500)
    contactPerson: str = Field(default="", max_length=120)
    billingEmail: str = Field(default="", max_length=160)
    contactPhone: str = Field(default="", max_length=64)
    discountPct: Decimal = Field(default=Decimal("0.00"), ge=0, le=100)
    creditLimit: Decimal = Field(default=Decimal("0.00"), ge=0)
    paymentTermsDays: int = Field(default=30, ge=0, le=365)
    billingInstructions: str = Field(default="", max_length=1000)
    isActive: bool = True


class FolioRoutingUpdate(BaseModel):
    billingArrangement: str = Field(default="guest_all")  # guest_all | company_all | company_room | company_categories | hybrid
    corporateAccountId: str | None = None
    companyCategories: list[str] = Field(default_factory=lambda: ["room"])


class CorporateInvoiceCreate(BaseModel):
    propertyId: str | None = None
    corporateAccountId: str
    folioCodes: list[str] = Field(min_length=1)
    notes: str = Field(default="", max_length=1000)


class CorporatePaymentCreate(BaseModel):
    amount: Decimal = Field(gt=0)
    method: str = Field(default="Bank Transfer")
    referenceNo: str = Field(default="", max_length=120)


class NightAuditConfigUpdate(BaseModel):
    propertyId: str | None = None
    timezone: str | None = None
    nightAuditTime: str | None = None
    businessDayCloseTime: str | None = None
    roomPostingMode: str | None = None  # upfront_or_nightly | nightly_only


class NightAuditExecuteRequest(BaseModel):
    propertyId: str | None = None
    businessDate: date | None = None
    retryFailedOnly: bool = False


class DayCloseRequest(BaseModel):
    propertyId: str | None = None
    businessDate: date | None = None
    acknowledgeOpenShifts: bool = False


class DayReopenRequest(BaseModel):
    propertyId: str | None = None
    businessDate: date
    reason: str = Field(min_length=5, max_length=500)


# ---------------------------------------------------------------------------
# I8 — Corporate Accounts, Routing Rules, Consolidated AR Invoices & Ageing
# ---------------------------------------------------------------------------
@router.get("/api/v1/billing/corporate-accounts")
async def list_corporate_accounts_v2(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("billing:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    prop = await resolve_billing_property(session, ctx, property_id)
    pid = str(prop["id"])
    rows = (
        await session.execute(
            text(
                """
                SELECT ca.*,
                       COALESCE((SELECT SUM(ci.balance_amount) FROM bil.corporate_invoices ci WHERE ci.corporate_account_id = ca.id AND ci.status <> 'PAID'), 0) AS ar_balance
                FROM prop.corporate_accounts ca
                WHERE ca.organization_id = :org AND ca.property_id = :pid
                ORDER BY ca.company_name ASC
                """
            ),
            {"org": ctx.organization_id, "pid": pid},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "companyName": r["company_name"],
            "contractCode": r["contract_code"],
            "taxId": r.get("tax_id") or "",
            "billingAddress": r.get("billing_address") or "",
            "contactPerson": r.get("contact_person") or "",
            "billingEmail": r.get("billing_email") or "",
            "contactPhone": r.get("contact_phone") or "",
            "discountPct": float(r.get("discount_pct") or 0),
            "creditLimit": float(r.get("credit_limit") or 0),
            "paymentTermsDays": int(r.get("payment_terms_days") or 30),
            "billingInstructions": r.get("billing_instructions") or "",
            "isActive": True if r.get("is_active") is None else bool(r.get("is_active")),
            "outstandingBalance": float(r.get("ar_balance") or 0),
        }
        for r in rows
    ]


@router.post("/api/v1/billing/corporate-accounts", status_code=status.HTTP_201_CREATED)
async def upsert_corporate_account_v2(
    body: CorporateAccountUpsert,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:corporate:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    prop = await resolve_billing_property(session, ctx, body.propertyId)
    pid = str(prop["id"])
    ccode = body.contractCode.strip().upper().replace(" ", "-")
    cid = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO prop.corporate_accounts (
                id, organization_id, property_id, company_name, contract_code,
                tax_id, billing_address, contact_person, billing_email, contact_phone,
                discount_pct, credit_limit, payment_terms_days, billing_instructions, is_active
            )
            VALUES (
                :id, :org, :pid, :cn, :cc,
                :tax, :addr, :cp, :be, :ph,
                :dp, :cl, :pt, :bi, :act
            )
            ON CONFLICT (property_id, contract_code) DO UPDATE SET
                company_name = EXCLUDED.company_name,
                tax_id = EXCLUDED.tax_id,
                billing_address = EXCLUDED.billing_address,
                contact_person = EXCLUDED.contact_person,
                billing_email = EXCLUDED.billing_email,
                contact_phone = EXCLUDED.contact_phone,
                discount_pct = EXCLUDED.discount_pct,
                credit_limit = EXCLUDED.credit_limit,
                payment_terms_days = EXCLUDED.payment_terms_days,
                billing_instructions = EXCLUDED.billing_instructions,
                is_active = EXCLUDED.is_active
            """
        ),
        {
            "id": cid,
            "org": ctx.organization_id,
            "pid": pid,
            "cn": body.companyName.strip(),
            "cc": ccode,
            "tax": body.taxId.strip(),
            "addr": body.billingAddress.strip(),
            "cp": body.contactPerson.strip(),
            "be": body.billingEmail.strip(),
            "ph": body.contactPhone.strip(),
            "dp": body.discountPct,
            "cl": body.creditLimit,
            "pt": body.paymentTermsDays,
            "bi": body.billingInstructions.strip(),
            "act": body.isActive,
        },
    )
    await audit_billing_action(session, ctx=ctx, property_id=pid, action="billing.corporate_account_saved", entity_ref=ccode, metadata={"companyName": body.companyName, "creditLimit": float(body.creditLimit)}, ip_address=request.client.host if request.client else "")
    await session.commit()
    rows = await list_corporate_accounts_v2(property_id=pid, ctx=ctx, session=session)
    return next((r for r in rows if r["contractCode"] == ccode), {"contractCode": ccode, "saved": True})


@router.post("/api/v1/billing/folios/{code}/routing")
async def configure_folio_corporate_routing(
    code: str,
    body: FolioRoutingUpdate,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    folio = (
        await session.execute(
            text("SELECT * FROM bil.folios WHERE organization_id = :org AND (code = :c OR CAST(id AS text) = :c) FOR UPDATE"),
            {"org": ctx.organization_id, "c": code},
        )
    ).mappings().first()
    if not folio:
        raise HTTPException(status_code=404, detail="Folio not found")

    pid = str(folio["property_id"])
    fid = str(folio["id"])
    corp = None
    if body.corporateAccountId:
        corp = (
            await session.execute(
                text(
                    "SELECT * FROM prop.corporate_accounts "
                    "WHERE CAST(id AS text) = :cid AND organization_id = :org AND COALESCE(is_active, TRUE) = TRUE"
                ),
                {"cid": str(body.corporateAccountId).strip(), "org": ctx.organization_id},
            )
        ).mappings().first()
        if not corp:
            raise HTTPException(status_code=404, detail="Active corporate account not found. Please create or activate a corporate account under Corporate AR & Aging first.")

        # Enforce credit limit check
        cl = d_money(corp.get("credit_limit") or 0)
        if cl > Decimal("0.00"):
            existing_ar = (
                await session.execute(
                    text("SELECT COALESCE(SUM(balance_amount), 0) FROM bil.corporate_invoices WHERE corporate_account_id = :cid AND status <> 'PAID'"),
                    {"cid": body.corporateAccountId},
                )
            ).scalar() or 0
            if d_money(existing_ar) + d_money(folio["balance_amount"]) > cl:
                raise HTTPException(status_code=409, detail=f"Corporate credit limit exceeded for {corp['company_name']} (limit: {cl}).")

    await ensure_default_bills_for_folio(session, org_id=ctx.organization_id, prop_id=pid, folio_id=fid, guest_name=folio["guest_name"])
    if corp:
        b2 = (
            await session.execute(
                text("SELECT id FROM bil.bills WHERE folio_id = :fid AND bill_number = 2"),
                {"fid": fid},
            )
        ).first()
        if not b2:
            await session.execute(
                text(
                    """
                    INSERT INTO bil.bills (
                        id, organization_id, property_id, folio_id, bill_number,
                        label, payer_type, payer_name, payer_email, payer_phone,
                        payer_tax_id, payer_address, corporate_account_id, status
                    )
                    VALUES (:id, :org, :pid, :fid, 2, :lbl, 'company', :pn, :pe, :ph, :ptx, :pad, :cid, 'OPEN')
                    """
                ),
                {
                    "id": str(uuid4()),
                    "org": ctx.organization_id,
                    "pid": pid,
                    "fid": fid,
                    "lbl": f"Company Bill — {corp['company_name']}",
                    "pn": corp["company_name"],
                    "pe": corp.get("billing_email") or "",
                    "ph": corp.get("contact_phone") or "",
                    "ptx": corp.get("tax_id") or "",
                    "pad": corp.get("billing_address") or "",
                    "cid": str(corp["id"]),
                },
            )

    await session.execute(
        text("UPDATE bil.folios SET billing_arrangement = :ba, corporate_account_id = :cid WHERE id = :fid"),
        {"ba": body.billingArrangement, "cid": body.corporateAccountId, "fid": fid},
    )
    if folio.get("reservation_id"):
        await session.execute(
            text(
                """
                UPDATE res.reservations
                SET billing_arrangement = :ba,
                    billing_routing_rules = CAST(:rr AS jsonb),
                    corporate_account_id = COALESCE(CAST(:cid AS uuid), corporate_account_id)
                WHERE organization_id = :org AND code = :rcode
                """
            ),
            {"ba": body.billingArrangement, "rr": json.dumps({"companyCategories": body.companyCategories}), "cid": body.corporateAccountId, "org": ctx.organization_id, "rcode": folio["reservation_id"]},
        )

    await audit_billing_action(session, ctx=ctx, property_id=pid, action="billing.routing_configured", entity_ref=folio["code"], metadata={"arrangement": body.billingArrangement, "corporateAccountId": body.corporateAccountId}, ip_address=request.client.host if request.client else "")
    await session.commit()
    return {"folioCode": folio["code"], "billingArrangement": body.billingArrangement, "corporateAccountId": body.corporateAccountId}


@router.post("/api/v1/billing/corporate-invoices", status_code=status.HTTP_201_CREATED)
async def create_consolidated_corporate_invoice(
    body: CorporateInvoiceCreate,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:corporate:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    """Create one consolidated corporate invoice covering one or more guest stays/folios."""
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    prop = await resolve_billing_property(session, ctx, body.propertyId)
    pid = str(prop["id"])
    corp = (
        await session.execute(
            text("SELECT * FROM prop.corporate_accounts WHERE id = :cid AND organization_id = :org AND property_id = :pid"),
            {"cid": body.corporateAccountId, "org": ctx.organization_id, "pid": pid},
        )
    ).mappings().first()
    if not corp:
        raise HTTPException(status_code=404, detail="Corporate account not found")

    folios = (
        await session.execute(
            text("SELECT * FROM bil.folios WHERE organization_id = :org AND property_id = :pid AND code = ANY(:codes)"),
            {"org": ctx.organization_id, "pid": pid, "codes": body.folioCodes},
        )
    ).mappings().all()
    if not folios:
        raise HTTPException(status_code=404, detail="No matching folios found")

    tot_amt = Decimal("0.00")
    links: list[dict[str, Any]] = []
    for f in folios:
        bal = d_money(f["balance_amount"])
        if bal <= Decimal("0.00"):
            bal = d_money(f["total_amount"])
        tot_amt = d_money(tot_amt + bal)
        links.append({"folioCode": f["code"], "guestName": f["guest_name"], "stayDates": f["stay_dates"], "amount": float(bal)})

    today = date.today()
    due_date = today + timedelta(days=int(corp.get("payment_terms_days") or 30))
    inv_no = await allocate_next_fiscal_doc_number(session, org_id=ctx.organization_id, prop_id=pid, doc_type="corporate_invoice", prefix=prop["invoice_prefix"] or "INV", issue_year=today.year)
    ci_id = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO bil.corporate_invoices (
                id, organization_id, property_id, corporate_account_id, invoice_number,
                issue_date, due_date, currency, total_amount, paid_amount, credited_amount,
                balance_amount, status, folio_links, notes, created_by
            )
            VALUES (
                :id, :org, :pid, :cid, :ino,
                :idate, :ddate, :cur, :tot, 0.00, 0.00,
                :tot, 'ISSUED', CAST(:fl AS jsonb), :notes, :by
            )
            """
        ),
        {
            "id": ci_id,
            "org": ctx.organization_id,
            "pid": pid,
            "cid": body.corporateAccountId,
            "ino": inv_no,
            "idate": today,
            "ddate": due_date,
            "cur": (prop["currency_code"] or "USD")[:3],
            "tot": tot_amt,
            "fl": json.dumps(links),
            "notes": body.notes.strip(),
            "by": ctx.email,
        },
    )
    await audit_billing_action(session, ctx=ctx, property_id=pid, action="billing.corporate_invoice_issued", entity_ref=inv_no, metadata={"corporateAccountId": body.corporateAccountId, "totalAmount": float(tot_amt), "folioCount": len(links)}, ip_address=request.client.host if request.client else "")
    await session.commit()
    return {"id": ci_id, "invoiceNumber": inv_no, "dueDate": due_date.isoformat(), "totalAmount": float(tot_amt), "balanceAmount": float(tot_amt), "status": "ISSUED", "folioLinks": links}


@router.post("/api/v1/billing/corporate-invoices/{inv_id}/payments")
async def record_corporate_invoice_payment(
    inv_id: str,
    body: CorporatePaymentCreate,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ctx: TenantContext = Depends(require_permission("billing:corporate:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    if idempotency_key:
        dup = (await session.execute(text("SELECT id, amount FROM bil.corporate_payments WHERE organization_id = :org AND idempotency_key = :ik"), {"org": ctx.organization_id, "ik": idempotency_key})).mappings().first()
        if dup:
            return {"paymentId": str(dup["id"]), "amount": float(dup["amount"]), "idempotent": True}

    inv = (await session.execute(text("SELECT * FROM bil.corporate_invoices WHERE id = :id AND organization_id = :org FOR UPDATE"), {"id": inv_id, "org": ctx.organization_id})).mappings().first()
    if not inv:
        raise HTTPException(status_code=404, detail="Corporate invoice not found")

    amt = d_money(body.amount)
    bal = d_money(inv["balance_amount"])
    if amt > bal:
        raise HTTPException(status_code=422, detail=f"Payment ({amt}) exceeds corporate invoice balance ({bal})")

    cp_id = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO bil.corporate_payments (
                id, organization_id, property_id, corporate_account_id, corporate_invoice_id,
                amount, method, reference_no, idempotency_key, received_by
            )
            VALUES (:id, :org, :pid, :cid, :ciid, :amt, :m, :ref, :ik, :by)
            """
        ),
        {"id": cp_id, "org": ctx.organization_id, "pid": str(inv["property_id"]), "cid": str(inv["corporate_account_id"]), "ciid": inv_id, "amt": amt, "m": body.method, "ref": body.referenceNo.strip(), "ik": idempotency_key, "by": ctx.email},
    )
    new_paid = d_money(d_money(inv["paid_amount"]) + amt)
    new_bal = d_money(max(Decimal("0.00"), bal - amt))
    new_st = "PAID" if new_bal == Decimal("0.00") else "PARTIALLY_PAID"
    await session.execute(
        text("UPDATE bil.corporate_invoices SET paid_amount = :p, balance_amount = :b, status = :st WHERE id = :id"),
        {"p": new_paid, "b": new_bal, "st": new_st, "id": inv_id},
    )
    await audit_billing_action(session, ctx=ctx, property_id=str(inv["property_id"]), action="billing.corporate_payment_recorded", entity_ref=inv["invoice_number"], metadata={"paymentId": cp_id, "amount": float(amt), "remainingBalance": float(new_bal)}, ip_address=request.client.host if request.client else "")
    await session.commit()
    return {"paymentId": cp_id, "invoiceNumber": inv["invoice_number"], "paidAmount": float(new_paid), "balanceAmount": float(new_bal), "status": new_st}


@router.get("/api/v1/billing/corporate-receivables")
async def get_corporate_receivables_and_ageing(
    property_id: str | None = Query(default=None),
    thresholds: str = Query(default="30,60,90"),
    ctx: TenantContext = Depends(require_permission("billing:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    prop = await resolve_billing_property(session, ctx, property_id)
    pid = str(prop["id"])
    parsed_thresh = [int(x.strip()) for x in thresholds.split(",") if x.strip().isdigit()]
    today = date.today()

    invs = (
        await session.execute(
            text(
                """
                SELECT ci.*, ca.company_name, ca.contract_code, ca.credit_limit
                FROM bil.corporate_invoices ci
                JOIN prop.corporate_accounts ca ON ca.id = ci.corporate_account_id
                WHERE ci.organization_id = :org AND ci.property_id = :pid
                ORDER BY ci.due_date ASC, ci.created_at DESC
                """
            ),
            {"org": ctx.organization_id, "pid": pid},
        )
    ).mappings().all()

    buckets: dict[str, Decimal] = {}
    items_out = []
    for r in invs:
        bal = d_money(r["balance_amount"])
        due = r["due_date"] or today
        days_over = max(0, (today - due).days) if bal > Decimal("0.00") else 0
        bucket = classify_ageing_bucket(days_over, parsed_thresh) if bal > Decimal("0.00") else "Settled"
        if bal > Decimal("0.00"):
            buckets[bucket] = d_money(buckets.get(bucket, Decimal("0.00")) + bal)
        items_out.append(
            {
                "id": str(r["id"]),
                "corporateAccountId": str(r["corporate_account_id"]),
                "companyName": r["company_name"],
                "contractCode": r["contract_code"],
                "invoiceNumber": r["invoice_number"],
                "issueDate": r["issue_date"].isoformat() if r.get("issue_date") else None,
                "dueDate": due.isoformat(),
                "totalAmount": float(r["total_amount"]),
                "paidAmount": float(r["paid_amount"]),
                "balanceAmount": float(bal),
                "daysOverdue": days_over,
                "ageingBucket": bucket,
                "isOverdue": days_over > 0 and bal > Decimal("0.00"),
                "status": r["status"],
                "folioLinks": r.get("folio_links") or [],
            }
        )
    return {
        "currency": prop["currency_code"] or "USD",
        "totalOutstanding": float(sum(buckets.values(), Decimal("0.00"))),
        "ageingBuckets": {k: float(v) for k, v in buckets.items()},
        "invoices": items_out,
    }


# ---------------------------------------------------------------------------
# I7 — Business-Day Config, Idempotent Room-Night Posting, Night Audit & Close
# ---------------------------------------------------------------------------
@router.patch("/api/v1/billing/night-audit/config")
async def update_night_audit_config(
    body: NightAuditConfigUpdate,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:night_audit:close")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    prop = await resolve_billing_property(session, ctx, body.propertyId)
    pid = str(prop["id"])
    await session.execute(
        text(
            """
            UPDATE prop.properties
            SET timezone = COALESCE(:tz, timezone),
                night_audit_time = COALESCE(:nat, night_audit_time),
                business_day_close_time = COALESCE(:bdct, business_day_close_time),
                room_posting_mode = COALESCE(:rpm, room_posting_mode)
            WHERE id = :pid AND organization_id = :org
            """
        ),
        {"tz": body.timezone, "nat": body.nightAuditTime, "bdct": body.businessDayCloseTime, "rpm": body.roomPostingMode, "pid": pid, "org": ctx.organization_id},
    )
    await audit_billing_action(session, ctx=ctx, property_id=pid, action="billing.night_audit_config_updated", entity_ref=pid, metadata=body.model_dump(exclude_none=True), ip_address=request.client.host if request.client else "")
    await session.commit()
    return {"saved": True, "propertyId": pid}


@router.get("/api/v1/billing/night-audit/status")
async def get_night_audit_status(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("billing:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    prop = await resolve_billing_property(session, ctx, property_id)
    pid = str(prop["id"])
    bdate = prop["business_date"] or date.today()

    closure = (
        await session.execute(
            text("SELECT * FROM bil.business_day_closures WHERE organization_id = :org AND property_id = :pid AND business_date = :bd"),
            {"org": ctx.organization_id, "pid": pid, "bd": bdate},
        )
    ).mappings().first()

    in_house = (
        await session.execute(
            text(
                """
                SELECT r.code, r.guest_name, r.room_number, r.nightly_rate, r.booking_status,
                       r.check_in_date, r.check_out_date, r.billing_arrangement, r.corporate_account_id
                FROM res.reservations r
                WHERE r.organization_id = :org AND r.property_id = :pid AND r.booking_status = 'Checked In'
                ORDER BY r.room_number ASC
                """
            ),
            {"org": ctx.organization_id, "pid": pid},
        )
    ).mappings().all()

    open_ops_shifts = (
        await session.execute(
            text("SELECT COUNT(*) FROM ops.cash_shifts WHERE organization_id = :org AND property_id = :pid AND status = 'Open'"),
            {"org": ctx.organization_id, "pid": pid},
        )
    ).scalar() or 0
    open_fin_shifts = (
        await session.execute(
            text("SELECT COUNT(*) FROM fnb.cashier_shifts WHERE organization_id = :org AND property_id = :pid AND status = 'OPEN'"),
            {"org": ctx.organization_id, "pid": pid},
        )
    ).scalar() or 0

    logs = (
        await session.execute(
            text("SELECT * FROM bil.night_audit_logs WHERE organization_id = :org AND property_id = :pid AND business_date = :bd ORDER BY created_at DESC LIMIT 100"),
            {"org": ctx.organization_id, "pid": pid, "bd": bdate},
        )
    ).mappings().all()

    posted_codes = {l["reservation_id"] for l in logs if l["status"] == "POSTED"}
    failed_logs = [l for l in logs if l["status"] == "FAILED"]
    history = (
        await session.execute(
            text("SELECT * FROM bil.business_day_closures WHERE organization_id = :org AND property_id = :pid ORDER BY business_date DESC LIMIT 14"),
            {"org": ctx.organization_id, "pid": pid},
        )
    ).mappings().all()

    return {
        "propertyId": pid,
        "businessDate": bdate.isoformat(),
        "timezone": prop["timezone"],
        "nightAuditTime": prop["night_audit_time"],
        "businessDayCloseTime": prop["business_day_close_time"],
        "dayStatus": closure["status"] if closure else "OPEN",
        "inHouseCount": len(in_house),
        "alreadyPostedCount": len(posted_codes),
        "openCashShiftsCount": int(open_ops_shifts) + int(open_fin_shifts),
        "failedPostingsCount": len(failed_logs),
        "eligibleStays": [
            {
                "reservationCode": s["code"],
                "guestName": s["guest_name"],
                "roomNumber": s["room_number"],
                "nightlyRate": float(s["nightly_rate"] or 0),
                "postedForBusinessDate": s["code"] in posted_codes,
            }
            for s in in_house
        ],
        "logs": [
            {
                "reservationCode": l["reservation_id"],
                "step": l["step"],
                "status": l["status"],
                "amount": float(l["amount"]),
                "message": l["message"],
            }
            for l in logs
        ],
        "closuresHistory": [
            {
                "businessDate": h["business_date"].isoformat(),
                "status": h["status"],
                "roomsPosted": int(h["rooms_posted"]),
                "roomsSkipped": int(h["rooms_skipped"]),
                "failuresCount": int(h["failures_count"]),
                "closedBy": h["closed_by"],
                "reopenedBy": h["reopened_by"],
                "reopenReason": h["reopen_reason"],
            }
            for h in history
        ],
    }


@router.post("/api/v1/billing/night-audit/execute")
async def execute_idempotent_night_audit(
    body: NightAuditExecuteRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:night_audit:close")),
    session: AsyncSession = Depends(get_db_session),
):
    """
    Idempotent & retry-safe Room-Night Posting engine:
    - Enforces unique source_ref = night_audit_room:<code>:<business_date> per reservation/night
    - Skips Cancelled / No-Show / complimentary / already-posted stays safely
    - Supports safe retries on partial failures without duplicating completed stays
    """
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    prop = await resolve_billing_property(session, ctx, body.propertyId)
    pid = str(prop["id"])
    bdate = body.businessDate or prop["business_date"] or date.today()
    exec_id = str(uuid4())

    existing_closure = (
        await session.execute(
            text("SELECT * FROM bil.business_day_closures WHERE organization_id = :org AND property_id = :pid AND business_date = :bd FOR UPDATE"),
            {"org": ctx.organization_id, "pid": pid, "bd": bdate},
        )
    ).mappings().first()
    if existing_closure and str(existing_closure["status"]).upper() == "CLOSED":
        raise HTTPException(status_code=409, detail=f"Business date {bdate.isoformat()} is CLOSED. Reopen with authorization to post adjustments.")

    if not existing_closure:
        await session.execute(
            text(
                """
                INSERT INTO bil.business_day_closures (id, organization_id, property_id, business_date, status, execution_id)
                VALUES (:id, :org, :pid, :bd, 'RUNNING', :eid)
                ON CONFLICT (property_id, business_date) DO NOTHING
                """
            ),
            {"id": str(uuid4()), "org": ctx.organization_id, "pid": pid, "bd": bdate, "eid": exec_id},
        )
    else:
        await session.execute(
            text("UPDATE bil.business_day_closures SET status = 'RUNNING', execution_id = :eid, retry_count = retry_count + 1 WHERE id = :id"),
            {"eid": exec_id, "id": str(existing_closure["id"])},
        )

    stays = (
        await session.execute(
            text(
                """
                SELECT r.code, r.guest_name, r.room_number, r.nightly_rate, r.booking_status,
                       r.check_in_date, r.check_out_date, r.billing_arrangement, r.corporate_account_id
                FROM res.reservations r
                WHERE r.organization_id = :org AND r.property_id = :pid
                  AND r.booking_status IN ('Checked In', 'Confirmed', 'Cancelled', 'No-Show')
                """
            ),
            {"org": ctx.organization_id, "pid": pid},
        )
    ).mappings().all()

    rules = await get_active_tax_rules(session, ctx.organization_id, pid)
    posted_cnt = 0
    skipped_cnt = 0
    failed_cnt = 0

    for stay in stays:
        rcode = stay["code"]
        bst = str(stay["booking_status"])
        src_ref = f"night_audit_room:{rcode}:{bdate.isoformat()}"

        if bst != "Checked In":
            skipped_cnt += 1
            await session.execute(
                text(
                    """
                    INSERT INTO bil.night_audit_logs (id, organization_id, property_id, business_date, execution_id, reservation_id, step, status, amount, message)
                    VALUES (:id, :org, :pid, :bd, :eid, :rc, 'room_post', 'SKIPPED', 0.00, :msg)
                    """
                ),
                {"id": str(uuid4()), "org": ctx.organization_id, "pid": pid, "bd": bdate, "eid": exec_id, "rc": rcode, "msg": f"Not Checked In (status={bst})"},
            )
            continue

        folio = (
            await session.execute(
                text("SELECT id, currency, billing_arrangement, guest_name FROM bil.folios WHERE organization_id = :org AND reservation_id = :rc LIMIT 1 FOR UPDATE"),
                {"org": ctx.organization_id, "rc": rcode},
            )
        ).mappings().first()
        if not folio:
            failed_cnt += 1
            await session.execute(
                text(
                    """
                    INSERT INTO bil.night_audit_logs (id, organization_id, property_id, business_date, execution_id, reservation_id, step, status, amount, message)
                    VALUES (:id, :org, :pid, :bd, :eid, :rc, 'room_post', 'FAILED', 0.00, 'Master folio missing for Checked-In stay')
                    """
                ),
                {"id": str(uuid4()), "org": ctx.organization_id, "pid": pid, "bd": bdate, "eid": exec_id, "rc": rcode},
            )
            continue

        fid = str(folio["id"])
        # Idempotency check: already posted tonight's room charge OR upfront room stay covering stay_range
        already_posted = (
            await session.execute(
                text(
                    """
                    SELECT 1 FROM bil.folio_items
                    WHERE organization_id = :org AND folio_id = :fid AND is_voided = FALSE
                      AND (source_ref = :sr OR source_ref = :upfront_sr)
                    LIMIT 1
                    """
                ),
                {"org": ctx.organization_id, "fid": fid, "sr": src_ref, "upfront_sr": f"room_stay:{rcode}"},
            )
        ).first()
        if already_posted:
            skipped_cnt += 1
            await session.execute(
                text(
                    """
                    INSERT INTO bil.night_audit_logs (id, organization_id, property_id, business_date, execution_id, reservation_id, folio_id, step, status, amount, message)
                    VALUES (:id, :org, :pid, :bd, :eid, :rc, :fid, 'room_post', 'SKIPPED', 0.00, 'Room charge already posted (idempotent guard)')
                    """
                ),
                {"id": str(uuid4()), "org": ctx.organization_id, "pid": pid, "bd": bdate, "eid": exec_id, "rc": rcode, "fid": fid},
            )
            continue

        nr = d_money(stay["nightly_rate"] or 0)
        if nr <= Decimal("0.00"):
            skipped_cnt += 1
            await session.execute(
                text(
                    """
                    INSERT INTO bil.night_audit_logs (id, organization_id, property_id, business_date, execution_id, reservation_id, folio_id, step, status, amount, message)
                    VALUES (:id, :org, :pid, :bd, :eid, :rc, :fid, 'room_post', 'SKIPPED', 0.00, 'Complimentary / House Use (0.00 nightly rate)')
                    """
                ),
                {"id": str(uuid4()), "org": ctx.organization_id, "pid": pid, "bd": bdate, "eid": exec_id, "rc": rcode, "fid": fid},
            )
            continue

        bills = await ensure_default_bills_for_folio(session, org_id=ctx.organization_id, prop_id=pid, folio_id=fid, guest_name=folio["guest_name"])
        arr = str(stay.get("billing_arrangement") or folio.get("billing_arrangement") or "guest_all")
        target_bill = next((b for b in bills if arr in ("company_all", "company_room", "hybrid") and int(b["bill_number"]) == 2), bills[0])

        snap = calculate_tax_breakdown(
            unit_price=nr,
            quantity=1,
            category="room",
            tax_rules=rules,
            discount_before_tax=bool(prop["discount_before_tax"]),
            service_date=bdate,
            fallback_tax_mode=prop["tax_mode"] or "exclusive",
            fallback_tax_rate_pct=prop["tax_rate_pct"] or 0,
            fallback_service_charge_pct=prop["service_charge_pct"] or 0,
        )
        gross = d_money(snap["grossTotal"])
        tax_tot = d_money(snap.get("totalTaxAndService", snap["taxAmount"]))
        win = 2 if int(target_bill["bill_number"]) == 2 else 1

        try:
            await session.execute(
                text(
                    """
                    INSERT INTO bil.folio_items (
                        id, organization_id, folio_id, bill_id, label, amount, currency,
                        is_credit, window_no, category, charge_date, service_date, business_date,
                        quantity, unit_price, subtotal_amount, tax_amount, tax_snapshot,
                        source_module, source_ref, posted_by
                    )
                    VALUES (
                        :id, :org, :fid, :bid, :lbl, :amt, :cur,
                        FALSE, :win, 'room', :bd, :bd, :bd,
                        1, :nr, :nr, :tax, CAST(:tsnap AS jsonb),
                        'night_audit', :sr, :by
                    )
                    """
                ),
                {
                    "id": str(uuid4()),
                    "org": ctx.organization_id,
                    "fid": fid,
                    "bid": str(target_bill["id"]),
                    "lbl": f"Room Night ({stay['room_number']} · {bdate.isoformat()})",
                    "amt": gross,
                    "cur": folio["currency"] or prop["currency_code"] or "USD",
                    "win": win,
                    "bd": bdate,
                    "nr": nr,
                    "tax": tax_tot,
                    "tsnap": json.dumps(snap),
                    "sr": src_ref,
                    "by": ctx.email,
                },
            )
            await recompute_master_folio_and_bills(session, org_id=ctx.organization_id, prop_id=pid, folio_id=fid, reservation_id=rcode)
            posted_cnt += 1
            await session.execute(
                text(
                    """
                    INSERT INTO bil.night_audit_logs (id, organization_id, property_id, business_date, execution_id, reservation_id, folio_id, step, status, amount, message)
                    VALUES (:id, :org, :pid, :bd, :eid, :rc, :fid, 'room_post', 'POSTED', :amt, 'Nightly room & tax posted')
                    """
                ),
                {"id": str(uuid4()), "org": ctx.organization_id, "pid": pid, "bd": bdate, "eid": exec_id, "rc": rcode, "fid": fid, "amt": gross},
            )
        except IntegrityError:
            skipped_cnt += 1

    await session.execute(
        text(
            """
            UPDATE bil.business_day_closures
            SET status = CASE WHEN :fc > 0 THEN 'READY_WITH_EXCEPTIONS' ELSE 'READY_TO_CLOSE' END,
                rooms_posted = rooms_posted + :pc,
                rooms_skipped = :sc,
                failures_count = :fc
            WHERE organization_id = :org AND property_id = :pid AND business_date = :bd
            """
        ),
        {"pc": posted_cnt, "sc": skipped_cnt, "fc": failed_cnt, "org": ctx.organization_id, "pid": pid, "bd": bdate},
    )
    await audit_billing_action(session, ctx=ctx, property_id=pid, action="billing.night_audit_executed", entity_ref=bdate.isoformat(), metadata={"executionId": exec_id, "posted": posted_cnt, "skipped": skipped_cnt, "failures": failed_cnt}, ip_address=request.client.host if request.client else "")
    await session.commit()
    return {"executionId": exec_id, "businessDate": bdate.isoformat(), "roomsPosted": posted_cnt, "roomsSkipped": skipped_cnt, "failuresCount": failed_cnt, "status": "READY_WITH_EXCEPTIONS" if failed_cnt > 0 else "READY_TO_CLOSE"}


@router.post("/api/v1/billing/night-audit/close-day")
async def close_property_business_day(
    body: DayCloseRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:night_audit:close")),
    session: AsyncSession = Depends(get_db_session),
):
    """Validate audit completion & cashier closures, snapshot financial totals, lock business date & advance +1."""
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    prop = await resolve_billing_property(session, ctx, body.propertyId)
    pid = str(prop["id"])
    bdate = body.businessDate or prop["business_date"] or date.today()

    closure = (
        await session.execute(
            text("SELECT * FROM bil.business_day_closures WHERE organization_id = :org AND property_id = :pid AND business_date = :bd FOR UPDATE"),
            {"org": ctx.organization_id, "pid": pid, "bd": bdate},
        )
    ).mappings().first()
    if closure and str(closure["status"]).upper() == "CLOSED":
        raise HTTPException(status_code=409, detail=f"Business date {bdate.isoformat()} is already CLOSED.")
    if closure and int(closure.get("failures_count") or 0) > 0:
        raise HTTPException(status_code=409, detail="Resolve night-audit posting failures before closing the business day.")

    if not body.acknowledgeOpenShifts:
        open_ops = (await session.execute(text("SELECT COUNT(*) FROM ops.cash_shifts WHERE organization_id = :org AND property_id = :pid AND status = 'Open'"), {"org": ctx.organization_id, "pid": pid})).scalar() or 0
        open_fin = (await session.execute(text("SELECT COUNT(*) FROM fnb.cashier_shifts WHERE organization_id = :org AND property_id = :pid AND status = 'OPEN'"), {"org": ctx.organization_id, "pid": pid})).scalar() or 0
        if int(open_ops) + int(open_fin) > 0:
            raise HTTPException(status_code=409, detail=f"{int(open_ops) + int(open_fin)} cashier shift(s) remain OPEN. Close/reconcile them or pass acknowledgeOpenShifts=true.")

    snap_row = (
        await session.execute(
            text(
                """
                SELECT COALESCE(SUM(amount) FILTER (WHERE is_credit = FALSE AND is_voided = FALSE), 0) AS charges_posted,
                       COALESCE(SUM(ABS(amount)) FILTER (WHERE is_credit = TRUE AND is_voided = FALSE), 0) AS credits_posted,
                       COALESCE(SUM(tax_amount) FILTER (WHERE is_credit = FALSE AND is_voided = FALSE), 0) AS tax_posted
                FROM bil.folio_items
                WHERE organization_id = :org AND COALESCE(business_date, charge_date) = :bd
                """
            ),
            {"org": ctx.organization_id, "bd": bdate},
        )
    ).mappings().first()

    closing_snap = {
        "businessDate": bdate.isoformat(),
        "chargesPosted": float(snap_row["charges_posted"] if snap_row else 0),
        "creditsPosted": float(snap_row["credits_posted"] if snap_row else 0),
        "taxPosted": float(snap_row["tax_posted"] if snap_row else 0),
        "closedBy": ctx.email,
        "closedAt": datetime.now(timezone.utc).isoformat(),
    }

    if closure:
        await session.execute(
            text("UPDATE bil.business_day_closures SET status = 'CLOSED', closing_snapshot = CAST(:cs AS jsonb), closed_by = :by, closed_at = NOW() WHERE id = :id"),
            {"cs": json.dumps(closing_snap), "by": ctx.email, "id": str(closure["id"])},
        )
    else:
        await session.execute(
            text(
                """
                INSERT INTO bil.business_day_closures (id, organization_id, property_id, business_date, status, closing_snapshot, closed_by, closed_at)
                VALUES (:id, :org, :pid, :bd, 'CLOSED', CAST(:cs AS jsonb), :by, NOW())
                """
            ),
            {"id": str(uuid4()), "org": ctx.organization_id, "pid": pid, "bd": bdate, "cs": json.dumps(closing_snap), "by": ctx.email},
        )

    next_bdate = bdate + timedelta(days=1)
    await session.execute(
        text("UPDATE prop.properties SET business_date = :nbd WHERE id = :pid AND organization_id = :org"),
        {"nbd": next_bdate, "pid": pid, "org": ctx.organization_id},
    )
    await audit_billing_action(session, ctx=ctx, property_id=pid, action="billing.business_day_closed", entity_ref=bdate.isoformat(), metadata={"nextBusinessDate": next_bdate.isoformat(), **closing_snap}, ip_address=request.client.host if request.client else "")
    await session.commit()
    return {"closedBusinessDate": bdate.isoformat(), "nextBusinessDate": next_bdate.isoformat(), "status": "CLOSED", "snapshot": closing_snap}


@router.post("/api/v1/billing/night-audit/reopen-day")
async def manager_reopen_closed_business_day(
    body: DayReopenRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:night_audit:reopen")),
    session: AsyncSession = Depends(get_db_session),
):
    """Restricted manager-only audited reopening of a closed business day."""
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    prop = await resolve_billing_property(session, ctx, body.propertyId)
    pid = str(prop["id"])
    row = (
        await session.execute(
            text(
                """
                UPDATE bil.business_day_closures
                SET status = 'REOPENED', reopened_by = :by, reopened_at = NOW(), reopen_reason = :rsn
                WHERE organization_id = :org AND property_id = :pid AND business_date = :bd AND status = 'CLOSED'
                RETURNING id
                """
            ),
            {"by": ctx.email, "rsn": body.reason.strip(), "org": ctx.organization_id, "pid": pid, "bd": body.businessDate},
        )
    ).first()
    if not row:
        raise HTTPException(status_code=404, detail="Closed business day record not found")
    await session.execute(
        text("UPDATE prop.properties SET business_date = :bd WHERE id = :pid"),
        {"bd": body.businessDate, "pid": pid},
    )
    await audit_billing_action(session, ctx=ctx, property_id=pid, action="billing.business_day_reopened", entity_ref=body.businessDate.isoformat(), reason=body.reason.strip(), ip_address=request.client.host if request.client else "")
    await session.commit()
    return {"reopenedBusinessDate": body.businessDate.isoformat(), "status": "REOPENED", "reopenedBy": ctx.email}
