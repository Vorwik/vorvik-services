"""
VORWIK Requirement 4.5 — I5 (Sequential Fiscal Invoices, Receipts, PDFs & Email/WhatsApp Delivery)
and I6 (Credit Notes & Role-Based Refund Approval Workflow).
"""

from __future__ import annotations

import hashlib
import json
import os
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any
from uuid import uuid4

import httpx
from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response, status
from pydantic import BaseModel, EmailStr, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.billing_engine import d_money, evaluate_refund_request
from vorvik_shared.database import get_db_session, set_tenant_rls_context
from vorvik_shared.email import send_email
from vorvik_shared.pdf import render_fiscal_document_pdf
from vorvik_shared.security import TenantContext, require_permission

from billing_foundation import (
    allocate_next_fiscal_doc_number,
    audit_billing_action,
    ensure_billing_4_5_schemas,
    recompute_master_folio_and_bills,
    resolve_billing_property,
    resolve_open_business_date,
)

router = APIRouter()


class IssueDocumentRequest(BaseModel):
    docType: str = Field(default="invoice")  # proforma | invoice | receipt | corporate_invoice
    billId: str | None = None
    notes: str = Field(default="", max_length=1000)
    payerName: str | None = None
    payerEmail: str | None = None
    payerTaxId: str | None = None
    payerAddress: str | None = None


class CreditNoteItemInput(BaseModel):
    label: str
    amount: Decimal = Field(gt=0)
    taxAmount: Decimal = Field(default=Decimal("0.00"), ge=0)


class IssueCreditNoteRequest(BaseModel):
    amount: Decimal | None = Field(default=None, gt=0)
    reason: str = Field(min_length=3, max_length=500)
    notes: str = Field(default="", max_length=1000)
    items: list[CreditNoteItemInput] = Field(default_factory=list)


class DeliverEmailRequest(BaseModel):
    toEmail: EmailStr


class DeliverWhatsAppRequest(BaseModel):
    phone: str = Field(min_length=6, max_length=32)
    templateName: str = Field(default="hotel_invoice_notice", max_length=80)


class RefundRequestCreate(BaseModel):
    billId: str | None = None
    paymentId: str | None = None
    amount: Decimal = Field(gt=0)
    refundMethod: str = Field(default="Cash")  # Cash | Card | Bank Transfer | Original Method
    reason: str = Field(min_length=3, max_length=500)
    issueCreditNote: bool = False


class RefundDecisionRequest(BaseModel):
    decisionNote: str = Field(default="", max_length=500)
    providerRef: str = Field(default="", max_length=120)
    confirmExternalCompleted: bool = True


def _aggregate_tax_breakdown(items: list[dict[str, Any]]) -> tuple[Decimal, Decimal, Decimal, list[dict[str, Any]]]:
    subtotal = Decimal("0.00")
    discounts = Decimal("0.00")
    svc = Decimal("0.00")
    tax = Decimal("0.00")
    by_code: dict[str, dict[str, Any]] = {}

    for it in items:
        if it.get("isVoided"):
            continue
        amt = d_money(it.get("amount") or 0)
        is_cr = bool(it.get("isCredit")) or amt < Decimal("0.00")
        cat = str(it.get("category") or "").lower()
        if cat in ("payment", "advance_applied"):
            continue
        if is_cr or cat == "discount":
            discounts += abs(amt)
            continue

        snap = it.get("taxSnapshot") or {}
        if snap and isinstance(snap, dict) and snap.get("appliedComponents"):
            subtotal += d_money(snap.get("netAmount") or amt)
            svc += d_money(snap.get("serviceChargeAmount") or 0)
            tax += d_money(snap.get("taxAmount") or 0)
            for comp in snap.get("appliedComponents") or []:
                c = str(comp.get("code") or "TAX")
                row = by_code.setdefault(
                    c,
                    {
                        "code": c,
                        "name": comp.get("name") or c,
                        "rateValue": comp.get("rateValue") or 0,
                        "taxMode": comp.get("taxMode") or "exclusive",
                        "amount": 0.0,
                    },
                )
                row["amount"] = round(row["amount"] + float(comp.get("amount") or 0), 2)
        else:
            line_tax = d_money(it.get("taxAmount") or 0)
            net_guess = d_money(max(Decimal("0.00"), amt - line_tax))
            subtotal += net_guess
            tax += line_tax
            if line_tax > Decimal("0.00"):
                row = by_code.setdefault("TAX", {"code": "TAX", "name": "Taxes", "rateValue": 0, "taxMode": "line", "amount": 0.0})
                row["amount"] = round(row["amount"] + float(line_tax), 2)

    return d_money(subtotal), d_money(discounts), d_money(svc), list(by_code.values()), d_money(tax)  # type: ignore[return-value]


@router.post("/api/v1/billing/folios/{code}/documents", status_code=status.HTTP_201_CREATED)
async def issue_sequential_fiscal_document(
    code: str,
    body: IssueDocumentRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """
    Issue a gapless sequential Pro Forma Invoice, Final Tax Invoice, Corporate Invoice, or Payment Receipt.
    Stores an immutable JSON snapshot + PDF SHA-256 hash in bil.fiscal_documents.
    """
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)

    dtype = body.docType.strip().lower()
    if dtype not in ("proforma", "invoice", "receipt", "corporate_invoice"):
        raise HTTPException(status_code=422, detail="docType must be proforma, invoice, receipt, or corporate_invoice")

    folio = (
        await session.execute(
            text("SELECT * FROM bil.folios WHERE organization_id = :org AND (code = :c OR CAST(id AS text) = :c)"),
            {"org": ctx.organization_id, "c": code},
        )
    ).mappings().first()
    if not folio:
        raise HTTPException(status_code=404, detail="Folio not found")

    fid = str(folio["id"])
    pid = str(folio["property_id"])
    prop = await resolve_billing_property(session, ctx, pid)

    bill_row = None
    if body.billId:
        bill_row = (
            await session.execute(
                text("SELECT * FROM bil.bills WHERE id = :bid AND folio_id = :fid AND organization_id = :org"),
                {"bid": body.billId, "fid": fid, "org": ctx.organization_id},
            )
        ).mappings().first()
        if not bill_row:
            raise HTTPException(status_code=404, detail="Target bill not found under folio")

    item_sql = "SELECT * FROM bil.folio_items WHERE organization_id = :org AND folio_id = :fid AND is_voided = FALSE"
    params: dict[str, Any] = {"org": ctx.organization_id, "fid": fid}
    if bill_row:
        item_sql += " AND bill_id = :bid"
        params["bid"] = str(bill_row["id"])
    item_sql += " ORDER BY created_at ASC"
    raw_items = (await session.execute(text(item_sql), params)).mappings().all()

    charges_list: list[dict[str, Any]] = []
    advances_applied = Decimal("0.00")
    paid_sum = Decimal("0.00")
    for it in raw_items:
        amt = d_money(it["amount"])
        cat = str(it.get("category") or "room").lower()
        if cat == "advance_applied":
            advances_applied += abs(amt)
        elif cat == "payment":
            paid_sum += abs(amt)
        charges_list.append(
            {
                "id": str(it["id"]),
                "label": it["label"],
                "amount": float(amt),
                "quantity": float(it.get("quantity") or 1),
                "taxAmount": float(it.get("tax_amount") or 0),
                "taxSnapshot": it.get("tax_snapshot") or {},
                "isCredit": bool(it["is_credit"]),
                "category": cat,
                "serviceDate": (it.get("service_date") or it.get("charge_date") or date.today()).isoformat(),
                "isVoided": False,
            }
        )

    sub, disc, svc, tax_bd, tax_tot = _aggregate_tax_breakdown(charges_list)
    gross_charges = d_money(max(Decimal("0.00"), sub - disc + svc + tax_tot))
    bal_due = d_money(max(Decimal("0.00"), gross_charges - advances_applied - paid_sum))

    prefix_map = {
        "invoice": prop["invoice_prefix"] or "INV",
        "corporate_invoice": prop["invoice_prefix"] or "INV",
        "receipt": prop["receipt_prefix"] or "RCP",
        "proforma": prop["proforma_prefix"] or "PRO",
    }
    today = date.today()
    bdate, _ = await resolve_open_business_date(session, org_id=ctx.organization_id, prop_id=pid)
    doc_number = await allocate_next_fiscal_doc_number(
        session,
        org_id=ctx.organization_id,
        prop_id=pid,
        doc_type=dtype,
        prefix=prefix_map[dtype],
        issue_year=today.year,
    )

    payer_name = (body.payerName or (bill_row["payer_name"] if bill_row else "") or folio["guest_name"]).strip()
    payer_email = (body.payerEmail or (bill_row["payer_email"] if bill_row else "")).strip()
    payer_tax = (body.payerTaxId or (bill_row["payer_tax_id"] if bill_row else "")).strip()
    payer_addr = (body.payerAddress or (bill_row["payer_address"] if bill_row else "")).strip()

    doc_status = "ESTIMATE" if dtype == "proforma" else "ISSUED"
    doc_id = str(uuid4())
    snapshot = {
        "documentId": doc_id,
        "docType": dtype,
        "docNumber": doc_number,
        "status": doc_status,
        "issueDate": today.isoformat(),
        "businessDate": bdate.isoformat(),
        "currency": (prop.get("currency_code") or folio.get("currency") or "USD")[:3],
        "propertyName": prop.get("name") or "VORWIK Property",
        "legalName": prop.get("legal_name") or prop.get("name") or "VORWIK Property",
        "propertyTaxId": prop.get("tax_id") or "",
        "propertyAddress": prop.get("address") or "",
        "folioCode": folio["code"],
        "billLabel": bill_row["label"] if bill_row else "Consolidated Master Folio",
        "reservationId": folio["reservation_id"],
        "guestName": folio["guest_name"],
        "roomLabel": folio["room_label"],
        "stayDates": folio["stay_dates"],
        "payerName": payer_name,
        "payerEmail": payer_email,
        "payerTaxId": payer_tax,
        "payerAddress": payer_addr,
        "items": charges_list,
        "taxBreakdown": tax_bd,
        "subtotalAmount": float(sub),
        "discountAmount": float(disc),
        "serviceChargeAmount": float(svc),
        "taxAmount": float(tax_tot),
        "totalAmount": float(gross_charges),
        "advancesApplied": float(advances_applied),
        "paidAmount": float(paid_sum),
        "balanceAmount": float(bal_due),
        "notes": (body.notes or prop.get("invoice_terms") or "").strip(),
    }
    pdf_bytes = render_fiscal_document_pdf(snapshot)
    sha256_hex = hashlib.sha256(pdf_bytes).hexdigest()

    await session.execute(
        text(
            """
            INSERT INTO bil.fiscal_documents (
                id, organization_id, property_id, folio_id, bill_id,
                doc_type, doc_number, status, issue_date, business_date, currency,
                payer_name, payer_email, payer_tax_id,
                subtotal_amount, discount_amount, service_charge_amount, tax_amount,
                total_amount, advances_applied, paid_amount, balance_amount,
                notes, snapshot_json, pdf_sha256, issued_by
            )
            VALUES (
                :id, :org, :pid, :fid, :bid,
                :dt, :dn, :st, :idate, :bd, :cur,
                :pn, :pe, :ptx,
                :sub, :disc, :svc, :tax,
                :tot, :adv, :paid, :bal,
                :notes, CAST(:snap AS jsonb), :sha, :by
            )
            """
        ),
        {
            "id": doc_id,
            "org": ctx.organization_id,
            "pid": pid,
            "fid": fid,
            "bid": str(bill_row["id"]) if bill_row else None,
            "dt": dtype,
            "dn": doc_number,
            "st": doc_status,
            "idate": today,
            "bd": bdate,
            "cur": snapshot["currency"],
            "pn": payer_name,
            "pe": payer_email,
            "ptx": payer_tax,
            "sub": sub,
            "disc": disc,
            "svc": svc,
            "tax": tax_tot,
            "tot": gross_charges,
            "adv": advances_applied,
            "paid": paid_sum,
            "bal": bal_due,
            "notes": snapshot["notes"],
            "snap": json.dumps(snapshot),
            "sha": sha256_hex,
            "by": ctx.email,
        },
    )

    if dtype in ("invoice", "corporate_invoice") and bill_row:
        await session.execute(
            text("UPDATE bil.bills SET status = 'FINALIZED', finalized_at = COALESCE(finalized_at, NOW()), finalized_by = COALESCE(NULLIF(finalized_by, ''), :by) WHERE id = :bid"),
            {"by": ctx.email, "bid": str(bill_row["id"])},
        )

    await audit_billing_action(
        session,
        ctx=ctx,
        property_id=pid,
        action=f"billing.document_issued_{dtype}",
        entity_ref=doc_number,
        metadata={"documentId": doc_id, "folioCode": folio["code"], "totalAmount": float(gross_charges), "pdfSha256": sha256_hex},
        ip_address=request.client.host if request.client else "",
    )
    await session.commit()
    return {
        "documentId": doc_id,
        "docType": dtype,
        "docNumber": doc_number,
        "status": doc_status,
        "totalAmount": float(gross_charges),
        "balanceAmount": float(bal_due),
        "pdfSha256": sha256_hex,
        "downloadUrl": f"/api/v1/billing/documents/{doc_id}/pdf",
    }


@router.post("/api/v1/billing/documents/{doc_id}/credit-note", status_code=status.HTTP_201_CREATED)
async def issue_credit_note_for_document(
    doc_id: str,
    body: IssueCreditNoteRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:credit_note:issue")),
    session: AsyncSession = Depends(get_db_session),
):
    """Issue a sequential Credit Note referencing an original issued invoice without mutating original history."""
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    orig = (
        await session.execute(
            text("SELECT * FROM bil.fiscal_documents WHERE id = :id AND organization_id = :org FOR UPDATE"),
            {"id": doc_id, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not orig:
        raise HTTPException(status_code=404, detail="Original invoice document not found")
    if orig["doc_type"] in ("proforma", "credit_note"):
        raise HTTPException(status_code=409, detail=f"Cannot issue a credit note against a {orig['doc_type']} document")

    prior_cn = (
        await session.execute(
            text("SELECT COALESCE(SUM(total_amount), 0) FROM bil.fiscal_documents WHERE reference_document_id = :rid AND doc_type = 'credit_note'"),
            {"rid": doc_id},
        )
    ).scalar() or 0
    orig_tot = d_money(orig["total_amount"])
    already_credited = d_money(prior_cn)
    remaining_creditable = d_money(max(Decimal("0.00"), orig_tot - already_credited))

    if body.items:
        cn_tot = d_money(sum((d_money(i.amount) for i in body.items), Decimal("0.00")))
        cn_tax = d_money(sum((d_money(i.taxAmount) for i in body.items), Decimal("0.00")))
        cn_items = [
            {"label": f"Credit: {i.label}", "amount": -float(d_money(i.amount)), "taxAmount": -float(d_money(i.taxAmount)), "isCredit": True, "quantity": 1, "serviceDate": date.today().isoformat()}
            for i in body.items
        ]
    else:
        cn_tot = d_money(body.amount if body.amount is not None else remaining_creditable)
        ratio = (cn_tot / orig_tot) if orig_tot > 0 else Decimal("1")
        cn_tax = d_money(d_money(orig["tax_amount"]) * ratio)
        cn_items = [
            {"label": f"Credit Note Adjustment ({body.reason.strip()})", "amount": -float(cn_tot), "taxAmount": -float(cn_tax), "isCredit": True, "quantity": 1, "serviceDate": date.today().isoformat()}
        ]

    if cn_tot <= Decimal("0.00") or cn_tot > remaining_creditable:
        raise HTTPException(status_code=422, detail=f"Credit note amount ({cn_tot}) exceeds remaining creditable amount ({remaining_creditable})")

    pid = str(orig["property_id"])
    prop = await resolve_billing_property(session, ctx, pid)
    today = date.today()
    bdate, _ = await resolve_open_business_date(session, org_id=ctx.organization_id, prop_id=pid)
    cn_number = await allocate_next_fiscal_doc_number(
        session,
        org_id=ctx.organization_id,
        prop_id=pid,
        doc_type="credit_note",
        prefix=prop["credit_note_prefix"] or "CN",
        issue_year=today.year,
    )
    cn_id = str(uuid4())
    orig_snap = dict(orig["snapshot_json"] or {})
    snap = {
        **orig_snap,
        "documentId": cn_id,
        "docType": "credit_note",
        "docNumber": cn_number,
        "referenceDocumentId": doc_id,
        "referenceDocNumber": orig["doc_number"],
        "reason": body.reason.strip(),
        "issueDate": today.isoformat(),
        "businessDate": bdate.isoformat(),
        "items": cn_items,
        "subtotalAmount": float(d_money(cn_tot - cn_tax)),
        "taxAmount": float(cn_tax),
        "serviceChargeAmount": 0.0,
        "discountAmount": 0.0,
        "totalAmount": float(cn_tot),
        "advancesApplied": 0.0,
        "paidAmount": 0.0,
        "balanceAmount": 0.0,
        "notes": body.notes.strip() or f"Issued against {orig['doc_number']} — Approved by {ctx.email}",
    }
    pdf_bytes = render_fiscal_document_pdf(snap)
    sha256_hex = hashlib.sha256(pdf_bytes).hexdigest()

    await session.execute(
        text(
            """
            INSERT INTO bil.fiscal_documents (
                id, organization_id, property_id, folio_id, bill_id, corporate_invoice_id,
                reference_document_id, doc_type, doc_number, status, issue_date, business_date,
                currency, payer_name, payer_email, payer_tax_id,
                subtotal_amount, tax_amount, total_amount, balance_amount,
                reason, notes, snapshot_json, pdf_sha256, issued_by
            )
            VALUES (
                :id, :org, :pid, :fid, :bid, :cid,
                :ref, 'credit_note', :dn, 'ISSUED', :idate, :bd,
                :cur, :pn, :pe, :ptx,
                :sub, :tax, :tot, 0.00,
                :rsn, :notes, CAST(:snap AS jsonb), :sha, :by
            )
            """
        ),
        {
            "id": cn_id,
            "org": ctx.organization_id,
            "pid": pid,
            "fid": str(orig["folio_id"]) if orig.get("folio_id") else None,
            "bid": str(orig["bill_id"]) if orig.get("bill_id") else None,
            "cid": str(orig["corporate_invoice_id"]) if orig.get("corporate_invoice_id") else None,
            "ref": doc_id,
            "dn": cn_number,
            "idate": today,
            "bd": bdate,
            "cur": orig["currency"],
            "pn": orig["payer_name"],
            "pe": orig["payer_email"],
            "ptx": orig["payer_tax_id"],
            "sub": d_money(cn_tot - cn_tax),
            "tax": cn_tax,
            "tot": cn_tot,
            "rsn": body.reason.strip(),
            "notes": snap["notes"],
            "snap": json.dumps(snap),
            "sha": sha256_hex,
            "by": ctx.email,
        },
    )

    if orig.get("folio_id"):
        fid = str(orig["folio_id"])
        await session.execute(
            text(
                """
                INSERT INTO bil.folio_items (
                    id, organization_id, folio_id, bill_id, label, amount, currency,
                    is_credit, window_no, category, charge_date, service_date, business_date,
                    tax_amount, source_module, source_ref, posted_by
                )
                VALUES (
                    :id, :org, :fid, :bid, :lbl, :amt, :cur,
                    TRUE, 1, 'credit_note', :bd, :idate, :bd,
                    :tax, 'credit_note', :sr, :by
                )
                """
            ),
            {
                "id": str(uuid4()),
                "org": ctx.organization_id,
                "fid": fid,
                "bid": str(orig["bill_id"]) if orig.get("bill_id") else None,
                "lbl": f"Credit Note {cn_number} (Ref {orig['doc_number']}: {body.reason.strip()})",
                "amt": -cn_tot,
                "cur": orig["currency"],
                "bd": bdate,
                "idate": today,
                "tax": -cn_tax,
                "sr": f"cn:{cn_id}",
                "by": ctx.email,
            },
        )
        f_row = (await session.execute(text("SELECT reservation_id FROM bil.folios WHERE id = :fid"), {"fid": fid})).mappings().first()
        await recompute_master_folio_and_bills(session, org_id=ctx.organization_id, prop_id=pid, folio_id=fid, reservation_id=f_row["reservation_id"] if f_row else "")

    await audit_billing_action(
        session,
        ctx=ctx,
        property_id=pid,
        action="billing.credit_note_issued",
        entity_ref=cn_number,
        metadata={"creditNoteId": cn_id, "referenceDocId": doc_id, "referenceDocNumber": orig["doc_number"], "amount": float(cn_tot)},
        reason=body.reason.strip(),
        ip_address=request.client.host if request.client else "",
    )
    await session.commit()
    return {
        "creditNoteId": cn_id,
        "docNumber": cn_number,
        "referenceDocNumber": orig["doc_number"],
        "amount": float(cn_tot),
        "downloadUrl": f"/api/v1/billing/documents/{cn_id}/pdf",
    }


@router.get("/api/v1/billing/documents/{doc_id}/pdf")
async def download_fiscal_document_pdf(
    doc_id: str,
    inline: bool = Query(default=False),
    ctx: TenantContext = Depends(require_permission("billing:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """Render PDF strictly from the preserved immutable server snapshot — never recalculating taxes/totals."""
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    doc = (
        await session.execute(
            text("SELECT doc_number, snapshot_json FROM bil.fiscal_documents WHERE id = :id AND organization_id = :org"),
            {"id": doc_id, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not doc:
        raise HTTPException(status_code=404, detail="Fiscal document not found")
    pdf_bytes = render_fiscal_document_pdf(dict(doc["snapshot_json"] or {}))
    disp = "inline" if inline else "attachment"
    return Response(
        content=pdf_bytes,
        media_type="application/pdf",
        headers={"Content-Disposition": f'{disp}; filename="{doc["doc_number"]}.pdf"'},
    )


@router.get("/api/v1/billing/documents/{doc_id}/deliveries")
async def list_document_deliveries(
    doc_id: str,
    ctx: TenantContext = Depends(require_permission("billing:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    rows = (
        await session.execute(
            text("SELECT * FROM bil.document_deliveries WHERE document_id = :did AND organization_id = :org ORDER BY created_at DESC"),
            {"did": doc_id, "org": ctx.organization_id},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "channel": r["channel"],
            "recipient": r["recipient"],
            "status": r["status"],
            "provider": r["provider"],
            "providerMessageId": r["provider_message_id"],
            "errorMessage": r["error_message"],
            "sentBy": r["sent_by"],
            "sentAt": r["sent_at"].isoformat() if r.get("sent_at") else None,
        }
        for r in rows
    ]


@router.post("/api/v1/billing/documents/{doc_id}/send-email")
async def deliver_document_email(
    doc_id: str,
    body: DeliverEmailRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    doc = (
        await session.execute(
            text("SELECT * FROM bil.fiscal_documents WHERE id = :id AND organization_id = :org"),
            {"id": doc_id, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not doc:
        raise HTTPException(status_code=404, detail="Fiscal document not found")

    snap = dict(doc["snapshot_json"] or {})
    pdf_bytes = render_fiscal_document_pdf(snap)
    curr = snap.get("currency") or "USD"
    res = await send_email(
        to=str(body.toEmail),
        subject=f"{snap.get('propertyName', 'VORWIK')} — Document {doc['doc_number']}",
        html_body=f"<p>Dear {snap.get('payerName', 'Guest')},</p><p>Please find attached your official document <strong>{doc['doc_number']}</strong> (Total: {curr} {float(doc['total_amount']):,.2f} · Balance: {curr} {float(doc['balance_amount']):,.2f}).</p>",
        attachments=[{"filename": f"{doc['doc_number']}.pdf", "content": pdf_bytes, "content_type": "application/pdf"}],
    )
    ok = bool(res.get("sent"))
    status_val = "SENT" if ok else "FAILED"
    del_id = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO bil.document_deliveries (
                id, organization_id, property_id, document_id, channel, recipient,
                status, provider, provider_message_id, error_message, sent_by, sent_at
            )
            VALUES (:id, :org, :pid, :did, 'email', :rec, :st, :prov, :pmid, :err, :by, CASE WHEN :ok THEN NOW() ELSE NULL END)
            """
        ),
        {
            "id": del_id,
            "org": ctx.organization_id,
            "pid": str(doc["property_id"]),
            "did": doc_id,
            "rec": str(body.toEmail),
            "st": status_val,
            "prov": str(res.get("provider") or "smtp"),
            "pmid": str(res.get("message_id") or ""),
            "err": str(res.get("error") or res.get("detail") or ("" if ok else "Email transport did not confirm delivery")),
            "by": ctx.email,
            "ok": ok,
        },
    )
    await audit_billing_action(session, ctx=ctx, property_id=str(doc["property_id"]), action="billing.document_email_delivery", entity_ref=doc["doc_number"], metadata={"status": status_val, "recipient": str(body.toEmail)}, ip_address=request.client.host if request.client else "")
    await session.commit()
    return {"deliveryId": del_id, "channel": "email", "status": status_val, "provider": res.get("provider"), "error": res.get("error")}


@router.post("/api/v1/billing/documents/{doc_id}/send-whatsapp")
async def deliver_document_whatsapp(
    doc_id: str,
    body: DeliverWhatsAppRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """
    Send via configured WhatsApp Business Cloud API (never faking provider confirmation).
    Reports FAILED honestly with clear diagnostic if provider credentials are missing or rejected.
    """
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    doc = (
        await session.execute(
            text("SELECT * FROM bil.fiscal_documents WHERE id = :id AND organization_id = :org"),
            {"id": doc_id, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not doc:
        raise HTTPException(status_code=404, detail="Fiscal document not found")

    snap = dict(doc["snapshot_json"] or {})
    token = (os.getenv("WHATSAPP_ACCESS_TOKEN") or "").strip()
    phone_id = (os.getenv("WHATSAPP_PHONE_NUMBER_ID") or "").strip()

    status_val = "FAILED"
    provider_name = "whatsapp_cloud_api"
    pmid = ""
    err_msg = ""

    if not token or not phone_id:
        err_msg = "WhatsApp Business API credentials (WHATSAPP_ACCESS_TOKEN / WHATSAPP_PHONE_NUMBER_ID) are not configured."
    else:
        url = f"https://graph.facebook.com/v20.0/{phone_id}/messages"
        text_msg = (
            f"{snap.get('propertyName', 'VORWIK Resort')} — {doc['doc_number']} "
            f"(Total: {doc['currency']} {float(doc['total_amount']):,.2f}, Balance Due: {doc['currency']} {float(doc['balance_amount']):,.2f})."
        )
        try:
            async with httpx.AsyncClient(timeout=12.0) as client:
                r = await client.post(
                    url,
                    headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
                    json={"messaging_product": "whatsapp", "to": body.phone.strip(), "type": "text", "text": {"body": text_msg}},
                )
            if 200 <= r.status_code < 300:
                resp_json = r.json()
                msgs = resp_json.get("messages") or []
                pmid = str(msgs[0].get("id") or "") if msgs else ""
                if pmid:
                    status_val = "SENT"
                else:
                    err_msg = "WhatsApp provider accepted request without returning message ID."
            else:
                err_msg = f"Provider HTTP {r.status_code}: {r.text[:240]}"
        except Exception as exc:
            err_msg = f"WhatsApp provider request error: {exc}"

    del_id = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO bil.document_deliveries (
                id, organization_id, property_id, document_id, channel, recipient,
                status, provider, provider_message_id, error_message, sent_by, sent_at
            )
            VALUES (:id, :org, :pid, :did, 'whatsapp', :rec, :st, :prov, :pmid, :err, :by, CASE WHEN :ok THEN NOW() ELSE NULL END)
            """
        ),
        {
            "id": del_id,
            "org": ctx.organization_id,
            "pid": str(doc["property_id"]),
            "did": doc_id,
            "rec": body.phone.strip(),
            "st": status_val,
            "prov": provider_name,
            "pmid": pmid,
            "err": err_msg,
            "by": ctx.email,
            "ok": status_val == "SENT",
        },
    )
    await audit_billing_action(session, ctx=ctx, property_id=str(doc["property_id"]), action="billing.document_whatsapp_delivery", entity_ref=doc["doc_number"], metadata={"status": status_val, "recipient": body.phone.strip()}, ip_address=request.client.host if request.client else "")
    await session.commit()
    return {
        "deliveryId": del_id,
        "channel": "whatsapp",
        "status": status_val,
        "providerConfigured": bool(token and phone_id),
        "providerMessageId": pmid,
        "errorMessage": err_msg,
    }


# ---------------------------------------------------------------------------
# I6 — Controlled Refund Requests & Approvals
# ---------------------------------------------------------------------------
@router.get("/api/v1/billing/refund-requests")
async def list_refund_requests(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("billing:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    prop = await resolve_billing_property(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT rr.*, f.code AS folio_code, f.guest_name
                FROM bil.refund_requests rr
                JOIN bil.folios f ON f.id = rr.folio_id
                WHERE rr.organization_id = :org AND rr.property_id = :pid
                ORDER BY rr.created_at DESC
                """
            ),
            {"org": ctx.organization_id, "pid": str(prop["id"])},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "folioCode": r["folio_code"],
            "guestName": r["guest_name"],
            "paymentId": str(r["payment_id"]) if r.get("payment_id") else None,
            "amount": float(r["amount"]),
            "refundMethod": r["refund_method"],
            "reason": r["reason"],
            "status": r["status"],
            "requestedBy": r["requested_by"],
            "approvedBy": r["approved_by"] or "",
            "providerRef": r["provider_ref"] or "",
            "createdAt": r["created_at"].isoformat() if r.get("created_at") else None,
        }
        for r in rows
    ]


@router.post("/api/v1/billing/folios/{code}/refund-requests", status_code=status.HTTP_201_CREATED)
async def create_refund_request(
    code: str,
    body: RefundRequestCreate,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Create a payment-linked refund request (or auto-approve if user holds billing:refund:approve within limit)."""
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
    fid = str(folio["id"])
    pid = str(folio["property_id"])

    if body.paymentId:
        pay = (
            await session.execute(
                text("SELECT * FROM bil.payments WHERE id = :pid AND folio_id = :fid AND organization_id = :org FOR UPDATE"),
                {"pid": body.paymentId, "fid": fid, "org": ctx.organization_id},
            )
        ).mappings().first()
        if not pay:
            raise HTTPException(status_code=404, detail="Referenced payment not found under folio")
        confirmed_paid = d_money(pay["amount"])
        already_refunded = d_money(pay.get("refunded_amount") or 0)
    else:
        agg = (
            await session.execute(
                text(
                    """
                    SELECT COALESCE(SUM(amount), 0) AS paid, COALESCE(SUM(refunded_amount), 0) AS ref
                    FROM bil.payments WHERE folio_id = :fid AND organization_id = :org AND status IN ('Captured', 'Succeeded', 'Partially Refunded')
                    """
                ),
                {"fid": fid, "org": ctx.organization_id},
            )
        ).mappings().first()
        confirmed_paid = d_money(agg["paid"] if agg else 0)
        already_refunded = d_money(agg["ref"] if agg else 0)

    try:
        ev = evaluate_refund_request(
            role=ctx.role,
            confirmed_paid_amount=confirmed_paid,
            already_refunded_amount=already_refunded,
            requested_refund_amount=body.amount,
            has_direct_refund_perm=ctx.has_permission("billing:refund:approve"),
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    rr_id = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO bil.refund_requests (
                id, organization_id, property_id, folio_id, bill_id, payment_id,
                amount, refund_method, reason, status, requested_by, requested_by_role
            )
            VALUES (
                :id, :org, :pid, :fid, :bid, :payid,
                :amt, :rm, :rsn, 'PENDING_APPROVAL', :rby, :role
            )
            """
        ),
        {
            "id": rr_id,
            "org": ctx.organization_id,
            "pid": pid,
            "fid": fid,
            "bid": body.billId,
            "payid": body.paymentId,
            "amt": body.amount,
            "rm": body.refundMethod.strip(),
            "rsn": body.reason.strip(),
            "rby": ctx.email,
            "role": ctx.role,
        },
    )
    await audit_billing_action(
        session,
        ctx=ctx,
        property_id=pid,
        action="billing.refund_requested",
        entity_ref=folio["code"],
        metadata={"refundRequestId": rr_id, "amount": float(body.amount), "paymentId": body.paymentId},
        reason=body.reason.strip(),
        ip_address=request.client.host if request.client else "",
    )
    await session.commit()
    return {"refundRequestId": rr_id, "status": "PENDING_APPROVAL", "refundableRemaining": ev["refundableRemaining"]}


@router.post("/api/v1/billing/refund-requests/{req_id}/approve")
async def approve_and_complete_refund_request(
    req_id: str,
    body: RefundDecisionRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:refund:approve")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    rr = (
        await session.execute(
            text("SELECT * FROM bil.refund_requests WHERE id = :id AND organization_id = :org FOR UPDATE"),
            {"id": req_id, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not rr:
        raise HTTPException(status_code=404, detail="Refund request not found")
    if rr["status"] not in ("PENDING_APPROVAL", "APPROVED"):
        raise HTTPException(status_code=409, detail=f"Refund request is already {rr['status']}")

    fid = str(rr["folio_id"])
    pid = str(rr["property_id"])
    ref_amt = d_money(rr["amount"])

    if rr.get("payment_id"):
        pay = (await session.execute(text("SELECT * FROM bil.payments WHERE id = :id FOR UPDATE"), {"id": str(rr["payment_id"])})).mappings().first()
        if pay:
            rem = d_money(d_money(pay["amount"]) - d_money(pay.get("refunded_amount") or 0))
            if ref_amt > rem:
                raise HTTPException(status_code=409, detail=f"Refund amount ({ref_amt}) exceeds remaining payment refundable balance ({rem})")
            new_ref = d_money(d_money(pay.get("refunded_amount") or 0) + ref_amt)
            new_st = "Fully Refunded" if new_ref >= d_money(pay["amount"]) else "Partially Refunded"
            await session.execute(
                text("UPDATE bil.payments SET refunded_amount = :ra, status = :st WHERE id = :id"),
                {"ra": new_ref, "st": new_st, "id": str(pay["id"])},
            )

    new_rr_status = "COMPLETED" if body.confirmExternalCompleted else "APPROVED"
    folio = (await session.execute(text("SELECT code, reservation_id, currency FROM bil.folios WHERE id = :fid FOR UPDATE"), {"fid": fid})).mappings().first()

    if new_rr_status == "COMPLETED":
        bdate, _ = await resolve_open_business_date(session, org_id=ctx.organization_id, prop_id=pid)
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
                    FALSE, 1, 'refund', :bd, :sd, :bd,
                    'refund', :sr, :by
                )
                """
            ),
            {
                "id": str(uuid4()),
                "org": ctx.organization_id,
                "fid": fid,
                "bid": str(rr["bill_id"]) if rr.get("bill_id") else None,
                "lbl": f"Approved Refund ({rr['refund_method']} — {rr['reason']})",
                "amt": ref_amt,
                "cur": folio["currency"] or "USD",
                "bd": bdate,
                "sd": date.today(),
                "sr": f"refreq:{req_id}",
                "by": ctx.email,
            },
        )
        # Deduct Cash Shift when refund is disbursed in Cash
        if "cash" in str(rr["refund_method"]).lower():
            try:
                async with session.begin_nested():
                    await session.execute(
                        text("UPDATE ops.cash_shifts SET expected_cash = expected_cash - :amt WHERE organization_id = :org AND property_id = :pid AND status = 'Open'"),
                        {"amt": ref_amt, "org": ctx.organization_id, "pid": pid},
                    )
            except Exception:
                pass
        await recompute_master_folio_and_bills(session, org_id=ctx.organization_id, prop_id=pid, folio_id=fid, reservation_id=folio["reservation_id"])

    await session.execute(
        text(
            """
            UPDATE bil.refund_requests
            SET status = :st, approved_by = :by, approved_at = NOW(),
                decision_note = :dn, provider_ref = :pref,
                completed_at = CASE WHEN :comp THEN NOW() ELSE completed_at END
            WHERE id = :id
            """
        ),
        {"st": new_rr_status, "by": ctx.email, "dn": body.decisionNote.strip(), "pref": body.providerRef.strip(), "comp": new_rr_status == "COMPLETED", "id": req_id},
    )
    await audit_billing_action(
        session,
        ctx=ctx,
        property_id=pid,
        action=f"billing.refund_{new_rr_status.lower()}",
        entity_ref=folio["code"],
        metadata={"refundRequestId": req_id, "amount": float(ref_amt), "providerRef": body.providerRef.strip()},
        reason=body.decisionNote.strip() or rr["reason"],
        ip_address=request.client.host if request.client else "",
    )
    await session.commit()
    return {"refundRequestId": req_id, "status": new_rr_status, "amount": float(ref_amt)}


@router.post("/api/v1/billing/refund-requests/{req_id}/reject")
async def reject_refund_request(
    req_id: str,
    body: RefundDecisionRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:refund:approve")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text(
                """
                UPDATE bil.refund_requests
                SET status = 'REJECTED', approved_by = :by, approved_at = NOW(), decision_note = :dn
                WHERE id = :id AND organization_id = :org AND status = 'PENDING_APPROVAL'
                RETURNING property_id
                """
            ),
            {"by": ctx.email, "dn": body.decisionNote.strip(), "id": req_id, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Pending refund request not found")
    await audit_billing_action(session, ctx=ctx, property_id=str(row["property_id"]), action="billing.refund_rejected", entity_ref=req_id, reason=body.decisionNote.strip() or "Rejected", ip_address=request.client.host if request.client else "")
    await session.commit()
    return {"refundRequestId": req_id, "status": "REJECTED"}
