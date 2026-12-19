"""
Shared helpers for VORWIK Requirement 4.5 Billing & Invoicing routers.

Guarantees one centralized authority for property resolution, bill creation,
Master Folio + Bill recalculation, sequential fiscal numbering, business-day locks,
and financial audit trails.
"""

from __future__ import annotations

import json
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any
from uuid import uuid4

from fastapi import HTTPException
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.billing_engine import d_money, format_fiscal_doc_number
from vorvik_shared.database import set_tenant_rls_context
from vorvik_shared.phase3_schema import ensure_phase3_schema
from vorvik_shared.phase24_b5_schema import ensure_phase24_b5_schema
from vorvik_shared.phase30_billing_invoicing_schema import ensure_phase30_billing_schema
from vorvik_shared.security import TenantContext


async def ensure_billing_4_5_schemas(session: AsyncSession) -> None:
    await ensure_phase3_schema(session)
    await ensure_phase24_b5_schema(session)
    await ensure_phase30_billing_schema(session)


async def resolve_billing_property(
    session: AsyncSession,
    ctx: TenantContext,
    requested_property_id: str | None = None,
) -> dict[str, Any]:
    candidate = requested_property_id or ctx.active_property_id
    if candidate:
        row = (
            await session.execute(
                text(
                    """
                    SELECT id, organization_id, slug, name, legal_name, tax_id, address,
                           currency_code, tax_mode, tax_rate_pct, service_charge_pct,
                           business_date, COALESCE(timezone, 'Asia/Colombo') AS timezone,
                           COALESCE(night_audit_time, '23:30') AS night_audit_time,
                           COALESCE(business_day_close_time, '23:59') AS business_day_close_time,
                           COALESCE(room_posting_mode, 'upfront_or_nightly') AS room_posting_mode,
                           COALESCE(auto_apply_advances, TRUE) AS auto_apply_advances,
                           COALESCE(discount_before_tax, TRUE) AS discount_before_tax,
                           COALESCE(invoice_prefix, 'INV') AS invoice_prefix,
                           COALESCE(receipt_prefix, 'RCP') AS receipt_prefix,
                           COALESCE(credit_note_prefix, 'CN') AS credit_note_prefix,
                           COALESCE(proforma_prefix, 'PRO') AS proforma_prefix,
                           COALESCE(invoice_terms, '') AS invoice_terms
                    FROM prop.properties
                    WHERE organization_id = :org AND (CAST(id AS text) = :cand OR slug = :cand)
                    """
                ),
                {"org": ctx.organization_id, "cand": candidate},
            )
        ).mappings().first()
        if not row:
            raise HTTPException(status_code=404, detail="Property not found")
        ctx.assert_tenant_scope(ctx.organization_id, str(row["id"]))
        return dict(row)

    row = (
        await session.execute(
            text(
                """
                SELECT id, organization_id, slug, name, legal_name, tax_id, address,
                       currency_code, tax_mode, tax_rate_pct, service_charge_pct,
                       business_date, COALESCE(timezone, 'Asia/Colombo') AS timezone,
                       COALESCE(night_audit_time, '23:30') AS night_audit_time,
                       COALESCE(business_day_close_time, '23:59') AS business_day_close_time,
                       COALESCE(room_posting_mode, 'upfront_or_nightly') AS room_posting_mode,
                       COALESCE(auto_apply_advances, TRUE) AS auto_apply_advances,
                       COALESCE(discount_before_tax, TRUE) AS discount_before_tax,
                       COALESCE(invoice_prefix, 'INV') AS invoice_prefix,
                       COALESCE(receipt_prefix, 'RCP') AS receipt_prefix,
                       COALESCE(credit_note_prefix, 'CN') AS credit_note_prefix,
                       COALESCE(proforma_prefix, 'PRO') AS proforma_prefix,
                       COALESCE(invoice_terms, '') AS invoice_terms
                FROM prop.properties
                WHERE organization_id = :org
                ORDER BY created_at ASC, rooms_count DESC
                LIMIT 1
                """
            ),
            {"org": ctx.organization_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="No properties configured")
    ctx.assert_tenant_scope(ctx.organization_id, str(row["id"]))
    return dict(row)


async def get_active_tax_rules(session: AsyncSession, org_id: str, prop_id: str) -> list[dict[str, Any]]:
    rows = (
        await session.execute(
            text(
                """
                SELECT id, code, name, description, component_kind, rate_type, rate_value,
                       tax_mode, applicable_categories, calc_order, is_compound,
                       compound_on_codes, allow_exemption, effective_from, effective_to, is_active
                FROM bil.tax_components
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                ORDER BY calc_order ASC, code ASC
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()
    return [dict(r) for r in rows]


async def ensure_default_bills_for_folio(
    session: AsyncSession,
    *,
    org_id: str,
    prop_id: str,
    folio_id: str,
    guest_name: str,
) -> list[dict[str, Any]]:
    """Guarantee at least Bill #1 (Guest Account) exists under a Master Folio without duplicating."""
    existing = (
        await session.execute(
            text(
                """
                SELECT * FROM bil.bills
                WHERE organization_id = :org AND folio_id = :fid
                ORDER BY bill_number ASC
                """
            ),
            {"org": org_id, "fid": folio_id},
        )
    ).mappings().all()
    if existing:
        return [dict(b) for b in existing]

    b1_id = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO bil.bills (
                id, organization_id, property_id, folio_id, bill_number,
                label, payer_type, payer_name, status
            )
            VALUES (:id, :org, :pid, :fid, 1, 'Guest Bill 1', 'guest', :pn, 'OPEN')
            ON CONFLICT (folio_id, bill_number) DO NOTHING
            """
        ),
        {"id": b1_id, "org": org_id, "pid": prop_id, "fid": folio_id, "pn": guest_name or "Hotel Guest"},
    )
    await session.execute(
        text(
            """
            UPDATE bil.folio_items
            SET bill_id = :bid
            WHERE folio_id = :fid AND organization_id = :org AND bill_id IS NULL AND COALESCE(window_no, 1) = 1
            """
        ),
        {"bid": b1_id, "fid": folio_id, "org": org_id},
    )

    has_w2 = (
        await session.execute(
            text(
                """
                SELECT 1 FROM bil.folio_items
                WHERE folio_id = :fid AND organization_id = :org AND window_no = 2 LIMIT 1
                """
            ),
            {"fid": folio_id, "org": org_id},
        )
    ).first()
    if has_w2:
        b2_id = str(uuid4())
        await session.execute(
            text(
                """
                INSERT INTO bil.bills (
                    id, organization_id, property_id, folio_id, bill_number,
                    label, payer_type, payer_name, status
                )
                VALUES (:id, :org, :pid, :fid, 2, 'Company / Split Bill 2', 'company', 'Corporate Payer', 'OPEN')
                ON CONFLICT (folio_id, bill_number) DO NOTHING
                """
            ),
            {"id": b2_id, "org": org_id, "pid": prop_id, "fid": folio_id},
        )
        await session.execute(
            text(
                """
                UPDATE bil.folio_items
                SET bill_id = :bid
                WHERE folio_id = :fid AND organization_id = :org AND bill_id IS NULL AND window_no = 2
                """
            ),
            {"bid": b2_id, "fid": folio_id, "org": org_id},
        )

    rows = (
        await session.execute(
            text(
                """
                SELECT * FROM bil.bills
                WHERE organization_id = :org AND folio_id = :fid
                ORDER BY bill_number ASC
                """
            ),
            {"org": org_id, "fid": folio_id},
        )
    ).mappings().all()
    return [dict(b) for b in rows]


async def recompute_master_folio_and_bills(
    session: AsyncSession,
    *,
    org_id: str,
    prop_id: str,
    folio_id: str,
    reservation_id: str = "",
) -> dict[str, Any]:
    """
    Reconcile Master Folio totals AND every sub-bill total/paid/balance from
    append-only charges, credits, and confirmed payment allocations.
    """
    bills = (
        await session.execute(
            text("SELECT * FROM bil.bills WHERE organization_id = :org AND folio_id = :fid ORDER BY bill_number ASC"),
            {"org": org_id, "fid": folio_id},
        )
    ).mappings().all()

    items = (
        await session.execute(
            text(
                """
                SELECT id, amount, is_credit, window_no, bill_id, is_voided, category, charge_status
                FROM bil.folio_items
                WHERE organization_id = :org AND folio_id = :fid
                """
            ),
            {"org": org_id, "fid": folio_id},
        )
    ).mappings().all()

    allocs = (
        await session.execute(
            text(
                """
                SELECT pa.bill_id, pa.window_no, pa.amount, pa.allocation_type
                FROM bil.payment_allocations pa
                JOIN bil.payments p ON p.id = pa.payment_id
                WHERE pa.organization_id = :org AND pa.folio_id = :fid
                  AND p.status IN ('Captured', 'Succeeded', 'Partially Refunded')
                """
            ),
            {"org": org_id, "fid": folio_id},
        )
    ).mappings().all()

    unalloc_row = (
        await session.execute(
            text(
                """
                SELECT COALESCE(SUM(unallocated_amount), 0) AS unalloc_adv
                FROM bil.payments
                WHERE organization_id = :org AND folio_id = :fid
                  AND status IN ('Captured', 'Succeeded', 'Partially Refunded')
                  AND unallocated_amount > 0
                """
            ),
            {"org": org_id, "fid": folio_id},
        )
    ).mappings().first()
    advance_unallocated = d_money(unalloc_row["unalloc_adv"] if unalloc_row else 0)

    bill_charges: dict[str, Decimal] = {str(b["id"]): Decimal("0.00") for b in bills}
    bill_item_credits: dict[str, Decimal] = {str(b["id"]): Decimal("0.00") for b in bills}
    default_bill_id = str(bills[0]["id"]) if bills else None

    total_charges = Decimal("0.00")
    total_credits = Decimal("0.00")

    for it in items:
        if it["is_voided"] or str(it.get("charge_status") or "").upper() == "REVERSED":
            continue
        amt = d_money(it["amount"])
        bid = str(it["bill_id"]) if it.get("bill_id") and str(it["bill_id"]) in bill_charges else default_bill_id
        if it["is_credit"] or amt < Decimal("0.00"):
            c_abs = abs(amt)
            total_credits += c_abs
            if bid:
                bill_item_credits[bid] += c_abs
        else:
            total_charges += amt
            if bid:
                bill_charges[bid] += amt

    # Payment allocations provide authoritative per-bill settled cash/card/transfer amounts
    # without double-counting legacy bil.folio_items category='payment' rows.
    bill_alloc_sum: dict[str, Decimal] = {str(b["id"]): Decimal("0.00") for b in bills}
    for al in allocs:
        bid = str(al["bill_id"]) if al.get("bill_id") and str(al["bill_id"]) in bill_alloc_sum else default_bill_id
        if bid:
            bill_alloc_sum[bid] += d_money(al["amount"])

    for b in bills:
        bid = str(b["id"])
        btot = d_money(bill_charges[bid])
        bpaid = d_money(max(bill_item_credits[bid], bill_alloc_sum[bid]))
        bbal = d_money(max(Decimal("0.00"), btot - bpaid))
        bstatus = b["status"]
        if bstatus != "CLOSED":
            if bbal == Decimal("0.00") and btot > Decimal("0.00"):
                bstatus = "SETTLED"
            else:
                bstatus = "FINALIZED" if b.get("finalized_at") else "OPEN"
        await session.execute(
            text(
                """
                UPDATE bil.bills
                SET total_amount = :tot, paid_amount = :paid, balance_amount = :bal, status = :st
                WHERE id = :bid
                """
            ),
            {"tot": btot, "paid": bpaid, "bal": bbal, "st": bstatus, "bid": bid},
        )

    total_charges = d_money(total_charges)
    total_credits = d_money(total_credits)
    balance = d_money(max(Decimal("0.00"), total_charges - total_credits))

    if balance == Decimal("0.00") and (total_charges > Decimal("0.00") or total_credits > Decimal("0.00")):
        new_status = "Settled"
    elif total_credits > Decimal("0.00"):
        new_status = "Partial"
    else:
        new_status = "Open"

    await session.execute(
        text(
            """
            UPDATE bil.folios
            SET total_amount = :tot, balance_amount = :bal, status = :st, advance_balance = :adv
            WHERE id = :fid
            """
        ),
        {"tot": total_charges, "bal": balance, "st": new_status, "adv": advance_unallocated, "fid": folio_id},
    )

    if reservation_id:
        try:
            async with session.begin_nested():
                await session.execute(
                    text("UPDATE ops.front_desk_items SET balance = :bal WHERE organization_id = :org AND code = :rcode"),
                    {"bal": balance, "org": org_id, "rcode": reservation_id},
                )
                pay_st = "Paid" if new_status == "Settled" else ("Deposit" if total_credits > Decimal("0.00") or advance_unallocated > Decimal("0.00") else "Pending")
                await session.execute(
                    text("UPDATE res.reservations SET paid_amount = :paid, payment_status = :pst WHERE organization_id = :org AND code = :rcode"),
                    {"paid": total_credits, "pst": pay_st, "org": org_id, "rcode": reservation_id},
                )
        except Exception:
            pass

    return {
        "total": float(total_charges),
        "paid": float(total_credits),
        "balance": float(balance),
        "advanceBalance": float(advance_unallocated),
        "status": new_status,
    }


async def resolve_open_business_date(
    session: AsyncSession,
    *,
    org_id: str,
    prop_id: str,
    requested_business_date: date | None = None,
) -> tuple[date, bool]:
    """
    Return the authoritative open business date for posting.
    If the requested date is already CLOSED in bil.business_day_closures, routes
    to the property's current open business date (never silently mutating a closed day).
    """
    prop_row = (
        await session.execute(
            text("SELECT business_date FROM prop.properties WHERE id = :pid AND organization_id = :org"),
            {"pid": prop_id, "org": org_id},
        )
    ).mappings().first()
    active_bdate = (prop_row["business_date"] if prop_row and prop_row.get("business_date") else None) or date.today()
    target = requested_business_date or active_bdate

    closed_row = (
        await session.execute(
            text(
                """
                SELECT status FROM bil.business_day_closures
                WHERE organization_id = :org AND property_id = :pid AND business_date = :bd
                """
            ),
            {"org": org_id, "pid": prop_id, "bd": target},
        )
    ).mappings().first()
    if closed_row and str(closed_row["status"]).upper() == "CLOSED":
        return active_bdate, True
    return target, False


async def allocate_next_fiscal_doc_number(
    session: AsyncSession,
    *,
    org_id: str,
    prop_id: str,
    doc_type: str,
    prefix: str,
    issue_year: int,
) -> str:
    """
    Concurrency-safe sequential document numbering locked per (property_id, doc_type, year).
    Never uses timestamps or random strings; guarantees gapless no-duplicate sequence.
    """
    dtype = doc_type.strip().lower()
    await session.execute(
        text(
            """
            INSERT INTO bil.document_sequences (id, organization_id, property_id, doc_type, period_year, prefix, last_number)
            VALUES (:id, :org, :pid, :dt, :yr, :px, 0)
            ON CONFLICT (property_id, doc_type, period_year) DO NOTHING
            """
        ),
        {"id": str(uuid4()), "org": org_id, "pid": prop_id, "dt": dtype, "yr": issue_year, "px": prefix},
    )
    seq_row = (
        await session.execute(
            text(
                """
                SELECT id, last_number, prefix FROM bil.document_sequences
                WHERE property_id = :pid AND doc_type = :dt AND period_year = :yr
                FOR UPDATE
                """
            ),
            {"pid": prop_id, "dt": dtype, "yr": issue_year},
        )
    ).mappings().first()
    next_no = int((seq_row["last_number"] if seq_row else 0) or 0) + 1
    await session.execute(
        text("UPDATE bil.document_sequences SET last_number = :n, updated_at = NOW() WHERE id = :id"),
        {"n": next_no, "id": str(seq_row["id"])},
    )
    return format_fiscal_doc_number(prefix or seq_row["prefix"], issue_year, next_no)


async def audit_billing_action(
    session: AsyncSession,
    *,
    ctx: TenantContext,
    property_id: str,
    action: str,
    entity_ref: str,
    metadata: dict[str, Any] | None = None,
    reason: str = "",
    ip_address: str = "",
) -> None:
    await set_tenant_rls_context(session, ctx.organization_id)
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=property_id,
        action=action,
        entity_ref=entity_ref,
        metadata=metadata or {},
        reason=reason,
        ip_address=ip_address,
    )
