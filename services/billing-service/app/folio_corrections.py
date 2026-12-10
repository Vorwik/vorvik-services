"""Phase 11C Router (hosted in billing-service): Audited Folio Reopen & Cross-Folio Charge Transfer."""

from __future__ import annotations

from datetime import date, datetime, timezone
from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.database import get_db_session, set_tenant_rls_context
from vorvik_shared.pdf import render_folio_invoice_pdf
from vorvik_shared.security import TenantContext, require_permission

router = APIRouter(tags=["folio-corrections"])


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    return forwarded or (request.client.host if request.client else "unknown")


class ReopenFolioRequest(BaseModel):
    reason: str = Field(min_length=4, max_length=500)


class TransferChargeRequest(BaseModel):
    itemId: str
    targetFolioCode: str = Field(min_length=3, max_length=40)
    reason: str = Field(min_length=4, max_length=500)


async def _recalc_folio_totals(session: AsyncSession, org_id: str, folio_id: str) -> tuple[float, float]:
    row = (
        await session.execute(
            text(
                """
                SELECT
                    COALESCE(SUM(CASE WHEN is_credit = FALSE THEN amount ELSE 0 END), 0) AS charges,
                    COALESCE(SUM(CASE WHEN is_credit = TRUE THEN amount ELSE 0 END), 0) AS credits
                FROM bil.folio_items
                WHERE organization_id = :org AND folio_id = :fid
                """
            ),
            {"org": org_id, "fid": folio_id},
        )
    ).mappings().first()
    pay_row = (
        await session.execute(
            text(
                """
                SELECT COALESCE(SUM(amount), 0) AS paid
                FROM bil.payments
                WHERE organization_id = :org AND folio_id = :fid AND status = 'Captured'
                """
            ),
            {"org": org_id, "fid": folio_id},
        )
    ).mappings().first()

    charges = round(float(row["charges"] or 0), 2)
    credits = round(float(row["credits"] or 0), 2)
    paid = round(float(pay_row["paid"] or 0), 2)
    total = round(max(0.0, charges - credits), 2)
    balance = round(total - paid, 2)

    await session.execute(
        text(
            """
            UPDATE bil.folios
            SET total_amount = :tot, balance_amount = :bal
            WHERE id = :fid AND organization_id = :org
            """
        ),
        {"tot": total, "bal": balance, "fid": folio_id, "org": org_id},
    )
    return total, balance


@router.post("/api/v1/folios/{code}/reopen")
async def reopen_closed_folio(
    code: str,
    body: ReopenFolioRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:refund")),
    session: AsyncSession = Depends(get_db_session),
):
    """Audited Manager/Owner/Accountant workflow to reopen a Settled/Closed folio for late adjustments."""
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)

    folio = (
        await session.execute(
            text("SELECT id, code, property_id, status FROM bil.folios WHERE organization_id = :org AND code = :code"),
            {"org": org_id, "code": code.strip()},
        )
    ).mappings().first()
    if not folio:
        raise HTTPException(status_code=404, detail="Folio not found.")

    prev = folio["status"]
    await session.execute(
        text("UPDATE bil.folios SET status = 'Open' WHERE id = :id AND organization_id = :org"),
        {"id": str(folio["id"]), "org": org_id},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=folio["property_id"],
        action="billing.folio_reopened",
        entity_ref=f"folio:{folio['code']}",
        reason=body.reason.strip(),
        ip_address=_client_ip(request),
        metadata={"previousStatus": prev, "newStatus": "Open"},
    )
    await session.commit()
    return {"code": folio["code"], "previousStatus": prev, "status": "Open"}


@router.post("/api/v1/folios/{code}/transfer-charge")
async def transfer_folio_charge(
    code: str,
    body: TransferChargeRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:refund")),
    session: AsyncSession = Depends(get_db_session),
):
    """Atomically transfer a charge line from source folio to target folio (e.g. group master folio)."""
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)

    src = (
        await session.execute(
            text("SELECT id, code, property_id FROM bil.folios WHERE organization_id = :org AND code = :code"),
            {"org": org_id, "code": code.strip()},
        )
    ).mappings().first()
    if not src:
        raise HTTPException(status_code=404, detail="Source folio not found.")

    dst = (
        await session.execute(
            text("SELECT id, code, property_id FROM bil.folios WHERE organization_id = :org AND code = :code"),
            {"org": org_id, "code": body.targetFolioCode.strip()},
        )
    ).mappings().first()
    if not dst:
        raise HTTPException(status_code=404, detail="Target folio not found.")
    if str(src["id"]) == str(dst["id"]):
        raise HTTPException(status_code=400, detail="Source and target folios must be different.")

    item = (
        await session.execute(
            text(
                """
                SELECT id, label, amount
                FROM bil.folio_items
                WHERE organization_id = :org AND folio_id = :sfid AND id = :iid
                """
            ),
            {"org": org_id, "sfid": str(src["id"]), "iid": body.itemId},
        )
    ).mappings().first()
    if not item:
        raise HTTPException(status_code=404, detail="Charge item not found on source folio.")

    await session.execute(
        text(
            """
            UPDATE bil.folio_items
            SET folio_id = :dfid,
                label = CASE WHEN label LIKE '%[Xfer from%' THEN label ELSE label || ' [Xfer from ' || :scode || ']' END
            WHERE id = :iid AND organization_id = :org
            """
        ),
        {"dfid": str(dst["id"]), "scode": src["code"], "iid": body.itemId, "org": org_id},
    )

    src_tot, src_bal = await _recalc_folio_totals(session, org_id, str(src["id"]))
    dst_tot, dst_bal = await _recalc_folio_totals(session, org_id, str(dst["id"]))

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=src["property_id"],
        action="billing.charge_transferred",
        entity_ref=f"folio:{src['code']}->{dst['code']}",
        reason=body.reason.strip(),
        ip_address=_client_ip(request),
        metadata={
            "itemId": body.itemId,
            "label": item["label"],
            "amount": float(item["amount"]),
            "sourceBalance": src_bal,
            "targetBalance": dst_bal,
        },
    )
    await session.commit()
    return {
        "transferred": True,
        "itemId": body.itemId,
        "amount": float(item["amount"]),
        "sourceFolio": {"code": src["code"], "total": src_tot, "balance": src_bal},
        "targetFolio": {"code": dst["code"], "total": dst_tot, "balance": dst_bal},
    }


# ---------------------------------------------------------------------------
# Phase 12A: Corporate AR & City Ledger Aging + Consolidated Statement PDF
# ---------------------------------------------------------------------------
@router.get("/api/v1/folios/ar-aging")
async def get_ar_aging(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("billing:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """Accounts Receivable (City Ledger / Unpaid Folios) aging breakdown: 0-30d, 31-60d, 60+d."""
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    params: dict[str, object] = {"org": org_id}
    prop_clause = ""
    if property_id:
        prop_clause = "AND f.property_id = :pid"
        params["pid"] = property_id

    rows = (
        await session.execute(
            text(
                f"""
                SELECT f.id, f.code, f.reservation_id, f.guest_name, f.room_label,
                       f.stay_dates, f.currency, f.total_amount, f.balance_amount,
                       f.status, f.created_at,
                       COALESCE(r.corporate_code, '') AS corporate_code,
                       COALESCE(r.channel, '') AS channel
                FROM bil.folios f
                LEFT JOIN res.reservations r
                  ON r.organization_id = f.organization_id AND r.code = f.reservation_id
                WHERE f.organization_id = :org {prop_clause}
                  AND f.balance_amount > 0
                ORDER BY f.created_at ASC
                """
            ),
            params,
        )
    ).mappings().all()

    now = datetime.now(timezone.utc)
    buckets = {"0_30": 0.0, "31_60": 0.0, "61_plus": 0.0}
    items = []
    currency = "USD"
    for r in rows:
        currency = r["currency"] or currency
        created = r["created_at"]
        age_days = max(0, (now - created).days) if created else 0
        bal = round(float(r["balance_amount"] or 0), 2)
        if age_days <= 30:
            bucket = "0-30 days"
            buckets["0_30"] = round(buckets["0_30"] + bal, 2)
        elif age_days <= 60:
            bucket = "31-60 days"
            buckets["31_60"] = round(buckets["31_60"] + bal, 2)
        else:
            bucket = "60+ days"
            buckets["61_plus"] = round(buckets["61_plus"] + bal, 2)
        items.append(
            {
                "folioCode": r["code"],
                "reservationId": r["reservation_id"],
                "accountLabel": r["corporate_code"] or r["guest_name"],
                "guestName": r["guest_name"],
                "corporateCode": r["corporate_code"],
                "channel": r["channel"],
                "roomLabel": r["room_label"],
                "stayDates": r["stay_dates"],
                "currency": r["currency"] or "USD",
                "totalAmount": round(float(r["total_amount"] or 0), 2),
                "balanceDue": bal,
                "ageDays": age_days,
                "agingBucket": bucket,
                "status": r["status"],
            }
        )

    return {
        "currencyCode": currency,
        "totalOutstanding": round(buckets["0_30"] + buckets["31_60"] + buckets["61_plus"], 2),
        "buckets": {
            "current0to30": buckets["0_30"],
            "overdue31to60": buckets["31_60"],
            "overdue60Plus": buckets["61_plus"],
        },
        "count": len(items),
        "items": items,
    }


@router.get("/api/v1/folios/ar-statement/download")
async def download_ar_statement_pdf(
    property_id: str | None = Query(default=None),
    account: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("billing:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """Download consolidated City Ledger / AR Aging Statement PDF."""
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    prop = (
        await session.execute(
            text(
                "SELECT id, name, slug, currency_code, legal_name, tax_id, address "
                "FROM prop.properties WHERE organization_id = :org "
                + ("AND CAST(id AS text) = :pid " if property_id else "ORDER BY created_at ASC LIMIT 1")
            ),
            {"org": org_id, **({"pid": property_id} if property_id else {})},
        )
    ).mappings().first()
    if not prop:
        raise HTTPException(status_code=404, detail="Property not found")

    ar = await get_ar_aging(property_id=str(prop["id"]), ctx=ctx, session=session)
    acct_filter = (account or "").strip().lower()
    rows = [
        it for it in ar["items"]
        if not acct_filter or acct_filter in it["accountLabel"].lower() or acct_filter in it["guestName"].lower()
    ]
    lines = [
        {
            "chargeDate": it["stayDates"][:10],
            "label": f"{it['folioCode']} - {it['guestName']} ({it['roomLabel']}) [{it['agingBucket']}]",
            "amount": it["balanceDue"],
            "isCredit": False,
        }
        for it in rows
    ]
    total_due = round(sum(it["balanceDue"] for it in rows), 2)
    pdf_bytes = render_folio_invoice_pdf(
        property_name=prop["name"],
        legal_name=prop["legal_name"] or prop["name"],
        tax_id=prop["tax_id"] or "",
        property_address=prop["address"] or "",
        folio_code=f"AR-STMT-{date.today().strftime('%Y%m%d')}",
        reservation_id="CITY-LEDGER",
        guest_name=account.strip() if account else "All Open Corporate & City Ledger Balances",
        room_label=f"{len(rows)} Open Folios",
        stay_dates=f"As of {date.today().isoformat()}",
        status="Open" if total_due > 0 else "Settled",
        currency_code=ar["currencyCode"],
        charges=lines,
        total_amount=total_due,
        balance_amount=total_due,
        window_label="Accounts Receivable / City Ledger Statement",
    )
    return Response(
        content=pdf_bytes,
        media_type="application/pdf",
        headers={"Content-Disposition": f'attachment; filename="{prop["slug"]}-ar-statement-{date.today().isoformat()}.pdf"'},
    )
