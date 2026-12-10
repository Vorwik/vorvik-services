"""Phase 11C Router (hosted in billing-service): Audited Folio Reopen & Cross-Folio Charge Transfer."""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.database import get_db_session, set_tenant_rls_context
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
