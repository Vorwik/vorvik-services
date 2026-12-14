"""Phase 11D Router (hosted in operations-service): Linen Inventory & Laundry Vendor Tracker."""

from __future__ import annotations

import json
import secrets
import urllib.parse
from datetime import date, datetime, timezone
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.database import get_db_session, set_tenant_rls_context
from vorvik_shared.entitlements import require_feature
from vorvik_shared.phase11cd_schema import ensure_phase11cd_schema
from vorvik_shared.security import TenantContext, require_permission

router = APIRouter(tags=["linen-laundry"])


async def require_linen_access(
    ctx: TenantContext = Depends(require_permission("operations:housekeeping")),
    session: AsyncSession = Depends(get_db_session),
) -> TenantContext:
    await require_feature(session, str(ctx.organization_id), "linen_tracker")
    return ctx


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    return forwarded or (request.client.host if request.client else "unknown")


class LinenUpsertRequest(BaseModel):
    propertyId: str | None = None
    itemName: str = Field(min_length=2, max_length=160)
    category: str = Field(default="Bedding", max_length=64)
    inHouseClean: int = Field(ge=0, default=20)
    inHouseDirty: int = Field(ge=0, default=0)
    damagedLost: int = Field(ge=0, default=0)
    replacementCost: float = Field(ge=0, default=0.0)


class LaundryBatchLine(BaseModel):
    linenItemId: str
    itemName: str
    qty: int = Field(gt=0)


class CreateLaundryBatchRequest(BaseModel):
    propertyId: str | None = None
    vendorName: str = Field(min_length=2, max_length=160)
    vendorPhone: str = Field(default="", max_length=40)
    expectedReturnDate: str | None = None
    laundryCost: float = Field(ge=0, default=0.0)
    notes: str = Field(default="", max_length=500)
    items: list[LaundryBatchLine] = Field(min_length=1, max_length=40)


class ReceiveLaundryReturnLine(BaseModel):
    linenItemId: str
    itemName: str
    returnedQty: int = Field(ge=0)


class ReceiveLaundryBatchRequest(BaseModel):
    itemsReturned: list[ReceiveLaundryReturnLine] = Field(min_length=1, max_length=40)
    laundryCost: float | None = Field(default=None, ge=0)
    notes: str = Field(default="", max_length=500)


async def _resolve_org_property(
    session: AsyncSession, org_id: str, property_id: str | None
) -> dict[str, Any]:
    if property_id:
        row = (
            await session.execute(
                text("SELECT id, name FROM prop.properties WHERE organization_id = :org AND id = :pid"),
                {"org": org_id, "pid": property_id},
            )
        ).mappings().first()
    else:
        row = (
            await session.execute(
                text("SELECT id, name FROM prop.properties WHERE organization_id = :org ORDER BY created_at ASC LIMIT 1"),
                {"org": org_id},
            )
        ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Property not found.")
    return dict(row)


@router.get("/api/v1/housekeeping/linen")
async def list_linen_items(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_linen_access),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase11cd_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_org_property(session, str(ctx.organization_id), property_id)

    rows = (
        await session.execute(
            text(
                """
                SELECT * FROM ops.linen_items
                WHERE organization_id = :org AND property_id = :pid
                ORDER BY category ASC, item_name ASC
                """
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()

    return [
        {
            "id": str(r["id"]),
            "itemName": r["item_name"],
            "category": r["category"],
            "totalStock": int(r["total_stock"]),
            "inHouseClean": int(r["in_house_clean"]),
            "inHouseDirty": int(r["in_house_dirty"]),
            "atLaundry": int(r["at_laundry"]),
            "damagedLost": int(r["damaged_lost"]),
            "replacementCost": float(r["replacement_cost"]),
        }
        for r in rows
    ]


@router.post("/api/v1/housekeeping/linen", status_code=status.HTTP_201_CREATED)
async def upsert_linen_item(
    body: LinenUpsertRequest,
    ctx: TenantContext = Depends(require_linen_access),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase11cd_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_org_property(session, str(ctx.organization_id), body.propertyId)

    existing = (
        await session.execute(
            text(
                """
                SELECT id, at_laundry FROM ops.linen_items
                WHERE organization_id = :org AND property_id = :pid AND LOWER(item_name) = LOWER(:name)
                """
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"]), "name": body.itemName.strip()},
        )
    ).mappings().first()

    at_l = int(existing["at_laundry"]) if existing else 0
    total = body.inHouseClean + body.inHouseDirty + at_l
    if existing:
        lid = str(existing["id"])
        await session.execute(
            text(
                """
                UPDATE ops.linen_items
                SET category = :cat, total_stock = :tot, in_house_clean = :clean,
                    in_house_dirty = :dirty, damaged_lost = :dmg, replacement_cost = :cost, updated_at = NOW()
                WHERE id = :id AND organization_id = :org
                """
            ),
            {
                "cat": body.category.strip(),
                "tot": total,
                "clean": body.inHouseClean,
                "dirty": body.inHouseDirty,
                "dmg": body.damagedLost,
                "cost": round(body.replacementCost, 2),
                "id": lid,
                "org": str(ctx.organization_id),
            },
        )
    else:
        lid = str(uuid4())
        await session.execute(
            text(
                """
                INSERT INTO ops.linen_items (
                    id, organization_id, property_id, item_name, category,
                    total_stock, in_house_clean, in_house_dirty, at_laundry, damaged_lost, replacement_cost
                )
                VALUES (:id, :org, :pid, :name, :cat, :tot, :clean, :dirty, 0, :dmg, :cost)
                """
            ),
            {
                "id": lid,
                "org": str(ctx.organization_id),
                "pid": str(prop["id"]),
                "name": body.itemName.strip(),
                "cat": body.category.strip(),
                "tot": total,
                "clean": body.inHouseClean,
                "dirty": body.inHouseDirty,
                "dmg": body.damagedLost,
                "cost": round(body.replacementCost, 2),
            },
        )
    await session.commit()
    return {"id": lid, "itemName": body.itemName.strip(), "totalStock": total}


@router.get("/api/v1/housekeeping/laundry-batches")
async def list_laundry_batches(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_linen_access),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase11cd_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_org_property(session, str(ctx.organization_id), property_id)

    rows = (
        await session.execute(
            text(
                """
                SELECT * FROM ops.laundry_batches
                WHERE organization_id = :org AND property_id = :pid
                ORDER BY CASE status WHEN 'sent' THEN 1 WHEN 'partial_return' THEN 2 ELSE 3 END, created_at DESC
                LIMIT 60
                """
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()

    return [
        {
            "id": str(r["id"]),
            "batchCode": r["batch_code"],
            "vendorName": r["vendor_name"],
            "vendorPhone": r["vendor_phone"],
            "sentDate": r["sent_date"].isoformat() if r["sent_date"] else None,
            "expectedReturnDate": r["expected_return_date"].isoformat() if r["expected_return_date"] else None,
            "status": r["status"],
            "itemsSent": r["items_sent"] or [],
            "itemsReturned": r["items_returned"] or [],
            "totalSentQty": int(r["total_sent_qty"]),
            "totalReturnedQty": int(r["total_returned_qty"]),
            "discrepancyCount": int(r["discrepancy_count"]),
            "laundryCost": float(r["laundry_cost"]),
            "notes": r["notes"],
            "sentBy": r["sent_by"],
            "receivedBy": r["received_by"],
        }
        for r in rows
    ]


@router.post("/api/v1/housekeeping/laundry-batches", status_code=status.HTTP_201_CREATED)
async def send_laundry_batch(
    body: CreateLaundryBatchRequest,
    request: Request,
    ctx: TenantContext = Depends(require_linen_access),
    session: AsyncSession = Depends(get_db_session),
):
    """Dispatch dirty linen to laundry vendor, move counts to at_laundry, and generate WhatsApp relay link."""
    await ensure_phase11cd_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_org_property(session, str(ctx.organization_id), body.propertyId)
    org_id = str(ctx.organization_id)

    exp_date = None
    if body.expectedReturnDate:
        try:
            exp_date = date.fromisoformat(body.expectedReturnDate[:10])
        except ValueError:
            exp_date = None

    bid = str(uuid4())
    code = f"LND-{secrets.token_hex(3).upper()}"
    sent_payload = [{"linenItemId": i.linenItemId, "itemName": i.itemName, "qty": i.qty} for i in body.items]
    total_sent = sum(i.qty for i in body.items)

    # Validate every line item against saved in_house_dirty count (cannot send more than dirty stock)
    for line in body.items:
        stock_row = (
            await session.execute(
                text(
                    "SELECT item_name, in_house_dirty FROM ops.linen_items "
                    "WHERE id = :lid AND organization_id = :org"
                ),
                {"lid": line.linenItemId, "org": org_id},
            )
        ).mappings().first()
        if not stock_row:
            raise HTTPException(status_code=404, detail=f"Linen item '{line.itemName}' not found.")
        avail_dirty = int(stock_row["in_house_dirty"] or 0)
        if line.qty > avail_dirty:
            raise HTTPException(
                status_code=400,
                detail=f"Cannot send {line.qty} {stock_row['item_name']} — only {avail_dirty} dirty item(s) available.",
            )

    for line in body.items:
        await session.execute(
            text(
                """
                UPDATE ops.linen_items
                SET in_house_dirty = in_house_dirty - :qty,
                    at_laundry = at_laundry + :qty,
                    updated_at = NOW()
                WHERE id = :lid AND organization_id = :org
                """
            ),
            {"qty": line.qty, "lid": line.linenItemId, "org": org_id},
        )

    await session.execute(
        text(
            """
            INSERT INTO ops.laundry_batches (
                id, organization_id, property_id, batch_code, vendor_name, vendor_phone,
                sent_date, expected_return_date, status, items_sent, total_sent_qty,
                laundry_cost, notes, sent_by
            )
            VALUES (
                :id, :org, :pid, :code, :vn, :vp,
                :sd, :ed, 'sent', CAST(:sent AS jsonb), :tsent,
                :cost, :notes, :sby
            )
            """
        ),
        {
            "id": bid,
            "org": org_id,
            "pid": str(prop["id"]),
            "code": code,
            "vn": body.vendorName.strip(),
            "vp": body.vendorPhone.strip(),
            "sd": date.today(),
            "ed": exp_date,
            "sent": json.dumps(sent_payload),
            "tsent": total_sent,
            "cost": round(body.laundryCost, 2),
            "notes": body.notes.strip(),
            "sby": ctx.email,
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop["id"],
        action="housekeeping.laundry_batch_sent",
        entity_ref=f"laundry_batch:{code}",
        ip_address=_client_ip(request),
        metadata={"vendor": body.vendorName, "totalSentQty": total_sent},
    )
    await session.commit()

    summary_lines = ", ".join(f"{i.qty}x {i.itemName}" for i in body.items)
    wa_msg = f"Laundry Batch {code} from {prop['name']}: {summary_lines}. Total: {total_sent} pcs. Please confirm receipt."
    digits = "".join(c for c in body.vendorPhone if c.isdigit())
    wa_url = f"https://wa.me/{digits}?text={urllib.parse.quote(wa_msg)}" if digits else ""

    return {
        "id": bid,
        "batchCode": code,
        "totalSentQty": total_sent,
        "status": "sent",
        "whatsappUrl": wa_url,
    }


class UpdateLaundryBatchRequest(BaseModel):
    vendorName: str | None = Field(default=None, min_length=2, max_length=160)
    vendorPhone: str | None = Field(default=None, max_length=64)
    items: list[LaundryItemLine] | None = Field(default=None, min_length=1)


@router.patch("/api/v1/housekeeping/laundry-batches/{batch_id}")
async def update_laundry_batch(
    batch_id: str,
    body: UpdateLaundryBatchRequest,
    request: Request,
    ctx: TenantContext = Depends(require_linen_access),
    session: AsyncSession = Depends(get_db_session),
):
    """Edit vendor details or item quantities on a dispatched (sent) laundry batch, adjusting dirty/at_laundry stock safely."""
    await ensure_phase11cd_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)

    batch = (
        await session.execute(
            text("SELECT * FROM ops.laundry_batches WHERE id = :id AND organization_id = :org"),
            {"id": batch_id, "org": org_id},
        )
    ).mappings().first()
    if not batch:
        raise HTTPException(status_code=404, detail="Laundry batch not found.")

    new_vendor_name = body.vendorName.strip() if body.vendorName else str(batch["vendor_name"])
    new_vendor_phone = body.vendorPhone.strip() if body.vendorPhone is not None else str(batch["vendor_phone"] or "")
    old_items = list(batch["items_sent"] or [])
    new_sent_payload = old_items
    new_total_sent = int(batch["total_sent_qty"] or 0)

    if body.items is not None:
        if batch["status"] != "sent":
            raise HTTPException(
                status_code=400,
                detail="Item quantities can only be edited while the batch status is 'sent' (before return confirmation).",
            )
        old_map = {str(x["linenItemId"]): int(x["qty"]) for x in old_items}
        new_map = {str(i.linenItemId): int(i.qty) for i in body.items if int(i.qty) > 0}
        if not new_map:
            raise HTTPException(status_code=400, detail="Batch must include at least one item with quantity > 0.")

        all_ids = set(old_map.keys()) | set(new_map.keys())
        deltas: dict[str, int] = {}
        for lid in all_ids:
            delta = new_map.get(lid, 0) - old_map.get(lid, 0)
            if delta == 0:
                continue
            stock_row = (
                await session.execute(
                    text("SELECT item_name, in_house_dirty, at_laundry FROM ops.linen_items WHERE id = :lid AND organization_id = :org"),
                    {"lid": lid, "org": org_id},
                )
            ).mappings().first()
            if not stock_row:
                raise HTTPException(status_code=404, detail="Linen item not found.")
            avail_dirty = int(stock_row["in_house_dirty"] or 0)
            if delta > 0 and delta > avail_dirty:
                raise HTTPException(
                    status_code=400,
                    detail=f"Cannot increase {stock_row['item_name']} by {delta} — only {avail_dirty} additional dirty item(s) available.",
                )
            deltas[lid] = delta

        for lid, delta in deltas.items():
            await session.execute(
                text(
                    """
                    UPDATE ops.linen_items
                    SET in_house_dirty = GREATEST(0, in_house_dirty - :delta),
                        at_laundry = GREATEST(0, at_laundry + :delta),
                        updated_at = NOW()
                    WHERE id = :lid AND organization_id = :org
                    """
                ),
                {"delta": delta, "lid": lid, "org": org_id},
            )

        new_sent_payload = [
            {"linenItemId": i.linenItemId, "itemName": i.itemName, "qty": int(i.qty)}
            for i in body.items
            if int(i.qty) > 0
        ]
        new_total_sent = sum(int(x["qty"]) for x in new_sent_payload)

    await session.execute(
        text(
            """
            UPDATE ops.laundry_batches
            SET vendor_name = :vn,
                vendor_phone = :vp,
                items_sent = CAST(:sent AS jsonb),
                total_sent_qty = :tsent
            WHERE id = :id AND organization_id = :org
            """
        ),
        {
            "vn": new_vendor_name,
            "vp": new_vendor_phone,
            "sent": json.dumps(new_sent_payload),
            "tsent": new_total_sent,
            "id": batch_id,
            "org": org_id,
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=batch["property_id"],
        action="housekeeping.laundry_batch_updated",
        entity_ref=f"laundry_batch:{batch['batch_code']}",
        ip_address=_client_ip(request),
        metadata={"vendor": new_vendor_name, "totalSentQty": new_total_sent},
    )
    await session.commit()
    return {
        "id": batch_id,
        "batchCode": batch["batch_code"],
        "vendorName": new_vendor_name,
        "vendorPhone": new_vendor_phone,
        "totalSentQty": new_total_sent,
        "itemsSent": new_sent_payload,
        "status": batch["status"],
    }


@router.post("/api/v1/housekeeping/laundry-batches/{batch_id}/receive")
async def receive_laundry_batch(
    batch_id: str,
    body: ReceiveLaundryBatchRequest,
    request: Request,
    ctx: TenantContext = Depends(require_linen_access),
    session: AsyncSession = Depends(get_db_session),
):
    """Count returned linen pieces, automatically detect missing/shortage discrepancies, and update clean stock."""
    await ensure_phase11cd_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)

    batch = (
        await session.execute(
            text("SELECT * FROM ops.laundry_batches WHERE id = :bid AND organization_id = :org"),
            {"bid": batch_id, "org": org_id},
        )
    ).mappings().first()
    if not batch:
        raise HTTPException(status_code=404, detail="Laundry batch not found.")

    sent_map = {str(x["linenItemId"]): int(x["qty"]) for x in (batch["items_sent"] or [])}
    ret_payload = []
    total_returned = 0
    discrepancy = 0

    for line in body.itemsReturned:
        sent_q = sent_map.get(line.linenItemId, 0)
        missing = max(0, sent_q - line.returnedQty)
        discrepancy += missing
        total_returned += line.returnedQty
        ret_payload.append(
            {
                "linenItemId": line.linenItemId,
                "itemName": line.itemName,
                "sentQty": sent_q,
                "returnedQty": line.returnedQty,
                "missingQty": missing,
            }
        )
        await session.execute(
            text(
                """
                UPDATE ops.linen_items
                SET at_laundry = GREATEST(0, at_laundry - :sq),
                    in_house_clean = in_house_clean + :rq,
                    damaged_lost = damaged_lost + :mq,
                    updated_at = NOW()
                WHERE id = :lid AND organization_id = :org
                """
            ),
            {"sq": sent_q, "rq": line.returnedQty, "mq": missing, "lid": line.linenItemId, "org": org_id},
        )

    new_status = "partial_return" if discrepancy > 0 else "returned"
    final_cost = round(body.laundryCost, 2) if body.laundryCost is not None else float(batch["laundry_cost"] or 0)

    await session.execute(
        text(
            """
            UPDATE ops.laundry_batches
            SET status = :st,
                items_returned = CAST(:ret AS jsonb),
                total_returned_qty = :tret,
                discrepancy_count = :disc,
                laundry_cost = :cost,
                notes = CASE WHEN :notes <> '' THEN :notes ELSE notes END,
                received_by = :rby,
                received_at = NOW(),
                updated_at = NOW()
            WHERE id = :bid AND organization_id = :org
            """
        ),
        {
            "st": new_status,
            "ret": json.dumps(ret_payload),
            "tret": total_returned,
            "disc": discrepancy,
            "cost": final_cost,
            "notes": body.notes.strip(),
            "rby": ctx.email,
            "bid": batch_id,
            "org": org_id,
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=batch["property_id"],
        action="housekeeping.laundry_batch_received",
        entity_ref=f"laundry_batch:{batch['batch_code']}",
        ip_address=_client_ip(request),
        metadata={"returnedQty": total_returned, "discrepancyCount": discrepancy, "status": new_status},
    )
    await session.commit()
    return {
        "id": batch_id,
        "batchCode": batch["batch_code"],
        "status": new_status,
        "totalReturnedQty": total_returned,
        "discrepancyCount": discrepancy,
    }
