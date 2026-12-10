"""Phase 10 Router (hosted in billing-service): AI Kitchen Management, Supplier Bill Scanner & Stock Watchdog."""

from __future__ import annotations

import secrets
from datetime import date, datetime, timedelta, timezone
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.database import get_db_session, set_tenant_rls_context
from vorvik_shared.entitlements import require_feature
from vorvik_shared.phase7_schema import ensure_phase7_schema
from vorvik_shared.phase10_schema import ensure_phase10_schema
from vorvik_shared.security import TenantContext, require_permission
from vorvik_shared.vision_ai import extract_supplier_bill

router = APIRouter(tags=["kitchen-ai"])


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    return forwarded or (request.client.host if request.client else "unknown")


class ScanBillRequest(BaseModel):
    imageBase64: str | None = None
    mimeType: str = Field(default="image/jpeg", max_length=64)
    rawText: str = Field(default="", max_length=12000)


class BillLineItemInput(BaseModel):
    ingredientName: str = Field(min_length=1, max_length=160)
    quantity: float = Field(gt=0)
    unit: str = Field(default="kg", max_length=24)
    unitPrice: float = Field(ge=0)
    lineTotal: float = Field(ge=0)
    confidence: float = Field(default=1.0, ge=0.0, le=1.0)
    needsVerify: bool = False


class CreateKitchenBillRequest(BaseModel):
    propertyId: str | None = None
    supplierName: str = Field(min_length=2, max_length=160)
    invoiceNumber: str = Field(default="", max_length=80)
    invoiceDate: str = Field(default_factory=lambda: date.today().isoformat())
    category: str = Field(default="Kitchen & F&B Supplies", max_length=64)
    subtotal: float = Field(ge=0)
    taxAmount: float = Field(default=0.0, ge=0)
    grandTotal: float = Field(ge=0)
    entryMode: str = Field(default="ai_scan", max_length=16)
    aiProvider: str = Field(default="manual", max_length=32)
    aiConfidence: float = Field(default=1.0, ge=0.0, le=1.0)
    postToStock: bool = True
    postToPnl: bool = True
    notes: str = Field(default="", max_length=1000)
    items: list[BillLineItemInput] = Field(default_factory=list)


class InventoryUpsertRequest(BaseModel):
    propertyId: str | None = None
    ingredientName: str = Field(min_length=1, max_length=160)
    category: str = Field(default="Produce & Vegetables", max_length=64)
    unit: str = Field(default="kg", max_length=24)
    currentStock: float = Field(ge=0)
    minParLevel: float = Field(ge=0, default=5.0)
    lastUnitCost: float = Field(ge=0, default=0.0)


class StockLogCreateRequest(BaseModel):
    inventoryItemId: str
    logType: str = Field(pattern="^(usage|waste|purchase)$")
    quantity: float = Field(gt=0)
    reason: str = Field(default="", max_length=240)


async def _resolve_org_property(
    session: AsyncSession, org_id: str, property_id: str | None
) -> dict[str, Any]:
    if property_id:
        row = (
            await session.execute(
                text("SELECT id, name, slug, currency_code FROM prop.properties WHERE organization_id = :org AND id = :pid"),
                {"org": org_id, "pid": property_id},
            )
        ).mappings().first()
    else:
        row = (
            await session.execute(
                text("SELECT id, name, slug, currency_code FROM prop.properties WHERE organization_id = :org ORDER BY created_at ASC LIMIT 1"),
                {"org": org_id},
            )
        ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Property not found.")
    return dict(row)


@router.post("/api/v1/kitchen/bills/scan")
async def scan_kitchen_bill(
    body: ScanBillRequest,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """AI-first supplier bill scanner (photo/PDF/text -> structured line items for verification)."""
    await ensure_phase10_schema(session)
    await require_feature(session, str(ctx.organization_id), "kitchen_ai")
    if not body.imageBase64 and not body.rawText.strip():
        raise HTTPException(status_code=400, detail="Upload a supplier bill photo/PDF or provide receipt text.")
    return await extract_supplier_bill(
        image_base64=body.imageBase64,
        mime_type=body.mimeType,
        raw_text=body.rawText,
    )


@router.post("/api/v1/kitchen/bills", status_code=status.HTTP_201_CREATED)
async def create_kitchen_bill(
    body: CreateKitchenBillRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Save verified AI-scanned or manual kitchen supplier bill, auto-update Stock & Live P&L."""
    await ensure_phase7_schema(session)
    await ensure_phase10_schema(session)
    await require_feature(session, str(ctx.organization_id), "kitchen_ai")
    await set_tenant_rls_context(session, ctx.organization_id)

    org_id = str(ctx.organization_id)
    prop = await _resolve_org_property(session, org_id, body.propertyId)
    prop_id = str(prop["id"])
    currency = str(prop["currency_code"] or "USD")

    try:
        inv_date = date.fromisoformat(body.invoiceDate[:10])
    except ValueError:
        inv_date = date.today()

    bill_id = str(uuid4())
    linked_expense_id: str | None = None

    # 1. Optionally auto-post into bil.expenses so /expenses Live P&L updates with zero double entry
    if body.postToPnl and body.grandTotal > 0:
        linked_expense_id = str(uuid4())
        exp_code = f"KIT-{secrets.token_hex(3).upper()}"
        desc_items = ", ".join(i.ingredientName for i in body.items[:4])
        desc = f"Kitchen Supplier Bill ({body.supplierName})" + (f": {desc_items}" if desc_items else "")
        await session.execute(
            text(
                """
                INSERT INTO bil.expenses (
                    id, organization_id, property_id, code, category, vendor,
                    description, bill_month, bill_date, amount, currency,
                    status, reference_no
                )
                VALUES (
                    :id, :org, :pid, :code, 'Kitchen & F&B', :vendor,
                    :desc, :bmonth, :bdate, :amt, :curr,
                    'Paid', :ref
                )
                """
            ),
            {
                "id": linked_expense_id,
                "org": org_id,
                "pid": prop_id,
                "code": exp_code,
                "vendor": body.supplierName.strip(),
                "desc": desc[:500],
                "bmonth": inv_date.strftime("%Y-%m"),
                "bdate": inv_date,
                "amt": round(body.grandTotal, 2),
                "curr": currency,
                "ref": body.invoiceNumber.strip() or exp_code,
            },
        )

    # 2. Save kit.purchase_bills
    await session.execute(
        text(
            """
            INSERT INTO kit.purchase_bills (
                id, organization_id, property_id, supplier_name, invoice_number,
                invoice_date, category, currency, subtotal, tax_amount, grand_total,
                entry_mode, ai_provider, ai_confidence, posted_to_stock, posted_to_pnl,
                linked_expense_id, notes, created_by
            )
            VALUES (
                :id, :org, :pid, :sup, :inv,
                :idate, :cat, :curr, :sub, :tax, :grand,
                :mode, :prov, :conf, :pstock, :ppnl,
                :expid, :notes, :cby
            )
            """
        ),
        {
            "id": bill_id,
            "org": org_id,
            "pid": prop_id,
            "sup": body.supplierName.strip(),
            "inv": body.invoiceNumber.strip(),
            "idate": inv_date,
            "cat": body.category.strip() or "Kitchen & F&B Supplies",
            "curr": currency,
            "sub": round(body.subtotal, 2),
            "tax": round(body.taxAmount, 2),
            "grand": round(body.grandTotal, 2),
            "mode": body.entryMode,
            "prov": body.aiProvider,
            "conf": body.aiConfidence,
            "pstock": body.postToStock,
            "ppnl": body.postToPnl,
            "expid": linked_expense_id,
            "notes": body.notes.strip(),
            "cby": ctx.email,
        },
    )

    # 3. Save line items + optionally auto-update Kitchen Stock & Price Spike Watchdog
    price_spikes: list[dict[str, Any]] = []
    for item in body.items:
        await session.execute(
            text(
                """
                INSERT INTO kit.purchase_items (
                    id, organization_id, property_id, bill_id, ingredient_name,
                    quantity, unit, unit_price, line_total, confidence, needs_verify
                )
                VALUES (
                    :id, :org, :pid, :bid, :name,
                    :qty, :unit, :uprice, :ltot, :conf, :nv
                )
                """
            ),
            {
                "id": str(uuid4()),
                "org": org_id,
                "pid": prop_id,
                "bid": bill_id,
                "name": item.ingredientName.strip(),
                "qty": item.quantity,
                "unit": item.unit.strip() or "kg",
                "uprice": round(item.unitPrice, 2),
                "ltot": round(item.lineTotal, 2),
                "conf": item.confidence,
                "nv": item.needsVerify,
            },
        )

        if body.postToStock:
            existing = (
                await session.execute(
                    text(
                        """
                        SELECT id, current_stock, last_unit_cost
                        FROM kit.inventory_items
                        WHERE organization_id = :org AND property_id = :pid
                          AND LOWER(ingredient_name) = LOWER(:name)
                        """
                    ),
                    {"org": org_id, "pid": prop_id, "name": item.ingredientName.strip()},
                )
            ).mappings().first()

            if existing:
                inv_id = str(existing["id"])
                prev_cost = float(existing["last_unit_cost"] or 0)
                new_cost = round(item.unitPrice, 2)
                pct_change = (
                    round(((new_cost - prev_cost) / prev_cost) * 100, 2)
                    if prev_cost > 0 and new_cost > 0
                    else 0.0
                )
                await session.execute(
                    text(
                        """
                        UPDATE kit.inventory_items
                        SET current_stock = current_stock + :qty,
                            prev_unit_cost = last_unit_cost,
                            last_unit_cost = CASE WHEN :nc > 0 THEN :nc ELSE last_unit_cost END,
                            price_change_pct = :pct,
                            last_supplier = :sup,
                            updated_at = NOW()
                        WHERE id = :iid AND organization_id = :org
                        """
                    ),
                    {
                        "qty": item.quantity,
                        "nc": new_cost,
                        "pct": pct_change,
                        "sup": body.supplierName.strip(),
                        "iid": inv_id,
                        "org": org_id,
                    },
                )
                if pct_change >= 15.0:
                    price_spikes.append(
                        {
                            "ingredient": item.ingredientName.strip(),
                            "supplier": body.supplierName.strip(),
                            "prevUnitCost": prev_cost,
                            "newUnitCost": new_cost,
                            "priceChangePct": pct_change,
                        }
                    )
            else:
                inv_id = str(uuid4())
                await session.execute(
                    text(
                        """
                        INSERT INTO kit.inventory_items (
                            id, organization_id, property_id, ingredient_name, category,
                            unit, current_stock, min_par_level, last_unit_cost, last_supplier
                        )
                        VALUES (
                            :id, :org, :pid, :name, :cat,
                            :unit, :qty, 5.0, :cost, :sup
                        )
                        """
                    ),
                    {
                        "id": inv_id,
                        "org": org_id,
                        "pid": prop_id,
                        "name": item.ingredientName.strip(),
                        "cat": body.category.strip() or "Kitchen & F&B Supplies",
                        "unit": item.unit.strip() or "kg",
                        "qty": item.quantity,
                        "cost": round(item.unitPrice, 2),
                        "sup": body.supplierName.strip(),
                    },
                )

            await session.execute(
                text(
                    """
                    INSERT INTO kit.stock_logs (
                        id, organization_id, property_id, inventory_item_id,
                        ingredient_name, log_type, quantity_delta, unit,
                        estimated_cost, reason, logged_by
                    )
                    VALUES (
                        :id, :org, :pid, :iid,
                        :name, 'purchase', :qty, :unit,
                        :cost, :reason, :lby
                    )
                    """
                ),
                {
                    "id": str(uuid4()),
                    "org": org_id,
                    "pid": prop_id,
                    "iid": inv_id,
                    "name": item.ingredientName.strip(),
                    "qty": item.quantity,
                    "unit": item.unit.strip() or "kg",
                    "cost": round(item.lineTotal, 2),
                    "reason": f"Bill {body.invoiceNumber or bill_id[:8]} from {body.supplierName}",
                    "lby": ctx.email,
                },
            )

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop["id"],
        action="kitchen.bill_posted",
        entity_ref=f"kitchen_bill:{bill_id}",
        ip_address=_client_ip(request),
        metadata={
            "supplier": body.supplierName,
            "grandTotal": body.grandTotal,
            "itemsCount": len(body.items),
            "postedToPnl": bool(linked_expense_id),
            "priceSpikes": len(price_spikes),
        },
    )
    await session.commit()
    return {
        "id": bill_id,
        "supplierName": body.supplierName.strip(),
        "grandTotal": round(body.grandTotal, 2),
        "postedToStock": body.postToStock,
        "postedToPnl": bool(linked_expense_id),
        "linkedExpenseId": linked_expense_id,
        "priceSpikesDetected": price_spikes,
    }


@router.get("/api/v1/kitchen/bills")
async def list_kitchen_bills(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("billing:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase10_schema(session)
    await require_feature(session, str(ctx.organization_id), "kitchen_ai")
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_org_property(session, str(ctx.organization_id), property_id)

    rows = (
        await session.execute(
            text(
                """
                SELECT * FROM kit.purchase_bills
                WHERE organization_id = :org AND property_id = :pid
                ORDER BY invoice_date DESC, created_at DESC
                LIMIT 50
                """
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()

    return [
        {
            "id": str(r["id"]),
            "supplierName": r["supplier_name"],
            "invoiceNumber": r["invoice_number"],
            "invoiceDate": r["invoice_date"].isoformat() if r["invoice_date"] else None,
            "category": r["category"],
            "currency": r["currency"],
            "grandTotal": float(r["grand_total"]),
            "entryMode": r["entry_mode"],
            "aiProvider": r["ai_provider"],
            "aiConfidence": float(r["ai_confidence"]),
            "postedToStock": bool(r["posted_to_stock"]),
            "postedToPnl": bool(r["posted_to_pnl"]),
            "createdBy": r["created_by"],
            "createdAt": r["created_at"].isoformat() if r["created_at"] else None,
        }
        for r in rows
    ]


@router.get("/api/v1/kitchen/inventory")
async def list_kitchen_inventory(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("billing:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase10_schema(session)
    await require_feature(session, str(ctx.organization_id), "kitchen_ai")
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_org_property(session, str(ctx.organization_id), property_id)

    rows = (
        await session.execute(
            text(
                """
                SELECT * FROM kit.inventory_items
                WHERE organization_id = :org AND property_id = :pid
                ORDER BY (current_stock <= min_par_level) DESC, ingredient_name ASC
                """
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()

    out = []
    for r in rows:
        cur = float(r["current_stock"])
        par = float(r["min_par_level"])
        st = "critical" if cur <= par * 0.4 else ("low" if cur <= par else "healthy")
        out.append(
            {
                "id": str(r["id"]),
                "ingredientName": r["ingredient_name"],
                "category": r["category"],
                "unit": r["unit"],
                "currentStock": cur,
                "minParLevel": par,
                "lastUnitCost": float(r["last_unit_cost"]),
                "prevUnitCost": float(r["prev_unit_cost"]) if r["prev_unit_cost"] is not None else None,
                "priceChangePct": float(r["price_change_pct"]),
                "lastSupplier": r["last_supplier"],
                "status": st,
            }
        )
    return out


@router.post("/api/v1/kitchen/inventory", status_code=status.HTTP_201_CREATED)
async def upsert_kitchen_inventory(
    body: InventoryUpsertRequest,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase10_schema(session)
    await require_feature(session, str(ctx.organization_id), "kitchen_ai")
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_org_property(session, str(ctx.organization_id), body.propertyId)

    existing = (
        await session.execute(
            text(
                """
                SELECT id FROM kit.inventory_items
                WHERE organization_id = :org AND property_id = :pid AND LOWER(ingredient_name) = LOWER(:name)
                """
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"]), "name": body.ingredientName.strip()},
        )
    ).mappings().first()

    if existing:
        iid = str(existing["id"])
        await session.execute(
            text(
                """
                UPDATE kit.inventory_items
                SET category = :cat, unit = :unit, current_stock = :cs,
                    min_par_level = :par, last_unit_cost = :cost, updated_at = NOW()
                WHERE id = :id AND organization_id = :org
                """
            ),
            {
                "cat": body.category.strip(),
                "unit": body.unit.strip(),
                "cs": body.currentStock,
                "par": body.minParLevel,
                "cost": body.lastUnitCost,
                "id": iid,
                "org": str(ctx.organization_id),
            },
        )
    else:
        iid = str(uuid4())
        await session.execute(
            text(
                """
                INSERT INTO kit.inventory_items (
                    id, organization_id, property_id, ingredient_name, category,
                    unit, current_stock, min_par_level, last_unit_cost
                )
                VALUES (:id, :org, :pid, :name, :cat, :unit, :cs, :par, :cost)
                """
            ),
            {
                "id": iid,
                "org": str(ctx.organization_id),
                "pid": str(prop["id"]),
                "name": body.ingredientName.strip(),
                "cat": body.category.strip(),
                "unit": body.unit.strip(),
                "cs": body.currentStock,
                "par": body.minParLevel,
                "cost": body.lastUnitCost,
            },
        )
    await session.commit()
    return {"id": iid, "ingredientName": body.ingredientName.strip()}


@router.post("/api/v1/kitchen/stock-logs", status_code=status.HTTP_201_CREATED)
async def log_stock_usage_or_waste(
    body: StockLogCreateRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Log kitchen daily usage or food spoilage/waste (decrements stock & tracks waste cost)."""
    await ensure_phase10_schema(session)
    await require_feature(session, str(ctx.organization_id), "kitchen_ai")
    await set_tenant_rls_context(session, ctx.organization_id)

    item = (
        await session.execute(
            text(
                """
                SELECT id, property_id, ingredient_name, unit, current_stock, last_unit_cost
                FROM kit.inventory_items
                WHERE id = :iid AND organization_id = :org
                """
            ),
            {"iid": body.inventoryItemId, "org": str(ctx.organization_id)},
        )
    ).mappings().first()
    if not item:
        raise HTTPException(status_code=404, detail="Inventory item not found.")

    delta = body.quantity if body.logType == "purchase" else -body.quantity
    new_stock = max(0.0, float(item["current_stock"]) + delta)
    est_cost = round(body.quantity * float(item["last_unit_cost"] or 0), 2)

    await session.execute(
        text("UPDATE kit.inventory_items SET current_stock = :ns, updated_at = NOW() WHERE id = :iid AND organization_id = :org"),
        {"ns": new_stock, "iid": body.inventoryItemId, "org": str(ctx.organization_id)},
    )
    log_id = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO kit.stock_logs (
                id, organization_id, property_id, inventory_item_id,
                ingredient_name, log_type, quantity_delta, unit,
                estimated_cost, reason, logged_by
            )
            VALUES (:id, :org, :pid, :iid, :name, :lt, :qd, :unit, :cost, :reason, :lby)
            """
        ),
        {
            "id": log_id,
            "org": str(ctx.organization_id),
            "pid": str(item["property_id"]),
            "iid": body.inventoryItemId,
            "name": item["ingredient_name"],
            "lt": body.logType,
            "qd": delta,
            "unit": item["unit"],
            "cost": est_cost,
            "reason": body.reason.strip(),
            "lby": ctx.email,
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=item["property_id"],
        action=f"kitchen.stock_{body.logType}",
        entity_ref=f"inventory_item:{body.inventoryItemId}",
        ip_address=_client_ip(request),
        metadata={"ingredient": item["ingredient_name"], "quantity": body.quantity, "estimatedCost": est_cost},
    )
    await session.commit()
    return {
        "id": log_id,
        "ingredientName": item["ingredient_name"],
        "logType": body.logType,
        "newStock": round(new_stock, 3),
        "estimatedCost": est_cost,
    }


@router.get("/api/v1/kitchen/dashboard")
async def get_kitchen_dashboard(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("billing:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """Kitchen KPIs, Supplier Price Spike Watchdog, Waste Metrics & Menu-vs-Cost Intelligence."""
    await ensure_phase10_schema(session)
    await require_feature(session, str(ctx.organization_id), "kitchen_ai")
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_org_property(session, str(ctx.organization_id), property_id)
    org_id = str(ctx.organization_id)
    prop_id = str(prop["id"])

    since_30d = date.today() - timedelta(days=30)
    since_7d = datetime.now(timezone.utc) - timedelta(days=7)

    spend_row = (
        await session.execute(
            text(
                """
                SELECT COALESCE(SUM(grand_total), 0) AS spend_30d, COUNT(*) AS bills_count
                FROM kit.purchase_bills
                WHERE organization_id = :org AND property_id = :pid AND invoice_date >= :s30
                """
            ),
            {"org": org_id, "pid": prop_id, "s30": since_30d},
        )
    ).mappings().first()

    inv_row = (
        await session.execute(
            text(
                """
                SELECT
                    COUNT(*) AS total_items,
                    COUNT(*) FILTER (WHERE current_stock <= min_par_level) AS low_stock_cnt
                FROM kit.inventory_items
                WHERE organization_id = :org AND property_id = :pid
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().first()

    waste_row = (
        await session.execute(
            text(
                """
                SELECT
                    COALESCE(SUM(estimated_cost), 0) AS waste_cost_7d,
                    COALESCE(SUM(ABS(quantity_delta)), 0) AS waste_qty_7d
                FROM kit.stock_logs
                WHERE organization_id = :org AND property_id = :pid
                  AND log_type = 'waste' AND created_at >= :s7
                """
            ),
            {"org": org_id, "pid": prop_id, "s7": since_7d},
        )
    ).mappings().first()

    spike_rows = (
        await session.execute(
            text(
                """
                SELECT id, ingredient_name, last_supplier, prev_unit_cost, last_unit_cost, price_change_pct, unit
                FROM kit.inventory_items
                WHERE organization_id = :org AND property_id = :pid AND price_change_pct >= 15.0
                ORDER BY price_change_pct DESC
                LIMIT 8
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()

    return {
        "currency": str(prop["currency_code"] or "USD"),
        "kpis": {
            "kitchenSpend30d": round(float(spend_row["spend_30d"] or 0), 2),
            "billsCount30d": int(spend_row["bills_count"] or 0),
            "totalInventoryItems": int(inv_row["total_items"] or 0),
            "lowStockCount": int(inv_row["low_stock_cnt"] or 0),
            "wasteCost7d": round(float(waste_row["waste_cost_7d"] or 0), 2),
            "wasteQty7d": round(float(waste_row["waste_qty_7d"] or 0), 2),
            "priceSpikesCount": len(spike_rows),
        },
        "priceSpikes": [
            {
                "id": str(s["id"]),
                "ingredientName": s["ingredient_name"],
                "supplier": s["last_supplier"],
                "prevUnitCost": float(s["prev_unit_cost"] or 0),
                "lastUnitCost": float(s["last_unit_cost"] or 0),
                "priceChangePct": float(s["price_change_pct"] or 0),
                "unit": s["unit"],
            }
            for s in spike_rows
        ],
    }
