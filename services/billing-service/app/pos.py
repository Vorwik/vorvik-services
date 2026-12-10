"""Phase 12B Router (hosted in billing-service): Restaurant & Bar POS, KOT Display & Recipe Stock Auto-Deduction."""

from __future__ import annotations

import json
import re
from datetime import date, datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.database import get_db_session, set_tenant_rls_context
from vorvik_shared.phase10_schema import ensure_phase10_schema
from vorvik_shared.phase12b_schema import ensure_phase12b_schema
from vorvik_shared.security import TenantContext, require_permission

router = APIRouter(tags=["kitchen-pos"])


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    return forwarded or (request.client.host if request.client else "unknown")


def _money(val: Any) -> Decimal:
    return Decimal(str(val or 0)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def _extract_price(unit_price: Any, price_label: str) -> float:
    up = float(unit_price or 0)
    if price_label:
        m = re.search(r"(\d+(?:\.\d{1,2})?)", price_label)
        if m and up == 15.0:
            parsed = float(m.group(1))
            if parsed > 0:
                return parsed
    return up if up > 0 else 15.0


async def _resolve_prop(session: AsyncSession, ctx: TenantContext, property_id: str | None) -> dict[str, Any]:
    cand = property_id or ctx.active_property_id
    if cand:
        row = (
            await session.execute(
                text(
                    "SELECT id, name, currency_code, tax_mode, tax_rate_pct, service_charge_pct "
                    "FROM prop.properties WHERE organization_id = :org AND (CAST(id AS text) = :cand OR slug = :cand)"
                ),
                {"org": str(ctx.organization_id), "cand": cand},
            )
        ).mappings().first()
        if row:
            return dict(row)
    row = (
        await session.execute(
            text(
                "SELECT id, name, currency_code, tax_mode, tax_rate_pct, service_charge_pct "
                "FROM prop.properties WHERE organization_id = :org ORDER BY created_at ASC LIMIT 1"
            ),
            {"org": str(ctx.organization_id)},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="No property found")
    return dict(row)


class PosDishCreateRequest(BaseModel):
    propertyId: str | None = None
    name: str = Field(min_length=2, max_length=180)
    mealSession: str = Field(default="dinner", max_length=24)
    category: str = Field(default="Main", max_length=80)
    unitPrice: float = Field(gt=0, default=18.0)


class PosOrderLineInput(BaseModel):
    dishId: str | None = None
    dishName: str = Field(min_length=1, max_length=180)
    qty: int = Field(ge=1, le=99, default=1)
    unitPrice: float = Field(ge=0)
    notes: str = Field(default="", max_length=200)


class CreatePosOrderRequest(BaseModel):
    propertyId: str | None = None
    tableLabel: str = Field(default="Table 1", min_length=1, max_length=48)
    guestName: str = Field(default="", max_length=160)
    roomNumber: str = Field(default="", max_length=32)
    notes: str = Field(default="", max_length=300)
    items: list[PosOrderLineInput] = Field(min_length=1)


class UpdateKotStatusRequest(BaseModel):
    status: str = Field(pattern="^(open|preparing|ready|served|voided)$")


class ChargeRoomRequest(BaseModel):
    reservationCode: str = Field(min_length=2, max_length=40)


class SettlePosOrderRequest(BaseModel):
    paymentMethod: str = Field(default="Cash", pattern="^(Cash|Card POS|Bank Transfer)$")


class UpsertRecipeRequest(BaseModel):
    propertyId: str | None = None
    dishId: str
    inventoryItemId: str
    qtyPerServing: float = Field(gt=0)
    unit: str = Field(default="kg", max_length=24)


@router.get("/api/v1/kitchen/pos/menu")
async def list_pos_menu(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("billing:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase10_schema(session)
    await ensure_phase12b_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_prop(session, ctx, property_id)
    prop_id = str(prop["id"])

    rows = (
        await session.execute(
            text(
                """
                SELECT d.id, d.name, d.meal_session, d.category, d.price_label, d.unit_price,
                       (SELECT COUNT(*) FROM kit.dish_recipes r WHERE r.dish_id = d.id) AS recipe_count
                FROM rep.dining_dishes d
                WHERE d.organization_id = :org AND d.property_id = :pid AND d.is_active = TRUE
                ORDER BY d.category ASC, d.name ASC
                """
            ),
            {"org": str(ctx.organization_id), "pid": prop_id},
        )
    ).mappings().all()

    return {
        "currency": prop["currency_code"] or "USD",
        "taxMode": prop["tax_mode"] or "exclusive",
        "taxRatePct": float(prop["tax_rate_pct"] or 0),
        "serviceChargePct": float(prop["service_charge_pct"] or 0),
        "items": [
            {
                "id": str(r["id"]),
                "name": r["name"],
                "mealSession": r["meal_session"],
                "category": r["category"],
                "unitPrice": _extract_price(r["unit_price"], r["price_label"] or ""),
                "recipeCount": int(r["recipe_count"] or 0),
            }
            for r in rows
        ],
    }


@router.post("/api/v1/kitchen/pos/menu", status_code=status.HTTP_201_CREATED)
async def create_pos_dish(
    body: PosDishCreateRequest,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase10_schema(session)
    await ensure_phase12b_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_prop(session, ctx, body.propertyId)
    prop_id = str(prop["id"])
    curr = prop["currency_code"] or "USD"
    dish_id = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO rep.dining_dishes (
                id, organization_id, property_id, name, meal_session, category, price_label, unit_price
            )
            VALUES (:id, :org, :pid, :nm, :ms, :cat, :pl, :up)
            """
        ),
        {
            "id": dish_id,
            "org": str(ctx.organization_id),
            "pid": prop_id,
            "nm": body.name.strip(),
            "ms": body.mealSession.strip().lower(),
            "cat": body.category.strip(),
            "pl": f"{curr} {body.unitPrice:.2f}",
            "up": round(body.unitPrice, 2),
        },
    )
    await session.commit()
    return {
        "id": dish_id,
        "name": body.name.strip(),
        "mealSession": body.mealSession.strip().lower(),
        "category": body.category.strip(),
        "unitPrice": round(body.unitPrice, 2),
        "recipeCount": 0,
    }


@router.get("/api/v1/kitchen/pos/in-house")
async def list_in_house_rooms_for_pos(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("billing:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_prop(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT r.code AS reservation_code, r.room_number, r.guest_name,
                       f.code AS folio_code, f.balance_amount
                FROM res.reservations r
                LEFT JOIN bil.folios f
                  ON f.organization_id = r.organization_id AND f.reservation_id = r.code
                WHERE r.organization_id = :org AND r.property_id = :pid
                  AND r.booking_status = 'Checked In'
                ORDER BY r.room_number ASC
                """
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()
    return [
        {
            "reservationCode": r["reservation_code"],
            "roomNumber": r["room_number"],
            "guestName": r["guest_name"],
            "folioCode": r["folio_code"] or "",
            "folioBalance": float(r["balance_amount"] or 0),
        }
        for r in rows
    ]


@router.get("/api/v1/kitchen/pos/orders")
async def list_pos_orders(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("billing:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12b_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_prop(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT id, order_code, table_label, guest_name, room_number, reservation_code,
                       folio_code, status, payment_method, currency, subtotal, service_charge,
                       tax_amount, total_amount, items, stock_deducted, notes, created_by, created_at
                FROM kit.pos_orders
                WHERE organization_id = :org AND property_id = :pid
                ORDER BY created_at DESC
                LIMIT 100
                """
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()

    return [
        {
            "id": str(r["id"]),
            "orderCode": r["order_code"],
            "tableLabel": r["table_label"],
            "guestName": r["guest_name"],
            "roomNumber": r["room_number"],
            "reservationCode": r["reservation_code"],
            "folioCode": r["folio_code"],
            "status": r["status"],
            "paymentMethod": r["payment_method"],
            "currency": r["currency"],
            "subtotal": float(r["subtotal"] or 0),
            "serviceCharge": float(r["service_charge"] or 0),
            "taxAmount": float(r["tax_amount"] or 0),
            "totalAmount": float(r["total_amount"] or 0),
            "items": list(r["items"] or []),
            "stockDeducted": bool(r["stock_deducted"]),
            "notes": r["notes"] or "",
            "createdBy": r["created_by"] or "",
            "createdAt": r["created_at"].isoformat() if r["created_at"] else "",
        }
        for r in rows
    ]


@router.post("/api/v1/kitchen/pos/orders", status_code=status.HTTP_201_CREATED)
async def create_pos_order(
    body: CreatePosOrderRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase10_schema(session)
    await ensure_phase12b_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    prop = await _resolve_prop(session, ctx, body.propertyId)
    prop_id = str(prop["id"])

    normalized_items = []
    subtotal = Decimal("0.00")
    for line in body.items:
        lt = _money(Decimal(line.qty) * Decimal(str(line.unitPrice)))
        subtotal += lt
        normalized_items.append(
            {
                "dishId": line.dishId,
                "dishName": line.dishName.strip(),
                "qty": line.qty,
                "unitPrice": float(_money(line.unitPrice)),
                "lineTotal": float(lt),
                "notes": line.notes.strip(),
            }
        )

    svc_pct = Decimal(str(prop["service_charge_pct"] or 0))
    tax_pct = Decimal(str(prop["tax_rate_pct"] or 0))
    if (prop["tax_mode"] or "exclusive") == "inclusive":
        svc_amt = Decimal("0.00")
        div = Decimal("1") + tax_pct / Decimal("100")
        net = _money(subtotal / div) if tax_pct > 0 else subtotal
        tax_amt = _money(subtotal - net)
        total_amt = _money(subtotal)
    else:
        svc_amt = _money(subtotal * svc_pct / Decimal("100"))
        tax_amt = _money((subtotal + svc_amt) * tax_pct / Decimal("100"))
        total_amt = _money(subtotal + svc_amt + tax_amt)

    seq = (await session.execute(text("SELECT nextval('kit.pos_order_seq')"))).scalar()
    order_code = f"POS-{seq}"
    order_id = str(uuid4())
    curr = (prop["currency_code"] or "USD")[:3]

    # Auto-deduct linked recipe ingredients from Kitchen Inventory
    deductions: list[dict[str, Any]] = []
    for line in normalized_items:
        if not line["dishId"]:
            continue
        rec_rows = (
            await session.execute(
                text(
                    """
                    SELECT r.inventory_item_id, r.qty_per_serving, r.unit,
                           i.ingredient_name, i.last_unit_cost
                    FROM kit.dish_recipes r
                    JOIN kit.inventory_items i ON i.id = r.inventory_item_id
                    WHERE r.organization_id = :org AND r.property_id = :pid AND r.dish_id = :did
                    """
                ),
                {"org": org_id, "pid": prop_id, "did": line["dishId"]},
            )
        ).mappings().all()
        for rr in rec_rows:
            used_qty = round(float(rr["qty_per_serving"]) * int(line["qty"]), 3)
            est_cost = round(used_qty * float(rr["last_unit_cost"] or 0), 2)
            await session.execute(
                text(
                    """
                    UPDATE kit.inventory_items
                    SET current_stock = GREATEST(0, current_stock - :qty), updated_at = NOW()
                    WHERE id = :iid AND organization_id = :org
                    """
                ),
                {"qty": used_qty, "iid": str(rr["inventory_item_id"]), "org": org_id},
            )
            await session.execute(
                text(
                    """
                    INSERT INTO kit.stock_logs (
                        organization_id, property_id, inventory_item_id, ingredient_name,
                        log_type, quantity_delta, unit, estimated_cost, reason, logged_by
                    )
                    VALUES (:org, :pid, :iid, :nm, 'usage', :delta, :unit, :cost, :rsn, :by)
                    """
                ),
                {
                    "org": org_id,
                    "pid": prop_id,
                    "iid": str(rr["inventory_item_id"]),
                    "nm": rr["ingredient_name"],
                    "delta": -used_qty,
                    "unit": rr["unit"],
                    "cost": est_cost,
                    "rsn": f"Auto-deducted for {order_code} ({line['dishName']} x{line['qty']})",
                    "by": ctx.email,
                },
            )
            deductions.append(
                {
                    "ingredientName": rr["ingredient_name"],
                    "deductedQty": used_qty,
                    "unit": rr["unit"],
                }
            )

    await session.execute(
        text(
            """
            INSERT INTO kit.pos_orders (
                id, organization_id, property_id, order_code, table_label, guest_name,
                room_number, status, currency, subtotal, service_charge, tax_amount,
                total_amount, items, stock_deducted, notes, created_by
            )
            VALUES (
                :id, :org, :pid, :code, :tbl, :gn,
                :rn, 'open', :cur, :sub, :svc, :tax,
                :tot, CAST(:items AS jsonb), :sded, :notes, :cby
            )
            """
        ),
        {
            "id": order_id,
            "org": org_id,
            "pid": prop_id,
            "code": order_code,
            "tbl": body.tableLabel.strip(),
            "gn": body.guestName.strip(),
            "rn": body.roomNumber.strip(),
            "cur": curr,
            "sub": subtotal,
            "svc": svc_amt,
            "tax": tax_amt,
            "tot": total_amt,
            "items": json.dumps(normalized_items),
            "sded": bool(deductions),
            "notes": body.notes.strip(),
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
        action="pos.order_created",
        entity_ref=order_code,
        metadata={"table": body.tableLabel, "totalAmount": float(total_amt), "stockDeductions": len(deductions)},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {
        "id": order_id,
        "orderCode": order_code,
        "status": "open",
        "currency": curr,
        "subtotal": float(subtotal),
        "serviceCharge": float(svc_amt),
        "taxAmount": float(tax_amt),
        "totalAmount": float(total_amt),
        "stockDeducted": bool(deductions),
        "stockDeductions": deductions,
    }


@router.patch("/api/v1/kitchen/pos/orders/{order_id}/status")
async def update_kot_status(
    order_id: str,
    body: UpdateKotStatusRequest,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12b_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text(
                """
                UPDATE kit.pos_orders
                SET status = :st, updated_at = NOW()
                WHERE organization_id = :org AND (CAST(id AS text) = :oid OR order_code = :oid)
                  AND status NOT IN ('billed', 'settled', 'voided')
                RETURNING id, order_code, status
                """
            ),
            {"st": body.status, "org": str(ctx.organization_id), "oid": order_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Active POS/KOT order not found")
    await session.commit()
    return {"id": str(row["id"]), "orderCode": row["order_code"], "status": row["status"]}


@router.post("/api/v1/kitchen/pos/orders/{order_id}/charge-room")
async def charge_pos_order_to_room(
    order_id: str,
    body: ChargeRoomRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Post a POS check directly onto an In-House guest's Folio Window 1 ('fnb') and recompute folio balances."""
    await ensure_phase12b_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)

    order = (
        await session.execute(
            text(
                """
                SELECT id, property_id, order_code, table_label, status, currency,
                       tax_amount, total_amount, items
                FROM kit.pos_orders
                WHERE organization_id = :org AND (CAST(id AS text) = :oid OR order_code = :oid)
                FOR UPDATE
                """
            ),
            {"org": org_id, "oid": order_id},
        )
    ).mappings().first()
    if not order:
        raise HTTPException(status_code=404, detail="POS order not found")
    if order["status"] in ("billed", "settled", "voided"):
        raise HTTPException(status_code=409, detail=f"POS order is already {order['status']}")

    folio = (
        await session.execute(
            text(
                """
                SELECT f.id, f.code, f.reservation_id, r.room_number, r.guest_name
                FROM bil.folios f
                JOIN res.reservations r
                  ON r.organization_id = f.organization_id AND r.code = f.reservation_id
                WHERE f.organization_id = :org
                  AND (f.reservation_id = :rc OR r.room_number = :rc)
                  AND r.booking_status = 'Checked In'
                ORDER BY f.created_at DESC
                LIMIT 1
                FOR UPDATE OF f
                """
            ),
            {"org": org_id, "rc": body.reservationCode.strip()},
        )
    ).mappings().first()
    if not folio:
        raise HTTPException(status_code=404, detail="Checked-in guest folio not found for this reservation/room")

    item_summary = ", ".join(f"{it.get('dishName')} x{it.get('qty')}" for it in (order["items"] or [])[:3])
    if len(order["items"] or []) > 3:
        item_summary += "..."
    label = f"POS {order['order_code']} ({order['table_label']}): {item_summary}"[:240]
    folio_item_id = str(uuid4())
    tot = _money(order["total_amount"])
    tax = _money(order["tax_amount"])

    await session.execute(
        text(
            """
            INSERT INTO bil.folio_items (
                id, organization_id, folio_id, label, amount, currency,
                is_credit, window_no, category, charge_date, tax_amount, posted_by
            )
            VALUES (
                :id, :org, :fid, :lbl, :amt, :cur,
                FALSE, 1, 'fnb', :cd, :tax, :by
            )
            """
        ),
        {
            "id": folio_item_id,
            "org": org_id,
            "fid": str(folio["id"]),
            "lbl": label,
            "amt": tot,
            "cur": (order["currency"] or "USD")[:3],
            "cd": date.today(),
            "tax": tax,
            "by": ctx.email,
        },
    )

    # Recompute folio totals accurately
    sum_row = (
        await session.execute(
            text(
                """
                SELECT
                    COALESCE(SUM(CASE WHEN NOT is_credit AND amount >= 0 THEN amount ELSE 0 END), 0) AS charges,
                    COALESCE(SUM(CASE WHEN is_credit OR amount < 0 THEN ABS(amount) ELSE 0 END), 0) AS credits
                FROM bil.folio_items
                WHERE organization_id = :org AND folio_id = :fid AND is_voided = FALSE
                """
            ),
            {"org": org_id, "fid": str(folio["id"])},
        )
    ).mappings().first()
    new_tot = _money(sum_row["charges"])
    new_cred = _money(sum_row["credits"])
    new_bal = _money(max(Decimal("0.00"), new_tot - new_cred))
    new_st = "Settled" if new_bal == Decimal("0.00") and new_tot > 0 else ("Partial" if new_cred > 0 else "Open")
    pay_st = "Paid" if new_st == "Settled" else ("Deposit" if new_cred > 0 else "Pending")

    await session.execute(
        text("UPDATE bil.folios SET total_amount = :t, balance_amount = :b, status = :s WHERE id = :fid"),
        {"t": new_tot, "b": new_bal, "s": new_st, "fid": str(folio["id"])},
    )
    await session.execute(
        text("UPDATE ops.front_desk_items SET balance = :b WHERE organization_id = :org AND code = :rc"),
        {"b": new_bal, "org": org_id, "rc": folio["reservation_id"]},
    )
    await session.execute(
        text("UPDATE res.reservations SET payment_status = :pst WHERE organization_id = :org AND code = :rc"),
        {"pst": pay_st, "org": org_id, "rc": folio["reservation_id"]},
    )

    await session.execute(
        text(
            """
            UPDATE kit.pos_orders
            SET status = 'billed', payment_method = 'Room Charge',
                room_number = :rn, guest_name = :gn,
                reservation_code = :rc, folio_code = :fc, updated_at = NOW()
            WHERE id = :oid
            """
        ),
        {
            "rn": folio["room_number"],
            "gn": folio["guest_name"],
            "rc": folio["reservation_id"],
            "fc": folio["code"],
            "oid": str(order["id"]),
        },
    )

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(order["property_id"]),
        action="pos.charged_to_room",
        entity_ref=f"{order['order_code']}->{folio['code']}",
        metadata={"folioCode": folio["code"], "roomNumber": folio["room_number"], "amount": float(tot)},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {
        "orderCode": order["order_code"],
        "status": "billed",
        "folioCode": folio["code"],
        "roomNumber": folio["room_number"],
        "chargedAmount": float(tot),
        "newFolioBalance": float(new_bal),
    }


@router.post("/api/v1/kitchen/pos/orders/{order_id}/settle")
async def settle_pos_order_direct(
    order_id: str,
    body: SettlePosOrderRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12b_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text(
                """
                UPDATE kit.pos_orders
                SET status = 'settled', payment_method = :pm, updated_at = NOW()
                WHERE organization_id = :org AND (CAST(id AS text) = :oid OR order_code = :oid)
                  AND status NOT IN ('billed', 'settled', 'voided')
                RETURNING id, property_id, order_code, total_amount
                """
            ),
            {"pm": body.paymentMethod, "org": str(ctx.organization_id), "oid": order_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Unsettled POS order not found")

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(row["property_id"]),
        action="pos.settled_direct",
        entity_ref=row["order_code"],
        metadata={"paymentMethod": body.paymentMethod, "amount": float(row["total_amount"])},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {
        "orderCode": row["order_code"],
        "status": "settled",
        "paymentMethod": body.paymentMethod,
        "amount": float(row["total_amount"]),
    }


@router.get("/api/v1/kitchen/recipes")
async def list_dish_recipes(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("billing:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase10_schema(session)
    await ensure_phase12b_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_prop(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT r.id, r.dish_id, d.name AS dish_name,
                       r.inventory_item_id, i.ingredient_name,
                       r.qty_per_serving, r.unit, i.current_stock
                FROM kit.dish_recipes r
                JOIN rep.dining_dishes d ON d.id = r.dish_id
                JOIN kit.inventory_items i ON i.id = r.inventory_item_id
                WHERE r.organization_id = :org AND r.property_id = :pid
                ORDER BY d.name ASC, i.ingredient_name ASC
                """
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "dishId": str(r["dish_id"]),
            "dishName": r["dish_name"],
            "inventoryItemId": str(r["inventory_item_id"]),
            "ingredientName": r["ingredient_name"],
            "qtyPerServing": float(r["qty_per_serving"]),
            "unit": r["unit"],
            "currentStock": float(r["current_stock"] or 0),
        }
        for r in rows
    ]


@router.post("/api/v1/kitchen/recipes", status_code=status.HTTP_201_CREATED)
async def upsert_dish_recipe(
    body: UpsertRecipeRequest,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase10_schema(session)
    await ensure_phase12b_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_prop(session, ctx, body.propertyId)
    prop_id = str(prop["id"])
    rid = str(uuid4())
    row = (
        await session.execute(
            text(
                """
                INSERT INTO kit.dish_recipes (
                    id, organization_id, property_id, dish_id, inventory_item_id, qty_per_serving, unit
                )
                VALUES (:id, :org, :pid, :did, :iid, :qty, :unit)
                ON CONFLICT (property_id, dish_id, inventory_item_id) DO UPDATE SET
                    qty_per_serving = EXCLUDED.qty_per_serving,
                    unit = EXCLUDED.unit
                RETURNING id
                """
            ),
            {
                "id": rid,
                "org": str(ctx.organization_id),
                "pid": prop_id,
                "did": body.dishId,
                "iid": body.inventoryItemId,
                "qty": round(body.qtyPerServing, 3),
                "unit": body.unit.strip(),
            },
        )
    ).mappings().first()
    await session.commit()
    return {"id": str(row["id"]), "dishId": body.dishId, "inventoryItemId": body.inventoryItemId, "qtyPerServing": body.qtyPerServing}


@router.delete("/api/v1/kitchen/recipes/{recipe_id}")
async def delete_dish_recipe(
    recipe_id: str,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12b_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    res = await session.execute(
        text("DELETE FROM kit.dish_recipes WHERE organization_id = :org AND id = :id"),
        {"org": str(ctx.organization_id), "id": recipe_id},
    )
    if (res.rowcount or 0) == 0:
        raise HTTPException(status_code=404, detail="Recipe link not found")
    await session.commit()
    return {"status": "deleted", "id": recipe_id}
