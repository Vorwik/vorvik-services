"""VORWIK F&B Phase 2 & 3 Router: Central Order Engine, KOT/BOT Station Routing, Amendments & Public QR Ordering."""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.database import get_db_session, set_tenant_rls_context
from vorvik_shared.fnb_domain import (
    compute_payment_status,
    convert_recipe_qty_to_stock_unit,
    derive_order_status_from_tickets,
    derive_ticket_status_from_items,
    determine_ticket_kind,
    q2,
    q4,
    resolve_station_for_menu_item,
    validate_ticket_transition,
)
from vorvik_shared.phase10_schema import ensure_phase10_schema
from vorvik_shared.phase28_fnb_schema import ensure_phase28_fnb_schema
from vorvik_shared.security import TenantContext, require_permission

from fnb_foundation import (
    client_ip,
    dispatch_fnb_expo_push,
    emit_fnb_event,
    load_full_menu_items,
    resolve_fnb_property,
)

router = APIRouter(tags=["fnb-orders-kot-bot"])


class OrderItemInput(BaseModel):
    menuItemId: str
    variantId: str | None = None
    modifierIds: list[str] = Field(default_factory=list)
    quantity: int = Field(default=1, ge=1, le=99)
    prepNotes: str = Field(default="", max_length=240)
    isComplimentary: bool = False


class CreateFnbOrderRequest(BaseModel):
    propertyId: str | None = None
    outletId: str
    orderType: str = Field(default="dine_in", pattern="^(dine_in|takeaway|room_service|poolside|banquet)$")
    source: str = Field(default="waiter_web", pattern="^(waiter_web|mobile_pos|qr|room_service|staff)$")
    tableId: str | None = None
    roomNumber: str = Field(default="", max_length=32)
    reservationCode: str = Field(default="", max_length=32)
    guestName: str = Field(default="", max_length=160)
    guestCount: int = Field(default=1, ge=1, le=60)
    notes: str = Field(default="", max_length=500)
    priority: str = Field(default="normal", pattern="^(normal|rush|vip)$")
    promoCode: str | None = Field(default=None, max_length=40)
    idempotencyKey: str | None = Field(default=None, max_length=160)
    items: list[OrderItemInput] = Field(min_length=1)


class AddOrderItemsRequest(BaseModel):
    notes: str = Field(default="", max_length=300)
    idempotencyKey: str | None = Field(default=None, max_length=160)
    items: list[OrderItemInput] = Field(min_length=1)


class AmendOrderItemRequest(BaseModel):
    action: str = Field(default="update", pattern="^(update|cancel)$")
    quantity: int | None = Field(default=None, ge=1, le=99)
    prepNotes: str | None = Field(default=None, max_length=240)
    reason: str = Field(default="", max_length=240)


class TransferTableRequest(BaseModel):
    targetTableId: str
    reason: str = Field(default="Guest requested table change", max_length=240)


class ApplyDiscountRequest(BaseModel):
    promoCode: str | None = Field(default=None, max_length=40)
    discountType: str = Field(default="percentage", pattern="^(percentage|fixed|complimentary)$")
    discountValue: float = Field(default=0.0, ge=0.0)
    reason: str = Field(min_length=2, max_length=240)


class TicketStatusUpdateRequest(BaseModel):
    status: str = Field(pattern="^(NEW|ACKNOWLEDGED|PREPARING|PARTIALLY_READY|READY|SERVED|CANCELLED)$")
    reason: str = Field(default="", max_length=240)
    internalNotes: str | None = Field(default=None, max_length=400)


class TicketItemStatusUpdateRequest(BaseModel):
    status: str = Field(pattern="^(NEW|ACKNOWLEDGED|PREPARING|READY|SERVED|CANCELLED)$")
    reason: str = Field(default="", max_length=240)


class PublicQrOrderRequest(BaseModel):
    guestName: str = Field(default="Table Guest", max_length=120)
    guestCount: int = Field(default=1, ge=1, le=30)
    notes: str = Field(default="", max_length=400)
    promoCode: str | None = Field(default=None, max_length=40)
    idempotencyKey: str | None = Field(default=None, max_length=160)
    items: list[OrderItemInput] = Field(min_length=1)


# ---------------------------------------------------------------------------
# Internal Shared Engines: Pricing, Station Routing, Stock Deduction & Totals
# ---------------------------------------------------------------------------
async def _load_stations_map(session: AsyncSession, org_id: str, prop_id: str) -> tuple[dict[str, dict], dict[str, str], str | None]:
    rows = (
        await session.execute(
            text("SELECT * FROM fnb.preparation_stations WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE"),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()
    by_id: dict[str, dict] = {}
    outlet_defaults: dict[str, str] = {}
    fallback_id: str | None = None
    for r in rows:
        d = dict(r)
        sid = str(d["id"])
        by_id[sid] = d
        if d.get("is_default_for_outlet") and d.get("outlet_id"):
            outlet_defaults[str(d["outlet_id"])] = sid
        if d.get("is_fallback") and not fallback_id:
            fallback_id = sid
    if not fallback_id and by_id:
        fallback_id = next(iter(by_id.keys()))
    return by_id, outlet_defaults, fallback_id


def _is_promo_time_active(promo: dict[str, Any], now_utc: datetime) -> bool:
    today = now_utc.date()
    if promo.get("valid_from") and today < promo["valid_from"]:
        return False
    if promo.get("valid_to") and today > promo["valid_to"]:
        return False
    days = promo.get("days_of_week") or [0, 1, 2, 3, 4, 5, 6]
    if isinstance(days, list) and days and now_utc.weekday() not in [int(x) for x in days]:
        return False
    st = (promo.get("start_time") or "").strip()
    et = (promo.get("end_time") or "").strip()
    if st and et and len(st) >= 5 and len(et) >= 5:
        hhmm = now_utc.strftime("%H:%M")
        if st <= et:
            if not (st <= hhmm <= et):
                return False
        else:  # Overnight happy hour e.g. 22:00 -> 02:00
            if not (hhmm >= st or hhmm <= et):
                return False
    return True


async def _deduct_stock_for_order_items(
    session: AsyncSession,
    *,
    org_id: str,
    prop_id: str,
    order_id: str,
    order_number: str,
    actor_email: str,
) -> list[dict[str, Any]]:
    """Atomically deduct recipe & modifier ingredients ONCE per order_item via fnb.stock_deduction_ledger."""
    order_items = (
        await session.execute(
            text(
                """
                SELECT id, menu_item_id, item_name, quantity, modifiers_json, item_status
                FROM fnb.order_items
                WHERE order_id = :oid AND organization_id = :org AND item_status <> 'CANCELLED'
                """
            ),
            {"oid": order_id, "org": org_id},
        )
    ).mappings().all()

    deductions: list[dict[str, Any]] = []
    for oi in order_items:
        oi_id = str(oi["id"])
        qty_mult = int(oi["quantity"] or 1)
        requirements: list[tuple[str, Decimal, str, str]] = []  # (inv_id, recipe_qty, recipe_unit, label)

        if oi["menu_item_id"]:
            recs = (
                await session.execute(
                    text(
                        "SELECT inventory_item_id, qty_per_unit, unit "
                        "FROM fnb.recipes WHERE menu_item_id = :mid AND organization_id = :org AND property_id = :pid"
                    ),
                    {"mid": str(oi["menu_item_id"]), "org": org_id, "pid": prop_id},
                )
            ).mappings().all()
            for r in recs:
                requirements.append((str(r["inventory_item_id"]), q4(Decimal(str(r["qty_per_unit"])) * qty_mult), r["unit"], oi["item_name"]))

        mods_list = oi.get("modifiers_json") or []
        if isinstance(mods_list, list):
            for mod in mods_list:
                if isinstance(mod, dict) and mod.get("inventoryItemId") and float(mod.get("ingredientQty") or 0) > 0:
                    requirements.append(
                        (
                            str(mod["inventoryItemId"]),
                            q4(Decimal(str(mod["ingredientQty"])) * qty_mult),
                            str(mod.get("ingredientUnit") or "unit"),
                            f"{oi['item_name']} + {mod.get('name', 'Modifier')}",
                        )
                    )

        for inv_id, req_qty, rec_unit, desc in requirements:
            inv = (
                await session.execute(
                    text(
                        "SELECT id, ingredient_name, unit, current_stock, min_par_level, last_unit_cost, "
                        "COALESCE(storage_location, 'Main Store') AS storage_location, "
                        "COALESCE(prevent_negative_stock, TRUE) AS prevent_negative_stock "
                        "FROM kit.inventory_items WHERE id = :iid AND organization_id = :org FOR UPDATE"
                    ),
                    {"iid": inv_id, "org": org_id},
                )
            ).mappings().first()
            if not inv:
                continue

            stock_delta = convert_recipe_qty_to_stock_unit(req_qty, rec_unit, inv["unit"])
            if stock_delta <= Decimal("0"):
                continue

            # Idempotency guard per (order_item_id, inventory_item_id) -> NEVER deduct twice
            claimed = (
                await session.execute(
                    text(
                        """
                        INSERT INTO fnb.stock_deduction_ledger (id, organization_id, order_id, order_item_id, inventory_item_id, deducted_qty)
                        VALUES (:id, :org, :oid, :oiid, :iid, :dq)
                        ON CONFLICT (order_item_id, inventory_item_id) DO NOTHING
                        RETURNING id
                        """
                    ),
                    {"id": str(uuid4()), "org": org_id, "oid": order_id, "oiid": oi_id, "iid": inv_id, "dq": stock_delta},
                )
            ).first()
            if not claimed:
                continue

            cur_stock = q4(inv["current_stock"])
            if inv["prevent_negative_stock"] and cur_stock < stock_delta:
                raise HTTPException(
                    status_code=409,
                    detail=f"Insufficient stock for '{inv['ingredient_name']}': required {stock_delta} {inv['unit']}, available {cur_stock} {inv['unit']}",
                )
            new_stock = q4(max(Decimal("0"), cur_stock - stock_delta))
            await session.execute(
                text("UPDATE kit.inventory_items SET current_stock = :ns, updated_at = NOW() WHERE id = :iid"),
                {"ns": new_stock, "iid": inv_id},
            )
            est_cost = q2(stock_delta * Decimal(str(inv["last_unit_cost"] or 0)))
            await session.execute(
                text(
                    """
                    INSERT INTO fnb.stock_movements (
                        id, organization_id, property_id, inventory_item_id, ingredient_name,
                        movement_type, quantity_delta, unit, stock_before, stock_after,
                        unit_cost, storage_location, reference_code, reason, actor_email
                    )
                    VALUES (:id, :org, :pid, :iid, :nm, 'sale_deduction', :dlt, :u, :sb, :sa, :uc, :loc, :ref, :rsn, :by)
                    """
                ),
                {
                    "id": str(uuid4()),
                    "org": org_id,
                    "pid": prop_id,
                    "iid": inv_id,
                    "nm": inv["ingredient_name"],
                    "dlt": -stock_delta,
                    "u": inv["unit"],
                    "sb": cur_stock,
                    "sa": new_stock,
                    "uc": q2(inv["last_unit_cost"] or 0),
                    "loc": inv["storage_location"],
                    "ref": order_number,
                    "rsn": f"Recipe consumption for {order_number} ({desc} x{qty_mult})",
                    "by": actor_email,
                },
            )
            await session.execute(
                text(
                    """
                    INSERT INTO kit.stock_logs (
                        organization_id, property_id, inventory_item_id, ingredient_name,
                        log_type, quantity_delta, unit, estimated_cost, reason, logged_by
                    )
                    VALUES (:org, :pid, :iid, :nm, 'usage', :dlt, :u, :cost, :rsn, :by)
                    """
                ),
                {
                    "org": org_id,
                    "pid": prop_id,
                    "iid": inv_id,
                    "nm": inv["ingredient_name"],
                    "dlt": -Decimal(str(round(float(stock_delta), 3))),
                    "u": inv["unit"],
                    "cost": est_cost,
                    "rsn": f"F&B POS {order_number}: {desc}",
                    "by": actor_email,
                },
            )
            if new_stock <= Decimal(str(inv["min_par_level"] or 0)):
                await emit_fnb_event(
                    session,
                    org_id=org_id,
                    prop_id=prop_id,
                    event_type="stock.alert",
                    payload={
                        "inventoryItemId": inv_id,
                        "ingredientName": inv["ingredient_name"],
                        "currentStock": float(new_stock),
                        "minParLevel": float(inv["min_par_level"] or 0),
                        "unit": inv["unit"],
                    },
                )
            deductions.append({"ingredientName": inv["ingredient_name"], "deductedQty": float(stock_delta), "unit": inv["unit"]})

    if deductions:
        await session.execute(text("UPDATE fnb.orders SET stock_deducted = TRUE WHERE id = :oid"), {"oid": order_id})
    return deductions


async def _recompute_order_totals(
    session: AsyncSession,
    *,
    org_id: str,
    order_id: str,
    tax_rate_pct: Decimal,
    svc_rate_pct: Decimal,
    tax_mode: str,
) -> dict[str, Any]:
    rows = (
        await session.execute(
            text(
                "SELECT id, unit_price, modifiers_unit_price, quantity, is_complimentary, item_status, "
                "COALESCE((SELECT service_charge_applicable FROM fnb.menu_items m WHERE m.id = menu_item_id), TRUE) AS svc_ok "
                "FROM fnb.order_items WHERE order_id = :oid AND organization_id = :org"
            ),
            {"oid": order_id, "org": org_id},
        )
    ).mappings().all()

    ord_row = (
        await session.execute(
            text("SELECT discount_total, paid_amount, refunded_amount FROM fnb.orders WHERE id = :oid FOR UPDATE"),
            {"oid": order_id},
        )
    ).mappings().first()

    sub = Decimal("0.00")
    mod_tot = Decimal("0.00")
    svc_tot = Decimal("0.00")
    tax_tot = Decimal("0.00")

    for r in rows:
        if r["item_status"] == "CANCELLED" or r["is_complimentary"]:
            continue
        qty = Decimal(str(r["quantity"] or 1))
        up = q2(r["unit_price"])
        mp = q2(r["modifiers_unit_price"])
        line_base = q2(up * qty)
        line_mod = q2(mp * qty)
        line_sub = q2(line_base + line_mod)
        l_svc = q2(line_sub * svc_rate_pct / Decimal("100")) if (svc_rate_pct > 0 and r["svc_ok"]) else Decimal("0.00")
        taxable = line_sub + l_svc
        if tax_rate_pct > 0:
            if tax_mode == "inclusive":
                div = Decimal("1") + (tax_rate_pct / Decimal("100"))
                l_tax = q2(taxable - q2(taxable / div))
                l_tot = q2(taxable)
            else:
                l_tax = q2(taxable * tax_rate_pct / Decimal("100"))
                l_tot = q2(taxable + l_tax)
        else:
            l_tax = Decimal("0.00")
            l_tot = q2(taxable)

        sub += line_base
        mod_tot += line_mod
        svc_tot += l_svc
        tax_tot += l_tax
        await session.execute(
            text(
                "UPDATE fnb.order_items SET line_subtotal = :ls, tax_amount = :lt, service_charge_amount = :lsc, line_total = :ltot WHERE id = :id"
            ),
            {"ls": line_sub, "lt": l_tax, "lsc": l_svc, "ltot": l_tot, "id": str(r["id"])},
        )

    disc = min(q2(ord_row["discount_total"] or 0), sub + mod_tot + svc_tot + tax_tot) if ord_row else Decimal("0.00")
    grand = q2(max(Decimal("0.00"), (sub + mod_tot + svc_tot + (Decimal("0") if tax_mode == "inclusive" else tax_tot)) - disc))
    paid = q2(ord_row["paid_amount"] or 0) if ord_row else Decimal("0.00")
    ref = q2(ord_row["refunded_amount"] or 0) if ord_row else Decimal("0.00")
    bal = q2(max(Decimal("0.00"), grand - paid))
    p_stat = compute_payment_status(grand, paid, ref)

    await session.execute(
        text(
            """
            UPDATE fnb.orders
            SET subtotal = :sub, modifier_total = :mod, service_charge_total = :svc,
                tax_total = :tax, total_amount = :tot, balance_due = :bal,
                payment_status = :pst, updated_at = NOW()
            WHERE id = :oid
            """
        ),
        {
            "sub": q2(sub),
            "mod": q2(mod_tot),
            "svc": q2(svc_tot),
            "tax": q2(tax_tot),
            "tot": grand,
            "bal": bal,
            "pst": p_stat,
            "oid": order_id,
        },
    )
    return {
        "subtotal": float(sub),
        "modifierTotal": float(mod_tot),
        "serviceChargeTotal": float(svc_tot),
        "taxTotal": float(tax_tot),
        "discountTotal": float(disc),
        "totalAmount": float(grand),
        "balanceDue": float(bal),
        "paymentStatus": p_stat,
    }


async def _prepare_validated_lines_and_tickets(
    session: AsyncSession,
    *,
    org_id: str,
    prop_id: str,
    outlet_id: str,
    order_id: str,
    order_number: str,
    priority: str,
    items_input: list[OrderItemInput],
    is_addendum: bool = False,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Validate menu items/variants/modifiers server-side, route to preparation stations, insert items & KOT/BOT tickets."""
    stations_by_id, outlet_defaults, fallback_sid = await _load_stations_map(session, org_id, prop_id)
    outlet_def_sid = outlet_defaults.get(outlet_id)

    prepared: list[dict[str, Any]] = []
    by_station: dict[str, list[dict[str, Any]]] = defaultdict(list)

    for line in items_input:
        m = (
            await session.execute(
                text(
                    """
                    SELECT m.*, c.default_station_id AS cat_station_id
                    FROM fnb.menu_items m
                    LEFT JOIN fnb.categories c ON c.id = m.category_id
                    WHERE m.id = :mid AND m.organization_id = :org AND m.property_id = :pid AND m.is_active = TRUE
                    """
                ),
                {"mid": line.menuItemId, "org": org_id, "pid": prop_id},
            )
        ).mappings().first()
        if not m:
            raise HTTPException(status_code=404, detail=f"Menu item {line.menuItemId} not found")
        if m.get("outlet_id") and str(m["outlet_id"]) != outlet_id:
            raise HTTPException(status_code=422, detail=f"Menu item '{m['name']}' does not belong to this outlet")
        if m["availability_status"] != "available":
            raise HTTPException(status_code=409, detail=f"Item '{m['name']}' is currently {m['availability_status']}")

        # Resolve variant server-side
        unit_price = q2(m["selling_price"])
        variant_name = ""
        if line.variantId:
            var = (
                await session.execute(
                    text("SELECT id, name, price FROM fnb.item_variants WHERE id = :vid AND menu_item_id = :mid AND is_active = TRUE"),
                    {"vid": line.variantId, "mid": line.menuItemId},
                )
            ).mappings().first()
            if not var:
                raise HTTPException(status_code=422, detail=f"Invalid variant for '{m['name']}'")
            unit_price = q2(var["price"])
            variant_name = var["name"]

        # Resolve modifiers & enforce required/min/max rules
        req_groups = (
            await session.execute(
                text(
                    """
                    SELECT mg.id, mg.name, mg.is_required, mg.min_select, mg.max_select
                    FROM fnb.item_modifier_groups img
                    JOIN fnb.modifier_groups mg ON mg.id = img.modifier_group_id AND mg.is_active = TRUE
                    WHERE img.menu_item_id = :mid AND img.organization_id = :org
                    """
                ),
                {"mid": line.menuItemId, "org": org_id},
            )
        ).mappings().all()

        selected_mods: list[dict[str, Any]] = []
        mod_unit_sum = Decimal("0.00")
        count_by_group: dict[str, int] = defaultdict(int)
        if line.modifierIds:
            mod_rows = (
                await session.execute(
                    text("SELECT * FROM fnb.modifiers WHERE id = ANY(CAST(:mids AS uuid[])) AND organization_id = :org AND is_active = TRUE"),
                    {"mids": line.modifierIds, "org": org_id},
                )
            ).mappings().all()
            if len(mod_rows) != len(set(line.modifierIds)):
                raise HTTPException(status_code=422, detail="One or more selected modifiers are invalid or inactive")
            for mr in mod_rows:
                gid = str(mr["group_id"])
                count_by_group[gid] += 1
                delta = q2(mr["price_delta"] or 0)
                mod_unit_sum += delta
                selected_mods.append(
                    {
                        "id": str(mr["id"]),
                        "name": mr["name"],
                        "priceDelta": float(delta),
                        "inventoryItemId": str(mr["inventory_item_id"]) if mr.get("inventory_item_id") else None,
                        "ingredientQty": float(mr.get("ingredient_qty") or 0),
                        "ingredientUnit": mr.get("ingredient_unit") or "unit",
                    }
                )
        for rg in req_groups:
            gid = str(rg["id"])
            cnt = count_by_group.get(gid, 0)
            min_req = max(1 if rg["is_required"] else 0, int(rg["min_select"] or 0))
            max_alw = int(rg["max_select"] or 20)
            if cnt < min_req:
                raise HTTPException(status_code=422, detail=f"Modifier group '{rg['name']}' requires at least {min_req} selection(s)")
            if cnt > max_alw:
                raise HTTPException(status_code=422, detail=f"Modifier group '{rg['name']}' allows at most {max_alw} selection(s)")

        # Route to Preparation Station (4-tier deterministic routing — fail loudly if unconfigured)
        try:
            station = resolve_station_for_menu_item(
                item_station_id=str(m["station_id"]) if m.get("station_id") else None,
                category_station_id=str(m["cat_station_id"]) if m.get("cat_station_id") else None,
                outlet_default_station_id=outlet_def_sid,
                property_fallback_station_id=fallback_sid,
                stations_by_id=stations_by_id,
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

        station_id = str(station["id"])
        oi_id = str(uuid4())
        await session.execute(
            text(
                """
                INSERT INTO fnb.order_items (
                    id, organization_id, property_id, order_id, menu_item_id, variant_id, station_id,
                    item_name, variant_name, quantity, unit_price, modifiers_unit_price, modifiers_json,
                    item_status, prep_notes, is_complimentary
                )
                VALUES (
                    :id, :org, :pid, :oid, :mid, :vid, :sid,
                    :nm, :vn, :qty, :up, :mup, CAST(:mj AS jsonb),
                    'NEW', :pn, :comp
                )
                """
            ),
            {
                "id": oi_id,
                "org": org_id,
                "pid": prop_id,
                "oid": order_id,
                "mid": str(m["id"]),
                "vid": line.variantId,
                "sid": station_id,
                "nm": m["name"],
                "vn": variant_name,
                "qty": line.quantity,
                "up": Decimal("0.00") if line.isComplimentary else unit_price,
                "mup": Decimal("0.00") if line.isComplimentary else mod_unit_sum,
                "mj": json.dumps(selected_mods),
                "pn": line.prepNotes.strip(),
                "comp": line.isComplimentary,
            },
        )
        entry = {
            "orderItemId": oi_id,
            "station": station,
            "menuItemId": str(m["id"]),
            "itemName": m["name"],
            "variantName": variant_name,
            "quantity": line.quantity,
            "unitPrice": float(unit_price),
            "modifiers": selected_mods,
            "prepNotes": line.prepNotes.strip(),
        }
        prepared.append(entry)
        by_station[station_id].append(entry)

    # Create independent preparation ticket per station (e.g. Kitchen KOT + Bar BOT)
    created_tickets: list[dict[str, Any]] = []
    for station_id, st_lines in by_station.items():
        station = st_lines[0]["station"]
        tkind = determine_ticket_kind(station)
        seq_val = (await session.execute(text("SELECT nextval('fnb.ticket_seq')"))).scalar() or 8001
        tnum = f"{station.get('ticket_prefix') or tkind}-{seq_val}"
        tid = str(uuid4())
        await session.execute(
            text(
                """
                INSERT INTO fnb.preparation_tickets (
                    id, organization_id, property_id, outlet_id, order_id, station_id,
                    ticket_number, ticket_kind, ticket_status, priority, is_addendum
                )
                VALUES (:id, :org, :pid, :oid, :ordid, :sid, :tnum, :tkind, 'NEW', :pri, :add)
                """
            ),
            {
                "id": tid,
                "org": org_id,
                "pid": prop_id,
                "oid": outlet_id,
                "ordid": order_id,
                "sid": station_id,
                "tnum": tnum,
                "tkind": tkind,
                "pri": priority,
                "add": is_addendum,
            },
        )
        t_items = []
        for l in st_lines:
            ti_id = str(uuid4())
            await session.execute(
                text(
                    """
                    INSERT INTO fnb.preparation_ticket_items (
                        id, organization_id, ticket_id, order_item_id, menu_item_name,
                        variant_name, quantity, modifiers_json, prep_notes, status
                    )
                    VALUES (:id, :org, :tid, :oiid, :nm, :vn, :qty, CAST(:mj AS jsonb), :pn, 'NEW')
                    """
                ),
                {
                    "id": ti_id,
                    "org": org_id,
                    "tid": tid,
                    "oiid": l["orderItemId"],
                    "nm": l["itemName"],
                    "vn": l["variantName"],
                    "qty": l["quantity"],
                    "mj": json.dumps(l["modifiers"]),
                    "pn": l["prepNotes"],
                },
            )
            t_items.append({"id": ti_id, "orderItemId": l["orderItemId"], "name": l["itemName"], "quantity": l["quantity"]})
        created_tickets.append(
            {
                "id": tid,
                "ticketNumber": tnum,
                "ticketKind": tkind,
                "stationId": station_id,
                "stationName": station["name"],
                "ticketStatus": "NEW",
                "items": t_items,
            }
        )
        await emit_fnb_event(
            session,
            org_id=org_id,
            prop_id=prop_id,
            outlet_id=outlet_id,
            station_id=station_id,
            event_type="ticket.created",
            payload={"ticketId": tid, "ticketNumber": tnum, "ticketKind": tkind, "orderId": order_id, "orderNumber": order_number},
        )

    return prepared, created_tickets


async def _create_fnb_order_core(
    session: AsyncSession,
    *,
    org_id: str,
    prop: dict[str, Any],
    body: CreateFnbOrderRequest,
    actor_email: str,
    actor_role: str,
    ip_addr: str,
    idempotency_key: str | None = None,
) -> dict[str, Any]:
    prop_id = str(prop["id"])
    ikey = idempotency_key or body.idempotencyKey
    if ikey:
        dup = (
            await session.execute(
                text("SELECT id, order_number, order_status, payment_status, total_amount FROM fnb.orders WHERE organization_id = :org AND idempotency_key = :ik"),
                {"org": org_id, "ik": ikey},
            )
        ).mappings().first()
        if dup:
            return await _serialize_single_order(session, org_id, str(dup["id"]), extra={"idempotent": True})

    outlet = (
        await session.execute(
            text("SELECT * FROM fnb.outlets WHERE id = :oid AND organization_id = :org AND property_id = :pid AND is_active = TRUE"),
            {"oid": body.outletId, "org": org_id, "pid": prop_id},
        )
    ).mappings().first()
    if not outlet:
        raise HTTPException(status_code=404, detail="F&B Outlet not found")
    if not outlet["order_enabled"]:
        raise HTTPException(status_code=409, detail=f"Outlet '{outlet['name']}' is currently paused for ordering")
    if body.source == "qr" and not outlet["qr_ordering_enabled"]:
        raise HTTPException(status_code=409, detail=f"QR ordering is disabled for outlet '{outlet['name']}'")
    if body.orderType == "room_service" and not outlet["room_service_enabled"]:
        raise HTTPException(status_code=409, detail=f"Room service is not enabled on outlet '{outlet['name']}'")

    # Room Service PMS Reservation & Folio Validation
    guest_name = body.guestName.strip()
    room_num = body.roomNumber.strip()
    res_code = body.reservationCode.strip()
    folio_code = ""
    guest_id = None
    if body.orderType == "room_service":
        if not res_code and not room_num:
            raise HTTPException(status_code=422, detail="Room service orders require a roomNumber or reservationCode")
        res_row = (
            await session.execute(
                text(
                    """
                    SELECT r.code, r.room_number, r.guest_name, NULL::uuid AS guest_id, f.code AS folio_code
                    FROM res.reservations r
                    LEFT JOIN bil.folios f ON f.organization_id = r.organization_id AND f.reservation_id = r.code
                    WHERE r.organization_id = :org AND r.property_id = :pid
                      AND r.booking_status = 'Checked In'
                      AND (:rc = '' OR r.code = :rc)
                      AND (:rn = '' OR r.room_number = :rn)
                    ORDER BY r.check_in_date DESC LIMIT 1
                    """
                ),
                {"org": org_id, "pid": prop_id, "rc": res_code, "rn": room_num},
            )
        ).mappings().first()
        if not res_row:
            raise HTTPException(status_code=409, detail="No Checked-In guest reservation found for the specified room/reservation")
        res_code = res_row["code"]
        room_num = res_row["room_number"]
        guest_name = guest_name or res_row["guest_name"]
        guest_id = str(res_row["guest_id"]) if res_row.get("guest_id") else None
        folio_code = res_row["folio_code"] or ""

    # Table validation
    table_label = ""
    if body.tableId:
        tbl = (
            await session.execute(
                text("SELECT id, table_number, status FROM fnb.tables WHERE id = :tid AND organization_id = :org AND property_id = :pid FOR UPDATE"),
                {"tid": body.tableId, "org": org_id, "pid": prop_id},
            )
        ).mappings().first()
        if not tbl:
            raise HTTPException(status_code=404, detail="Table not found")
        if tbl["status"] == "OUT_OF_SERVICE":
            raise HTTPException(status_code=409, detail=f"Table {tbl['table_number']} is currently OUT_OF_SERVICE")
        table_label = f"Table {tbl['table_number']}"
    elif body.orderType == "room_service":
        table_label = f"Room {room_num}"
    elif body.orderType == "takeaway":
        table_label = "Takeaway"
    elif body.orderType == "poolside":
        table_label = "Poolside"

    oseq = (await session.execute(text("SELECT nextval('fnb.order_seq')"))).scalar() or 6001
    order_number = f"FNB-{oseq}"
    order_id = str(uuid4())
    curr = (outlet.get("currency") or prop["currency_code"] or "USD")[:3]

    await session.execute(
        text(
            """
            INSERT INTO fnb.orders (
                id, organization_id, property_id, outlet_id, order_number, source, order_type,
                order_status, payment_status, table_id, table_label, room_number, reservation_code,
                guest_id, guest_name, guest_count, folio_code, currency, notes, priority,
                idempotency_key, created_by
            )
            VALUES (
                :id, :org, :pid, :oid, :onum, :src, :otype,
                'SUBMITTED', 'UNPAID', :tid, :tlbl, :rn, :rc,
                :gid, :gn, :gc, :fc, :cur, :notes, :pri,
                :ikey, :cby
            )
            """
        ),
        {
            "id": order_id,
            "org": org_id,
            "pid": prop_id,
            "oid": body.outletId,
            "onum": order_number,
            "src": body.source,
            "otype": body.orderType,
            "tid": body.tableId,
            "tlbl": table_label,
            "rn": room_num,
            "rc": res_code,
            "gid": guest_id,
            "gn": guest_name,
            "gc": body.guestCount,
            "fc": folio_code,
            "cur": curr,
            "notes": body.notes.strip(),
            "pri": body.priority,
            "ikey": ikey,
            "cby": actor_email,
        },
    )

    _, created_tickets = await _prepare_validated_lines_and_tickets(
        session,
        org_id=org_id,
        prop_id=prop_id,
        outlet_id=body.outletId,
        order_id=order_id,
        order_number=order_number,
        priority=body.priority,
        items_input=body.items,
        is_addendum=False,
    )

    tax_rate = Decimal(str(outlet["tax_rate_pct"] if outlet["tax_rate_pct"] is not None else (prop["tax_rate_pct"] or 0)))
    svc_rate = Decimal(str(outlet["service_charge_pct"] if outlet["service_charge_pct"] is not None else (prop["service_charge_pct"] or 0)))
    tax_mode = prop.get("tax_mode") or "exclusive"
    await _recompute_order_totals(session, org_id=org_id, order_id=order_id, tax_rate_pct=tax_rate, svc_rate_pct=svc_rate, tax_mode=tax_mode)

    # Apply promotion / happy-hour automatically if code given OR active auto happy-hour exists
    now_utc = datetime.now(timezone.utc)
    if body.promoCode:
        pr = (
            await session.execute(
                text(
                    "SELECT * FROM fnb.promotions WHERE organization_id = :org AND property_id = :pid "
                    "AND UPPER(code) = :cd AND is_active = TRUE AND (outlet_id IS NULL OR outlet_id = :oid)"
                ),
                {"org": org_id, "pid": prop_id, "cd": body.promoCode.strip().upper(), "oid": body.outletId},
            )
        ).mappings().first()
        if not pr or not _is_promo_time_active(dict(pr), now_utc):
            raise HTTPException(status_code=422, detail=f"Promotion code '{body.promoCode}' is invalid or inactive right now")
        ord_sub = (
            await session.execute(text("SELECT subtotal + modifier_total FROM fnb.orders WHERE id = :oid"), {"oid": order_id})
        ).scalar() or Decimal("0.00")
        if Decimal(str(ord_sub)) < Decimal(str(pr["min_order_amount"] or 0)):
            raise HTTPException(status_code=422, detail=f"Minimum spend for '{pr['code']}' is {pr['min_order_amount']}")
        disc_amt = (
            q2(Decimal(str(ord_sub)) * Decimal(str(pr["discount_value"])) / Decimal("100"))
            if pr["promo_type"] in ("percentage", "happy_hour", "staff_discount")
            else q2(pr["discount_value"])
        )
        await session.execute(
            text(
                "UPDATE fnb.orders SET discount_total = :d, applied_promotion_id = :pid, applied_discount_lbl = :lbl WHERE id = :oid"
            ),
            {"d": disc_amt, "pid": str(pr["id"]), "lbl": pr["name"], "oid": order_id},
        )
        await _recompute_order_totals(session, org_id=org_id, order_id=order_id, tax_rate_pct=tax_rate, svc_rate_pct=svc_rate, tax_mode=tax_mode)

    if body.tableId:
        await session.execute(
            text("UPDATE fnb.tables SET status = 'OCCUPIED', active_order_id = :oid, updated_at = NOW() WHERE id = :tid"),
            {"oid": order_id, "tid": body.tableId},
        )
        await emit_fnb_event(
            session, org_id=org_id, prop_id=prop_id, outlet_id=body.outletId, event_type="table.updated",
            payload={"tableId": body.tableId, "status": "OCCUPIED", "activeOrderId": order_id, "activeOrderNumber": order_number},
        )

    if (outlet.get("stock_deduction_mode") or "on_submit") == "on_submit":
        await _deduct_stock_for_order_items(
            session, org_id=org_id, prop_id=prop_id, order_id=order_id, order_number=order_number, actor_email=actor_email
        )

    await session.execute(
        text(
            "INSERT INTO fnb.order_status_history (id, organization_id, property_id, order_id, entity_type, previous_status, new_status, reason, actor_email, actor_role) "
            "VALUES (:id, :org, :pid, :oid, 'order', '', 'SUBMITTED', :rsn, :em, :rl)"
        ),
        {"id": str(uuid4()), "org": org_id, "pid": prop_id, "oid": order_id, "rsn": f"Submitted from {body.source}", "em": actor_email, "rl": actor_role},
    )

    await emit_fnb_event(
        session,
        org_id=org_id,
        prop_id=prop_id,
        outlet_id=body.outletId,
        event_type="order.created",
        payload={
            "orderId": order_id,
            "orderNumber": order_number,
            "source": body.source,
            "orderType": body.orderType,
            "tableLabel": table_label,
            "ticketCount": len(created_tickets),
        },
    )
    if actor_role != "guest_qr":
        await record_audit_log(
            session,
            organization_id=org_id,
            actor_id=None,
            actor_email=actor_email,
            actor_role=actor_role,
            property_id=prop_id,
            action="fnb.order_created",
            entity_ref=order_number,
            metadata={"outlet": outlet["name"], "source": body.source, "tickets": [t["ticketNumber"] for t in created_tickets]},
            ip_address=ip_addr,
        )

    result = await _serialize_single_order(session, org_id, order_id)
    await session.commit()
    await dispatch_fnb_expo_push(
        session,
        org_id=org_id,
        prop_id=prop_id,
        title=f"New F&B Order {order_number}",
        body_text=f"{outlet['name']} · {table_label or body.orderType} ({len(created_tickets)} ticket(s))",
        data={"type": "fnb_order_created", "orderId": order_id, "orderNumber": order_number},
    )
    return result


async def _serialize_single_order(
    session: AsyncSession, org_id: str, order_id: str, *, extra: dict[str, Any] | None = None
) -> dict[str, Any]:
    r = (
        await session.execute(
            text(
                """
                SELECT o.*, COALESCE(out.name, '') AS outlet_name, COALESCE(out.outlet_type, '') AS outlet_type
                FROM fnb.orders o
                LEFT JOIN fnb.outlets out ON out.id = o.outlet_id
                WHERE o.organization_id = :org AND (CAST(o.id AS text) = :oid OR o.order_number = :oid)
                """
            ),
            {"org": org_id, "oid": order_id},
        )
    ).mappings().first()
    if not r:
        raise HTTPException(status_code=404, detail="Order not found")

    oid_uuid = str(r["id"])
    items = (
        await session.execute(
            text("SELECT * FROM fnb.order_items WHERE order_id = :oid AND organization_id = :org ORDER BY created_at ASC"),
            {"oid": oid_uuid, "org": org_id},
        )
    ).mappings().all()
    tickets = (
        await session.execute(
            text(
                """
                SELECT t.*, s.name AS station_name, s.station_type, s.ticket_prefix
                FROM fnb.preparation_tickets t
                JOIN fnb.preparation_stations s ON s.id = t.station_id
                WHERE t.order_id = :oid AND t.organization_id = :org
                ORDER BY t.created_at ASC
                """
            ),
            {"oid": oid_uuid, "org": org_id},
        )
    ).mappings().all()
    t_items = (
        await session.execute(
            text(
                """
                SELECT ti.* FROM fnb.preparation_ticket_items ti
                JOIN fnb.preparation_tickets t ON t.id = ti.ticket_id
                WHERE t.order_id = :oid AND ti.organization_id = :org
                ORDER BY ti.id ASC
                """
            ),
            {"oid": oid_uuid, "org": org_id},
        )
    ).mappings().all()
    ti_by_t: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for ti in t_items:
        ti_by_t[str(ti["ticket_id"])].append(
            {
                "id": str(ti["id"]),
                "orderItemId": str(ti["order_item_id"]),
                "name": ti["menu_item_name"],
                "variantName": ti["variant_name"],
                "quantity": int(ti["quantity"]),
                "modifiers": list(ti["modifiers_json"] or []),
                "prepNotes": ti["prep_notes"],
                "status": ti["status"],
                "readyAt": ti["ready_at"].isoformat() if ti.get("ready_at") else None,
            }
        )

    out = {
        "id": oid_uuid,
        "orderNumber": r["order_number"],
        "outletId": str(r["outlet_id"]) if r["outlet_id"] else None,
        "outletName": r["outlet_name"],
        "source": r["source"],
        "orderType": r["order_type"],
        "orderStatus": r["order_status"],
        "paymentStatus": r["payment_status"],
        "tableId": str(r["table_id"]) if r["table_id"] else None,
        "tableLabel": r["table_label"],
        "roomNumber": r["room_number"],
        "reservationCode": r["reservation_code"],
        "guestName": r["guest_name"],
        "guestCount": int(r["guest_count"] or 1),
        "folioCode": r["folio_code"],
        "currency": r["currency"],
        "subtotal": float(r["subtotal"] or 0),
        "modifierTotal": float(r["modifier_total"] or 0),
        "discountTotal": float(r["discount_total"] or 0),
        "taxTotal": float(r["tax_total"] or 0),
        "serviceChargeTotal": float(r["service_charge_total"] or 0),
        "totalAmount": float(r["total_amount"] or 0),
        "paidAmount": float(r["paid_amount"] or 0),
        "refundedAmount": float(r["refunded_amount"] or 0),
        "balanceDue": float(r["balance_due"] or 0),
        "appliedDiscountLabel": r["applied_discount_lbl"] or "",
        "billRequested": bool(r["bill_requested"]),
        "notes": r["notes"] or "",
        "priority": r["priority"] or "normal",
        "stockDeducted": bool(r["stock_deducted"]),
        "createdBy": r["created_by"] or "",
        "createdAt": r["created_at"].isoformat() if r.get("created_at") else None,
        "items": [
            {
                "id": str(i["id"]),
                "menuItemId": str(i["menu_item_id"]) if i["menu_item_id"] else None,
                "stationId": str(i["station_id"]) if i["station_id"] else None,
                "itemName": i["item_name"],
                "variantName": i["variant_name"],
                "quantity": int(i["quantity"]),
                "unitPrice": float(i["unit_price"]),
                "modifiersUnitPrice": float(i["modifiers_unit_price"] or 0),
                "modifiers": list(i["modifiers_json"] or []),
                "lineTotal": float(i["line_total"] or 0),
                "itemStatus": i["item_status"],
                "prepNotes": i["prep_notes"] or "",
                "isComplimentary": bool(i["is_complimentary"]),
                "voidReason": i["void_reason"] or "",
            }
            for i in items
        ],
        "tickets": [
            {
                "id": str(t["id"]),
                "ticketNumber": t["ticket_number"],
                "ticketKind": t["ticket_kind"],
                "ticketStatus": t["ticket_status"],
                "stationId": str(t["station_id"]),
                "stationName": t["station_name"],
                "stationType": t["station_type"],
                "isAddendum": bool(t["is_addendum"]),
                "isDelayed": bool(t["is_delayed"]),
                "internalNotes": t["internal_notes"] or "",
                "createdAt": t["created_at"].isoformat() if t.get("created_at") else None,
                "readyAt": t["ready_at"].isoformat() if t.get("ready_at") else None,
                "items": ti_by_t[str(t["id"])],
            }
            for t in tickets
        ],
    }
    if extra:
        out.update(extra)
    return out


# ---------------------------------------------------------------------------
# Staff Order Routes
# ---------------------------------------------------------------------------
@router.get("/api/v1/fnb/orders")
async def list_fnb_orders(
    property_id: str | None = Query(default=None),
    outlet_id: str | None = Query(default=None),
    order_status: str | None = Query(default=None),
    payment_status: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    ctx: TenantContext = Depends(require_permission("fnb:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    clauses = ["o.organization_id = :org", "o.property_id = :pid"]
    params: dict[str, Any] = {"org": str(ctx.organization_id), "pid": str(prop["id"]), "lim": limit, "off": offset}
    if outlet_id:
        clauses.append("o.outlet_id = :oid")
        params["oid"] = outlet_id
    if order_status:
        clauses.append("o.order_status = :ost")
        params["ost"] = order_status.upper()
    if payment_status:
        clauses.append("o.payment_status = :pst")
        params["pst"] = payment_status.upper()

    rows = (
        await session.execute(
            text(
                f"SELECT o.id FROM fnb.orders o WHERE {' AND '.join(clauses)} ORDER BY o.created_at DESC LIMIT :lim OFFSET :off"
            ),
            params,
        )
    ).all()
    return [await _serialize_single_order(session, str(ctx.organization_id), str(r[0])) for r in rows]


@router.get("/api/v1/fnb/orders/{order_id}")
async def get_fnb_order_detail(
    order_id: str,
    ctx: TenantContext = Depends(require_permission("fnb:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    return await _serialize_single_order(session, str(ctx.organization_id), order_id)


@router.post("/api/v1/fnb/orders", status_code=status.HTTP_201_CREATED)
async def create_fnb_order(
    body: CreateFnbOrderRequest,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ctx: TenantContext = Depends(require_permission("fnb:orders:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase10_schema(session)
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, body.propertyId)
    return await _create_fnb_order_core(
        session,
        org_id=str(ctx.organization_id),
        prop=prop,
        body=body,
        actor_email=ctx.email,
        actor_role=ctx.role,
        ip_addr=client_ip(request),
        idempotency_key=idempotency_key,
    )


@router.post("/api/v1/fnb/orders/{order_id}/items")
async def add_items_to_existing_order(
    order_id: str,
    body: AddOrderItemsRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("fnb:orders:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Add items to a submitted order: creates addendum KOT/BOT tickets without touching or duplicating original tickets."""
    await ensure_phase10_schema(session)
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    ord_row = (
        await session.execute(
            text(
                """
                SELECT o.*, p.tax_rate_pct AS prop_tax, p.service_charge_pct AS prop_svc, p.tax_mode,
                       out.tax_rate_pct AS out_tax, out.service_charge_pct AS out_svc, out.stock_deduction_mode
                FROM fnb.orders o
                JOIN prop.properties p ON p.id = o.property_id
                LEFT JOIN fnb.outlets out ON out.id = o.outlet_id
                WHERE o.organization_id = :org AND (CAST(o.id AS text) = :oid OR o.order_number = :oid)
                FOR UPDATE OF o
                """
            ),
            {"org": org_id, "oid": order_id},
        )
    ).mappings().first()
    if not ord_row:
        raise HTTPException(status_code=404, detail="Order not found")
    ctx.assert_tenant_scope(org_id, str(ord_row["property_id"]))
    if ord_row["order_status"] in ("COMPLETED", "CANCELLED"):
        raise HTTPException(status_code=409, detail=f"Cannot modify a {ord_row['order_status']} order")

    oid_uuid = str(ord_row["id"])
    prop_id = str(ord_row["property_id"])
    outlet_id = str(ord_row["outlet_id"])

    _, created_tickets = await _prepare_validated_lines_and_tickets(
        session,
        org_id=org_id,
        prop_id=prop_id,
        outlet_id=outlet_id,
        order_id=oid_uuid,
        order_number=ord_row["order_number"],
        priority=ord_row["priority"] or "normal",
        items_input=body.items,
        is_addendum=True,
    )
    tax_rate = Decimal(str(ord_row["out_tax"] if ord_row["out_tax"] is not None else (ord_row["prop_tax"] or 0)))
    svc_rate = Decimal(str(ord_row["out_svc"] if ord_row["out_svc"] is not None else (ord_row["prop_svc"] or 0)))
    await _recompute_order_totals(
        session, org_id=org_id, order_id=oid_uuid, tax_rate_pct=tax_rate, svc_rate_pct=svc_rate, tax_mode=ord_row.get("tax_mode") or "exclusive"
    )
    if (ord_row.get("stock_deduction_mode") or "on_submit") == "on_submit":
        await _deduct_stock_for_order_items(
            session, org_id=org_id, prop_id=prop_id, order_id=oid_uuid, order_number=ord_row["order_number"], actor_email=ctx.email
        )
    # Recompute order status considering newly added tickets (e.g. back to IN_PROGRESS / PARTIALLY_READY)
    t_stats = (
        await session.execute(
            text("SELECT ticket_status FROM fnb.preparation_tickets WHERE order_id = :oid"),
            {"oid": oid_uuid},
        )
    ).scalars().all()
    new_ost = derive_order_status_from_tickets(list(t_stats), ord_row["order_status"])
    await session.execute(text("UPDATE fnb.orders SET order_status = :ost, updated_at = NOW() WHERE id = :oid"), {"ost": new_ost, "oid": oid_uuid})
    await emit_fnb_event(
        session,
        org_id=org_id,
        prop_id=prop_id,
        outlet_id=outlet_id,
        event_type="order.updated",
        payload={"orderId": oid_uuid, "orderNumber": ord_row["order_number"], "addendumTickets": [t["ticketNumber"] for t in created_tickets]},
    )
    res = await _serialize_single_order(session, org_id, oid_uuid)
    await session.commit()
    return res


@router.patch("/api/v1/fnb/orders/{order_id}/items/{item_id}")
async def amend_or_void_order_item(
    order_id: str,
    item_id: str,
    body: AmendOrderItemRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("fnb:orders:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Update unstarted item quantity/notes OR cancel (void) item with mandatory audit reason & approval logging."""
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    ord_row = (
        await session.execute(
            text(
                """
                SELECT o.*, p.tax_rate_pct AS prop_tax, p.service_charge_pct AS prop_svc, p.tax_mode,
                       out.tax_rate_pct AS out_tax, out.service_charge_pct AS out_svc
                FROM fnb.orders o
                JOIN prop.properties p ON p.id = o.property_id
                LEFT JOIN fnb.outlets out ON out.id = o.outlet_id
                WHERE o.organization_id = :org AND (CAST(o.id AS text) = :oid OR o.order_number = :oid)
                FOR UPDATE OF o
                """
            ),
            {"org": org_id, "oid": order_id},
        )
    ).mappings().first()
    if not ord_row:
        raise HTTPException(status_code=404, detail="Order not found")
    ctx.assert_tenant_scope(org_id, str(ord_row["property_id"]))
    oid_uuid = str(ord_row["id"])
    prop_id = str(ord_row["property_id"])

    oi = (
        await session.execute(
            text("SELECT * FROM fnb.order_items WHERE id = :iid AND order_id = :oid AND organization_id = :org FOR UPDATE"),
            {"iid": item_id, "oid": oid_uuid, "org": org_id},
        )
    ).mappings().first()
    if not oi:
        raise HTTPException(status_code=404, detail="Order item not found")
    if oi["item_status"] == "CANCELLED":
        raise HTTPException(status_code=409, detail="Order item is already cancelled")

    if body.action == "cancel":
        clean_reason = body.reason.strip()
        if len(clean_reason) < 2:
            raise HTTPException(status_code=422, detail="Mandatory cancellation/void reason is required")
        # Items already preparing/ready/served require approval authority (fnb:discounts:approve or billing:refund)
        if oi["item_status"] in ("PREPARING", "READY", "SERVED"):
            if not (ctx.has_permission("fnb:discounts:approve") or ctx.has_permission("billing:refund")):
                raise HTTPException(status_code=403, detail="Supervisor approval (fnb:discounts:approve) required to void an item already in preparation")
        await session.execute(
            text("UPDATE fnb.order_items SET item_status = 'CANCELLED', void_reason = :rsn, voided_by = :by, voided_at = NOW(), updated_at = NOW() WHERE id = :iid"),
            {"rsn": clean_reason, "by": ctx.email, "iid": item_id},
        )
        t_rows = (
            await session.execute(
                text(
                    "UPDATE fnb.preparation_ticket_items SET status = 'CANCELLED', "
                    "prep_notes = CASE WHEN prep_notes = '' THEN :pn ELSE prep_notes || ' | ' || :pn END, updated_at = NOW() "
                    "WHERE order_item_id = :iid RETURNING ticket_id"
                ),
                {"pn": f"VOID: {clean_reason}", "iid": item_id},
            )
        ).all()
        await session.execute(
            text(
                "INSERT INTO fnb.approvals (id, organization_id, property_id, order_id, order_item_id, action_type, requested_by, approved_by, reason, amount, status, decided_at) "
                "VALUES (:id, :org, :pid, :oid, :oiid, 'void', :rb, :ab, :rsn, :amt, 'approved', NOW())"
            ),
            {
                "id": str(uuid4()),
                "org": org_id,
                "pid": prop_id,
                "oid": oid_uuid,
                "oiid": item_id,
                "rb": ctx.email,
                "ab": ctx.email,
                "rsn": clean_reason,
                "amt": q2(oi["line_total"] or 0),
            },
        )
        for tr in t_rows:
            tid = str(tr[0])
            st_rows = (
                await session.execute(text("SELECT status FROM fnb.preparation_ticket_items WHERE ticket_id = :tid"), {"tid": tid})
            ).scalars().all()
            new_tst = derive_ticket_status_from_items(list(st_rows))
            await session.execute(
                text("UPDATE fnb.preparation_tickets SET ticket_status = :ts, updated_at = NOW() WHERE id = :tid"),
                {"ts": new_tst, "tid": tid},
            )
            await emit_fnb_event(
                session, org_id=org_id, prop_id=prop_id, outlet_id=str(ord_row["outlet_id"]),
                event_type="ticket.updated", payload={"ticketId": tid, "ticketStatus": new_tst, "voidedItemId": item_id, "reason": clean_reason},
            )
        await record_audit_log(
            session,
            organization_id=ctx.organization_id,
            actor_id=ctx.user_id,
            actor_email=ctx.email,
            actor_role=ctx.role,
            property_id=prop_id,
            action="fnb.item_voided",
            entity_ref=f"{ord_row['order_number']}:{oi['item_name']}",
            reason=clean_reason,
            ip_address=client_ip(request),
        )
    else:
        if oi["item_status"] not in ("NEW", "ACKNOWLEDGED") and body.quantity is not None and body.quantity != oi["quantity"]:
            raise HTTPException(status_code=409, detail="Cannot edit quantity directly once preparation started; add new items or void with reason")
        await session.execute(
            text("UPDATE fnb.order_items SET quantity = COALESCE(:q, quantity), prep_notes = COALESCE(:pn, prep_notes), updated_at = NOW() WHERE id = :iid"),
            {"q": body.quantity, "pn": body.prepNotes, "iid": item_id},
        )
        await session.execute(
            text("UPDATE fnb.preparation_ticket_items SET quantity = COALESCE(:q, quantity), prep_notes = COALESCE(:pn, prep_notes), updated_at = NOW() WHERE order_item_id = :iid"),
            {"q": body.quantity, "pn": body.prepNotes, "iid": item_id},
        )

    tax_rate = Decimal(str(ord_row["out_tax"] if ord_row["out_tax"] is not None else (ord_row["prop_tax"] or 0)))
    svc_rate = Decimal(str(ord_row["out_svc"] if ord_row["out_svc"] is not None else (ord_row["prop_svc"] or 0)))
    await _recompute_order_totals(
        session, org_id=org_id, order_id=oid_uuid, tax_rate_pct=tax_rate, svc_rate_pct=svc_rate, tax_mode=ord_row.get("tax_mode") or "exclusive"
    )
    t_stats = (
        await session.execute(text("SELECT ticket_status FROM fnb.preparation_tickets WHERE order_id = :oid"), {"oid": oid_uuid})
    ).scalars().all()
    if t_stats and all(s == "CANCELLED" for s in t_stats):
        await session.execute(text("UPDATE fnb.orders SET order_status = 'CANCELLED', updated_at = NOW() WHERE id = :oid"), {"oid": oid_uuid})
    res = await _serialize_single_order(session, org_id, oid_uuid)
    await session.commit()
    return res


@router.post("/api/v1/fnb/orders/{order_id}/transfer-table")
async def transfer_order_to_table(
    order_id: str,
    body: TransferTableRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("fnb:tables:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    """Transfer an active order and all its items/tickets safely to another table."""
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    ord_row = (
        await session.execute(
            text("SELECT id, property_id, outlet_id, order_number, table_id, order_status FROM fnb.orders WHERE organization_id = :org AND (CAST(id AS text) = :oid OR order_number = :oid) FOR UPDATE"),
            {"org": org_id, "oid": order_id},
        )
    ).mappings().first()
    if not ord_row:
        raise HTTPException(status_code=404, detail="Order not found")
    prop_id = str(ord_row["property_id"])
    ctx.assert_tenant_scope(org_id, prop_id)
    if ord_row["order_status"] in ("COMPLETED", "CANCELLED"):
        raise HTTPException(status_code=409, detail="Cannot transfer a closed or cancelled order")

    tgt = (
        await session.execute(
            text("SELECT id, table_number, status, active_order_id FROM fnb.tables WHERE id = :tid AND organization_id = :org AND property_id = :pid FOR UPDATE"),
            {"tid": body.targetTableId, "org": org_id, "pid": prop_id},
        )
    ).mappings().first()
    if not tgt:
        raise HTTPException(status_code=404, detail="Target table not found")
    if tgt["status"] == "OUT_OF_SERVICE":
        raise HTTPException(status_code=409, detail="Target table is OUT_OF_SERVICE")
    if tgt["active_order_id"] and str(tgt["active_order_id"]) != str(ord_row["id"]):
        raise HTTPException(status_code=409, detail=f"Table {tgt['table_number']} already has an active order")

    old_tid = str(ord_row["table_id"]) if ord_row["table_id"] else None
    oid_uuid = str(ord_row["id"])
    new_label = f"Table {tgt['table_number']}"
    await session.execute(
        text("UPDATE fnb.orders SET table_id = :tid, table_label = :tl, updated_at = NOW() WHERE id = :oid"),
        {"tid": body.targetTableId, "tl": new_label, "oid": oid_uuid},
    )
    if old_tid and old_tid != body.targetTableId:
        await session.execute(
            text("UPDATE fnb.tables SET active_order_id = NULL, status = 'AVAILABLE', updated_at = NOW() WHERE id = :tid AND active_order_id = :oid"),
            {"tid": old_tid, "oid": oid_uuid},
        )
    await session.execute(
        text("UPDATE fnb.tables SET active_order_id = :oid, status = 'OCCUPIED', updated_at = NOW() WHERE id = :tid"),
        {"oid": oid_uuid, "tid": body.targetTableId},
    )
    await emit_fnb_event(
        session, org_id=org_id, prop_id=prop_id, outlet_id=str(ord_row["outlet_id"]),
        event_type="table.updated", payload={"orderId": oid_uuid, "fromTableId": old_tid, "toTableId": body.targetTableId, "tableLabel": new_label},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="fnb.order_table_transferred",
        entity_ref=ord_row["order_number"],
        reason=body.reason,
        metadata={"targetTable": new_label},
        ip_address=client_ip(request),
    )
    res = await _serialize_single_order(session, org_id, oid_uuid)
    await session.commit()
    return res


@router.post("/api/v1/fnb/orders/{order_id}/request-bill")
async def request_order_bill(
    order_id: str,
    ctx: TenantContext = Depends(require_permission("fnb:orders:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    row = (
        await session.execute(
            text(
                "UPDATE fnb.orders SET bill_requested = TRUE, updated_at = NOW() "
                "WHERE organization_id = :org AND (CAST(id AS text) = :oid OR order_number = :oid) "
                "RETURNING id, property_id, outlet_id, order_number, table_id, total_amount"
            ),
            {"org": org_id, "oid": order_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Order not found")
    if row["table_id"]:
        await session.execute(text("UPDATE fnb.tables SET status = 'BILL_REQUESTED', updated_at = NOW() WHERE id = :tid"), {"tid": str(row["table_id"])})
    await emit_fnb_event(
        session, org_id=org_id, prop_id=str(row["property_id"]), outlet_id=str(row["outlet_id"]) if row["outlet_id"] else None,
        event_type="bill.requested", payload={"orderId": str(row["id"]), "orderNumber": row["order_number"], "totalAmount": float(row["total_amount"])},
    )
    await session.commit()
    await dispatch_fnb_expo_push(
        session, org_id=org_id, prop_id=str(row["property_id"]),
        title=f"Bill Requested · {row['order_number']}",
        body_text=f"Total {float(row['total_amount']):.2f} ready for settlement",
        data={"type": "fnb_bill_requested", "orderId": str(row["id"])},
    )
    return {"id": str(row["id"]), "orderNumber": row["order_number"], "billRequested": True}


@router.post("/api/v1/fnb/orders/{order_id}/apply-discount")
async def apply_order_discount(
    order_id: str,
    body: ApplyDiscountRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("fnb:discounts:approve")),
    session: AsyncSession = Depends(get_db_session),
):
    """Apply authorized discount, promo, or complimentary check write-off with approval trail."""
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    ord_row = (
        await session.execute(
            text(
                """
                SELECT o.*, p.tax_rate_pct AS prop_tax, p.service_charge_pct AS prop_svc, p.tax_mode,
                       out.tax_rate_pct AS out_tax, out.service_charge_pct AS out_svc
                FROM fnb.orders o
                JOIN prop.properties p ON p.id = o.property_id
                LEFT JOIN fnb.outlets out ON out.id = o.outlet_id
                WHERE o.organization_id = :org AND (CAST(o.id AS text) = :oid OR o.order_number = :oid)
                FOR UPDATE OF o
                """
            ),
            {"org": org_id, "oid": order_id},
        )
    ).mappings().first()
    if not ord_row:
        raise HTTPException(status_code=404, detail="Order not found")
    prop_id = str(ord_row["property_id"])
    ctx.assert_tenant_scope(org_id, prop_id)
    oid_uuid = str(ord_row["id"])
    base_sub = Decimal(str(ord_row["subtotal"] or 0)) + Decimal(str(ord_row["modifier_total"] or 0))

    if body.discountType == "complimentary":
        disc_amt = q2(base_sub + Decimal(str(ord_row["service_charge_total"] or 0)) + Decimal(str(ord_row["tax_total"] or 0)))
        lbl = f"Complimentary: {body.reason}"
    elif body.discountType == "percentage":
        pct = min(Decimal("100"), Decimal(str(body.discountValue)))
        disc_amt = q2(base_sub * pct / Decimal("100"))
        lbl = f"{pct}% Discount ({body.reason})"
    else:
        disc_amt = min(base_sub, q2(body.discountValue))
        lbl = f"Fixed Discount ({body.reason})"

    await session.execute(
        text("UPDATE fnb.orders SET discount_total = :d, applied_discount_lbl = :lbl, approved_by = :by WHERE id = :oid"),
        {"d": disc_amt, "lbl": lbl[:120], "by": ctx.email, "oid": oid_uuid},
    )
    await session.execute(
        text(
            "INSERT INTO fnb.approvals (id, organization_id, property_id, order_id, action_type, requested_by, approved_by, reason, amount, status, decided_at) "
            "VALUES (:id, :org, :pid, :oid, :act, :by, :by, :rsn, :amt, 'approved', NOW())"
        ),
        {
            "id": str(uuid4()),
            "org": org_id,
            "pid": prop_id,
            "oid": oid_uuid,
            "act": "complimentary" if body.discountType == "complimentary" else "discount",
            "by": ctx.email,
            "rsn": body.reason,
            "amt": disc_amt,
        },
    )
    tax_rate = Decimal(str(ord_row["out_tax"] if ord_row["out_tax"] is not None else (ord_row["prop_tax"] or 0)))
    svc_rate = Decimal(str(ord_row["out_svc"] if ord_row["out_svc"] is not None else (ord_row["prop_svc"] or 0)))
    await _recompute_order_totals(
        session, org_id=org_id, order_id=oid_uuid, tax_rate_pct=tax_rate, svc_rate_pct=svc_rate, tax_mode=ord_row.get("tax_mode") or "exclusive"
    )
    res = await _serialize_single_order(session, org_id, oid_uuid)
    await session.commit()
    return res


@router.get("/api/v1/fnb/room-service/in-house")
async def list_in_house_rooms_for_room_service(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("fnb:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """Fetch checked-in guests, reservations, and folios directly from PMS tables (zero duplicate records)."""
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT r.code AS reservation_code, r.room_number, r.guest_name, NULL::uuid AS guest_id,
                       r.check_in_date, r.check_out_date,
                       COALESCE(f.code, '') AS folio_code, COALESCE(f.balance_amount, 0) AS folio_balance
                FROM res.reservations r
                LEFT JOIN bil.folios f ON f.organization_id = r.organization_id AND f.reservation_id = r.code
                WHERE r.organization_id = :org AND r.property_id = :pid AND r.booking_status = 'Checked In'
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
            "guestId": str(r["guest_id"]) if r.get("guest_id") else None,
            "checkInDate": r["check_in_date"].isoformat() if r.get("check_in_date") else None,
            "checkOutDate": r["check_out_date"].isoformat() if r.get("check_out_date") else None,
            "folioCode": r["folio_code"],
            "folioBalance": float(r["folio_balance"] or 0),
        }
        for r in rows
    ]


# ---------------------------------------------------------------------------
# KOT / BOT & Configurable Station Display Queues
# ---------------------------------------------------------------------------
@router.get("/api/v1/fnb/tickets")
async def list_preparation_tickets(
    property_id: str | None = Query(default=None),
    ticket_kind: str | None = Query(default=None),  # KOT | BOT
    station_id: str | None = Query(default=None),
    outlet_id: str | None = Query(default=None),
    include_completed: bool = Query(default=False),
    ctx: TenantContext = Depends(require_permission("fnb:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    clauses = ["t.organization_id = :org", "t.property_id = :pid"]
    params: dict[str, Any] = {"org": str(ctx.organization_id), "pid": str(prop["id"])}
    if ticket_kind:
        clauses.append("t.ticket_kind = :tk")
        params["tk"] = ticket_kind.strip().upper()
    if station_id:
        clauses.append("t.station_id = :sid")
        params["sid"] = station_id
    if outlet_id:
        clauses.append("t.outlet_id = :oid")
        params["oid"] = outlet_id
    if not include_completed:
        clauses.append("t.ticket_status NOT IN ('SERVED','CANCELLED')")

    rows = (
        await session.execute(
            text(
                f"""
                SELECT t.*, s.name AS station_name, s.station_type, s.settings AS station_settings,
                       o.order_number, o.table_label, o.room_number, o.source, o.order_type, o.guest_name, o.notes AS order_notes,
                       COALESCE(out.name, '') AS outlet_name
                FROM fnb.preparation_tickets t
                JOIN fnb.preparation_stations s ON s.id = t.station_id
                JOIN fnb.orders o ON o.id = t.order_id
                LEFT JOIN fnb.outlets out ON out.id = t.outlet_id
                WHERE {' AND '.join(clauses)}
                ORDER BY CASE WHEN t.priority = 'vip' THEN 0 WHEN t.priority = 'rush' THEN 1 ELSE 2 END, t.created_at ASC
                """
            ),
            params,
        )
    ).mappings().all()

    t_ids = [str(r["id"]) for r in rows]
    items_by_tid: dict[str, list[dict[str, Any]]] = defaultdict(list)
    if t_ids:
        ti_rows = (
            await session.execute(
                text("SELECT * FROM fnb.preparation_ticket_items WHERE ticket_id = ANY(CAST(:tids AS uuid[])) ORDER BY id ASC"),
                {"tids": t_ids},
            )
        ).mappings().all()
        for ti in ti_rows:
            items_by_tid[str(ti["ticket_id"])].append(
                {
                    "id": str(ti["id"]),
                    "orderItemId": str(ti["order_item_id"]),
                    "name": ti["menu_item_name"],
                    "variantName": ti["variant_name"],
                    "quantity": int(ti["quantity"]),
                    "modifiers": list(ti["modifiers_json"] or []),
                    "prepNotes": ti["prep_notes"] or "",
                    "status": ti["status"],
                    "readyAt": ti["ready_at"].isoformat() if ti.get("ready_at") else None,
                }
            )

    now = datetime.now(timezone.utc)
    result = []
    for r in rows:
        created = r["created_at"]
        elapsed_sec = int((now - created).total_seconds()) if created else 0
        warn_min = int((r.get("station_settings") or {}).get("warnMinutes", 15))
        auto_delayed = bool(r["is_delayed"]) or (
            r["ticket_status"] in ("NEW", "ACKNOWLEDGED", "PREPARING") and elapsed_sec >= warn_min * 60
        )
        result.append(
            {
                "id": str(r["id"]),
                "ticketNumber": r["ticket_number"],
                "ticketKind": r["ticket_kind"],
                "ticketStatus": r["ticket_status"],
                "stationId": str(r["station_id"]),
                "stationName": r["station_name"],
                "stationType": r["station_type"],
                "orderId": str(r["order_id"]),
                "orderNumber": r["order_number"],
                "outletId": str(r["outlet_id"]) if r["outlet_id"] else None,
                "outletName": r["outlet_name"],
                "tableLabel": r["table_label"],
                "roomNumber": r["room_number"],
                "source": r["source"],
                "orderType": r["order_type"],
                "guestName": r["guest_name"],
                "orderNotes": r["order_notes"] or "",
                "internalNotes": r["internal_notes"] or "",
                "priority": r["priority"],
                "isAddendum": bool(r["is_addendum"]),
                "isDelayed": auto_delayed,
                "elapsedSeconds": max(0, elapsed_sec),
                "createdAt": created.isoformat() if created else None,
                "readyAt": r["ready_at"].isoformat() if r.get("ready_at") else None,
                "items": items_by_tid[str(r["id"])],
            }
        )
    return result


@router.patch("/api/v1/fnb/tickets/{ticket_id}/status")
async def update_preparation_ticket_status(
    ticket_id: str,
    body: TicketStatusUpdateRequest,
    ctx: TenantContext = Depends(require_permission("fnb:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """Transition KOT or BOT ticket status (including Recall) and sync parent order progress cleanly."""
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)

    trow = (
        await session.execute(
            text(
                """
                SELECT t.*, o.order_number, o.order_status, out.stock_deduction_mode
                FROM fnb.preparation_tickets t
                JOIN fnb.orders o ON o.id = t.order_id
                LEFT JOIN fnb.outlets out ON out.id = t.outlet_id
                WHERE t.organization_id = :org AND (CAST(t.id AS text) = :tid OR t.ticket_number = :tid)
                FOR UPDATE OF t
                """
            ),
            {"org": org_id, "tid": ticket_id},
        )
    ).mappings().first()
    if not trow:
        raise HTTPException(status_code=404, detail="Preparation ticket not found")

    if trow["ticket_kind"] == "BOT":
        if not (ctx.has_permission("fnb:bot:manage") or ctx.has_permission("fnb:kot:manage") or ctx.has_permission("fnb:orders:write")):
            raise HTTPException(status_code=403, detail="Insufficient permission to update BOT status")
    else:
        if not (ctx.has_permission("fnb:kot:manage") or ctx.has_permission("fnb:orders:write")):
            raise HTTPException(status_code=403, detail="Insufficient permission to update KOT status")

    try:
        new_st = validate_ticket_transition(trow["ticket_status"], body.status)
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc

    tid_uuid = str(trow["id"])
    oid_uuid = str(trow["order_id"])
    prop_id = str(trow["property_id"])

    await session.execute(
        text(
            """
            UPDATE fnb.preparation_tickets
            SET ticket_status = :st,
                internal_notes = COALESCE(:notes, internal_notes),
                assigned_staff_name = CASE WHEN assigned_staff_name = '' THEN :sname ELSE assigned_staff_name END,
                acknowledged_at = CASE WHEN :st = 'ACKNOWLEDGED' AND acknowledged_at IS NULL THEN NOW() ELSE acknowledged_at END,
                started_at = CASE WHEN :st = 'PREPARING' AND started_at IS NULL THEN NOW() ELSE started_at END,
                ready_at = CASE WHEN :st = 'READY' THEN NOW() ELSE ready_at END,
                served_at = CASE WHEN :st = 'SERVED' THEN NOW() ELSE served_at END,
                updated_at = NOW()
            WHERE id = :tid
            """
        ),
        {"st": new_st, "notes": body.internalNotes, "sname": ctx.full_name, "tid": tid_uuid},
    )

    if new_st in ("ACKNOWLEDGED", "PREPARING", "READY", "SERVED", "CANCELLED"):
        await session.execute(
            text(
                "UPDATE fnb.preparation_ticket_items SET status = :st, "
                "ready_at = CASE WHEN :st = 'READY' THEN NOW() ELSE ready_at END, "
                "served_at = CASE WHEN :st = 'SERVED' THEN NOW() ELSE served_at END, updated_at = NOW() "
                "WHERE ticket_id = :tid AND status <> 'CANCELLED'"
            ),
            {"st": new_st, "tid": tid_uuid},
        )
        await session.execute(
            text(
                "UPDATE fnb.order_items oi SET item_status = :st, updated_at = NOW() "
                "FROM fnb.preparation_ticket_items ti "
                "WHERE ti.order_item_id = oi.id AND ti.ticket_id = :tid AND oi.item_status <> 'CANCELLED'"
            ),
            {"st": new_st, "tid": tid_uuid},
        )

    # Recompute parent order status across ALL tickets (KOT + BOT)
    all_tstats = (
        await session.execute(text("SELECT ticket_status FROM fnb.preparation_tickets WHERE order_id = :oid"), {"oid": oid_uuid})
    ).scalars().all()
    new_ost = derive_order_status_from_tickets(list(all_tstats), trow["order_status"])
    await session.execute(text("UPDATE fnb.orders SET order_status = :ost, updated_at = NOW() WHERE id = :oid"), {"ost": new_ost, "oid": oid_uuid})

    if new_st == "READY" and (trow.get("stock_deduction_mode") or "on_submit") == "on_ready":
        await _deduct_stock_for_order_items(
            session, org_id=org_id, prop_id=prop_id, order_id=oid_uuid, order_number=trow["order_number"], actor_email=ctx.email
        )

    await session.execute(
        text(
            "INSERT INTO fnb.order_status_history (id, organization_id, property_id, order_id, ticket_id, entity_type, previous_status, new_status, reason, actor_email, actor_role) "
            "VALUES (:id, :org, :pid, :oid, :tid, 'ticket', :ps, :ns, :rsn, :em, :rl)"
        ),
        {
            "id": str(uuid4()),
            "org": org_id,
            "pid": prop_id,
            "oid": oid_uuid,
            "tid": tid_uuid,
            "ps": trow["ticket_status"],
            "ns": new_st,
            "rsn": body.reason.strip(),
            "em": ctx.email,
            "rl": ctx.role,
        },
    )
    await emit_fnb_event(
        session,
        org_id=org_id,
        prop_id=prop_id,
        outlet_id=str(trow["outlet_id"]) if trow.get("outlet_id") else None,
        station_id=str(trow["station_id"]),
        event_type="ticket.updated",
        payload={
            "ticketId": tid_uuid,
            "ticketNumber": trow["ticket_number"],
            "ticketKind": trow["ticket_kind"],
            "ticketStatus": new_st,
            "orderId": oid_uuid,
            "orderNumber": trow["order_number"],
            "orderStatus": new_ost,
        },
    )
    await session.commit()
    if new_st == "READY":
        await dispatch_fnb_expo_push(
            session,
            org_id=org_id,
            prop_id=prop_id,
            title=f"{trow['ticket_kind']} Ready · {trow['ticket_number']}",
            body_text=f"Order {trow['order_number']} is ready for pickup",
            data={"type": "fnb_ticket_ready", "orderId": oid_uuid, "ticketId": tid_uuid},
        )
    return {
        "ticketId": tid_uuid,
        "ticketNumber": trow["ticket_number"],
        "ticketStatus": new_st,
        "orderId": oid_uuid,
        "orderStatus": new_ost,
    }


@router.patch("/api/v1/fnb/tickets/{ticket_id}/items/{ticket_item_id}")
async def update_ticket_item_status(
    ticket_id: str,
    ticket_item_id: str,
    body: TicketItemStatusUpdateRequest,
    ctx: TenantContext = Depends(require_permission("fnb:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """Mark individual KOT/BOT item ready/preparing; auto-derives PARTIALLY_READY vs READY on ticket & parent order."""
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)

    trow = (
        await session.execute(
            text(
                "SELECT t.*, o.order_number, o.order_status FROM fnb.preparation_tickets t JOIN fnb.orders o ON o.id = t.order_id "
                "WHERE t.organization_id = :org AND (CAST(t.id AS text) = :tid OR t.ticket_number = :tid) FOR UPDATE OF t"
            ),
            {"org": org_id, "tid": ticket_id},
        )
    ).mappings().first()
    if not trow:
        raise HTTPException(status_code=404, detail="Ticket not found")
    tid_uuid = str(trow["id"])
    oid_uuid = str(trow["order_id"])
    prop_id = str(trow["property_id"])

    ti = (
        await session.execute(
            text("SELECT id, order_item_id, menu_item_name FROM fnb.preparation_ticket_items WHERE id = :tiid AND ticket_id = :tid FOR UPDATE"),
            {"tiid": ticket_item_id, "tid": tid_uuid},
        )
    ).mappings().first()
    if not ti:
        raise HTTPException(status_code=404, detail="Ticket item not found")

    await session.execute(
        text(
            "UPDATE fnb.preparation_ticket_items SET status = :st, "
            "ready_at = CASE WHEN :st = 'READY' THEN NOW() ELSE ready_at END, "
            "served_at = CASE WHEN :st = 'SERVED' THEN NOW() ELSE served_at END, updated_at = NOW() "
            "WHERE id = :tiid"
        ),
        {"st": body.status, "tiid": ticket_item_id},
    )
    await session.execute(
        text("UPDATE fnb.order_items SET item_status = :st, updated_at = NOW() WHERE id = :oiid"),
        {"st": body.status, "oiid": str(ti["order_item_id"])},
    )

    all_item_stats = (
        await session.execute(text("SELECT status FROM fnb.preparation_ticket_items WHERE ticket_id = :tid"), {"tid": tid_uuid})
    ).scalars().all()
    new_tst = derive_ticket_status_from_items(list(all_item_stats), trow["ticket_status"])
    await session.execute(
        text(
            "UPDATE fnb.preparation_tickets SET ticket_status = :st, "
            "ready_at = CASE WHEN :st = 'READY' THEN NOW() ELSE ready_at END, updated_at = NOW() WHERE id = :tid"
        ),
        {"st": new_tst, "tid": tid_uuid},
    )

    all_tstats = (
        await session.execute(text("SELECT ticket_status FROM fnb.preparation_tickets WHERE order_id = :oid"), {"oid": oid_uuid})
    ).scalars().all()
    new_ost = derive_order_status_from_tickets(list(all_tstats), trow["order_status"])
    await session.execute(text("UPDATE fnb.orders SET order_status = :ost, updated_at = NOW() WHERE id = :oid"), {"ost": new_ost, "oid": oid_uuid})

    await emit_fnb_event(
        session,
        org_id=org_id,
        prop_id=prop_id,
        outlet_id=str(trow["outlet_id"]) if trow.get("outlet_id") else None,
        station_id=str(trow["station_id"]),
        event_type="item.updated",
        payload={
            "ticketId": tid_uuid,
            "ticketNumber": trow["ticket_number"],
            "ticketKind": trow["ticket_kind"],
            "ticketItemId": ticket_item_id,
            "itemName": ti["menu_item_name"],
            "itemStatus": body.status,
            "ticketStatus": new_tst,
            "orderId": oid_uuid,
            "orderStatus": new_ost,
        },
    )
    await session.commit()
    return {
        "ticketId": tid_uuid,
        "ticketStatus": new_tst,
        "ticketItemId": ticket_item_id,
        "itemStatus": body.status,
        "orderId": oid_uuid,
        "orderStatus": new_ost,
    }


# ---------------------------------------------------------------------------
# Public Guest QR Ordering Endpoints (Zero Staff Dashboard / Zero Guest PII)
# ---------------------------------------------------------------------------
@router.get("/api/v1/public/fnb/qr/{token}")
async def public_qr_menu_bootstrap(
    token: str,
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    qrow = (
        await session.execute(
            text(
                """
                SELECT q.*, o.name AS outlet_name, o.description AS outlet_desc, o.outlet_type,
                       o.currency, o.order_enabled, o.qr_ordering_enabled,
                       o.tax_rate_pct AS out_tax, o.service_charge_pct AS out_svc,
                       p.name AS hotel_name, p.currency_code AS prop_curr, p.tax_rate_pct AS prop_tax, p.service_charge_pct AS prop_svc,
                       COALESCE(t.table_number, '') AS table_number
                FROM fnb.qr_tokens q
                JOIN prop.properties p ON p.id = q.property_id
                LEFT JOIN fnb.outlets o ON o.id = q.outlet_id
                LEFT JOIN fnb.tables t ON t.id = q.table_id
                WHERE q.token = :tok AND q.is_active = TRUE
                """
            ),
            {"tok": token.strip()},
        )
    ).mappings().first()
    if not qrow:
        raise HTTPException(status_code=404, detail="Invalid or expired QR menu token")
    if not qrow.get("qr_ordering_enabled", True) or not qrow.get("order_enabled", True):
        raise HTTPException(status_code=403, detail="QR ordering is currently paused for this outlet")

    org_id = str(qrow["organization_id"])
    prop_id = str(qrow["property_id"])
    outlet_id = str(qrow["outlet_id"]) if qrow.get("outlet_id") else None
    await set_tenant_rls_context(session, org_id)
    await session.execute(text("UPDATE fnb.qr_tokens SET scan_count = scan_count + 1 WHERE id = :id"), {"id": str(qrow["id"])})
    items = await load_full_menu_items(session, org_id=org_id, prop_id=prop_id, outlet_id=outlet_id, only_available=True)
    cats = (
        await session.execute(
            text(
                "SELECT id, name, description, image_url FROM fnb.categories "
                "WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE "
                "AND (outlet_id IS NULL OR outlet_id = :oid) ORDER BY display_order ASC, name ASC"
            ),
            {"org": org_id, "pid": prop_id, "oid": outlet_id},
        )
    ).mappings().all()
    await session.commit()

    return {
        "hotelName": qrow["hotel_name"],
        "outletId": outlet_id,
        "outletName": qrow["outlet_name"] or "Dining Menu",
        "outletType": qrow["outlet_type"] or "restaurant",
        "tableId": str(qrow["table_id"]) if qrow.get("table_id") else None,
        "tableNumber": qrow["table_number"] or "",
        "roomNumber": qrow["room_number"] or "",
        "label": qrow["label"],
        "qrType": qrow["qr_type"],
        "currency": qrow["currency"] or qrow["prop_curr"] or "USD",
        "taxRatePct": float(qrow["out_tax"] if qrow["out_tax"] is not None else (qrow["prop_tax"] or 0)),
        "serviceChargePct": float(qrow["out_svc"] if qrow["out_svc"] is not None else (qrow["prop_svc"] or 0)),
        "categories": [
            {"id": str(c["id"]), "name": c["name"], "description": c["description"], "imageUrl": c["image_url"]}
            for c in cats
        ],
        "menuItems": items,
    }


@router.post("/api/v1/public/fnb/qr/{token}/orders", status_code=status.HTTP_201_CREATED)
async def public_qr_submit_order(
    token: str,
    body: PublicQrOrderRequest,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    session: AsyncSession = Depends(get_db_session),
):
    """Submit a guest QR order through the exact same central order engine + KOT/BOT splitter."""
    await ensure_phase10_schema(session)
    await ensure_phase28_fnb_schema(session)
    qrow = (
        await session.execute(
            text(
                """
                SELECT q.*, p.id AS prop_id, p.name AS prop_name, p.slug, p.currency_code, p.tax_mode, p.tax_rate_pct, p.service_charge_pct
                FROM fnb.qr_tokens q
                JOIN prop.properties p ON p.id = q.property_id
                WHERE q.token = :tok AND q.is_active = TRUE
                """
            ),
            {"tok": token.strip()},
        )
    ).mappings().first()
    if not qrow or not qrow.get("outlet_id"):
        raise HTTPException(status_code=404, detail="Invalid QR ordering token")

    org_id = str(qrow["organization_id"])
    await set_tenant_rls_context(session, org_id)
    order_type = "room_service" if (qrow["qr_type"] == "room" and qrow["room_number"]) else ("takeaway" if qrow["qr_type"] == "takeaway" else "dine_in")
    req_body = CreateFnbOrderRequest(
        propertyId=str(qrow["property_id"]),
        outletId=str(qrow["outlet_id"]),
        orderType=order_type,
        source="qr",
        tableId=str(qrow["table_id"]) if qrow.get("table_id") else None,
        roomNumber=qrow.get("room_number") or "",
        guestName=body.guestName,
        guestCount=body.guestCount,
        notes=body.notes,
        promoCode=body.promoCode,
        idempotencyKey=idempotency_key or body.idempotencyKey,
        items=body.items,
    )
    prop_dict = {
        "id": qrow["prop_id"],
        "name": qrow["prop_name"],
        "slug": qrow["slug"],
        "currency_code": qrow["currency_code"],
        "tax_mode": qrow["tax_mode"],
        "tax_rate_pct": qrow["tax_rate_pct"],
        "service_charge_pct": qrow["service_charge_pct"],
    }
    return await _create_fnb_order_core(
        session,
        org_id=org_id,
        prop=prop_dict,
        body=req_body,
        actor_email=f"qr:{token[:12]}",
        actor_role="guest_qr",
        ip_addr=client_ip(request),
        idempotency_key=idempotency_key or body.idempotencyKey,
    )


@router.get("/api/v1/public/fnb/qr/{token}/orders/{order_number}")
async def public_qr_order_tracker(
    token: str,
    order_number: str,
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    qrow = (
        await session.execute(
            text("SELECT organization_id, outlet_id, table_id FROM fnb.qr_tokens WHERE token = :tok AND is_active = TRUE"),
            {"tok": token.strip()},
        )
    ).mappings().first()
    if not qrow:
        raise HTTPException(status_code=404, detail="Invalid QR token")
    org_id = str(qrow["organization_id"])
    await set_tenant_rls_context(session, org_id)
    ord_row = (
        await session.execute(
            text(
                "SELECT id, order_number, order_status, payment_status, subtotal, tax_total, service_charge_total, discount_total, total_amount, currency "
                "FROM fnb.orders WHERE organization_id = :org AND order_number = :onum AND outlet_id = :oid"
            ),
            {"org": org_id, "onum": order_number, "oid": str(qrow["outlet_id"])},
        )
    ).mappings().first()
    if not ord_row:
        raise HTTPException(status_code=404, detail="Order not found")

    tks = (
        await session.execute(
            text(
                "SELECT t.ticket_kind, t.ticket_status, s.name AS station_name FROM fnb.preparation_tickets t "
                "JOIN fnb.preparation_stations s ON s.id = t.station_id WHERE t.order_id = :oid"
            ),
            {"oid": str(ord_row["id"])},
        )
    ).mappings().all()
    return {
        "orderNumber": ord_row["order_number"],
        "orderStatus": ord_row["order_status"],
        "paymentStatus": ord_row["payment_status"],
        "currency": ord_row["currency"],
        "totalAmount": float(ord_row["total_amount"] or 0),
        "tickets": [{"stationName": t["station_name"], "kind": t["ticket_kind"], "status": t["ticket_status"]} for t in tks],
    }
