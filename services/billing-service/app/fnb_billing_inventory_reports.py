"""VORWIK F&B Phase 5, 6 & 8 Router: Billing/Splits, Room Folio Sync, Cash Shifts, Inventory/Recipes & Analytics."""

from __future__ import annotations

import json
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.database import get_db_session, set_tenant_rls_context
from vorvik_shared.domain import to_money
from vorvik_shared.fnb_domain import (
    compute_payment_status,
    convert_recipe_qty_to_stock_unit,
    q2,
    q4,
)
from vorvik_shared.phase10_schema import ensure_phase10_schema
from vorvik_shared.phase28_fnb_schema import ensure_phase28_fnb_schema
from vorvik_shared.security import TenantContext, require_permission

from fnb_foundation import client_ip, emit_fnb_event, resolve_fnb_property

router = APIRouter(tags=["fnb-billing-inventory-reports"])


# ---------------------------------------------------------------------------
# Request Models
# ---------------------------------------------------------------------------
class SplitBillCreateRequest(BaseModel):
    mode: str = Field(default="equal", pattern="^(full|equal|by_item)$")
    parts: int = Field(default=2, ge=2, le=12)
    groups: list[dict[str, Any]] = Field(default_factory=list)  # [{guestLabel, itemIds}]


class SettlePaymentLine(BaseModel):
    paymentMethod: str = Field(pattern="^(Cash|Card|Bank Transfer|Room Charge|Other)$")
    amount: float = Field(gt=0)
    referenceNo: str = Field(default="", max_length=120)
    splitBillId: str | None = None
    shiftId: str | None = None


class SettleOrderRequest(BaseModel):
    payments: list[SettlePaymentLine] = Field(min_length=1)
    reservationCode: str | None = None
    roomNumber: str | None = None
    idempotencyKey: str | None = Field(default=None, max_length=160)


class RoomChargeRequest(BaseModel):
    reservationCode: str | None = None
    roomNumber: str | None = None
    windowNo: int = Field(default=1, ge=1, le=2)
    idempotencyKey: str | None = Field(default=None, max_length=160)


class FnbRefundRequest(BaseModel):
    amount: float = Field(gt=0)
    reason: str = Field(min_length=3, max_length=240)
    paymentMethod: str = Field(default="Cash", pattern="^(Cash|Card|Bank Transfer|Room Charge|Other)$")


class RegisterCreateRequest(BaseModel):
    propertyId: str | None = None
    outletId: str | None = None
    code: str = Field(min_length=2, max_length=32)
    name: str = Field(min_length=2, max_length=100)
    location: str = Field(default="", max_length=100)


class CashShiftOpenRequest(BaseModel):
    propertyId: str | None = None
    registerId: str
    outletId: str | None = None
    openingBalance: float = Field(default=0.0, ge=0.0)


class CashShiftAdjustRequest(BaseModel):
    amountDelta: float
    reason: str = Field(min_length=2, max_length=240)


class CashShiftCloseRequest(BaseModel):
    actualCash: float = Field(ge=0.0)
    closingNotes: str = Field(default="", max_length=400)


class IngredientUpsertRequest(BaseModel):
    propertyId: str | None = None
    sku: str = Field(default="", max_length=48)
    ingredientName: str = Field(min_length=2, max_length=160)
    category: str = Field(default="Produce & Vegetables", max_length=64)
    unit: str = Field(default="kg", max_length=24)
    purchaseUnit: str = Field(default="kg", max_length=24)
    conversionFactor: float = Field(default=1.0, gt=0)
    currentStock: float = Field(default=0.0, ge=0.0)
    minParLevel: float = Field(default=5.0, ge=0.0)
    lastUnitCost: float = Field(default=0.0, ge=0.0)
    storageLocation: str = Field(default="Main Store", max_length=80)
    expiryDate: date | None = None
    preventNegativeStock: bool = True


class StockAdjustmentRequest(BaseModel):
    propertyId: str | None = None
    inventoryItemId: str
    movementType: str = Field(pattern="^(purchase|adjustment|waste|transfer|reversal)$")
    quantityDelta: float  # negative for waste/outflow, positive for purchase/restock
    unit: str | None = None
    unitCost: float | None = Field(default=None, ge=0)
    storageLocation: str | None = None
    reason: str = Field(min_length=2, max_length=240)


class RecipeUpsertRequest(BaseModel):
    propertyId: str | None = None
    menuItemId: str
    inventoryItemId: str
    qtyPerUnit: float = Field(gt=0)
    unit: str = Field(default="kg", max_length=24)


class SupplierCreateRequest(BaseModel):
    propertyId: str | None = None
    name: str = Field(min_length=2, max_length=160)
    contactName: str = Field(default="", max_length=120)
    phone: str = Field(default="", max_length=48)
    email: str = Field(default="", max_length=160)
    paymentTerms: str = Field(default="Net 15", max_length=80)


class PurchaseOrderItemInput(BaseModel):
    inventoryItemId: str
    quantity: float = Field(gt=0)
    unit: str = Field(default="kg", max_length=24)
    unitCost: float = Field(ge=0)


class PurchaseOrderCreateRequest(BaseModel):
    propertyId: str | None = None
    supplierId: str | None = None
    supplierName: str = Field(min_length=2, max_length=160)
    notes: str = Field(default="", max_length=300)
    items: list[PurchaseOrderItemInput] = Field(min_length=1)


class PromotionCreateRequest(BaseModel):
    propertyId: str | None = None
    outletId: str | None = None
    code: str = Field(min_length=2, max_length=40)
    name: str = Field(min_length=2, max_length=140)
    promoType: str = Field(default="percentage", pattern="^(percentage|fixed|happy_hour|item_discount|category_discount|staff_discount)$")
    discountValue: float = Field(ge=0)
    targetCategoryId: str | None = None
    targetMenuItemId: str | None = None
    startTime: str = Field(default="", max_length=8)
    endTime: str = Field(default="", max_length=8)
    daysOfWeek: list[int] = Field(default_factory=lambda: [0, 1, 2, 3, 4, 5, 6])
    validFrom: date | None = None
    validTo: date | None = None
    minOrderAmount: float = Field(default=0.0, ge=0.0)
    requiresApproval: bool = False


class PrintConfigCreateRequest(BaseModel):
    propertyId: str | None = None
    stationId: str | None = None
    outletId: str | None = None
    printerName: str = Field(min_length=2, max_length=100)
    printerRole: str = Field(default="kot", pattern="^(kot|bot|receipt|cashier)$")
    connectionType: str = Field(default="network_escpos", pattern="^(network_escpos|usb_bridge|cloud_relay|browser)$")
    endpointUri: str = Field(default="", max_length=200)
    paperWidthMm: int = Field(default=80)


# ---------------------------------------------------------------------------
# Helpers: PMS Guest Folio Recompute & Table Release
# ---------------------------------------------------------------------------
async def _recompute_pms_folio(session: AsyncSession, org_id: str, folio_id: str, reservation_code: str) -> Decimal:
    rows = (
        await session.execute(
            text("SELECT amount, is_credit, is_voided FROM bil.folio_items WHERE folio_id = :fid AND organization_id = :org"),
            {"fid": folio_id, "org": org_id},
        )
    ).mappings().all()
    charges = Decimal("0.00")
    credits = Decimal("0.00")
    for r in rows:
        if r.get("is_voided"):
            continue
        amt = to_money(r["amount"])
        if r["is_credit"] or amt < Decimal("0.00"):
            credits += abs(amt)
        else:
            charges += amt
    bal = to_money(max(Decimal("0.00"), charges - credits))
    st = "Settled" if bal == Decimal("0.00") and charges > Decimal("0.00") else ("Partial" if credits > Decimal("0.00") else "Open")
    await session.execute(
        text("UPDATE bil.folios SET total_amount = :tot, balance_amount = :bal, status = :st WHERE id = :fid"),
        {"tot": charges, "bal": bal, "st": st, "fid": folio_id},
    )
    try:
        async with session.begin_nested():
            await session.execute(
                text("UPDATE ops.front_desk_items SET balance = :bal WHERE organization_id = :org AND code = :rc"),
                {"bal": bal, "org": org_id, "rc": reservation_code},
            )
    except Exception:
        pass
    return bal


async def _post_order_to_pms_folio(
    session: AsyncSession,
    *,
    org_id: str,
    prop_id: str,
    ord_row: dict[str, Any],
    amount: Decimal,
    room_number: str | None,
    reservation_code: str | None,
    window_no: int,
    actor_email: str,
) -> tuple[str, str, str, Decimal]:
    """Post an F&B charge to an active in-house guest's bil.folios row idempotently."""
    rc = (reservation_code or ord_row.get("reservation_code") or "").strip()
    rn = (room_number or ord_row.get("room_number") or "").strip()

    folio = (
        await session.execute(
            text(
                """
                SELECT f.id, f.code, f.reservation_id, f.currency, r.room_number, r.guest_name, r.booking_status
                FROM res.reservations r
                JOIN bil.folios f ON f.organization_id = r.organization_id AND f.reservation_id = r.code
                WHERE r.organization_id = :org AND r.property_id = :pid
                  AND r.booking_status = 'Checked In'
                  AND (:rc = '' OR r.code = :rc)
                  AND (:rn = '' OR r.room_number = :rn)
                ORDER BY r.check_in_date DESC LIMIT 1
                FOR UPDATE OF f
                """
            ),
            {"org": org_id, "pid": prop_id, "rc": rc, "rn": rn},
        )
    ).mappings().first()
    if not folio:
        raise HTTPException(
            status_code=409,
            detail="No Checked-In guest reservation & open folio found for room charge",
        )

    folio_id = str(folio["id"])
    folio_code = folio["code"]
    src_ref = f"fnb_order:{ord_row['id']}"

    # Idempotent check: never double-post the same F&B order to a guest folio
    try:
        async with session.begin_nested():
            dup = (
                await session.execute(
                    text(
                        "SELECT id FROM bil.folio_items WHERE organization_id = :org AND folio_id = :fid AND source_ref = :sr AND is_voided = FALSE LIMIT 1"
                    ),
                    {"org": org_id, "fid": folio_id, "sr": src_ref},
                )
            ).first()
            if dup:
                bal_cur = await _recompute_pms_folio(session, org_id, folio_id, folio["reservation_id"])
                return folio_code, folio["reservation_id"], str(dup[0]), bal_cur
    except Exception:
        pass

    fi_id = str(uuid4())
    label = f"F&B {ord_row['order_number']} ({ord_row['table_label'] or 'Dining'})"[:250]

    await session.execute(
        text(
            """
            INSERT INTO bil.folio_items (
                id, organization_id, folio_id, label, amount, currency,
                is_credit, window_no, category, charge_date, tax_amount, posted_by
            )
            VALUES (:id, :org, :fid, :lbl, :amt, :cur, FALSE, :win, 'fnb', :cd, :tax, :by)
            """
        ),
        {
            "id": fi_id,
            "org": org_id,
            "fid": folio_id,
            "lbl": label,
            "amt": q2(amount),
            "cur": (ord_row.get("currency") or folio.get("currency") or "USD")[:3],
            "win": window_no,
            "cd": date.today(),
            "tax": q2(ord_row.get("tax_total") or 0),
            "by": actor_email,
        },
    )
    try:
        async with session.begin_nested():
            await session.execute(
                text(
                    "UPDATE bil.folio_items SET source_module = 'fnb', source_ref = :sr, service_date = :cd, business_date = :cd WHERE id = :id"
                ),
                {"sr": src_ref, "cd": date.today(), "id": fi_id},
            )
    except Exception:
        pass
    new_bal = await _recompute_pms_folio(session, org_id, folio_id, folio["reservation_id"])
    await session.execute(
        text(
            "UPDATE fnb.orders SET folio_code = :fc, reservation_code = :rc, room_number = :rn, guest_name = :gn "
            "WHERE id = :oid"
        ),
        {
            "fc": folio_code,
            "rc": folio["reservation_id"],
            "rn": folio["room_number"],
            "gn": folio["guest_name"],
            "oid": str(ord_row["id"]),
        },
    )
    return folio_code, folio["reservation_id"], fi_id, new_bal


# ---------------------------------------------------------------------------
# Billing: Split Checks, Multi-Method Settlement, Room Charge & Refunds
# ---------------------------------------------------------------------------
@router.post("/api/v1/fnb/orders/{order_id}/split-bills")
async def create_split_bills(
    order_id: str,
    body: SplitBillCreateRequest,
    ctx: TenantContext = Depends(require_permission("fnb:billing:settle")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)

    ord_row = (
        await session.execute(
            text("SELECT * FROM fnb.orders WHERE organization_id = :org AND (CAST(id AS text) = :oid OR order_number = :oid) FOR UPDATE"),
            {"org": org_id, "oid": order_id},
        )
    ).mappings().first()
    if not ord_row:
        raise HTTPException(status_code=404, detail="Order not found")
    oid_uuid = str(ord_row["id"])
    prop_id = str(ord_row["property_id"])
    ctx.assert_tenant_scope(org_id, prop_id)

    if q2(ord_row["paid_amount"] or 0) > Decimal("0.00"):
        raise HTTPException(status_code=409, detail="Cannot re-split an order that already has recorded payments")

    await session.execute(text("DELETE FROM fnb.split_bills WHERE order_id = :oid AND organization_id = :org"), {"oid": oid_uuid, "org": org_id})

    created: list[dict[str, Any]] = []
    tot = q2(ord_row["total_amount"])
    if body.mode == "equal":
        each = q2(tot / Decimal(body.parts))
        rem = q2(tot - (each * Decimal(body.parts - 1)))
        for idx in range(body.parts):
            amt = rem if idx == body.parts - 1 else each
            sid = str(uuid4())
            bcode = f"{ord_row['order_number']}-S{idx + 1}"
            await session.execute(
                text(
                    "INSERT INTO fnb.split_bills (id, organization_id, property_id, order_id, bill_code, split_mode, amount_due, guest_label) "
                    "VALUES (:id, :org, :pid, :oid, :bc, 'equal', :amt, :gl)"
                ),
                {"id": sid, "org": org_id, "pid": prop_id, "oid": oid_uuid, "bc": bcode, "amt": amt, "gl": f"Split {idx + 1}/{body.parts}"},
            )
            created.append({"id": sid, "billCode": bcode, "amountDue": float(amt), "amountPaid": 0.0, "status": "UNPAID", "guestLabel": f"Split {idx + 1}/{body.parts}"})
    elif body.mode == "by_item":
        if not body.groups:
            raise HTTPException(status_code=422, detail="by_item split requires groups with itemIds")
        items = (
            await session.execute(
                text("SELECT id, line_total FROM fnb.order_items WHERE order_id = :oid AND item_status <> 'CANCELLED'"),
                {"oid": oid_uuid},
            )
        ).mappings().all()
        price_map = {str(i["id"]): q2(i["line_total"]) for i in items}
        assigned = 0
        for idx, g in enumerate(body.groups):
            iids = [str(x) for x in (g.get("itemIds") or [])]
            g_amt = sum((price_map.get(i, Decimal("0.00")) for i in iids), Decimal("0.00"))
            assigned += len(iids)
            sid = str(uuid4())
            bcode = f"{ord_row['order_number']}-C{idx + 1}"
            gl = str(g.get("guestLabel") or f"Guest {idx + 1}")[:80]
            await session.execute(
                text(
                    "INSERT INTO fnb.split_bills (id, organization_id, property_id, order_id, bill_code, split_mode, item_ids, amount_due, guest_label) "
                    "VALUES (:id, :org, :pid, :oid, :bc, 'by_item', CAST(:iids AS jsonb), :amt, :gl)"
                ),
                {"id": sid, "org": org_id, "pid": prop_id, "oid": oid_uuid, "bc": bcode, "iids": json.dumps(iids), "amt": q2(g_amt), "gl": gl},
            )
            created.append({"id": sid, "billCode": bcode, "amountDue": float(g_amt), "amountPaid": 0.0, "status": "UNPAID", "guestLabel": gl, "itemIds": iids})
        if assigned == 0:
            raise HTTPException(status_code=422, detail="No valid items assigned to split bills")
    else:
        sid = str(uuid4())
        bcode = f"{ord_row['order_number']}-B1"
        await session.execute(
            text(
                "INSERT INTO fnb.split_bills (id, organization_id, property_id, order_id, bill_code, split_mode, amount_due, guest_label) "
                "VALUES (:id, :org, :pid, :oid, :bc, 'full', :amt, 'Full Check')"
            ),
            {"id": sid, "org": org_id, "pid": prop_id, "oid": oid_uuid, "bc": bcode, "amt": tot},
        )
        created.append({"id": sid, "billCode": bcode, "amountDue": float(tot), "amountPaid": 0.0, "status": "UNPAID", "guestLabel": "Full Check"})

    await session.commit()
    return {"orderNumber": ord_row["order_number"], "splits": created}


@router.post("/api/v1/fnb/orders/{order_id}/settle")
async def settle_fnb_order(
    order_id: str,
    body: SettleOrderRequest,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ctx: TenantContext = Depends(require_permission("fnb:billing:settle")),
    session: AsyncSession = Depends(get_db_session),
):
    """Process single, partial, or multi-method split payments cleanly and prevent duplicate postings."""
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)

    ord_row = (
        await session.execute(
            text("SELECT * FROM fnb.orders WHERE organization_id = :org AND (CAST(id AS text) = :oid OR order_number = :oid) FOR UPDATE"),
            {"org": org_id, "oid": order_id},
        )
    ).mappings().first()
    if not ord_row:
        raise HTTPException(status_code=404, detail="Order not found")
    prop_id = str(ord_row["property_id"])
    ctx.assert_tenant_scope(org_id, prop_id)
    oid_uuid = str(ord_row["id"])

    if ord_row["order_status"] == "CANCELLED":
        raise HTTPException(status_code=409, detail="Cannot settle a cancelled order")

    ikey = idempotency_key or body.idempotencyKey
    if ikey:
        prev = (
            await session.execute(
                text("SELECT id, amount, payment_method FROM fnb.payments WHERE organization_id = :org AND order_id = :oid AND idempotency_key LIKE :pfx"),
                {"org": org_id, "oid": oid_uuid, "pfx": f"{ikey}%"},
            )
        ).mappings().all()
        if prev:
            return {
                "id": oid_uuid,
                "orderNumber": ord_row["order_number"],
                "paymentStatus": ord_row["payment_status"],
                "paidAmount": float(ord_row["paid_amount"] or 0),
                "balanceDue": float(ord_row["balance_due"] or 0),
                "idempotent": True,
            }

    cur_balance = q2(ord_row["balance_due"] or 0)
    if cur_balance <= Decimal("0.00") and ord_row["payment_status"] == "PAID":
        raise HTTPException(status_code=409, detail="Order is already fully PAID")

    incoming_sum = sum((q2(p.amount) for p in body.payments), Decimal("0.00"))
    if incoming_sum > cur_balance + Decimal("0.01"):
        raise HTTPException(
            status_code=422,
            detail=f"Payment total ({incoming_sum}) exceeds remaining order balance ({cur_balance})",
        )

    # Active open cash shift for this cashier / property
    open_shift = (
        await session.execute(
            text(
                "SELECT id FROM fnb.cashier_shifts WHERE organization_id = :org AND property_id = :pid AND status = 'OPEN' ORDER BY opened_at DESC LIMIT 1"
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).first()
    def_shift_id = str(open_shift[0]) if open_shift else None

    recorded_payments = []
    for idx, p in enumerate(body.payments):
        amt = q2(p.amount)
        pid_pay = str(uuid4())
        line_ikey = f"{ikey}:{idx}" if ikey else None
        shift_id = p.shiftId or def_shift_id
        folio_code = ""
        folio_item_id = None

        if p.paymentMethod == "Room Charge":
            folio_code, _rc, folio_item_id, _nb = await _post_order_to_pms_folio(
                session,
                org_id=org_id,
                prop_id=prop_id,
                ord_row=dict(ord_row),
                amount=amt,
                room_number=body.roomNumber,
                reservation_code=body.reservationCode,
                window_no=1,
                actor_email=ctx.email,
            )

        await session.execute(
            text(
                """
                INSERT INTO fnb.payments (
                    id, organization_id, property_id, order_id, split_bill_id, shift_id,
                    payment_method, amount, reference_no, folio_code, folio_item_id, idempotency_key, processed_by
                )
                VALUES (:id, :org, :pid, :oid, :sbid, :shid, :pm, :amt, :ref, :fc, :fiid, :ik, :by)
                """
            ),
            {
                "id": pid_pay,
                "org": org_id,
                "pid": prop_id,
                "oid": oid_uuid,
                "sbid": p.splitBillId,
                "shid": shift_id,
                "pm": p.paymentMethod,
                "amt": amt,
                "ref": p.referenceNo.strip(),
                "fc": folio_code,
                "fiid": folio_item_id,
                "ik": line_ikey,
                "by": ctx.email,
            },
        )
        if p.splitBillId:
            await session.execute(
                text(
                    "UPDATE fnb.split_bills SET amount_paid = amount_paid + :amt, "
                    "status = CASE WHEN amount_paid + :amt >= amount_due THEN 'PAID' ELSE 'PARTIALLY_PAID' END "
                    "WHERE id = :sbid AND organization_id = :org"
                ),
                {"amt": amt, "sbid": p.splitBillId, "org": org_id},
            )
        if shift_id:
            if p.paymentMethod == "Cash":
                await session.execute(
                    text("UPDATE fnb.cashier_shifts SET cash_sales = cash_sales + :a, expected_cash = expected_cash + :a WHERE id = :sid"),
                    {"a": amt, "sid": shift_id},
                )
                try:
                    async with session.begin_nested():
                        reg_row = (
                            await session.execute(text("SELECT register_id FROM fnb.cashier_shifts WHERE id = :sid"), {"sid": shift_id})
                        ).first()
                        if reg_row:
                            await session.execute(
                                text(
                                    "INSERT INTO bil.cash_movements (id, organization_id, property_id, register_id, shift_id, movement_code, direction, movement_type, amount, currency, reference_type, reference_id, description, cashier_email, idempotency_key) "
                                    "VALUES (:id, :org, :pid, :rid, :sid, :mc, 'IN', 'cash_sale', :amt, :cur, 'fnb_payment', :ref, :desc, :em, :ikey) "
                                    "ON CONFLICT DO NOTHING"
                                ),
                                {
                                    "id": str(uuid4()),
                                    "org": org_id,
                                    "pid": prop_id,
                                    "rid": str(reg_row[0]),
                                    "sid": shift_id,
                                    "mc": f"CMOV-{pid_pay[:6].upper()}",
                                    "amt": amt,
                                    "cur": (ord_row.get("currency") or "USD")[:8],
                                    "ref": ord_row["order_number"],
                                    "desc": f"F&B Cash Sale {ord_row['order_number']}",
                                    "em": ctx.email,
                                    "ikey": f"fnb_cash:{pid_pay}",
                                },
                            )
                except Exception:
                    pass
            elif p.paymentMethod == "Card":
                await session.execute(text("UPDATE fnb.cashier_shifts SET card_sales = card_sales + :a WHERE id = :sid"), {"a": amt, "sid": shift_id})
            elif p.paymentMethod == "Bank Transfer":
                await session.execute(text("UPDATE fnb.cashier_shifts SET bank_transfer_sales = bank_transfer_sales + :a WHERE id = :sid"), {"a": amt, "sid": shift_id})
            elif p.paymentMethod == "Room Charge":
                await session.execute(text("UPDATE fnb.cashier_shifts SET room_charge_sales = room_charge_sales + :a WHERE id = :sid"), {"a": amt, "sid": shift_id})

        recorded_payments.append({"id": pid_pay, "paymentMethod": p.paymentMethod, "amount": float(amt), "folioCode": folio_code})

    new_paid = q2(Decimal(str(ord_row["paid_amount"] or 0)) + incoming_sum)
    tot = q2(ord_row["total_amount"])
    new_bal = q2(max(Decimal("0.00"), tot - new_paid))
    new_pst = compute_payment_status(tot, new_paid, Decimal(str(ord_row["refunded_amount"] or 0)))
    new_ost = "COMPLETED" if (new_pst == "PAID" and ord_row["order_status"] in ("READY", "SERVED", "SUBMITTED", "IN_PROGRESS", "PARTIALLY_READY")) else ord_row["order_status"]

    await session.execute(
        text(
            "UPDATE fnb.orders SET paid_amount = :pd, balance_due = :bal, payment_status = :pst, "
            "order_status = :ost, bill_requested = CASE WHEN :pst = 'PAID' THEN FALSE ELSE bill_requested END, updated_at = NOW() "
            "WHERE id = :oid"
        ),
        {"pd": new_paid, "bal": new_bal, "pst": new_pst, "ost": new_ost, "oid": oid_uuid},
    )

    if new_pst == "PAID" and ord_row["table_id"]:
        await session.execute(
            text("UPDATE fnb.tables SET status = 'CLEANING', active_order_id = NULL, updated_at = NOW() WHERE id = :tid"),
            {"tid": str(ord_row["table_id"])},
        )
        await emit_fnb_event(
            session, org_id=org_id, prop_id=prop_id, event_type="table.updated",
            payload={"tableId": str(ord_row["table_id"]), "status": "CLEANING"},
        )

    await emit_fnb_event(
        session, org_id=org_id, prop_id=prop_id, outlet_id=str(ord_row["outlet_id"]) if ord_row["outlet_id"] else None,
        event_type="payment.completed",
        payload={"orderId": oid_uuid, "orderNumber": ord_row["order_number"], "paidAmount": float(new_paid), "balanceDue": float(new_bal), "paymentStatus": new_pst},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="fnb.order_settled",
        entity_ref=ord_row["order_number"],
        metadata={"payments": recorded_payments, "paymentStatus": new_pst},
        ip_address=client_ip(request),
    )
    await session.commit()
    return {
        "id": oid_uuid,
        "orderNumber": ord_row["order_number"],
        "orderStatus": new_ost,
        "paymentStatus": new_pst,
        "totalAmount": float(tot),
        "paidAmount": float(new_paid),
        "balanceDue": float(new_bal),
        "payments": recorded_payments,
    }


@router.post("/api/v1/fnb/orders/{order_id}/charge-room")
async def charge_fnb_order_to_guest_folio(
    order_id: str,
    body: RoomChargeRequest,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ctx: TenantContext = Depends(require_permission("fnb:billing:settle")),
    session: AsyncSession = Depends(get_db_session),
):
    """Post remaining order balance onto the guest's existing PMS Folio once (idempotent — zero duplicates)."""
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)

    ord_row = (
        await session.execute(
            text("SELECT * FROM fnb.orders WHERE organization_id = :org AND (CAST(id AS text) = :oid OR order_number = :oid) FOR UPDATE"),
            {"org": org_id, "oid": order_id},
        )
    ).mappings().first()
    if not ord_row:
        raise HTTPException(status_code=404, detail="Order not found")
    oid_uuid = str(ord_row["id"])
    prop_id = str(ord_row["property_id"])
    ctx.assert_tenant_scope(org_id, prop_id)

    already = (
        await session.execute(
            text("SELECT folio_code, amount FROM fnb.payments WHERE order_id = :oid AND payment_method = 'Room Charge' AND status = 'COMPLETED' LIMIT 1"),
            {"oid": oid_uuid},
        )
    ).mappings().first()
    if already:
        return {"orderNumber": ord_row["order_number"], "folioCode": already["folio_code"], "chargedAmount": float(already["amount"]), "idempotent": True}

    bal = q2(ord_row["balance_due"] or 0)
    if bal <= Decimal("0.00"):
        raise HTTPException(status_code=409, detail="Order has zero remaining balance to charge to room")

    settle_res = await settle_fnb_order(
        order_id=oid_uuid,
        body=SettleOrderRequest(
            payments=[SettlePaymentLine(paymentMethod="Room Charge", amount=float(bal), referenceNo=ord_row["order_number"])],
            reservationCode=body.reservationCode,
            roomNumber=body.roomNumber,
            idempotencyKey=idempotency_key or body.idempotencyKey or f"roomchg:{oid_uuid}",
        ),
        request=request,
        idempotency_key=idempotency_key,
        ctx=ctx,
        session=session,
    )
    return {**settle_res, "folioCode": settle_res["payments"][0]["folioCode"] if settle_res.get("payments") else ""}


@router.post("/api/v1/fnb/orders/{order_id}/refund")
async def refund_fnb_order(
    order_id: str,
    body: FnbRefundRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("fnb:discounts:approve")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    ord_row = (
        await session.execute(
            text("SELECT * FROM fnb.orders WHERE organization_id = :org AND (CAST(id AS text) = :oid OR order_number = :oid) FOR UPDATE"),
            {"org": org_id, "oid": order_id},
        )
    ).mappings().first()
    if not ord_row:
        raise HTTPException(status_code=404, detail="Order not found")
    oid_uuid = str(ord_row["id"])
    prop_id = str(ord_row["property_id"])
    ctx.assert_tenant_scope(org_id, prop_id)

    paid = q2(ord_row["paid_amount"] or 0)
    prev_ref = q2(ord_row["refunded_amount"] or 0)
    ref_amt = q2(body.amount)
    if ref_amt > (paid - prev_ref):
        raise HTTPException(status_code=422, detail=f"Refund {ref_amt} exceeds refundable paid balance ({paid - prev_ref})")

    new_ref = q2(prev_ref + ref_amt)
    new_pst = compute_payment_status(q2(ord_row["total_amount"]), paid, new_ref)
    await session.execute(
        text("UPDATE fnb.orders SET refunded_amount = :rf, payment_status = :pst, updated_at = NOW() WHERE id = :oid"),
        {"rf": new_ref, "pst": new_pst, "oid": oid_uuid},
    )
    if body.paymentMethod == "Cash":
        shift = (
            await session.execute(
                text("SELECT id FROM fnb.cashier_shifts WHERE organization_id = :org AND property_id = :pid AND status = 'OPEN' ORDER BY opened_at DESC LIMIT 1"),
                {"org": org_id, "pid": prop_id},
            )
        ).first()
        if shift:
            await session.execute(
                text("UPDATE fnb.cashier_shifts SET cash_refunds = cash_refunds + :r, expected_cash = expected_cash - :r WHERE id = :sid"),
                {"r": ref_amt, "sid": str(shift[0])},
            )
    await session.execute(
        text(
            "INSERT INTO fnb.approvals (id, organization_id, property_id, order_id, action_type, requested_by, approved_by, reason, amount, status, decided_at) "
            "VALUES (:id, :org, :pid, :oid, 'refund', :by, :by, :rsn, :amt, 'approved', NOW())"
        ),
        {"id": str(uuid4()), "org": org_id, "pid": prop_id, "oid": oid_uuid, "by": ctx.email, "rsn": body.reason, "amt": ref_amt},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="fnb.order_refunded",
        entity_ref=ord_row["order_number"],
        reason=body.reason,
        metadata={"refundAmount": float(ref_amt), "paymentStatus": new_pst},
        ip_address=client_ip(request),
    )
    await session.commit()
    return {"orderNumber": ord_row["order_number"], "refundedAmount": float(new_ref), "paymentStatus": new_pst}


# ---------------------------------------------------------------------------
# Cash Registers & Cashier Shifts
# ---------------------------------------------------------------------------
@router.get("/api/v1/fnb/registers")
async def list_cash_registers(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("fnb:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                "SELECT r.*, COALESCE(o.name, '') AS outlet_name FROM fnb.cash_registers r "
                "LEFT JOIN fnb.outlets o ON o.id = r.outlet_id "
                "WHERE r.organization_id = :org AND r.property_id = :pid AND r.is_active = TRUE ORDER BY r.code ASC"
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()
    return [
        {"id": str(r["id"]), "outletId": str(r["outlet_id"]) if r["outlet_id"] else None, "outletName": r["outlet_name"], "code": r["code"], "name": r["name"], "location": r["location"]}
        for r in rows
    ]


@router.post("/api/v1/fnb/registers", status_code=status.HTTP_201_CREATED)
async def create_cash_register(
    body: RegisterCreateRequest,
    ctx: TenantContext = Depends(require_permission("fnb:cash_shifts:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, body.propertyId)
    rid = str(uuid4())
    code = body.code.strip().upper()[:32]
    await session.execute(
        text(
            "INSERT INTO fnb.cash_registers (id, organization_id, property_id, outlet_id, code, name, location) "
            "VALUES (:id, :org, :pid, :oid, :cd, :nm, :loc)"
        ),
        {"id": rid, "org": str(ctx.organization_id), "pid": str(prop["id"]), "oid": body.outletId, "cd": code, "nm": body.name.strip(), "loc": body.location.strip()},
    )
    await session.commit()
    return {"id": rid, "code": code, "name": body.name.strip()}


@router.get("/api/v1/fnb/shifts")
async def list_fnb_cashier_shifts(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("fnb:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                "SELECT s.*, cr.name AS register_name, cr.code AS register_code FROM fnb.cashier_shifts s "
                "JOIN fnb.cash_registers cr ON cr.id = s.register_id "
                "WHERE s.organization_id = :org AND s.property_id = :pid ORDER BY s.opened_at DESC LIMIT 30"
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "shiftCode": r["shift_code"],
            "registerId": str(r["register_id"]),
            "registerName": r["register_name"],
            "registerCode": r["register_code"],
            "cashierEmail": r["cashier_email"],
            "cashierName": r["cashier_name"],
            "status": r["status"],
            "openingBalance": float(r["opening_balance"]),
            "cashSales": float(r["cash_sales"]),
            "cardSales": float(r["card_sales"]),
            "bankTransferSales": float(r["bank_transfer_sales"]),
            "roomChargeSales": float(r["room_charge_sales"]),
            "cashRefunds": float(r["cash_refunds"]),
            "cashAdjustments": float(r["cash_adjustments"]),
            "expectedCash": float(r["expected_cash"]),
            "actualCash": float(r["actual_cash"]) if r["actual_cash"] is not None else None,
            "variance": float(r["variance"]) if r["variance"] is not None else None,
            "closingNotes": r["closing_notes"],
            "openedAt": r["opened_at"].isoformat() if r.get("opened_at") else None,
            "closedAt": r["closed_at"].isoformat() if r.get("closed_at") else None,
        }
        for r in rows
    ]


@router.post("/api/v1/fnb/shifts/open", status_code=status.HTTP_201_CREATED)
async def open_fnb_cashier_shift(
    body: CashShiftOpenRequest,
    ctx: TenantContext = Depends(require_permission("fnb:cash_shifts:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, body.propertyId)
    org_id = str(ctx.organization_id)
    prop_id = str(prop["id"])

    existing = (
        await session.execute(
            text("SELECT shift_code FROM fnb.cashier_shifts WHERE organization_id = :org AND register_id = :rid AND status = 'OPEN'"),
            {"org": org_id, "rid": body.registerId},
        )
    ).first()
    if existing:
        raise HTTPException(status_code=409, detail=f"Register already has an OPEN shift ({existing[0]})")

    seq = (await session.execute(text("SELECT nextval('fnb.shift_seq')"))).scalar() or 1001
    scode = f"SHF-{seq}"
    sid = str(uuid4())
    ob = q2(body.openingBalance)
    await session.execute(
        text(
            "INSERT INTO fnb.cashier_shifts (id, organization_id, property_id, register_id, outlet_id, shift_code, cashier_email, cashier_name, opening_balance, expected_cash) "
            "VALUES (:id, :org, :pid, :rid, :oid, :sc, :ce, :cn, :ob, :ob)"
        ),
        {"id": sid, "org": org_id, "pid": prop_id, "rid": body.registerId, "oid": body.outletId, "sc": scode, "ce": ctx.email, "cn": ctx.full_name, "ob": ob},
    )
    await session.commit()
    return {"id": sid, "shiftCode": scode, "status": "OPEN", "openingBalance": float(ob)}


@router.post("/api/v1/fnb/shifts/{shift_id}/close")
async def close_fnb_cashier_shift(
    shift_id: str,
    body: CashShiftCloseRequest,
    ctx: TenantContext = Depends(require_permission("fnb:cash_shifts:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text("SELECT * FROM fnb.cashier_shifts WHERE organization_id = :org AND (CAST(id AS text) = :sid OR shift_code = :sid) FOR UPDATE"),
            {"org": str(ctx.organization_id), "sid": shift_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Cashier shift not found")
    if row["status"] == "CLOSED":
        raise HTTPException(status_code=409, detail="Shift is already CLOSED")

    actual = q2(body.actualCash)
    expected = q2(row["expected_cash"])
    variance = q2(actual - expected)
    await session.execute(
        text("UPDATE fnb.cashier_shifts SET status = 'CLOSED', actual_cash = :ac, variance = :var, closing_notes = :notes, closed_at = NOW() WHERE id = :id"),
        {"ac": actual, "var": variance, "notes": body.closingNotes.strip(), "id": str(row["id"])},
    )
    await session.commit()
    return {"shiftCode": row["shift_code"], "status": "CLOSED", "expectedCash": float(expected), "actualCash": float(actual), "variance": float(variance)}


# ---------------------------------------------------------------------------
# Inventory, Recipes, Suppliers & Purchase Orders
# ---------------------------------------------------------------------------
@router.get("/api/v1/fnb/ingredients")
async def list_fnb_ingredients(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("fnb:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase10_schema(session)
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    rows = (
        await session.execute(
            text("SELECT * FROM kit.inventory_items WHERE organization_id = :org AND property_id = :pid ORDER BY ingredient_name ASC"),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "sku": r.get("sku") or "",
            "ingredientName": r["ingredient_name"],
            "category": r["category"],
            "unit": r["unit"],
            "purchaseUnit": r.get("purchase_unit") or r["unit"],
            "conversionFactor": float(r.get("conversion_factor") or 1),
            "currentStock": float(r["current_stock"] or 0),
            "minParLevel": float(r["min_par_level"] or 0),
            "lastUnitCost": float(r["last_unit_cost"] or 0),
            "storageLocation": r.get("storage_location") or "Main Store",
            "expiryDate": r["expiry_date"].isoformat() if r.get("expiry_date") else None,
            "preventNegativeStock": bool(r.get("prevent_negative_stock", True)),
            "alertStatus": "out_of_stock" if float(r["current_stock"] or 0) <= 0 else ("low" if float(r["current_stock"] or 0) <= float(r["min_par_level"] or 0) else "healthy"),
        }
        for r in rows
    ]


@router.post("/api/v1/fnb/ingredients", status_code=status.HTTP_201_CREATED)
async def upsert_fnb_ingredient(
    body: IngredientUpsertRequest,
    ctx: TenantContext = Depends(require_permission("fnb:inventory:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase10_schema(session)
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, body.propertyId)
    prop_id = str(prop["id"])
    iid = str(uuid4())
    row = (
        await session.execute(
            text(
                """
                INSERT INTO kit.inventory_items (
                    id, organization_id, property_id, sku, ingredient_name, category, unit,
                    purchase_unit, conversion_factor, current_stock, min_par_level, last_unit_cost,
                    storage_location, expiry_date, prevent_negative_stock
                )
                VALUES (
                    :id, :org, :pid, :sku, :nm, :cat, :u, :pu, :cf, :cs, :mp, :uc, :loc, :exp, :pns
                )
                ON CONFLICT (organization_id, property_id, LOWER(ingredient_name)) DO UPDATE SET
                    sku = EXCLUDED.sku, category = EXCLUDED.category, unit = EXCLUDED.unit,
                    purchase_unit = EXCLUDED.purchase_unit, conversion_factor = EXCLUDED.conversion_factor,
                    min_par_level = EXCLUDED.min_par_level, last_unit_cost = EXCLUDED.last_unit_cost,
                    storage_location = EXCLUDED.storage_location, expiry_date = EXCLUDED.expiry_date,
                    prevent_negative_stock = EXCLUDED.prevent_negative_stock, updated_at = NOW()
                RETURNING id
                """
            ),
            {
                "id": iid,
                "org": str(ctx.organization_id),
                "pid": prop_id,
                "sku": body.sku.strip().upper(),
                "nm": body.ingredientName.strip(),
                "cat": body.category.strip(),
                "u": body.unit.strip(),
                "pu": body.purchaseUnit.strip(),
                "cf": body.conversionFactor,
                "cs": round(body.currentStock, 3),
                "mp": round(body.minParLevel, 3),
                "uc": q2(body.lastUnitCost),
                "loc": body.storageLocation.strip(),
                "exp": body.expiryDate,
                "pns": body.preventNegativeStock,
            },
        )
    ).first()
    await session.commit()
    return {"id": str(row[0]), "ingredientName": body.ingredientName.strip(), "unit": body.unit}


@router.post("/api/v1/fnb/inventory/adjust", status_code=status.HTTP_201_CREATED)
async def adjust_fnb_inventory(
    body: StockAdjustmentRequest,
    ctx: TenantContext = Depends(require_permission("fnb:inventory:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase10_schema(session)
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    inv = (
        await session.execute(
            text("SELECT * FROM kit.inventory_items WHERE id = :id AND organization_id = :org FOR UPDATE"),
            {"id": body.inventoryItemId, "org": org_id},
        )
    ).mappings().first()
    if not inv:
        raise HTTPException(status_code=404, detail="Ingredient not found")
    prop_id = str(inv["property_id"])
    ctx.assert_tenant_scope(org_id, prop_id)

    delta = convert_recipe_qty_to_stock_unit(abs(body.quantityDelta), body.unit or inv["unit"], inv["unit"])
    if body.quantityDelta < 0:
        delta = -delta
    before = q4(inv["current_stock"])
    if inv.get("prevent_negative_stock", True) and (before + delta) < Decimal("0"):
        raise HTTPException(status_code=409, detail=f"Cannot reduce stock below zero (available {before} {inv['unit']})")
    after = q4(max(Decimal("0"), before + delta))
    ucost = q2(body.unitCost if body.unitCost is not None else (inv["last_unit_cost"] or 0))

    await session.execute(
        text("UPDATE kit.inventory_items SET current_stock = :after, last_unit_cost = :uc, updated_at = NOW() WHERE id = :id"),
        {"after": round(float(after), 3), "uc": ucost, "id": str(inv["id"])},
    )
    await session.execute(
        text(
            "INSERT INTO fnb.stock_movements (id, organization_id, property_id, inventory_item_id, ingredient_name, movement_type, quantity_delta, unit, stock_before, stock_after, unit_cost, storage_location, reason, actor_email) "
            "VALUES (:id, :org, :pid, :iid, :nm, :mt, :dlt, :u, :sb, :sa, :uc, :loc, :rsn, :by)"
        ),
        {
            "id": str(uuid4()),
            "org": org_id,
            "pid": prop_id,
            "iid": str(inv["id"]),
            "nm": inv["ingredient_name"],
            "mt": body.movementType,
            "dlt": delta,
            "u": inv["unit"],
            "sb": before,
            "sa": after,
            "uc": ucost,
            "loc": body.storageLocation or inv.get("storage_location") or "Main Store",
            "rsn": body.reason.strip(),
            "by": ctx.email,
        },
    )
    if body.movementType in ("purchase", "waste"):
        await session.execute(
            text(
                "INSERT INTO kit.stock_logs (organization_id, property_id, inventory_item_id, ingredient_name, log_type, quantity_delta, unit, estimated_cost, reason, logged_by) "
                "VALUES (:org, :pid, :iid, :nm, :lt, :dlt, :u, :cost, :rsn, :by)"
            ),
            {
                "org": org_id,
                "pid": prop_id,
                "iid": str(inv["id"]),
                "nm": inv["ingredient_name"],
                "lt": body.movementType,
                "dlt": round(float(delta), 3),
                "u": inv["unit"],
                "cost": q2(abs(delta) * ucost),
                "rsn": body.reason.strip(),
                "by": ctx.email,
            },
        )
    await session.commit()
    return {"ingredientName": inv["ingredient_name"], "stockBefore": float(before), "stockAfter": float(after), "unit": inv["unit"]}


@router.get("/api/v1/fnb/stock-movements")
async def list_stock_movements(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("fnb:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    rows = (
        await session.execute(
            text("SELECT * FROM fnb.stock_movements WHERE organization_id = :org AND property_id = :pid ORDER BY created_at DESC LIMIT 100"),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "inventoryItemId": str(r["inventory_item_id"]),
            "ingredientName": r["ingredient_name"],
            "movementType": r["movement_type"],
            "quantityDelta": float(r["quantity_delta"]),
            "unit": r["unit"],
            "stockBefore": float(r["stock_before"]),
            "stockAfter": float(r["stock_after"]),
            "unitCost": float(r["unit_cost"]),
            "storageLocation": r["storage_location"],
            "referenceCode": r["reference_code"],
            "reason": r["reason"],
            "actorEmail": r["actor_email"],
            "createdAt": r["created_at"].isoformat() if r.get("created_at") else None,
        }
        for r in rows
    ]


@router.get("/api/v1/fnb/recipes")
async def list_fnb_recipes(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("fnb:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT r.*, m.name AS menu_item_name, m.selling_price,
                       i.ingredient_name, i.unit AS stock_unit, i.current_stock, i.last_unit_cost
                FROM fnb.recipes r
                JOIN fnb.menu_items m ON m.id = r.menu_item_id
                JOIN kit.inventory_items i ON i.id = r.inventory_item_id
                WHERE r.organization_id = :org AND r.property_id = :pid
                ORDER BY m.name ASC, i.ingredient_name ASC
                """
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()
    out = []
    for r in rows:
        conv_qty = convert_recipe_qty_to_stock_unit(r["qty_per_unit"], r["unit"], r["stock_unit"])
        est_line_cost = q2(conv_qty * Decimal(str(r["last_unit_cost"] or 0)))
        out.append(
            {
                "id": str(r["id"]),
                "menuItemId": str(r["menu_item_id"]),
                "menuItemName": r["menu_item_name"],
                "sellingPrice": float(r["selling_price"] or 0),
                "inventoryItemId": str(r["inventory_item_id"]),
                "ingredientName": r["ingredient_name"],
                "qtyPerUnit": float(r["qty_per_unit"]),
                "unit": r["unit"],
                "stockUnit": r["stock_unit"],
                "currentStock": float(r["current_stock"] or 0),
                "estimatedLineCost": float(est_line_cost),
            }
        )
    return out


@router.post("/api/v1/fnb/recipes", status_code=status.HTTP_201_CREATED)
async def upsert_fnb_recipe(
    body: RecipeUpsertRequest,
    ctx: TenantContext = Depends(require_permission("fnb:inventory:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, body.propertyId)
    rid = str(uuid4())
    row = (
        await session.execute(
            text(
                """
                INSERT INTO fnb.recipes (id, organization_id, property_id, menu_item_id, inventory_item_id, qty_per_unit, unit)
                VALUES (:id, :org, :pid, :mid, :iid, :qty, :u)
                ON CONFLICT (property_id, menu_item_id, inventory_item_id) DO UPDATE SET
                    qty_per_unit = EXCLUDED.qty_per_unit, unit = EXCLUDED.unit
                RETURNING id
                """
            ),
            {
                "id": rid,
                "org": str(ctx.organization_id),
                "pid": str(prop["id"]),
                "mid": body.menuItemId,
                "iid": body.inventoryItemId,
                "qty": q4(body.qtyPerUnit),
                "u": body.unit.strip(),
            },
        )
    ).first()
    await session.commit()
    return {"id": str(row[0]), "menuItemId": body.menuItemId, "inventoryItemId": body.inventoryItemId, "qtyPerUnit": body.qtyPerUnit}


@router.delete("/api/v1/fnb/recipes/{recipe_id}")
async def delete_fnb_recipe(
    recipe_id: str,
    ctx: TenantContext = Depends(require_permission("fnb:inventory:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await session.execute(
        text("DELETE FROM fnb.recipes WHERE id = :id AND organization_id = :org"),
        {"id": recipe_id, "org": str(ctx.organization_id)},
    )
    await session.commit()
    return {"status": "deleted", "id": recipe_id}


@router.get("/api/v1/fnb/suppliers")
async def list_fnb_suppliers(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("fnb:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    rows = (
        await session.execute(
            text("SELECT * FROM fnb.suppliers WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE ORDER BY name ASC"),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()
    return [
        {"id": str(r["id"]), "name": r["name"], "contactName": r["contact_name"], "phone": r["phone"], "email": r["email"], "paymentTerms": r["payment_terms"]}
        for r in rows
    ]


@router.post("/api/v1/fnb/suppliers", status_code=status.HTTP_201_CREATED)
async def create_fnb_supplier(
    body: SupplierCreateRequest,
    ctx: TenantContext = Depends(require_permission("fnb:inventory:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, body.propertyId)
    sid = str(uuid4())
    await session.execute(
        text("INSERT INTO fnb.suppliers (id, organization_id, property_id, name, contact_name, phone, email, payment_terms) VALUES (:id, :org, :pid, :nm, :cn, :ph, :em, :pt)"),
        {"id": sid, "org": str(ctx.organization_id), "pid": str(prop["id"]), "nm": body.name.strip(), "cn": body.contactName.strip(), "ph": body.phone.strip(), "em": body.email.strip(), "pt": body.paymentTerms.strip()},
    )
    await session.commit()
    return {"id": sid, "name": body.name.strip()}


@router.get("/api/v1/fnb/purchase-orders")
async def list_purchase_orders(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("fnb:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    rows = (
        await session.execute(
            text("SELECT * FROM fnb.purchase_orders WHERE organization_id = :org AND property_id = :pid ORDER BY created_at DESC LIMIT 50"),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "poNumber": r["po_number"],
            "supplierName": r["supplier_name"],
            "status": r["status"],
            "items": list(r["items"] or []),
            "totalCost": float(r["total_cost"] or 0),
            "createdAt": r["created_at"].isoformat() if r.get("created_at") else None,
            "receivedAt": r["received_at"].isoformat() if r.get("received_at") else None,
        }
        for r in rows
    ]


@router.post("/api/v1/fnb/purchase-orders", status_code=status.HTTP_201_CREATED)
async def create_purchase_order(
    body: PurchaseOrderCreateRequest,
    ctx: TenantContext = Depends(require_permission("fnb:inventory:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, body.propertyId)
    seq = (await session.execute(text("SELECT nextval('fnb.po_seq')"))).scalar() or 3001
    pnum = f"PO-{seq}"
    poid = str(uuid4())
    tot = sum((q2(Decimal(str(it.quantity)) * Decimal(str(it.unitCost))) for it in body.items), Decimal("0.00"))
    await session.execute(
        text("INSERT INTO fnb.purchase_orders (id, organization_id, property_id, po_number, supplier_id, supplier_name, status, items, total_cost, notes, created_by) VALUES (:id, :org, :pid, :pn, :sid, :sn, 'ordered', CAST(:items AS jsonb), :tot, :notes, :by)"),
        {
            "id": poid,
            "org": str(ctx.organization_id),
            "pid": str(prop["id"]),
            "pn": pnum,
            "sid": body.supplierId,
            "sn": body.supplierName.strip(),
            "items": json.dumps([it.model_dump() for it in body.items]),
            "tot": tot,
            "notes": body.notes.strip(),
            "by": ctx.email,
        },
    )
    await session.commit()
    return {"id": poid, "poNumber": pnum, "totalCost": float(tot)}


@router.post("/api/v1/fnb/purchase-orders/{po_id}/receive")
async def receive_purchase_order(
    po_id: str,
    ctx: TenantContext = Depends(require_permission("fnb:inventory:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    po = (
        await session.execute(
            text("SELECT * FROM fnb.purchase_orders WHERE organization_id = :org AND (CAST(id AS text) = :poid OR po_number = :poid) FOR UPDATE"),
            {"org": org_id, "poid": po_id},
        )
    ).mappings().first()
    if not po:
        raise HTTPException(status_code=404, detail="Purchase order not found")
    if po["status"] == "received":
        return {"poNumber": po["po_number"], "status": "received", "idempotent": True}

    for line in list(po["items"] or []):
        await adjust_fnb_inventory(
            body=StockAdjustmentRequest(
                propertyId=str(po["property_id"]),
                inventoryItemId=str(line["inventoryItemId"]),
                movementType="purchase",
                quantityDelta=float(line["quantity"]),
                unit=line.get("unit"),
                unitCost=float(line.get("unitCost") or 0),
                reason=f"Received PO {po['po_number']} ({po['supplier_name']})",
            ),
            ctx=ctx,
            session=session,
        )
    await session.execute(
        text("UPDATE fnb.purchase_orders SET status = 'received', received_by = :by, received_at = NOW() WHERE id = :id"),
        {"by": ctx.email, "id": str(po["id"])},
    )
    await session.commit()
    return {"poNumber": po["po_number"], "status": "received"}


# ---------------------------------------------------------------------------
# Promotions, Happy Hours & Thermal Print Configs
# ---------------------------------------------------------------------------
@router.get("/api/v1/fnb/promotions")
async def list_fnb_promotions(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("fnb:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    rows = (
        await session.execute(
            text("SELECT * FROM fnb.promotions WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE ORDER BY created_at DESC"),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "outletId": str(r["outlet_id"]) if r["outlet_id"] else None,
            "code": r["code"],
            "name": r["name"],
            "promoType": r["promo_type"],
            "discountValue": float(r["discount_value"]),
            "startTime": r["start_time"],
            "endTime": r["end_time"],
            "daysOfWeek": list(r["days_of_week"] or []),
            "validFrom": r["valid_from"].isoformat() if r.get("valid_from") else None,
            "validTo": r["valid_to"].isoformat() if r.get("valid_to") else None,
            "minOrderAmount": float(r["min_order_amount"] or 0),
            "requiresApproval": bool(r["requires_approval"]),
        }
        for r in rows
    ]


@router.post("/api/v1/fnb/promotions", status_code=status.HTTP_201_CREATED)
async def create_fnb_promotion(
    body: PromotionCreateRequest,
    ctx: TenantContext = Depends(require_permission("fnb:menu:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, body.propertyId)
    pid = str(uuid4())
    code = body.code.strip().upper()[:40]
    await session.execute(
        text(
            "INSERT INTO fnb.promotions (id, organization_id, property_id, outlet_id, code, name, promo_type, discount_value, target_category_id, target_menu_item_id, start_time, end_time, days_of_week, valid_from, valid_to, min_order_amount, requires_approval) "
            "VALUES (:id, :org, :pid, :oid, :cd, :nm, :pt, :dv, :tcid, :tmid, :st, :et, CAST(:dow AS jsonb), :vf, :vt, :moa, :req)"
        ),
        {
            "id": pid,
            "org": str(ctx.organization_id),
            "pid": str(prop["id"]),
            "oid": body.outletId,
            "cd": code,
            "nm": body.name.strip(),
            "pt": body.promoType,
            "dv": q2(body.discountValue),
            "tcid": body.targetCategoryId,
            "tmid": body.targetMenuItemId,
            "st": body.startTime.strip(),
            "et": body.endTime.strip(),
            "dow": json.dumps(body.daysOfWeek),
            "vf": body.validFrom,
            "vt": body.validTo,
            "moa": q2(body.minOrderAmount),
            "req": body.requiresApproval,
        },
    )
    await session.commit()
    return {"id": pid, "code": code, "name": body.name.strip()}


@router.delete("/api/v1/fnb/promotions/{promo_id}")
async def deactivate_fnb_promotion(
    promo_id: str,
    ctx: TenantContext = Depends(require_permission("fnb:menu:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await session.execute(
        text("UPDATE fnb.promotions SET is_active = FALSE WHERE id = :id AND organization_id = :org"),
        {"id": promo_id, "org": str(ctx.organization_id)},
    )
    await session.commit()
    return {"status": "deleted", "id": promo_id}


@router.get("/api/v1/fnb/print-configs")
async def list_print_configs(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("fnb:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    rows = (
        await session.execute(
            text("SELECT * FROM fnb.print_configs WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE"),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "stationId": str(r["station_id"]) if r["station_id"] else None,
            "outletId": str(r["outlet_id"]) if r["outlet_id"] else None,
            "printerName": r["printer_name"],
            "printerRole": r["printer_role"],
            "connectionType": r["connection_type"],
            "endpointUri": r["endpoint_uri"],
            "paperWidthMm": int(r["paper_width_mm"] or 80),
        }
        for r in rows
    ]


@router.post("/api/v1/fnb/print-configs", status_code=status.HTTP_201_CREATED)
async def create_print_config(
    body: PrintConfigCreateRequest,
    ctx: TenantContext = Depends(require_permission("fnb:outlets:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, body.propertyId)
    pid = str(uuid4())
    await session.execute(
        text("INSERT INTO fnb.print_configs (id, organization_id, property_id, station_id, outlet_id, printer_name, printer_role, connection_type, endpoint_uri, paper_width_mm) VALUES (:id, :org, :pid, :sid, :oid, :pn, :pr, :ct, :eu, :pw)"),
        {
            "id": pid,
            "org": str(ctx.organization_id),
            "pid": str(prop["id"]),
            "sid": body.stationId,
            "oid": body.outletId,
            "pn": body.printerName.strip(),
            "pr": body.printerRole,
            "ct": body.connectionType,
            "eu": body.endpointUri.strip(),
            "pw": body.paperWidthMm,
        },
    )
    await session.commit()
    return {"id": pid, "printerName": body.printerName.strip()}


# ---------------------------------------------------------------------------
# F&B Dashboard & Multi-Dimensional Reports
# ---------------------------------------------------------------------------
@router.get("/api/v1/fnb/dashboard")
async def get_fnb_dashboard(
    property_id: str | None = Query(default=None),
    outlet_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("fnb:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    org_id = str(ctx.organization_id)
    prop_id = str(prop["id"])
    out_q = " AND outlet_id = :oid" if outlet_id else ""
    params = {"org": org_id, "pid": prop_id, "oid": outlet_id}

    sales_row = (
        await session.execute(
            text(
                f"""
                SELECT COALESCE(SUM(total_amount) FILTER (WHERE order_status <> 'CANCELLED'), 0) AS total_rev,
                       COALESCE(SUM(total_amount) FILTER (WHERE order_status <> 'CANCELLED' AND created_at >= DATE_TRUNC('day', NOW())), 0) AS today_rev,
                       COUNT(*) FILTER (WHERE order_status NOT IN ('COMPLETED','CANCELLED')) AS active_orders,
                       COUNT(*) FILTER (WHERE bill_requested = TRUE AND order_status <> 'CANCELLED') AS bill_requests,
                       COALESCE(SUM(total_amount) FILTER (WHERE order_type = 'room_service' AND order_status <> 'CANCELLED'), 0) AS room_svc_rev
                FROM fnb.orders WHERE organization_id = :org AND property_id = :pid {out_q}
                """
            ),
            params,
        )
    ).mappings().first()

    tkt_row = (
        await session.execute(
            text(
                f"""
                SELECT COUNT(*) FILTER (WHERE ticket_kind = 'KOT' AND ticket_status IN ('NEW','ACKNOWLEDGED','PREPARING','PARTIALLY_READY')) AS kot_pending,
                       COUNT(*) FILTER (WHERE ticket_kind = 'BOT' AND ticket_status IN ('NEW','ACKNOWLEDGED','PREPARING','PARTIALLY_READY')) AS bot_pending,
                       COUNT(*) FILTER (WHERE ticket_status = 'READY') AS ready_pickup
                FROM fnb.preparation_tickets WHERE organization_id = :org AND property_id = :pid {out_q}
                """
            ),
            params,
        )
    ).mappings().first()

    tbl_row = (
        await session.execute(
            text(
                f"""
                SELECT COUNT(*) AS total_tables,
                       COUNT(*) FILTER (WHERE status = 'OCCUPIED') AS occupied_tables,
                       COUNT(*) FILTER (WHERE status = 'BILL_REQUESTED') AS bill_tables
                FROM fnb.tables WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE {out_q}
                """
            ),
            params,
        )
    ).mappings().first()

    low_stock = 0
    try:
        low_stock = (
            await session.execute(
                text("SELECT COUNT(*) FROM kit.inventory_items WHERE organization_id = :org AND property_id = :pid AND current_stock <= min_par_level"),
                {"org": org_id, "pid": prop_id},
            )
        ).scalar() or 0
    except Exception:
        pass

    return {
        "currency": prop["currency_code"] or "USD",
        "kpis": {
            "todayRevenue": float(sales_row["today_rev"] or 0) if sales_row else 0.0,
            "totalRevenue": float(sales_row["total_rev"] or 0) if sales_row else 0.0,
            "activeOrders": int(sales_row["active_orders"] or 0) if sales_row else 0,
            "billRequests": int(sales_row["bill_requests"] or 0) if sales_row else 0,
            "roomServiceRevenue": float(sales_row["room_svc_rev"] or 0) if sales_row else 0.0,
            "kotPending": int(tkt_row["kot_pending"] or 0) if tkt_row else 0,
            "botPending": int(tkt_row["bot_pending"] or 0) if tkt_row else 0,
            "readyForPickup": int(tkt_row["ready_pickup"] or 0) if tkt_row else 0,
            "totalTables": int(tbl_row["total_tables"] or 0) if tbl_row else 0,
            "occupiedTables": int(tbl_row["occupied_tables"] or 0) if tbl_row else 0,
            "lowStockCount": int(low_stock),
        },
    }


@router.get("/api/v1/fnb/reports/overview")
async def get_fnb_reports_overview(
    property_id: str | None = Query(default=None),
    outlet_id: str | None = Query(default=None),
    days: int = Query(default=30, ge=1, le=365),
    ctx: TenantContext = Depends(require_permission("fnb:reports:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """Comprehensive F&B Analytics: Outlet, Category, Product, Payment Method, Source, KOT/BOT Prep & Inventory Costing."""
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    org_id = str(ctx.organization_id)
    prop_id = str(prop["id"])
    out_q = " AND o.outlet_id = :oid" if outlet_id else ""
    params = {"org": org_id, "pid": prop_id, "oid": outlet_id}

    by_outlet = (
        await session.execute(
            text(
                f"""
                SELECT COALESCE(out.name, 'Unassigned') AS outlet_name, COUNT(*) AS orders_count,
                       COALESCE(SUM(o.total_amount), 0) AS revenue, COALESCE(SUM(o.discount_total), 0) AS discounts,
                       COALESCE(SUM(o.tax_total), 0) AS taxes, COALESCE(SUM(o.service_charge_total), 0) AS service_charges,
                       COALESCE(SUM(o.refunded_amount), 0) AS refunds
                FROM fnb.orders o
                LEFT JOIN fnb.outlets out ON out.id = o.outlet_id
                WHERE o.organization_id = :org AND o.property_id = :pid AND o.order_status <> 'CANCELLED' {out_q}
                GROUP BY out.name ORDER BY revenue DESC
                """
            ),
            params,
        )
    ).mappings().all()

    by_source = (
        await session.execute(
            text(
                f"SELECT source, COUNT(*) AS count, COALESCE(SUM(total_amount), 0) AS revenue "
                f"FROM fnb.orders o WHERE organization_id = :org AND property_id = :pid AND order_status <> 'CANCELLED' {out_q} GROUP BY source"
            ),
            params,
        )
    ).mappings().all()

    by_product = (
        await session.execute(
            text(
                f"""
                SELECT oi.item_name, COALESCE(SUM(oi.quantity), 0) AS qty_sold, COALESCE(SUM(oi.line_total), 0) AS revenue
                FROM fnb.order_items oi
                JOIN fnb.orders o ON o.id = oi.order_id
                WHERE oi.organization_id = :org AND o.property_id = :pid AND oi.item_status <> 'CANCELLED' AND o.order_status <> 'CANCELLED' {out_q}
                GROUP BY oi.item_name ORDER BY revenue DESC LIMIT 20
                """
            ),
            params,
        )
    ).mappings().all()

    by_payment = (
        await session.execute(
            text(
                "SELECT payment_method, COUNT(*) AS tx_count, COALESCE(SUM(amount), 0) AS total_collected "
                "FROM fnb.payments WHERE organization_id = :org AND property_id = :pid AND status <> 'REFUNDED' GROUP BY payment_method"
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()

    prep_perf = (
        await session.execute(
            text(
                """
                SELECT ticket_kind,
                       COUNT(*) AS ticket_count,
                       COUNT(*) FILTER (WHERE is_delayed = TRUE) AS delayed_count,
                       COALESCE(AVG(EXTRACT(EPOCH FROM (ready_at - created_at)) / 60.0) FILTER (WHERE ready_at IS NOT NULL), 0) AS avg_prep_mins
                FROM fnb.preparation_tickets
                WHERE organization_id = :org AND property_id = :pid
                GROUP BY ticket_kind
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()

    waste_cost = (
        await session.execute(
            text(
                "SELECT COALESCE(SUM(ABS(quantity_delta) * unit_cost), 0) FROM fnb.stock_movements "
                "WHERE organization_id = :org AND property_id = :pid AND movement_type = 'waste'"
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).scalar() or 0
    consumed_cost = (
        await session.execute(
            text(
                "SELECT COALESCE(SUM(ABS(quantity_delta) * unit_cost), 0) FROM fnb.stock_movements "
                "WHERE organization_id = :org AND property_id = :pid AND movement_type = 'sale_deduction'"
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).scalar() or 0

    return {
        "currency": prop["currency_code"] or "USD",
        "salesByOutlet": [
            {
                "outletName": r["outlet_name"],
                "ordersCount": int(r["orders_count"]),
                "revenue": float(r["revenue"]),
                "discounts": float(r["discounts"]),
                "taxes": float(r["taxes"]),
                "serviceCharges": float(r["service_charges"]),
                "refunds": float(r["refunds"]),
            }
            for r in by_outlet
        ],
        "salesBySource": [{"source": r["source"], "count": int(r["count"]), "revenue": float(r["revenue"])} for r in by_source],
        "topProducts": [{"itemName": r["item_name"], "qtySold": int(r["qty_sold"]), "revenue": float(r["revenue"])} for r in by_product],
        "salesByPaymentMethod": [{"paymentMethod": r["payment_method"], "txCount": int(r["tx_count"]), "totalCollected": float(r["total_collected"])} for r in by_payment],
        "preparationPerformance": [
            {
                "ticketKind": r["ticket_kind"],
                "ticketCount": int(r["ticket_count"]),
                "delayedCount": int(r["delayed_count"]),
                "avgPrepMinutes": round(float(r["avg_prep_mins"] or 0), 1),
            }
            for r in prep_perf
        ],
        "inventoryCosting": {
            "estimatedConsumptionCost": round(float(consumed_cost), 2),
            "recordedWasteCost": round(float(waste_cost), 2),
            "costDisclaimer": "Consumption and recipe costs are estimated from latest ingredient unit costs.",
        },
    }
