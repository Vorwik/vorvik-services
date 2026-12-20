"""VORWIK F&B Phase 1 Router: Outlets, Stations, Menu/Variants/Modifiers, Tables, QR Tokens & Realtime Events."""

from __future__ import annotations

import asyncio
import json
import logging
import secrets
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any
from uuid import uuid4

import httpx
from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.database import AsyncSessionLocal, get_db_session, set_tenant_rls_context
from vorvik_shared.fnb_domain import (
    OUTLET_TYPES,
    STATION_TYPES,
    TABLE_STATUSES,
    q2,
)
from vorvik_shared.phase10_schema import ensure_phase10_schema
from vorvik_shared.phase28_fnb_schema import ensure_phase28_fnb_schema
from vorvik_shared.security import (
    TenantContext,
    require_auth,
    require_permission,
)

logger = logging.getLogger("vorvik.fnb.foundation")

router = APIRouter(tags=["fnb-foundation"])

# In-process SSE wakeup queues keyed by f"{org_id}:{prop_id}"
_FNB_SIGNAL_SUBS: dict[str, set[asyncio.Queue[int]]] = defaultdict(set)


def client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    return forwarded or (request.client.host if request.client else "unknown")


async def resolve_fnb_property(
    session: AsyncSession, ctx: TenantContext, property_id: str | None = None
) -> dict[str, Any]:
    cand = property_id or ctx.active_property_id
    if cand:
        ctx.assert_tenant_scope(ctx.organization_id, cand)
        row = (
            await session.execute(
                text(
                    "SELECT id, name, slug, currency_code, tax_mode, tax_rate_pct, service_charge_pct "
                    "FROM prop.properties WHERE organization_id = :org AND (CAST(id AS text) = :cand OR slug = :cand)"
                ),
                {"org": str(ctx.organization_id), "cand": str(cand)},
            )
        ).mappings().first()
        if not row:
            raise HTTPException(status_code=404, detail="Property not found")
        return dict(row)

    row = (
        await session.execute(
            text(
                "SELECT id, name, slug, currency_code, tax_mode, tax_rate_pct, service_charge_pct "
                "FROM prop.properties WHERE organization_id = :org ORDER BY created_at ASC LIMIT 1"
            ),
            {"org": str(ctx.organization_id)},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="No property configured for organization")
    ctx.assert_tenant_scope(ctx.organization_id, str(row["id"]))
    return dict(row)


async def emit_fnb_event(
    session: AsyncSession,
    *,
    org_id: str,
    prop_id: str,
    event_type: str,
    payload: dict[str, Any],
    outlet_id: str | None = None,
    station_id: str | None = None,
) -> int:
    """Persist F&B realtime event inside the active transaction & signal live SSE listeners."""
    eid = str(uuid4())
    row = (
        await session.execute(
            text(
                """
                INSERT INTO fnb.realtime_events (
                    event_id, organization_id, property_id, outlet_id, station_id, event_type, payload
                )
                VALUES (
                    CAST(:eid AS uuid), CAST(:org AS uuid), CAST(:pid AS uuid),
                    CAST(:oid AS uuid), CAST(:sid AS uuid), :etype, CAST(:pl AS jsonb)
                )
                RETURNING seq
                """
            ),
            {
                "eid": eid,
                "org": str(org_id),
                "pid": str(prop_id),
                "oid": str(outlet_id) if outlet_id else None,
                "sid": str(station_id) if station_id else None,
                "etype": event_type,
                "pl": json.dumps({**payload, "eventId": eid}, default=str),
            },
        )
    ).first()
    seq = int(row[0]) if row else 0
    key = f"{org_id}:{prop_id}"
    for q in list(_FNB_SIGNAL_SUBS.get(key, ())):
        try:
            q.put_nowait(seq)
        except asyncio.QueueFull:
            pass
    return seq


async def dispatch_fnb_expo_push(
    session: AsyncSession,
    *,
    org_id: str,
    prop_id: str,
    title: str,
    body_text: str,
    data: dict[str, Any] | None = None,
) -> None:
    """Best-effort Expo Push notification reusing ops.device_push_tokens."""
    try:
        rows = (
            await session.execute(
                text(
                    """
                    SELECT DISTINCT expo_push_token
                    FROM ops.device_push_tokens
                    WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                    LIMIT 25
                    """
                ),
                {"org": str(org_id), "pid": str(prop_id)},
            )
        ).all()
        tokens = [r[0] for r in rows if r[0] and str(r[0]).startswith("ExponentPushToken[")]
        if not tokens:
            return
        msgs = [
            {"to": t, "sound": "default", "title": title, "body": body_text, "data": data or {}}
            for t in tokens
        ]
        async with httpx.AsyncClient(timeout=3.0) as cli:
            await cli.post("https://exp.host/--/api/v2/push/send", json=msgs)
    except Exception as exc:
        logger.debug("F&B Expo push skipped: %s", exc)


# ---------------------------------------------------------------------------
# Pydantic Models
# ---------------------------------------------------------------------------
class OutletCreateRequest(BaseModel):
    propertyId: str | None = None
    code: str = Field(min_length=2, max_length=32)
    name: str = Field(min_length=2, max_length=140)
    description: str = Field(default="", max_length=500)
    outletType: str = Field(default="restaurant")
    location: str = Field(default="", max_length=120)
    openingHours: dict[str, str] = Field(default_factory=lambda: {"open": "06:30", "close": "23:00"})
    operatingDays: list[int] = Field(default_factory=lambda: [0, 1, 2, 3, 4, 5, 6])
    currency: str | None = None
    taxRatePct: float | None = Field(default=None, ge=0, le=50)
    serviceChargePct: float | None = Field(default=None, ge=0, le=30)
    orderEnabled: bool = True
    qrOrderingEnabled: bool = True
    roomServiceEnabled: bool = True
    stockDeductionMode: str = Field(default="on_submit", pattern="^(on_submit|on_ready|on_payment|manual)$")


class OutletUpdateRequest(BaseModel):
    name: str | None = Field(default=None, min_length=2, max_length=140)
    description: str | None = None
    outletType: str | None = None
    location: str | None = None
    openingHours: dict[str, str] | None = None
    operatingDays: list[int] | None = None
    taxRatePct: float | None = Field(default=None, ge=0, le=50)
    serviceChargePct: float | None = Field(default=None, ge=0, le=30)
    orderEnabled: bool | None = None
    qrOrderingEnabled: bool | None = None
    roomServiceEnabled: bool | None = None
    stockDeductionMode: str | None = Field(default=None, pattern="^(on_submit|on_ready|on_payment|manual)$")
    isActive: bool | None = None


class StationCreateRequest(BaseModel):
    propertyId: str | None = None
    outletId: str | None = None
    code: str = Field(min_length=2, max_length=32)
    name: str = Field(min_length=2, max_length=120)
    stationType: str = Field(default="kitchen")
    ticketPrefix: str = Field(default="KOT", min_length=2, max_length=8)
    displayDevice: str = Field(default="", max_length=100)
    assignedRoles: list[str] = Field(default_factory=lambda: ["Owner", "Manager", "F&B Manager", "Kitchen / Chef", "Bartender"])
    isDefaultForOutlet: bool = False
    isFallback: bool = False
    sortOrder: int = 0


class StationUpdateRequest(BaseModel):
    name: str | None = None
    stationType: str | None = None
    ticketPrefix: str | None = None
    displayDevice: str | None = None
    isDefaultForOutlet: bool | None = None
    isFallback: bool | None = None
    isActive: bool | None = None
    settings: dict[str, Any] | None = None


class CategoryCreateRequest(BaseModel):
    propertyId: str | None = None
    outletId: str | None = None
    defaultStationId: str | None = None
    name: str = Field(min_length=2, max_length=100)
    description: str = Field(default="", max_length=300)
    imageUrl: str = Field(default="", max_length=1000)
    displayOrder: int = 0


class VariantInput(BaseModel):
    name: str = Field(min_length=1, max_length=80)
    sku: str = Field(default="", max_length=48)
    price: float = Field(ge=0)
    isDefault: bool = False


class MenuItemCreateRequest(BaseModel):
    propertyId: str | None = None
    outletId: str | None = None
    categoryId: str | None = None
    stationId: str | None = None
    sku: str = Field(default="", max_length=48)
    name: str = Field(min_length=2, max_length=160)
    description: str = Field(default="", max_length=1000)
    imageUrl: str = Field(default="", max_length=1000)
    basePrice: float = Field(ge=0)
    sellingPrice: float | None = Field(default=None, ge=0)
    prepTimeMinutes: int = Field(default=12, ge=1, le=240)
    taxCategory: str = Field(default="standard", max_length=32)
    serviceChargeApplicable: bool = True
    availabilityStatus: str = Field(default="available", pattern="^(available|unavailable|temp_unavailable|scheduled|sold_out)$")
    dietaryTags: list[str] = Field(default_factory=list)
    allergens: list[str] = Field(default_factory=list)
    itemType: str = Field(default="food", pattern="^(food|beverage|liquor|pastry|retail|combo)$")
    variants: list[VariantInput] = Field(default_factory=list)
    modifierGroupIds: list[str] = Field(default_factory=list)


class MenuItemUpdateRequest(BaseModel):
    name: str | None = None
    description: str | None = None
    categoryId: str | None = None
    stationId: str | None = None
    sellingPrice: float | None = Field(default=None, ge=0)
    prepTimeMinutes: int | None = None
    availabilityStatus: str | None = Field(default=None, pattern="^(available|unavailable|temp_unavailable|scheduled|sold_out)$")
    serviceChargeApplicable: bool | None = None
    dietaryTags: list[str] | None = None
    allergens: list[str] | None = None
    itemType: str | None = None
    isActive: bool | None = None
    variants: list[VariantInput] | None = None
    modifierGroupIds: list[str] | None = None


class ModifierInput(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    priceDelta: float = Field(default=0.0, ge=0)
    isDefault: bool = False
    inventoryItemId: str | None = None
    ingredientQty: float = Field(default=0.0, ge=0)
    ingredientUnit: str = Field(default="unit", max_length=24)


class ModifierGroupCreateRequest(BaseModel):
    propertyId: str | None = None
    name: str = Field(min_length=2, max_length=100)
    selectionMode: str = Field(default="multiple", pattern="^(single|multiple)$")
    isRequired: bool = False
    minSelect: int = Field(default=0, ge=0, le=20)
    maxSelect: int = Field(default=5, ge=1, le=20)
    modifiers: list[ModifierInput] = Field(default_factory=list)


class DiningAreaCreateRequest(BaseModel):
    propertyId: str | None = None
    outletId: str | None = None
    name: str = Field(min_length=2, max_length=100)
    floorLabel: str = Field(default="Ground", max_length=40)


class TableCreateRequest(BaseModel):
    propertyId: str | None = None
    outletId: str | None = None
    areaId: str | None = None
    tableNumber: str = Field(min_length=1, max_length=32)
    name: str = Field(default="", max_length=80)
    capacity: int = Field(default=4, ge=1, le=40)
    posX: int = 0
    posY: int = 0
    shape: str = Field(default="square", pattern="^(square|round|rect|booth)$")


class TableUpdateRequest(BaseModel):
    name: str | None = None
    capacity: int | None = Field(default=None, ge=1, le=40)
    status: str | None = None
    posX: int | None = None
    posY: int | None = None
    shape: str | None = None
    areaId: str | None = None


class TableMergeRequest(BaseModel):
    targetTableId: str


class QrTokenCreateRequest(BaseModel):
    propertyId: str | None = None
    outletId: str
    tableId: str | None = None
    roomNumber: str = Field(default="", max_length=32)
    label: str = Field(default="", max_length=120)
    qrType: str = Field(default="table", pattern="^(table|room|takeaway)$")


# ---------------------------------------------------------------------------
# Bootstrap Starter Hospitality Setup
# ---------------------------------------------------------------------------
@router.post("/api/v1/fnb/bootstrap", status_code=status.HTTP_201_CREATED)
async def bootstrap_fnb_property(
    request: Request,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("fnb:outlets:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    """Initialize starter Outlets, KOT/BOT Preparation Stations, Dining Area/Tables & Cash Register if empty."""
    await ensure_phase10_schema(session)
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    prop_id = str(prop["id"])
    org_id = str(ctx.organization_id)
    curr = prop["currency_code"] or "USD"

    existing = (
        await session.execute(
            text("SELECT COUNT(*) FROM fnb.outlets WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE"),
            {"org": org_id, "pid": prop_id},
        )
    ).scalar() or 0
    if int(existing) > 0:
        return {"status": "already_configured", "outletsCount": int(existing)}

    rest_id = str(uuid4())
    bar_id = str(uuid4())
    rs_id = str(uuid4())
    for oid, code, nm, otype, loc in [
        (rest_id, "MAIN-REST", "Main Restaurant", "restaurant", "Ground Floor"),
        (bar_id, "LOUNGE-BAR", "Main Bar & Poolside", "bar", "Terrace & Pool"),
        (rs_id, "ROOM-SVC", "In-Room Dining (Room Service)", "room_service", "24/7 Pantry"),
    ]:
        await session.execute(
            text(
                """
                INSERT INTO fnb.outlets (
                    id, organization_id, property_id, code, name, outlet_type, location,
                    currency, order_enabled, qr_ordering_enabled, room_service_enabled
                )
                VALUES (:id, :org, :pid, :cd, :nm, :ot, :loc, :cur, TRUE, TRUE, TRUE)
                ON CONFLICT (property_id, code) DO NOTHING
                """
            ),
            {"id": oid, "org": org_id, "pid": prop_id, "cd": code, "nm": nm, "ot": otype, "loc": loc, "cur": curr},
        )

    kit_st_id = str(uuid4())
    bar_st_id = str(uuid4())
    for sid, oid, code, nm, stype, pfx, is_def, is_fb in [
        (kit_st_id, rest_id, "KOT-MAIN", "Main Kitchen", "kitchen", "KOT", True, True),
        (bar_st_id, bar_id, "BOT-MAIN", "Main Bar & Coffee", "bar", "BOT", True, False),
    ]:
        await session.execute(
            text(
                """
                INSERT INTO fnb.preparation_stations (
                    id, organization_id, property_id, outlet_id, code, name,
                    station_type, ticket_prefix, is_default_for_outlet, is_fallback
                )
                VALUES (:id, :org, :pid, :oid, :cd, :nm, :st, :pfx, :isd, :isf)
                ON CONFLICT (property_id, code) DO NOTHING
                """
            ),
            {
                "id": sid,
                "org": org_id,
                "pid": prop_id,
                "oid": oid,
                "cd": code,
                "nm": nm,
                "st": stype,
                "pfx": pfx,
                "isd": is_def,
                "isf": is_fb,
            },
        )

    area_id = str(uuid4())
    await session.execute(
        text(
            "INSERT INTO fnb.dining_areas (id, organization_id, property_id, outlet_id, name, floor_label) "
            "VALUES (:id, :org, :pid, :oid, 'Main Dining Hall', 'Ground')"
        ),
        {"id": area_id, "org": org_id, "pid": prop_id, "oid": rest_id},
    )
    for n in range(1, 7):
        t_id = str(uuid4())
        tok = f"qr-{secrets.token_hex(4)}"
        await session.execute(
            text(
                "INSERT INTO fnb.tables (id, organization_id, property_id, outlet_id, area_id, table_number, name, capacity, pos_x, pos_y) "
                "VALUES (:id, :org, :pid, :oid, :aid, :tno, :nm, 4, :px, :py) ON CONFLICT DO NOTHING"
            ),
            {"id": t_id, "org": org_id, "pid": prop_id, "oid": rest_id, "aid": area_id, "tno": f"T{n}", "nm": f"Table {n}", "px": ((n - 1) % 3) * 160, "py": ((n - 1) // 3) * 120},
        )
        await session.execute(
            text(
                "INSERT INTO fnb.qr_tokens (id, organization_id, property_id, token, outlet_id, table_id, label, qr_type) "
                "VALUES (:id, :org, :pid, :tok, :oid, :tid, :lbl, 'table') ON CONFLICT DO NOTHING"
            ),
            {"id": str(uuid4()), "org": org_id, "pid": prop_id, "tok": tok, "oid": rest_id, "tid": t_id, "lbl": f"Main Restaurant · Table {n}"},
        )

    await session.execute(
        text(
            "INSERT INTO fnb.cash_registers (id, organization_id, property_id, outlet_id, code, name, location) "
            "VALUES (:id, :org, :pid, :oid, 'POS-01', 'Main Restaurant Till', 'Host Desk') ON CONFLICT DO NOTHING"
        ),
        {"id": str(uuid4()), "org": org_id, "pid": prop_id, "oid": rest_id},
    )

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="fnb.property_bootstrapped",
        entity_ref=prop["slug"],
        ip_address=client_ip(request),
    )
    await session.commit()
    return {"status": "bootstrapped", "outletsCreated": 3, "stationsCreated": 2, "tablesCreated": 6}


# ---------------------------------------------------------------------------
# Outlets CRUD
# ---------------------------------------------------------------------------
@router.get("/api/v1/fnb/outlets")
async def list_outlets(
    property_id: str | None = Query(default=None),
    include_inactive: bool = Query(default=False),
    ctx: TenantContext = Depends(require_permission("fnb:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    where_act = "" if include_inactive else " AND o.is_active = TRUE"
    rows = (
        await session.execute(
            text(
                f"""
                SELECT o.*,
                       (SELECT COUNT(*) FROM fnb.tables t WHERE t.outlet_id = o.id AND t.is_active = TRUE) AS table_count,
                       (SELECT COUNT(*) FROM fnb.menu_items m WHERE m.outlet_id = o.id AND m.is_active = TRUE) AS item_count,
                       (SELECT COUNT(*) FROM fnb.preparation_stations s WHERE s.outlet_id = o.id AND s.is_active = TRUE) AS station_count
                FROM fnb.outlets o
                WHERE o.organization_id = :org AND o.property_id = :pid {where_act}
                ORDER BY o.created_at ASC
                """
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "code": r["code"],
            "name": r["name"],
            "description": r["description"],
            "outletType": r["outlet_type"],
            "location": r["location"],
            "openingHours": r["opening_hours"] or {},
            "operatingDays": list(r["operating_days"] or []),
            "currency": r["currency"] or prop["currency_code"] or "USD",
            "taxRatePct": float(r["tax_rate_pct"]) if r["tax_rate_pct"] is not None else float(prop["tax_rate_pct"] or 0),
            "serviceChargePct": float(r["service_charge_pct"]) if r["service_charge_pct"] is not None else float(prop["service_charge_pct"] or 0),
            "orderEnabled": bool(r["order_enabled"]),
            "qrOrderingEnabled": bool(r["qr_ordering_enabled"]),
            "roomServiceEnabled": bool(r["room_service_enabled"]),
            "stockDeductionMode": r["stock_deduction_mode"],
            "isActive": bool(r["is_active"]),
            "tableCount": int(r["table_count"] or 0),
            "itemCount": int(r["item_count"] or 0),
            "stationCount": int(r["station_count"] or 0),
        }
        for r in rows
    ]


@router.post("/api/v1/fnb/outlets", status_code=status.HTTP_201_CREATED)
async def create_outlet(
    body: OutletCreateRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("fnb:outlets:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, body.propertyId)
    prop_id = str(prop["id"])
    otype = body.outletType.strip().lower()
    if otype not in OUTLET_TYPES:
        raise HTTPException(status_code=422, detail=f"Unsupported outletType '{otype}'")

    oid = str(uuid4())
    code = body.code.strip().upper().replace(" ", "-")[:32]
    await session.execute(
        text(
            """
            INSERT INTO fnb.outlets (
                id, organization_id, property_id, code, name, description, outlet_type, location,
                opening_hours, operating_days, currency, tax_rate_pct, service_charge_pct,
                order_enabled, qr_ordering_enabled, room_service_enabled, stock_deduction_mode
            )
            VALUES (
                :id, :org, :pid, :cd, :nm, :desc, :ot, :loc,
                CAST(:oh AS jsonb), CAST(:od AS jsonb), :cur, :tx, :svc,
                :oe, :qre, :rse, :sdm
            )
            """
        ),
        {
            "id": oid,
            "org": str(ctx.organization_id),
            "pid": prop_id,
            "cd": code,
            "nm": body.name.strip(),
            "desc": body.description.strip(),
            "ot": otype,
            "loc": body.location.strip(),
            "oh": json.dumps(body.openingHours),
            "od": json.dumps(body.operatingDays),
            "cur": (body.currency or prop["currency_code"] or "USD")[:3].upper(),
            "tx": body.taxRatePct,
            "svc": body.serviceChargePct,
            "oe": body.orderEnabled,
            "qre": body.qrOrderingEnabled,
            "rse": body.roomServiceEnabled,
            "sdm": body.stockDeductionMode,
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="fnb.outlet_created",
        entity_ref=code,
        ip_address=client_ip(request),
    )
    await session.commit()
    return {"id": oid, "code": code, "name": body.name.strip(), "outletType": otype}


@router.patch("/api/v1/fnb/outlets/{outlet_id}")
async def update_outlet(
    outlet_id: str,
    body: OutletUpdateRequest,
    ctx: TenantContext = Depends(require_permission("fnb:outlets:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text("SELECT id, property_id FROM fnb.outlets WHERE id = :id AND organization_id = :org"),
            {"id": outlet_id, "org": str(ctx.organization_id)},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Outlet not found")
    ctx.assert_tenant_scope(ctx.organization_id, str(row["property_id"]))

    await session.execute(
        text(
            """
            UPDATE fnb.outlets
            SET name = COALESCE(:nm, name),
                description = COALESCE(:desc, description),
                outlet_type = COALESCE(:ot, outlet_type),
                location = COALESCE(:loc, location),
                opening_hours = CASE WHEN :oh IS NOT NULL THEN CAST(:oh AS jsonb) ELSE opening_hours END,
                operating_days = CASE WHEN :od IS NOT NULL THEN CAST(:od AS jsonb) ELSE operating_days END,
                tax_rate_pct = COALESCE(:tx, tax_rate_pct),
                service_charge_pct = COALESCE(:svc, service_charge_pct),
                order_enabled = COALESCE(:oe, order_enabled),
                qr_ordering_enabled = COALESCE(:qre, qr_ordering_enabled),
                room_service_enabled = COALESCE(:rse, room_service_enabled),
                stock_deduction_mode = COALESCE(:sdm, stock_deduction_mode),
                is_active = COALESCE(:act, is_active),
                updated_at = NOW()
            WHERE id = :id AND organization_id = :org
            """
        ),
        {
            "id": outlet_id,
            "org": str(ctx.organization_id),
            "nm": body.name.strip() if body.name else None,
            "desc": body.description,
            "ot": body.outletType,
            "loc": body.location,
            "oh": json.dumps(body.openingHours) if body.openingHours is not None else None,
            "od": json.dumps(body.operatingDays) if body.operatingDays is not None else None,
            "tx": body.taxRatePct,
            "svc": body.serviceChargePct,
            "oe": body.orderEnabled,
            "qre": body.qrOrderingEnabled,
            "rse": body.roomServiceEnabled,
            "sdm": body.stockDeductionMode,
            "act": body.isActive,
        },
    )
    await session.commit()
    return {"id": outlet_id, "status": "updated"}


# ---------------------------------------------------------------------------
# Configurable Preparation Stations (Kitchen, Bar, Coffee, Dessert, etc.)
# ---------------------------------------------------------------------------
@router.get("/api/v1/fnb/stations")
async def list_stations(
    property_id: str | None = Query(default=None),
    outlet_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("fnb:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    out_filter = " AND s.outlet_id = :oid" if outlet_id else ""
    rows = (
        await session.execute(
            text(
                f"""
                SELECT s.*, COALESCE(o.name, 'Property-Wide') AS outlet_name,
                       (SELECT COUNT(*) FROM fnb.preparation_tickets t
                        WHERE t.station_id = s.id AND t.ticket_status IN ('NEW','ACKNOWLEDGED','PREPARING','PARTIALLY_READY')) AS active_tickets
                FROM fnb.preparation_stations s
                LEFT JOIN fnb.outlets o ON o.id = s.outlet_id
                WHERE s.organization_id = :org AND s.property_id = :pid AND s.is_active = TRUE {out_filter}
                ORDER BY s.sort_order ASC, s.created_at ASC
                """
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"]), "oid": outlet_id},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "outletId": str(r["outlet_id"]) if r["outlet_id"] else None,
            "outletName": r["outlet_name"],
            "code": r["code"],
            "name": r["name"],
            "stationType": r["station_type"],
            "ticketPrefix": r["ticket_prefix"],
            "displayDevice": r["display_device"],
            "assignedRoles": list(r["assigned_roles"] or []),
            "settings": r["settings"] or {},
            "isDefaultForOutlet": bool(r["is_default_for_outlet"]),
            "isFallback": bool(r["is_fallback"]),
            "sortOrder": int(r["sort_order"] or 0),
            "activeTickets": int(r["active_tickets"] or 0),
        }
        for r in rows
    ]


@router.post("/api/v1/fnb/stations", status_code=status.HTTP_201_CREATED)
async def create_station(
    body: StationCreateRequest,
    ctx: TenantContext = Depends(require_permission("fnb:outlets:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, body.propertyId)
    prop_id = str(prop["id"])
    stype = body.stationType.strip().lower()
    if stype not in STATION_TYPES:
        raise HTTPException(status_code=422, detail=f"Unsupported stationType '{stype}'")
    sid = str(uuid4())
    code = body.code.strip().upper().replace(" ", "-")[:32]
    if body.isDefaultForOutlet and body.outletId:
        await session.execute(
            text("UPDATE fnb.preparation_stations SET is_default_for_outlet = FALSE WHERE organization_id = :org AND outlet_id = :oid"),
            {"org": str(ctx.organization_id), "oid": body.outletId},
        )
    if body.isFallback:
        await session.execute(
            text("UPDATE fnb.preparation_stations SET is_fallback = FALSE WHERE organization_id = :org AND property_id = :pid"),
            {"org": str(ctx.organization_id), "pid": prop_id},
        )
    await session.execute(
        text(
            """
            INSERT INTO fnb.preparation_stations (
                id, organization_id, property_id, outlet_id, code, name, station_type,
                ticket_prefix, display_device, assigned_roles, is_default_for_outlet, is_fallback, sort_order
            )
            VALUES (:id, :org, :pid, :oid, :cd, :nm, :st, :pfx, :dev, CAST(:roles AS jsonb), :isd, :isf, :so)
            """
        ),
        {
            "id": sid,
            "org": str(ctx.organization_id),
            "pid": prop_id,
            "oid": body.outletId,
            "cd": code,
            "nm": body.name.strip(),
            "st": stype,
            "pfx": body.ticketPrefix.strip().upper()[:8],
            "dev": body.displayDevice.strip(),
            "roles": json.dumps(body.assignedRoles),
            "isd": body.isDefaultForOutlet,
            "isf": body.isFallback,
            "so": body.sortOrder,
        },
    )
    await session.commit()
    return {"id": sid, "code": code, "name": body.name.strip(), "stationType": stype, "ticketPrefix": body.ticketPrefix.upper()}


@router.patch("/api/v1/fnb/stations/{station_id}")
async def update_station(
    station_id: str,
    body: StationUpdateRequest,
    ctx: TenantContext = Depends(require_permission("fnb:outlets:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text("SELECT id, property_id, outlet_id FROM fnb.preparation_stations WHERE id = :id AND organization_id = :org"),
            {"id": station_id, "org": str(ctx.organization_id)},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Station not found")
    ctx.assert_tenant_scope(ctx.organization_id, str(row["property_id"]))

    if body.isFallback is True:
        await session.execute(
            text("UPDATE fnb.preparation_stations SET is_fallback = FALSE WHERE organization_id = :org AND property_id = :pid"),
            {"org": str(ctx.organization_id), "pid": str(row["property_id"])},
        )
    await session.execute(
        text(
            """
            UPDATE fnb.preparation_stations
            SET name = COALESCE(:nm, name),
                station_type = COALESCE(:st, station_type),
                ticket_prefix = COALESCE(:pfx, ticket_prefix),
                display_device = COALESCE(:dev, display_device),
                is_default_for_outlet = COALESCE(:isd, is_default_for_outlet),
                is_fallback = COALESCE(:isf, is_fallback),
                is_active = COALESCE(:act, is_active),
                settings = CASE WHEN :sets IS NOT NULL THEN CAST(:sets AS jsonb) ELSE settings END
            WHERE id = :id AND organization_id = :org
            """
        ),
        {
            "id": station_id,
            "org": str(ctx.organization_id),
            "nm": body.name.strip() if body.name else None,
            "st": body.stationType,
            "pfx": body.ticketPrefix.upper() if body.ticketPrefix else None,
            "dev": body.displayDevice,
            "isd": body.isDefaultForOutlet,
            "isf": body.isFallback,
            "act": body.isActive,
            "sets": json.dumps(body.settings) if body.settings is not None else None,
        },
    )
    await session.commit()
    return {"id": station_id, "status": "updated"}


# ---------------------------------------------------------------------------
# Categories, Menu Items, Variants & Modifiers
# ---------------------------------------------------------------------------
@router.get("/api/v1/fnb/categories")
async def list_categories(
    property_id: str | None = Query(default=None),
    outlet_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("fnb:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    out_q = " AND (c.outlet_id = :oid OR c.outlet_id IS NULL)" if outlet_id else ""
    rows = (
        await session.execute(
            text(
                f"""
                SELECT c.*, COALESCE(s.name, '') AS default_station_name
                FROM fnb.categories c
                LEFT JOIN fnb.preparation_stations s ON s.id = c.default_station_id
                WHERE c.organization_id = :org AND c.property_id = :pid AND c.is_active = TRUE {out_q}
                ORDER BY c.display_order ASC, c.name ASC
                """
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"]), "oid": outlet_id},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "outletId": str(r["outlet_id"]) if r["outlet_id"] else None,
            "defaultStationId": str(r["default_station_id"]) if r["default_station_id"] else None,
            "defaultStationName": r["default_station_name"],
            "name": r["name"],
            "description": r["description"],
            "imageUrl": r["image_url"],
            "displayOrder": int(r["display_order"] or 0),
        }
        for r in rows
    ]


@router.post("/api/v1/fnb/categories", status_code=status.HTTP_201_CREATED)
async def create_category(
    body: CategoryCreateRequest,
    ctx: TenantContext = Depends(require_permission("fnb:menu:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, body.propertyId)
    cid = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO fnb.categories (
                id, organization_id, property_id, outlet_id, default_station_id,
                name, description, image_url, display_order
            )
            VALUES (:id, :org, :pid, :oid, :dsid, :nm, :desc, :img, :ord)
            """
        ),
        {
            "id": cid,
            "org": str(ctx.organization_id),
            "pid": str(prop["id"]),
            "oid": body.outletId,
            "dsid": body.defaultStationId,
            "nm": body.name.strip(),
            "desc": body.description.strip(),
            "img": body.imageUrl.strip(),
            "ord": body.displayOrder,
        },
    )
    await session.commit()
    return {"id": cid, "name": body.name.strip()}


@router.get("/api/v1/fnb/modifier-groups")
async def list_modifier_groups(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("fnb:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    groups = (
        await session.execute(
            text(
                "SELECT * FROM fnb.modifier_groups "
                "WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE ORDER BY created_at DESC"
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()
    mods = (
        await session.execute(
            text(
                "SELECT * FROM fnb.modifiers WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE"
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()
    mods_by_gid: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for m in mods:
        mods_by_gid[str(m["group_id"])].append(
            {
                "id": str(m["id"]),
                "name": m["name"],
                "priceDelta": float(m["price_delta"] or 0),
                "isDefault": bool(m["is_default"]),
                "inventoryItemId": str(m["inventory_item_id"]) if m["inventory_item_id"] else None,
                "ingredientQty": float(m["ingredient_qty"] or 0),
                "ingredientUnit": m["ingredient_unit"] or "unit",
            }
        )
    return [
        {
            "id": str(g["id"]),
            "name": g["name"],
            "selectionMode": g["selection_mode"],
            "isRequired": bool(g["is_required"]),
            "minSelect": int(g["min_select"] or 0),
            "maxSelect": int(g["max_select"] or 5),
            "modifiers": mods_by_gid[str(g["id"])],
        }
        for g in groups
    ]


@router.post("/api/v1/fnb/modifier-groups", status_code=status.HTTP_201_CREATED)
async def create_modifier_group(
    body: ModifierGroupCreateRequest,
    ctx: TenantContext = Depends(require_permission("fnb:menu:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, body.propertyId)
    prop_id = str(prop["id"])
    gid = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO fnb.modifier_groups (id, organization_id, property_id, name, selection_mode, is_required, min_select, max_select)
            VALUES (:id, :org, :pid, :nm, :sm, :req, :mn, :mx)
            """
        ),
        {
            "id": gid,
            "org": str(ctx.organization_id),
            "pid": prop_id,
            "nm": body.name.strip(),
            "sm": body.selectionMode,
            "req": body.isRequired,
            "mn": body.minSelect,
            "mx": body.maxSelect,
        },
    )
    created_mods = []
    for mod in body.modifiers:
        mid = str(uuid4())
        await session.execute(
            text(
                """
                INSERT INTO fnb.modifiers (
                    id, organization_id, property_id, group_id, name, price_delta,
                    is_default, inventory_item_id, ingredient_qty, ingredient_unit
                )
                VALUES (:id, :org, :pid, :gid, :nm, :pd, :isd, :iid, :iq, :iu)
                """
            ),
            {
                "id": mid,
                "org": str(ctx.organization_id),
                "pid": prop_id,
                "gid": gid,
                "nm": mod.name.strip(),
                "pd": q2(mod.priceDelta),
                "isd": mod.isDefault,
                "iid": mod.inventoryItemId,
                "iq": mod.ingredientQty,
                "iu": mod.ingredientUnit.strip(),
            },
        )
        created_mods.append({"id": mid, "name": mod.name.strip(), "priceDelta": float(mod.priceDelta)})
    await session.commit()
    return {"id": gid, "name": body.name.strip(), "modifiers": created_mods}


async def load_full_menu_items(
    session: AsyncSession,
    *,
    org_id: str,
    prop_id: str,
    outlet_id: str | None = None,
    only_available: bool = False,
) -> list[dict[str, Any]]:
    out_q = " AND (m.outlet_id = :oid OR m.outlet_id IS NULL)" if outlet_id else ""
    av_q = " AND m.availability_status = 'available'" if only_available else ""
    items = (
        await session.execute(
            text(
                f"""
                SELECT m.*, COALESCE(c.name, 'Uncategorized') AS category_name,
                       c.default_station_id AS cat_station_id,
                       COALESCE(s.name, '') AS station_name,
                       COALESCE(s.ticket_prefix, '') AS ticket_prefix
                FROM fnb.menu_items m
                LEFT JOIN fnb.categories c ON c.id = m.category_id
                LEFT JOIN fnb.preparation_stations s ON s.id = COALESCE(m.station_id, c.default_station_id)
                WHERE m.organization_id = :org AND m.property_id = :pid AND m.is_active = TRUE {out_q} {av_q}
                ORDER BY COALESCE(c.display_order, 999) ASC, m.name ASC
                """
            ),
            {"org": org_id, "pid": prop_id, "oid": outlet_id},
        )
    ).mappings().all()

    vars_rows = (
        await session.execute(
            text(
                "SELECT * FROM fnb.item_variants WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE ORDER BY sort_order ASC, price ASC"
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()
    vars_by_item: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for v in vars_rows:
        vars_by_item[str(v["menu_item_id"])].append(
            {
                "id": str(v["id"]),
                "name": v["name"],
                "sku": v["sku"],
                "price": float(v["price"]),
                "isDefault": bool(v["is_default"]),
            }
        )

    mg_links = (
        await session.execute(
            text(
                """
                SELECT img.menu_item_id, mg.id AS group_id, mg.name, mg.selection_mode, mg.is_required, mg.min_select, mg.max_select
                FROM fnb.item_modifier_groups img
                JOIN fnb.modifier_groups mg ON mg.id = img.modifier_group_id AND mg.is_active = TRUE
                WHERE img.organization_id = :org AND mg.property_id = :pid
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()

    mods = (
        await session.execute(
            text("SELECT * FROM fnb.modifiers WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE"),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()
    mods_by_gid: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for mod in mods:
        mods_by_gid[str(mod["group_id"])].append(
            {
                "id": str(mod["id"]),
                "name": mod["name"],
                "priceDelta": float(mod["price_delta"] or 0),
                "isDefault": bool(mod["is_default"]),
            }
        )

    mgs_by_item: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for lnk in mg_links:
        gid = str(lnk["group_id"])
        mgs_by_item[str(lnk["menu_item_id"])].append(
            {
                "id": gid,
                "name": lnk["name"],
                "selectionMode": lnk["selection_mode"],
                "isRequired": bool(lnk["is_required"]),
                "minSelect": int(lnk["min_select"] or 0),
                "maxSelect": int(lnk["max_select"] or 5),
                "modifiers": mods_by_gid[gid],
            }
        )

    return [
        {
            "id": str(it["id"]),
            "outletId": str(it["outlet_id"]) if it["outlet_id"] else None,
            "categoryId": str(it["category_id"]) if it["category_id"] else None,
            "categoryName": it["category_name"],
            "stationId": str(it["station_id"]) if it["station_id"] else (str(it["cat_station_id"]) if it["cat_station_id"] else None),
            "stationName": it["station_name"],
            "ticketPrefix": it["ticket_prefix"],
            "sku": it["sku"],
            "name": it["name"],
            "description": it["description"],
            "imageUrl": it["image_url"],
            "basePrice": float(it["base_price"]),
            "sellingPrice": float(it["selling_price"]),
            "prepTimeMinutes": int(it["prep_time_minutes"] or 12),
            "taxCategory": it["tax_category"],
            "serviceChargeApplicable": bool(it["service_charge_applicable"]),
            "availabilityStatus": it["availability_status"],
            "dietaryTags": list(it["dietary_tags"] or []),
            "allergens": list(it["allergens"] or []),
            "itemType": it["item_type"],
            "variants": vars_by_item[str(it["id"])],
            "modifierGroups": mgs_by_item[str(it["id"])],
        }
        for it in items
    ]


@router.get("/api/v1/fnb/menu-items")
async def list_menu_items(
    property_id: str | None = Query(default=None),
    outlet_id: str | None = Query(default=None),
    available_only: bool = Query(default=False),
    ctx: TenantContext = Depends(require_permission("fnb:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    return await load_full_menu_items(
        session,
        org_id=str(ctx.organization_id),
        prop_id=str(prop["id"]),
        outlet_id=outlet_id,
        only_available=available_only,
    )


@router.post("/api/v1/fnb/menu-items", status_code=status.HTTP_201_CREATED)
async def create_menu_item(
    body: MenuItemCreateRequest,
    ctx: TenantContext = Depends(require_permission("fnb:menu:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, body.propertyId)
    prop_id = str(prop["id"])
    mid = str(uuid4())
    sell_price = q2(body.sellingPrice if body.sellingPrice is not None else body.basePrice)

    await session.execute(
        text(
            """
            INSERT INTO fnb.menu_items (
                id, organization_id, property_id, outlet_id, category_id, station_id,
                sku, name, description, image_url, base_price, selling_price,
                prep_time_minutes, tax_category, service_charge_applicable,
                availability_status, dietary_tags, allergens, item_type
            )
            VALUES (
                :id, :org, :pid, :oid, :cid, :sid,
                :sku, :nm, :desc, :img, :bp, :sp,
                :pt, :tc, :sca,
                :avs, CAST(:dt AS jsonb), CAST(:alg AS jsonb), :itype
            )
            """
        ),
        {
            "id": mid,
            "org": str(ctx.organization_id),
            "pid": prop_id,
            "oid": body.outletId,
            "cid": body.categoryId,
            "sid": body.stationId,
            "sku": body.sku.strip().upper(),
            "nm": body.name.strip(),
            "desc": body.description.strip(),
            "img": body.imageUrl.strip(),
            "bp": q2(body.basePrice),
            "sp": sell_price,
            "pt": body.prepTimeMinutes,
            "tc": body.taxCategory,
            "sca": body.serviceChargeApplicable,
            "avs": body.availabilityStatus,
            "dt": json.dumps(body.dietaryTags),
            "alg": json.dumps(body.allergens),
            "itype": body.itemType,
        },
    )

    for idx, var in enumerate(body.variants):
        await session.execute(
            text(
                """
                INSERT INTO fnb.item_variants (id, organization_id, property_id, menu_item_id, name, sku, price, is_default, sort_order)
                VALUES (:id, :org, :pid, :mid, :nm, :sku, :pr, :isd, :so)
                """
            ),
            {
                "id": str(uuid4()),
                "org": str(ctx.organization_id),
                "pid": prop_id,
                "mid": mid,
                "nm": var.name.strip(),
                "sku": var.sku.strip(),
                "pr": q2(var.price),
                "isd": var.isDefault,
                "so": idx,
            },
        )

    for gid in body.modifierGroupIds:
        await session.execute(
            text(
                "INSERT INTO fnb.item_modifier_groups (menu_item_id, modifier_group_id, organization_id) "
                "VALUES (:mid, :gid, :org) ON CONFLICT DO NOTHING"
            ),
            {"mid": mid, "gid": gid, "org": str(ctx.organization_id)},
        )

    await session.commit()
    return {"id": mid, "name": body.name.strip(), "sellingPrice": float(sell_price)}


@router.patch("/api/v1/fnb/menu-items/{item_id}")
async def update_menu_item(
    item_id: str,
    body: MenuItemUpdateRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("fnb:menu:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text("SELECT id, property_id, name, selling_price, availability_status, is_active FROM fnb.menu_items WHERE id = :id AND organization_id = :org"),
            {"id": item_id, "org": str(ctx.organization_id)},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Menu item not found")
    ctx.assert_tenant_scope(ctx.organization_id, str(row["property_id"]))

    await session.execute(
        text(
            """
            UPDATE fnb.menu_items
            SET name = COALESCE(:nm, name),
                description = COALESCE(:desc, description),
                category_id = COALESCE(:cid, category_id),
                station_id = COALESCE(:sid, station_id),
                selling_price = COALESCE(:sp, selling_price),
                prep_time_minutes = COALESCE(:pt, prep_time_minutes),
                availability_status = COALESCE(:avs, availability_status),
                service_charge_applicable = COALESCE(:sca, service_charge_applicable),
                dietary_tags = CASE WHEN :dt IS NOT NULL THEN CAST(:dt AS jsonb) ELSE dietary_tags END,
                allergens = CASE WHEN :alg IS NOT NULL THEN CAST(:alg AS jsonb) ELSE allergens END,
                item_type = COALESCE(:itype, item_type),
                is_active = COALESCE(:act, is_active),
                updated_at = NOW()
            WHERE id = :id AND organization_id = :org
            """
        ),
        {
            "id": item_id,
            "org": str(ctx.organization_id),
            "nm": body.name.strip() if body.name else None,
            "desc": body.description,
            "cid": body.categoryId,
            "sid": body.stationId,
            "sp": q2(body.sellingPrice) if body.sellingPrice is not None else None,
            "pt": body.prepTimeMinutes,
            "avs": body.availabilityStatus,
            "sca": body.serviceChargeApplicable,
            "dt": json.dumps(body.dietaryTags) if body.dietaryTags is not None else None,
            "alg": json.dumps(body.allergens) if body.allergens is not None else None,
            "itype": body.itemType,
            "act": body.isActive,
        },
    )
    if body.variants is not None:
        await session.execute(
            text("UPDATE fnb.item_variants SET is_active = FALSE WHERE menu_item_id = :mid AND organization_id = :org"),
            {"mid": item_id, "org": str(ctx.organization_id)},
        )
        for idx, var in enumerate(body.variants):
            await session.execute(
                text(
                    "INSERT INTO fnb.item_variants (id, organization_id, property_id, menu_item_id, name, sku, price, is_default, sort_order) "
                    "VALUES (:id, :org, :pid, :mid, :nm, :sku, :pr, :isd, :so)"
                ),
                {
                    "id": str(uuid4()),
                    "org": str(ctx.organization_id),
                    "pid": str(row["property_id"]),
                    "mid": item_id,
                    "nm": var.name.strip(),
                    "sku": var.sku.strip(),
                    "pr": q2(var.price),
                    "isd": var.isDefault,
                    "so": idx,
                },
            )
    if body.modifierGroupIds is not None:
        await session.execute(
            text("DELETE FROM fnb.item_modifier_groups WHERE menu_item_id = :mid AND organization_id = :org"),
            {"mid": item_id, "org": str(ctx.organization_id)},
        )
        for gid in body.modifierGroupIds:
            await session.execute(
                text(
                    "INSERT INTO fnb.item_modifier_groups (menu_item_id, modifier_group_id, organization_id) "
                    "VALUES (:mid, :gid, :org) ON CONFLICT DO NOTHING"
                ),
                {"mid": item_id, "gid": gid, "org": str(ctx.organization_id)},
            )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(row["property_id"]),
        action="fnb.menu_item_updated",
        entity_ref=row.get("name") or item_id,
        old_values={
            "name": row.get("name"),
            "sellingPrice": float(row["selling_price"]) if row.get("selling_price") is not None else None,
            "availabilityStatus": row.get("availability_status"),
            "isActive": bool(row.get("is_active", True)),
        },
        new_values={
            "name": body.name.strip() if body.name else row.get("name"),
            "sellingPrice": float(q2(body.sellingPrice)) if body.sellingPrice is not None else (float(row["selling_price"]) if row.get("selling_price") is not None else None),
            "availabilityStatus": body.availabilityStatus if body.availabilityStatus is not None else row.get("availability_status"),
            "isActive": body.isActive if body.isActive is not None else bool(row.get("is_active", True)),
        },
        ip_address=client_ip(request),
    )
    await session.commit()
    return {"id": item_id, "status": "updated"}


# ---------------------------------------------------------------------------
# Dining Areas, Floor-Plan Tables & Secure Guest QR Tokens
# ---------------------------------------------------------------------------
@router.get("/api/v1/fnb/dining-areas")
async def list_dining_areas(
    property_id: str | None = Query(default=None),
    outlet_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("fnb:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    out_q = " AND outlet_id = :oid" if outlet_id else ""
    rows = (
        await session.execute(
            text(
                f"SELECT * FROM fnb.dining_areas WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE {out_q} ORDER BY sort_order ASC, name ASC"
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"]), "oid": outlet_id},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "outletId": str(r["outlet_id"]) if r["outlet_id"] else None,
            "name": r["name"],
            "floorLabel": r["floor_label"],
        }
        for r in rows
    ]


@router.post("/api/v1/fnb/dining-areas", status_code=status.HTTP_201_CREATED)
async def create_dining_area(
    body: DiningAreaCreateRequest,
    ctx: TenantContext = Depends(require_permission("fnb:tables:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, body.propertyId)
    aid = str(uuid4())
    await session.execute(
        text(
            "INSERT INTO fnb.dining_areas (id, organization_id, property_id, outlet_id, name, floor_label) "
            "VALUES (:id, :org, :pid, :oid, :nm, :fl)"
        ),
        {"id": aid, "org": str(ctx.organization_id), "pid": str(prop["id"]), "oid": body.outletId, "nm": body.name.strip(), "fl": body.floorLabel.strip()},
    )
    await session.commit()
    return {"id": aid, "name": body.name.strip()}


@router.get("/api/v1/fnb/tables")
async def list_tables(
    property_id: str | None = Query(default=None),
    outlet_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("fnb:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    out_q = " AND t.outlet_id = :oid" if outlet_id else ""
    rows = (
        await session.execute(
            text(
                f"""
                SELECT t.*, COALESCE(a.name, 'Main Floor') AS area_name, COALESCE(o.name, '') AS outlet_name,
                       ord.order_number AS active_order_number, ord.order_status AS active_order_status,
                       ord.total_amount AS active_order_total, ord.balance_due AS active_order_balance,
                       ord.guest_name AS active_guest_name,
                       (SELECT tok.token FROM fnb.qr_tokens tok WHERE tok.table_id = t.id AND tok.is_active = TRUE LIMIT 1) AS qr_token
                FROM fnb.tables t
                LEFT JOIN fnb.dining_areas a ON a.id = t.area_id
                LEFT JOIN fnb.outlets o ON o.id = t.outlet_id
                LEFT JOIN fnb.orders ord ON ord.id = t.active_order_id AND ord.order_status NOT IN ('COMPLETED','CANCELLED')
                WHERE t.organization_id = :org AND t.property_id = :pid AND t.is_active = TRUE {out_q}
                ORDER BY t.table_number ASC
                """
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"]), "oid": outlet_id},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "outletId": str(r["outlet_id"]) if r["outlet_id"] else None,
            "outletName": r["outlet_name"],
            "areaId": str(r["area_id"]) if r["area_id"] else None,
            "areaName": r["area_name"],
            "tableNumber": r["table_number"],
            "name": r["name"] or r["table_number"],
            "capacity": int(r["capacity"] or 4),
            "status": r["status"],
            "posX": int(r["pos_x"] or 0),
            "posY": int(r["pos_y"] or 0),
            "shape": r["shape"] or "square",
            "activeOrderId": str(r["active_order_id"]) if r["active_order_id"] else None,
            "activeOrderNumber": r["active_order_number"],
            "activeOrderStatus": r["active_order_status"],
            "activeOrderTotal": float(r["active_order_total"] or 0),
            "activeOrderBalance": float(r["active_order_balance"] or 0),
            "activeGuestName": r["active_guest_name"] or "",
            "mergedIntoTableId": str(r["merged_into_table_id"]) if r["merged_into_table_id"] else None,
            "qrToken": r["qr_token"],
        }
        for r in rows
    ]


@router.post("/api/v1/fnb/tables", status_code=status.HTTP_201_CREATED)
async def create_table(
    body: TableCreateRequest,
    ctx: TenantContext = Depends(require_permission("fnb:tables:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, body.propertyId)
    prop_id = str(prop["id"])
    tid = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO fnb.tables (id, organization_id, property_id, outlet_id, area_id, table_number, name, capacity, pos_x, pos_y, shape)
            VALUES (:id, :org, :pid, :oid, :aid, :tno, :nm, :cap, :px, :py, :shp)
            """
        ),
        {
            "id": tid,
            "org": str(ctx.organization_id),
            "pid": prop_id,
            "oid": body.outletId,
            "aid": body.areaId,
            "tno": body.tableNumber.strip().upper(),
            "nm": (body.name or body.tableNumber).strip(),
            "cap": body.capacity,
            "px": body.posX,
            "py": body.posY,
            "shp": body.shape,
        },
    )
    tok = f"qr-{secrets.token_hex(4)}"
    if body.outletId:
        await session.execute(
            text(
                "INSERT INTO fnb.qr_tokens (id, organization_id, property_id, token, outlet_id, table_id, label, qr_type) "
                "VALUES (:id, :org, :pid, :tok, :oid, :tid, :lbl, 'table')"
            ),
            {"id": str(uuid4()), "org": str(ctx.organization_id), "pid": prop_id, "tok": tok, "oid": body.outletId, "tid": tid, "lbl": f"Table {body.tableNumber.strip()}"},
        )
    await session.commit()
    return {"id": tid, "tableNumber": body.tableNumber.strip().upper(), "qrToken": tok if body.outletId else None}


@router.patch("/api/v1/fnb/tables/{table_id}")
async def update_table(
    table_id: str,
    body: TableUpdateRequest,
    ctx: TenantContext = Depends(require_permission("fnb:tables:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text("SELECT id, property_id, outlet_id, active_order_id FROM fnb.tables WHERE id = :id AND organization_id = :org"),
            {"id": table_id, "org": str(ctx.organization_id)},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Table not found")
    ctx.assert_tenant_scope(ctx.organization_id, str(row["property_id"]))

    if body.status:
        st = body.status.strip().upper()
        if st not in TABLE_STATUSES:
            raise HTTPException(status_code=422, detail=f"Invalid table status '{st}'")
        if st == "AVAILABLE" and row["active_order_id"]:
            active_ord = (
                await session.execute(
                    text("SELECT order_status FROM fnb.orders WHERE id = :oid"),
                    {"oid": str(row["active_order_id"])},
                )
            ).scalar()
            if active_ord and active_ord not in ("COMPLETED", "CANCELLED"):
                raise HTTPException(status_code=409, detail="Cannot mark table AVAILABLE while an active order is open")
        body.status = st

    await session.execute(
        text(
            """
            UPDATE fnb.tables
            SET name = COALESCE(:nm, name),
                capacity = COALESCE(:cap, capacity),
                status = COALESCE(:st, status),
                pos_x = COALESCE(:px, pos_x),
                pos_y = COALESCE(:py, pos_y),
                shape = COALESCE(:shp, shape),
                area_id = COALESCE(:aid, area_id),
                active_order_id = CASE WHEN :st = 'AVAILABLE' THEN NULL ELSE active_order_id END,
                merged_into_table_id = CASE WHEN :st = 'AVAILABLE' THEN NULL ELSE merged_into_table_id END,
                updated_at = NOW()
            WHERE id = :id AND organization_id = :org
            """
        ),
        {
            "id": table_id,
            "org": str(ctx.organization_id),
            "nm": body.name,
            "cap": body.capacity,
            "st": body.status,
            "px": body.posX,
            "py": body.posY,
            "shp": body.shape,
            "aid": body.areaId,
        },
    )
    await emit_fnb_event(
        session,
        org_id=str(ctx.organization_id),
        prop_id=str(row["property_id"]),
        outlet_id=str(row["outlet_id"]) if row["outlet_id"] else None,
        event_type="table.updated",
        payload={"tableId": table_id, "status": body.status},
    )
    await session.commit()
    return {"id": table_id, "status": body.status or "updated"}


@router.post("/api/v1/fnb/tables/{table_id}/merge")
async def merge_table_into_target(
    table_id: str,
    body: TableMergeRequest,
    ctx: TenantContext = Depends(require_permission("fnb:tables:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    """Merge source table cleanly into targetTableId while moving any active order items safely."""
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    if table_id == body.targetTableId:
        raise HTTPException(status_code=422, detail="Cannot merge a table into itself")

    src = (
        await session.execute(
            text("SELECT id, property_id, table_number, active_order_id FROM fnb.tables WHERE id = :id AND organization_id = :org FOR UPDATE"),
            {"id": table_id, "org": str(ctx.organization_id)},
        )
    ).mappings().first()
    tgt = (
        await session.execute(
            text("SELECT id, property_id, table_number, active_order_id FROM fnb.tables WHERE id = :id AND organization_id = :org FOR UPDATE"),
            {"id": body.targetTableId, "org": str(ctx.organization_id)},
        )
    ).mappings().first()
    if not src or not tgt:
        raise HTTPException(status_code=404, detail="Table not found")
    ctx.assert_tenant_scope(ctx.organization_id, str(src["property_id"]))

    if src["active_order_id"] and tgt["active_order_id"]:
        raise HTTPException(
            status_code=409,
            detail="Both tables have separate active orders. Settle or transfer one order before merging tables.",
        )

    if src["active_order_id"] and not tgt["active_order_id"]:
        await session.execute(
            text("UPDATE fnb.orders SET table_id = :tid, table_label = :tl, updated_at = NOW() WHERE id = :oid"),
            {"tid": str(tgt["id"]), "tl": f"Table {tgt['table_number']}", "oid": str(src["active_order_id"])},
        )
        await session.execute(
            text("UPDATE fnb.tables SET active_order_id = :oid, status = 'OCCUPIED', updated_at = NOW() WHERE id = :tid"),
            {"oid": str(src["active_order_id"]), "tid": str(tgt["id"])},
        )

    await session.execute(
        text(
            "UPDATE fnb.tables SET merged_into_table_id = :tgt, active_order_id = NULL, status = 'OCCUPIED', updated_at = NOW() WHERE id = :src"
        ),
        {"tgt": str(tgt["id"]), "src": str(src["id"])},
    )
    await emit_fnb_event(
        session,
        org_id=str(ctx.organization_id),
        prop_id=str(src["property_id"]),
        event_type="table.updated",
        payload={"sourceTableId": table_id, "targetTableId": body.targetTableId},
    )
    await session.commit()
    return {"status": "merged", "sourceTableId": table_id, "targetTableId": body.targetTableId}


@router.get("/api/v1/fnb/qr-tokens")
async def list_qr_tokens(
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
                SELECT q.*, COALESCE(o.name, '') AS outlet_name, COALESCE(t.table_number, '') AS table_number
                FROM fnb.qr_tokens q
                LEFT JOIN fnb.outlets o ON o.id = q.outlet_id
                LEFT JOIN fnb.tables t ON t.id = q.table_id
                WHERE q.organization_id = :org AND q.property_id = :pid AND q.is_active = TRUE
                ORDER BY q.created_at DESC
                """
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "token": r["token"],
            "outletId": str(r["outlet_id"]) if r["outlet_id"] else None,
            "outletName": r["outlet_name"],
            "tableId": str(r["table_id"]) if r["table_id"] else None,
            "tableNumber": r["table_number"],
            "roomNumber": r["room_number"],
            "label": r["label"],
            "qrType": r["qr_type"],
            "scanCount": int(r["scan_count"] or 0),
        }
        for r in rows
    ]


@router.post("/api/v1/fnb/qr-tokens", status_code=status.HTTP_201_CREATED)
async def create_qr_token(
    body: QrTokenCreateRequest,
    ctx: TenantContext = Depends(require_permission("fnb:outlets:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, body.propertyId)
    qid = str(uuid4())
    tok = f"qr-{secrets.token_hex(5)}"
    await session.execute(
        text(
            """
            INSERT INTO fnb.qr_tokens (id, organization_id, property_id, token, outlet_id, table_id, room_number, label, qr_type)
            VALUES (:id, :org, :pid, :tok, :oid, :tid, :rn, :lbl, :qt)
            """
        ),
        {
            "id": qid,
            "org": str(ctx.organization_id),
            "pid": str(prop["id"]),
            "tok": tok,
            "oid": body.outletId,
            "tid": body.tableId,
            "rn": body.roomNumber.strip(),
            "lbl": body.label.strip() or f"{body.qrType.title()} QR",
            "qt": body.qrType,
        },
    )
    await session.commit()
    return {"id": qid, "token": tok, "qrType": body.qrType}


@router.delete("/api/v1/fnb/qr-tokens/{token_id}")
async def deactivate_qr_token(
    token_id: str,
    ctx: TenantContext = Depends(require_permission("fnb:outlets:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await session.execute(
        text("UPDATE fnb.qr_tokens SET is_active = FALSE WHERE id = :id AND organization_id = :org"),
        {"id": token_id, "org": str(ctx.organization_id)},
    )
    await session.commit()
    return {"status": "deleted", "id": token_id}


# ---------------------------------------------------------------------------
# Realtime Events: Authorized Catch-Up Pull + SSE Stream
# ---------------------------------------------------------------------------
@router.get("/api/v1/fnb/events")
async def poll_fnb_events(
    since_seq: int = Query(default=0, ge=0),
    property_id: str | None = Query(default=None),
    outlet_id: str | None = Query(default=None),
    station_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("fnb:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """Reconnect-safe catch-up feed so offline/disconnected KOT, BOT, Web & Mobile screens never lose updates."""
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    clauses = ["organization_id = :org", "property_id = :pid", "seq > :since"]
    params: dict[str, Any] = {"org": str(ctx.organization_id), "pid": str(prop["id"]), "since": since_seq}
    if outlet_id:
        clauses.append("(outlet_id IS NULL OR outlet_id = :oid)")
        params["oid"] = outlet_id
    if station_id:
        clauses.append("(station_id IS NULL OR station_id = :sid)")
        params["sid"] = station_id
    rows = (
        await session.execute(
            text(
                f"SELECT seq, event_id, event_type, outlet_id, station_id, payload, created_at "
                f"FROM fnb.realtime_events WHERE {' AND '.join(clauses)} ORDER BY seq ASC LIMIT 100"
            ),
            params,
        )
    ).mappings().all()
    latest = int(rows[-1]["seq"]) if rows else since_seq
    return {
        "latestSeq": latest,
        "events": [
            {
                "seq": int(r["seq"]),
                "eventId": str(r["event_id"]),
                "eventType": r["event_type"],
                "outletId": str(r["outlet_id"]) if r["outlet_id"] else None,
                "stationId": str(r["station_id"]) if r["station_id"] else None,
                "payload": r["payload"],
                "createdAt": r["created_at"].isoformat() if r["created_at"] else None,
            }
            for r in rows
        ],
    }


@router.get("/api/v1/fnb/events/stream")
async def stream_fnb_events(
    since_seq: int = Query(default=0, ge=0),
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("fnb:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """Authorized Server-Sent Events stream with DB catch-up & automatic keepalive."""
    await ensure_phase28_fnb_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_fnb_property(session, ctx, property_id)
    org_id = str(ctx.organization_id)
    prop_id = str(prop["id"])
    key = f"{org_id}:{prop_id}"

    async def event_generator():
        q: asyncio.Queue[int] = asyncio.Queue(maxsize=64)
        _FNB_SIGNAL_SUBS[key].add(q)
        cursor = since_seq
        try:
            for _ in range(12):  # graceful ~24s stream window compatible with proxies/serverless
                async with AsyncSessionLocal() as s:
                    await set_tenant_rls_context(s, org_id)
                    rows = (
                        await s.execute(
                            text(
                                "SELECT seq, event_id, event_type, outlet_id, station_id, payload, created_at "
                                "FROM fnb.realtime_events WHERE organization_id = :org AND property_id = :pid AND seq > :cur "
                                "ORDER BY seq ASC LIMIT 50"
                            ),
                            {"org": org_id, "pid": prop_id, "cur": cursor},
                        )
                    ).mappings().all()
                for r in rows:
                    cursor = int(r["seq"])
                    msg = {
                        "seq": cursor,
                        "eventId": str(r["event_id"]),
                        "eventType": r["event_type"],
                        "outletId": str(r["outlet_id"]) if r["outlet_id"] else None,
                        "stationId": str(r["station_id"]) if r["station_id"] else None,
                        "payload": r["payload"],
                        "createdAt": r["created_at"].isoformat() if r["created_at"] else None,
                    }
                    yield f"id: {cursor}\nevent: {r['event_type']}\ndata: {json.dumps(msg, default=str)}\n\n"
                try:
                    await asyncio.wait_for(q.get(), timeout=2.0)
                except asyncio.TimeoutError:
                    yield f": keepalive {datetime.now(timezone.utc).isoformat()}\n\n"
        finally:
            _FNB_SIGNAL_SUBS[key].discard(q)

    return StreamingResponse(event_generator(), media_type="text/event-stream")
