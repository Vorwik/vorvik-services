"""Phase 12A Router (hosted in property-service): Rate Calendar Restrictions, Guardrails, Meal Plans & Corporate Contracts."""

from __future__ import annotations

import re
from datetime import date, timedelta
from decimal import Decimal
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.database import get_db_session, set_tenant_rls_context
from vorvik_shared.phase12a_schema import ensure_phase12a_schema
from vorvik_shared.security import TenantContext, require_auth, require_permission

router = APIRouter(tags=["revenue-controls"])


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    return forwarded or (request.client.host if request.client else "unknown")


async def _resolve_prop_id(
    session: AsyncSession, ctx: TenantContext, requested_property_id: str | None = None
) -> str:
    cand = requested_property_id or ctx.active_property_id
    if cand:
        row = (
            await session.execute(
                text(
                    "SELECT id FROM prop.properties WHERE organization_id = :org AND (CAST(id AS text) = :cand OR slug = :cand)"
                ),
                {"org": ctx.organization_id, "cand": cand},
            )
        ).first()
        if row:
            return str(row[0])
    row = (
        await session.execute(
            text("SELECT id FROM prop.properties WHERE organization_id = :org ORDER BY created_at ASC LIMIT 1"),
            {"org": ctx.organization_id},
        )
    ).first()
    if not row:
        raise HTTPException(status_code=404, detail="No properties configured for this organization")
    return str(row[0])


class BulkRateRestrictionRequest(BaseModel):
    propertyId: str | None = None
    roomTypeId: str
    startDate: date
    endDate: date  # inclusive date range
    overrideRate: float | None = Field(default=None, ge=0)
    clearOverrideRate: bool = False
    minStay: int = Field(default=1, ge=1, le=30)
    isCta: bool = False
    isStopSell: bool = False
    notes: str = Field(default="", max_length=200)


class MealPlanCreateRequest(BaseModel):
    propertyId: str | None = None
    code: str = Field(min_length=2, max_length=16)
    name: str = Field(min_length=2, max_length=120)
    description: str = Field(default="", max_length=240)
    adultSupplement: float = Field(default=0.0, ge=0)
    childSupplement: float = Field(default=0.0, ge=0)


class CorporateAccountCreateRequest(BaseModel):
    propertyId: str | None = None
    companyName: str = Field(min_length=2, max_length=180)
    contractCode: str = Field(min_length=2, max_length=32)
    discountPct: float = Field(default=0.0, ge=0, le=90)
    fixedRateOverride: float | None = Field(default=None, ge=0)
    creditLimit: float = Field(default=5000.0, ge=0)
    paymentTermsDays: int = Field(default=30, ge=0, le=180)
    billingEmail: str = Field(default="", max_length=255)
    contactPhone: str = Field(default="", max_length=64)


# ---------------------------------------------------------------------------
# 1. Bulk Rate & Restriction Calendar + Floor/Ceiling Guardrails
# ---------------------------------------------------------------------------
@router.get("/api/v1/rate-calendar")
async def get_rate_calendar(
    start: date | None = Query(default=None),
    days: int = Query(default=14, ge=7, le=31),
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12a_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_prop_id(session, ctx, property_id)

    start_d = start or date.today()
    end_d = start_d + timedelta(days=days - 1)
    dates = [(start_d + timedelta(days=i)).isoformat() for i in range(days)]

    rt_rows = (
        await session.execute(
            text(
                """
                SELECT id, code, name, base_rate, min_rate_floor, max_rate_ceiling
                FROM prop.room_types
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                ORDER BY base_rate ASC, name ASC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()

    rr_rows = (
        await session.execute(
            text(
                """
                SELECT room_type_id, stay_date, override_rate, min_stay, is_cta, is_stop_sell, notes
                FROM prop.rate_restrictions
                WHERE organization_id = :org AND property_id = :pid
                  AND stay_date >= :sd AND stay_date <= :ed
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "sd": start_d, "ed": end_d},
        )
    ).mappings().all()

    cells: dict[str, dict[str, Any]] = {}
    for r in rr_rows:
        key = f"{r['room_type_id']}:{r['stay_date'].isoformat()}"
        cells[key] = {
            "overrideRate": float(r["override_rate"]) if r["override_rate"] is not None else None,
            "minStay": int(r["min_stay"] or 1),
            "isCta": bool(r["is_cta"]),
            "isStopSell": bool(r["is_stop_sell"]),
            "notes": r["notes"] or "",
        }

    return {
        "propertyId": prop_id,
        "startDate": start_d.isoformat(),
        "endDate": end_d.isoformat(),
        "dates": dates,
        "roomTypes": [
            {
                "id": str(rt["id"]),
                "code": rt["code"],
                "name": rt["name"],
                "baseRate": float(rt["base_rate"]),
                "minRateFloor": float(rt["min_rate_floor"] or 0),
                "maxRateCeiling": float(rt["max_rate_ceiling"] or 100000),
            }
            for rt in rt_rows
        ],
        "cells": cells,
    }


@router.post("/api/v1/rate-calendar/bulk")
async def upsert_rate_calendar_bulk(
    body: BulkRateRestrictionRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12a_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    if body.endDate < body.startDate:
        raise HTTPException(status_code=422, detail="endDate must be on or after startDate")
    if (body.endDate - body.startDate).days > 180:
        raise HTTPException(status_code=422, detail="Bulk range cannot exceed 180 days per request")

    prop_id = await _resolve_prop_id(session, ctx, body.propertyId)
    rt = (
        await session.execute(
            text(
                """
                SELECT id, code, name, min_rate_floor, max_rate_ceiling
                FROM prop.room_types
                WHERE organization_id = :org AND property_id = :pid AND id = :rtid AND is_active = TRUE
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "rtid": body.roomTypeId},
        )
    ).mappings().first()
    if not rt:
        raise HTTPException(status_code=404, detail="Room type not found")

    floor_val = float(rt["min_rate_floor"] or 0)
    ceil_val = float(rt["max_rate_ceiling"] or 100000)
    if body.overrideRate is not None and not body.clearOverrideRate:
        if body.overrideRate < floor_val or body.overrideRate > ceil_val:
            raise HTTPException(
                status_code=422,
                detail=f"Rate guardrail triggered for {rt['name']}: override rate ({body.overrideRate:.2f}) must be between {floor_val:.2f} and {ceil_val:.2f}.",
            )

    ov_val = None if body.clearOverrideRate else (Decimal(str(body.overrideRate)).quantize(Decimal("0.01")) if body.overrideRate is not None else None)
    cur = body.startDate
    count = 0
    while cur <= body.endDate:
        await session.execute(
            text(
                """
                INSERT INTO prop.rate_restrictions (
                    organization_id, property_id, room_type_id, stay_date,
                    override_rate, min_stay, is_cta, is_stop_sell, notes, updated_by, updated_at
                )
                VALUES (
                    :org, :pid, :rtid, :sd,
                    :ov, :ms, :cta, :ss, :notes, :uby, NOW()
                )
                ON CONFLICT (property_id, room_type_id, stay_date) DO UPDATE SET
                    override_rate = CASE WHEN :clear_ov THEN NULL ELSE COALESCE(EXCLUDED.override_rate, prop.rate_restrictions.override_rate) END,
                    min_stay = EXCLUDED.min_stay,
                    is_cta = EXCLUDED.is_cta,
                    is_stop_sell = EXCLUDED.is_stop_sell,
                    notes = EXCLUDED.notes,
                    updated_by = EXCLUDED.updated_by,
                    updated_at = NOW()
                """
            ),
            {
                "org": ctx.organization_id,
                "pid": prop_id,
                "rtid": body.roomTypeId,
                "sd": cur,
                "ov": ov_val,
                "clear_ov": body.clearOverrideRate,
                "ms": body.minStay,
                "cta": body.isCta,
                "ss": body.isStopSell,
                "notes": body.notes.strip(),
                "uby": ctx.email,
            },
        )
        count += 1
        cur += timedelta(days=1)

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="rate_calendar.bulk_updated",
        entity_ref=rt["code"],
        metadata={
            "days": count,
            "startDate": body.startDate.isoformat(),
            "endDate": body.endDate.isoformat(),
            "overrideRate": float(ov_val) if ov_val is not None else None,
            "minStay": body.minStay,
            "isCta": body.isCta,
            "isStopSell": body.isStopSell,
        },
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"updatedDays": count, "roomType": rt["name"]}


# ---------------------------------------------------------------------------
# 2. Meal Plans (RO, BB, HB, FB, AI)
# ---------------------------------------------------------------------------
DEFAULT_MEAL_PLANS = (
    ("RO", "Room Only", "Accommodation only; meals billed separately", 0.0, 0.0),
    ("BB", "Bed & Breakfast", "Daily breakfast included per guest", 15.0, 8.0),
    ("HB", "Half Board", "Daily breakfast and dinner included", 38.0, 20.0),
    ("FB", "Full Board", "Breakfast, lunch & dinner included", 58.0, 30.0),
)


@router.get("/api/v1/meal-plans")
async def list_meal_plans(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12a_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_prop_id(session, ctx, property_id)

    rows = (
        await session.execute(
            text(
                """
                SELECT id, code, name, description, adult_supplement, child_supplement, is_active
                FROM prop.meal_plans
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                ORDER BY adult_supplement ASC, code ASC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()

    if not rows:
        for code, name, desc, ad, ch in DEFAULT_MEAL_PLANS:
            await session.execute(
                text(
                    """
                    INSERT INTO prop.meal_plans (
                        id, organization_id, property_id, code, name, description,
                        adult_supplement, child_supplement, is_active
                    )
                    VALUES (:id, :org, :pid, :code, :nm, :desc, :ad, :ch, TRUE)
                    ON CONFLICT (property_id, code) DO NOTHING
                    """
                ),
                {"id": str(uuid4()), "org": ctx.organization_id, "pid": prop_id, "code": code, "nm": name, "desc": desc, "ad": ad, "ch": ch},
            )
        await session.commit()
        rows = (
            await session.execute(
                text(
                    """
                    SELECT id, code, name, description, adult_supplement, child_supplement, is_active
                    FROM prop.meal_plans
                    WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                    ORDER BY adult_supplement ASC, code ASC
                    """
                ),
                {"org": ctx.organization_id, "pid": prop_id},
            )
        ).mappings().all()

    return [
        {
            "id": str(r["id"]),
            "code": r["code"],
            "name": r["name"],
            "description": r["description"],
            "adultSupplement": float(r["adult_supplement"] or 0),
            "childSupplement": float(r["child_supplement"] or 0),
        }
        for r in rows
    ]


@router.post("/api/v1/meal-plans", status_code=status.HTTP_201_CREATED)
async def upsert_meal_plan(
    body: MealPlanCreateRequest,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12a_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_prop_id(session, ctx, body.propertyId)
    code = re.sub(r"[^A-Z0-9_]+", "", body.code.strip().upper())[:16]
    if not code:
        raise HTTPException(status_code=422, detail="Invalid meal plan code")

    row = (
        await session.execute(
            text(
                """
                INSERT INTO prop.meal_plans (
                    id, organization_id, property_id, code, name, description,
                    adult_supplement, child_supplement, is_active
                )
                VALUES (:id, :org, :pid, :code, :nm, :desc, :ad, :ch, TRUE)
                ON CONFLICT (property_id, code) DO UPDATE SET
                    name = EXCLUDED.name,
                    description = EXCLUDED.description,
                    adult_supplement = EXCLUDED.adult_supplement,
                    child_supplement = EXCLUDED.child_supplement,
                    is_active = TRUE
                RETURNING id, code, name, description, adult_supplement, child_supplement
                """
            ),
            {
                "id": str(uuid4()),
                "org": ctx.organization_id,
                "pid": prop_id,
                "code": code,
                "nm": body.name.strip(),
                "desc": body.description.strip(),
                "ad": round(body.adultSupplement, 2),
                "ch": round(body.childSupplement, 2),
            },
        )
    ).mappings().first()
    await session.commit()
    return {
        "id": str(row["id"]),
        "code": row["code"],
        "name": row["name"],
        "description": row["description"],
        "adultSupplement": float(row["adult_supplement"] or 0),
        "childSupplement": float(row["child_supplement"] or 0),
    }


@router.delete("/api/v1/meal-plans/{mp_id}")
async def delete_meal_plan(
    mp_id: str,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12a_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await session.execute(
        text("UPDATE prop.meal_plans SET is_active = FALSE WHERE id = :id AND organization_id = :org"),
        {"id": mp_id, "org": ctx.organization_id},
    )
    await session.commit()
    return {"deleted": True, "id": mp_id}


# ---------------------------------------------------------------------------
# 3. Corporate Accounts & Contracted Rates
# ---------------------------------------------------------------------------
@router.get("/api/v1/corporate-accounts")
async def list_corporate_accounts(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12a_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_prop_id(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT id, company_name, contract_code, discount_pct, fixed_rate_override,
                       credit_limit, payment_terms_days, billing_email, contact_phone
                FROM prop.corporate_accounts
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                ORDER BY company_name ASC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "companyName": r["company_name"],
            "contractCode": r["contract_code"],
            "discountPct": float(r["discount_pct"] or 0),
            "fixedRateOverride": float(r["fixed_rate_override"]) if r["fixed_rate_override"] is not None else None,
            "creditLimit": float(r["credit_limit"] or 0),
            "paymentTermsDays": int(r["payment_terms_days"] or 30),
            "billingEmail": r["billing_email"] or "",
            "contactPhone": r["contact_phone"] or "",
        }
        for r in rows
    ]


@router.post("/api/v1/corporate-accounts", status_code=status.HTTP_201_CREATED)
async def create_corporate_account(
    body: CorporateAccountCreateRequest,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12a_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_prop_id(session, ctx, body.propertyId)
    ccode = re.sub(r"[^A-Z0-9_-]+", "", body.contractCode.strip().upper())[:32]
    if not ccode:
        raise HTTPException(status_code=422, detail="Invalid contract code")

    row = (
        await session.execute(
            text(
                """
                INSERT INTO prop.corporate_accounts (
                    id, organization_id, property_id, company_name, contract_code,
                    discount_pct, fixed_rate_override, credit_limit, payment_terms_days,
                    billing_email, contact_phone, is_active
                )
                VALUES (
                    :id, :org, :pid, :cn, :cc,
                    :dpct, :fro, :cl, :ptd,
                    :em, :ph, TRUE
                )
                ON CONFLICT (property_id, contract_code) DO UPDATE SET
                    company_name = EXCLUDED.company_name,
                    discount_pct = EXCLUDED.discount_pct,
                    fixed_rate_override = EXCLUDED.fixed_rate_override,
                    credit_limit = EXCLUDED.credit_limit,
                    payment_terms_days = EXCLUDED.payment_terms_days,
                    billing_email = EXCLUDED.billing_email,
                    contact_phone = EXCLUDED.contact_phone,
                    is_active = TRUE
                RETURNING id, company_name, contract_code, discount_pct, fixed_rate_override,
                          credit_limit, payment_terms_days, billing_email, contact_phone
                """
            ),
            {
                "id": str(uuid4()),
                "org": ctx.organization_id,
                "pid": prop_id,
                "cn": body.companyName.strip(),
                "cc": ccode,
                "dpct": round(body.discountPct, 2),
                "fro": round(body.fixedRateOverride, 2) if body.fixedRateOverride is not None else None,
                "cl": round(body.creditLimit, 2),
                "ptd": body.paymentTermsDays,
                "em": body.billingEmail.strip(),
                "ph": body.contactPhone.strip(),
            },
        )
    ).mappings().first()
    await session.commit()
    return {
        "id": str(row["id"]),
        "companyName": row["company_name"],
        "contractCode": row["contract_code"],
        "discountPct": float(row["discount_pct"] or 0),
        "fixedRateOverride": float(row["fixed_rate_override"]) if row["fixed_rate_override"] is not None else None,
        "creditLimit": float(row["credit_limit"] or 0),
        "paymentTermsDays": int(row["payment_terms_days"] or 30),
        "billingEmail": row["billing_email"] or "",
        "contactPhone": row["contact_phone"] or "",
    }


@router.delete("/api/v1/corporate-accounts/{corp_id}")
async def delete_corporate_account(
    corp_id: str,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12a_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await session.execute(
        text("UPDATE prop.corporate_accounts SET is_active = FALSE WHERE id = :id AND organization_id = :org"),
        {"id": corp_id, "org": ctx.organization_id},
    )
    await session.commit()
    return {"deleted": True, "id": corp_id}
