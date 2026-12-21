"""
VORWIK Requirement 4.5 — I2 (Configurable Multi-Tax Engine) & I3 (Discounts & Approval Workflow).

All tax rules and discount policies are property-configurable on the backend.
No hotel-specific rates or tax percentages are hardcoded.
"""

from __future__ import annotations

import json
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.billing_engine import (
    DEFAULT_ROLE_DISCOUNT_LIMITS,
    calculate_tax_breakdown,
    d_money,
    evaluate_discount_limit,
)
from vorvik_shared.database import get_db_session, set_tenant_rls_context
from vorvik_shared.security import TenantContext, require_permission

from billing_foundation import (
    audit_billing_action,
    ensure_billing_4_5_schemas,
    ensure_default_bills_for_folio,
    get_active_tax_rules,
    recompute_master_folio_and_bills,
    resolve_billing_property,
    resolve_open_business_date,
)

router = APIRouter()


class TaxComponentUpsert(BaseModel):
    propertyId: str | None = None
    code: str = Field(min_length=1, max_length=32)
    name: str = Field(min_length=2, max_length=120)
    description: str = Field(default="", max_length=500)
    componentKind: str = Field(default="tax")  # tax | service_charge | levy | fee
    rateType: str = Field(default="percentage")  # percentage | fixed_per_unit
    rateValue: Decimal = Field(ge=0)
    taxMode: str = Field(default="exclusive")  # exclusive | inclusive
    applicableCategories: list[str] = Field(default_factory=lambda: ["all"])
    calcOrder: int = Field(default=10, ge=1, le=999)
    isCompound: bool = False
    compoundOnCodes: list[str] = Field(default_factory=list)
    allowExemption: bool = True
    effectiveFrom: date | None = None
    effectiveTo: date | None = None
    isActive: bool = True


class TaxPreviewRequest(BaseModel):
    propertyId: str | None = None
    category: str = Field(default="room")
    unitPrice: Decimal = Field(gt=0)
    quantity: Decimal = Field(default=Decimal("1"), gt=0)
    discountAmount: Decimal = Field(default=Decimal("0.00"), ge=0)
    discountBeforeTax: bool | None = None
    serviceDate: date | None = None
    taxExempt: bool = False


class BillingSettingsUpdate(BaseModel):
    propertyId: str | None = None
    discountBeforeTax: bool | None = None
    autoApplyAdvances: bool | None = None
    invoicePrefix: str | None = Field(default=None, max_length=16)
    receiptPrefix: str | None = Field(default=None, max_length=16)
    creditNotePrefix: str | None = Field(default=None, max_length=16)
    proformaPrefix: str | None = Field(default=None, max_length=16)
    invoiceTerms: str | None = Field(default=None, max_length=2000)


class DiscountPolicyItem(BaseModel):
    roleName: str = Field(min_length=2, max_length=64)
    maxPct: Decimal = Field(ge=0, le=100)
    maxFixedAmount: Decimal = Field(ge=0)
    allowSelfApproval: bool = False


class DiscountPolicyBatchUpdate(BaseModel):
    propertyId: str | None = None
    policies: list[DiscountPolicyItem] = Field(min_length=1)


class DiscountApplyRequest(BaseModel):
    propertyId: str | None = None
    billId: str | None = None
    folioItemId: str | None = None
    scope: str = Field(default="bill")  # bill | item
    discountType: str = Field(default="percentage")  # percentage | fixed
    discountValue: Decimal = Field(gt=0)
    reason: str = Field(min_length=3, max_length=500)


class ApprovalDecisionRequest(BaseModel):
    decisionNote: str = Field(default="", max_length=500)


# ---------------------------------------------------------------------------
# I2 — Configurable Multi-Tax & Service Charge Rules + Preview
# ---------------------------------------------------------------------------
@router.get("/api/v1/billing/settings")
async def get_billing_settings(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("billing:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    prop = await resolve_billing_property(session, ctx, property_id)
    return {
        "propertyId": str(prop["id"]),
        "currencyCode": prop["currency_code"],
        "taxMode": prop["tax_mode"],
        "taxRatePct": float(prop["tax_rate_pct"] or 0),
        "serviceChargePct": float(prop["service_charge_pct"] or 0),
        "discountBeforeTax": bool(prop["discount_before_tax"]),
        "autoApplyAdvances": bool(prop["auto_apply_advances"]),
        "invoicePrefix": prop["invoice_prefix"],
        "receiptPrefix": prop["receipt_prefix"],
        "creditNotePrefix": prop["credit_note_prefix"],
        "proformaPrefix": prop["proforma_prefix"],
        "invoiceTerms": prop["invoice_terms"] or "",
        "timezone": prop["timezone"],
        "businessDate": prop["business_date"].isoformat() if prop.get("business_date") else date.today().isoformat(),
        "nightAuditTime": prop["night_audit_time"],
        "businessDayCloseTime": prop["business_day_close_time"],
        "roomPostingMode": prop["room_posting_mode"],
    }


@router.patch("/api/v1/billing/settings")
async def update_billing_settings(
    body: BillingSettingsUpdate,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:tax:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    prop = await resolve_billing_property(session, ctx, body.propertyId)
    pid = str(prop["id"])
    await session.execute(
        text(
            """
            UPDATE prop.properties
            SET discount_before_tax = COALESCE(:dbt, discount_before_tax),
                auto_apply_advances = COALESCE(:aaa, auto_apply_advances),
                invoice_prefix = COALESCE(:ipx, invoice_prefix),
                receipt_prefix = COALESCE(:rpx, receipt_prefix),
                credit_note_prefix = COALESCE(:cpx, credit_note_prefix),
                proforma_prefix = COALESCE(:ppx, proforma_prefix),
                invoice_terms = COALESCE(:terms, invoice_terms)
            WHERE id = :pid AND organization_id = :org
            """
        ),
        {
            "dbt": body.discountBeforeTax,
            "aaa": body.autoApplyAdvances,
            "ipx": body.invoicePrefix.strip().upper() if body.invoicePrefix else None,
            "rpx": body.receiptPrefix.strip().upper() if body.receiptPrefix else None,
            "cpx": body.creditNotePrefix.strip().upper() if body.creditNotePrefix else None,
            "ppx": body.proformaPrefix.strip().upper() if body.proformaPrefix else None,
            "terms": body.invoiceTerms.strip() if body.invoiceTerms is not None else None,
            "pid": pid,
            "org": ctx.organization_id,
        },
    )
    await audit_billing_action(
        session,
        ctx=ctx,
        property_id=pid,
        action="billing.settings_updated",
        entity_ref=pid,
        metadata=body.model_dump(exclude_none=True),
        ip_address=request.client.host if request.client else "",
    )
    await session.commit()
    return await get_billing_settings(property_id=pid, ctx=ctx, session=session)


@router.get("/api/v1/billing/tax-components")
async def list_tax_components(
    property_id: str | None = Query(default=None),
    include_inactive: bool = Query(default=False),
    ctx: TenantContext = Depends(require_permission("billing:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    prop = await resolve_billing_property(session, ctx, property_id)
    pid = str(prop["id"])
    rows = (
        await session.execute(
            text(
                f"""
                SELECT * FROM bil.tax_components
                WHERE organization_id = :org AND property_id = :pid
                  {"" if include_inactive else "AND is_active = TRUE"}
                ORDER BY calc_order ASC, code ASC
                """
            ),
            {"org": ctx.organization_id, "pid": pid},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "code": r["code"],
            "name": r["name"],
            "description": r.get("description") or "",
            "componentKind": r["component_kind"],
            "rateType": r["rate_type"],
            "rateValue": float(r["rate_value"]),
            "taxMode": r["tax_mode"],
            "applicableCategories": r["applicable_categories"] or ["all"],
            "calcOrder": int(r["calc_order"]),
            "isCompound": bool(r["is_compound"]),
            "compoundOnCodes": r["compound_on_codes"] or [],
            "allowExemption": bool(r["allow_exemption"]),
            "effectiveFrom": r["effective_from"].isoformat() if r.get("effective_from") else None,
            "effectiveTo": r["effective_to"].isoformat() if r.get("effective_to") else None,
            "isActive": bool(r["is_active"]),
        }
        for r in rows
    ]


@router.post("/api/v1/billing/tax-components", status_code=status.HTTP_201_CREATED)
async def upsert_tax_component(
    body: TaxComponentUpsert,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:tax:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    prop = await resolve_billing_property(session, ctx, body.propertyId)
    pid = str(prop["id"])
    code = body.code.strip().upper().replace(" ", "_")
    comp_id = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO bil.tax_components (
                id, organization_id, property_id, code, name, description,
                component_kind, rate_type, rate_value, tax_mode, applicable_categories,
                calc_order, is_compound, compound_on_codes, allow_exemption,
                effective_from, effective_to, is_active, updated_by
            )
            VALUES (
                :id, :org, :pid, :code, :nm, :desc,
                :kind, :rt, :rv, :tm, CAST(:cats AS jsonb),
                :ord, :comp, CAST(:coc AS jsonb), :ex,
                :ef, :et, :act, :by
            )
            ON CONFLICT (property_id, code) DO UPDATE SET
                name = EXCLUDED.name,
                description = EXCLUDED.description,
                component_kind = EXCLUDED.component_kind,
                rate_type = EXCLUDED.rate_type,
                rate_value = EXCLUDED.rate_value,
                tax_mode = EXCLUDED.tax_mode,
                applicable_categories = EXCLUDED.applicable_categories,
                calc_order = EXCLUDED.calc_order,
                is_compound = EXCLUDED.is_compound,
                compound_on_codes = EXCLUDED.compound_on_codes,
                allow_exemption = EXCLUDED.allow_exemption,
                effective_from = EXCLUDED.effective_from,
                effective_to = EXCLUDED.effective_to,
                is_active = EXCLUDED.is_active,
                updated_by = EXCLUDED.updated_by,
                updated_at = NOW()
            """
        ),
        {
            "id": comp_id,
            "org": ctx.organization_id,
            "pid": pid,
            "code": code,
            "nm": body.name.strip(),
            "desc": body.description.strip(),
            "kind": body.componentKind.strip().lower(),
            "rt": body.rateType.strip().lower(),
            "rv": body.rateValue,
            "tm": body.taxMode.strip().lower(),
            "cats": json.dumps([c.strip().lower() for c in body.applicableCategories]),
            "ord": body.calcOrder,
            "comp": body.isCompound,
            "coc": json.dumps([c.strip().upper() for c in body.compoundOnCodes]),
            "ex": body.allowExemption,
            "ef": body.effectiveFrom,
            "et": body.effectiveTo,
            "act": body.isActive,
            "by": ctx.email,
        },
    )
    await audit_billing_action(
        session,
        ctx=ctx,
        property_id=pid,
        action="billing.tax_rule_saved",
        entity_ref=code,
        metadata={"rateValue": float(body.rateValue), "taxMode": body.taxMode, "isCompound": body.isCompound, "categories": body.applicableCategories},
        ip_address=request.client.host if request.client else "",
    )
    await session.commit()
    rows = await list_tax_components(property_id=pid, include_inactive=True, ctx=ctx, session=session)
    return next((r for r in rows if r["code"] == code), {"code": code, "saved": True})


@router.delete("/api/v1/billing/tax-components/{component_id}")
async def deactivate_tax_component(
    component_id: str,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:tax:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    row = (
        await session.execute(
            text(
                """
                UPDATE bil.tax_components
                SET is_active = FALSE, updated_by = :by, updated_at = NOW()
                WHERE id = :id AND organization_id = :org
                RETURNING property_id, code
                """
            ),
            {"id": component_id, "org": ctx.organization_id, "by": ctx.email},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Tax component not found")
    await audit_billing_action(
        session,
        ctx=ctx,
        property_id=str(row["property_id"]),
        action="billing.tax_rule_deactivated",
        entity_ref=row["code"],
        ip_address=request.client.host if request.client else "",
    )
    await session.commit()
    return {"deactivated": True, "code": row["code"]}


@router.post("/api/v1/billing/tax-preview")
async def preview_tax_calculation(
    body: TaxPreviewRequest,
    ctx: TenantContext = Depends(require_permission("billing:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    prop = await resolve_billing_property(session, ctx, body.propertyId)
    rules = await get_active_tax_rules(session, ctx.organization_id, str(prop["id"]))
    return calculate_tax_breakdown(
        unit_price=body.unitPrice,
        quantity=body.quantity,
        category=body.category,
        tax_rules=rules,
        discount_amount=body.discountAmount,
        discount_before_tax=bool(prop["discount_before_tax"]) if body.discountBeforeTax is None else body.discountBeforeTax,
        service_date=body.serviceDate or date.today(),
        tax_exempt=body.taxExempt,
        fallback_tax_mode=prop["tax_mode"] or "exclusive",
        fallback_tax_rate_pct=prop["tax_rate_pct"] or 0,
        fallback_service_charge_pct=prop["service_charge_pct"] or 0,
    )


# ---------------------------------------------------------------------------
# I3 — Role Discount Limits & Manager Approval Workflow
# ---------------------------------------------------------------------------
@router.get("/api/v1/billing/discount-policies")
async def list_discount_policies(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("billing:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    prop = await resolve_billing_property(session, ctx, property_id)
    pid = str(prop["id"])
    rows = (
        await session.execute(
            text("SELECT * FROM bil.discount_policies WHERE organization_id = :org AND property_id = :pid ORDER BY role_name ASC"),
            {"org": ctx.organization_id, "pid": pid},
        )
    ).mappings().all()
    by_role = {
        r["role_name"]: {
            "roleName": r["role_name"],
            "maxPct": float(r["max_pct"]),
            "maxFixedAmount": float(r["max_fixed_amount"]),
            "allowSelfApproval": bool(r["allow_self_approval"]),
            "isCustomConfigured": True,
        }
        for r in rows
    }
    for role_name, defaults in DEFAULT_ROLE_DISCOUNT_LIMITS.items():
        if role_name not in by_role:
            by_role[role_name] = {
                "roleName": role_name,
                "maxPct": float(defaults["maxPct"]),
                "maxFixedAmount": float(defaults["maxFixed"]),
                "allowSelfApproval": bool(defaults["allowSelfApproval"]),
                "isCustomConfigured": False,
            }
    if ctx.role != "Superadmin":
        by_role = {k: v for k, v in by_role.items() if k.strip().lower() != "superadmin"}
    return list(by_role.values())


@router.put("/api/v1/billing/discount-policies")
async def save_discount_policies(
    body: DiscountPolicyBatchUpdate,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:discount:approve")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    prop = await resolve_billing_property(session, ctx, body.propertyId)
    pid = str(prop["id"])
    old_pol_rows = (
        await session.execute(
            text("SELECT role_name, max_pct, max_fixed_amount, allow_self_approval FROM bil.discount_policies WHERE property_id = :pid"),
            {"pid": pid},
        )
    ).mappings().all()
    old_pol_map = {r["role_name"]: {"maxPct": float(r["max_pct"]), "maxFixed": float(r["max_fixed_amount"]), "allowSelf": bool(r["allow_self_approval"])} for r in old_pol_rows}
    for item in body.policies:
        if ctx.role != "Superadmin" and item.roleName.strip().lower() == "superadmin":
            continue
        await session.execute(
            text(
                """
                INSERT INTO bil.discount_policies (
                    id, organization_id, property_id, role_name, max_pct, max_fixed_amount, allow_self_approval, updated_by
                )
                VALUES (:id, :org, :pid, :rn, :mp, :mf, :asa, :by)
                ON CONFLICT (property_id, role_name) DO UPDATE SET
                    max_pct = EXCLUDED.max_pct,
                    max_fixed_amount = EXCLUDED.max_fixed_amount,
                    allow_self_approval = EXCLUDED.allow_self_approval,
                    updated_by = EXCLUDED.updated_by,
                    updated_at = NOW()
                """
            ),
            {
                "id": str(uuid4()),
                "org": ctx.organization_id,
                "pid": pid,
                "rn": item.roleName.strip(),
                "mp": item.maxPct,
                "mf": item.maxFixedAmount,
                "asa": item.allowSelfApproval,
                "by": ctx.email,
            },
        )
    new_pol_map = {it.roleName.strip(): {"maxPct": float(it.maxPct), "maxFixed": float(it.maxFixedAmount), "allowSelf": bool(it.allowSelfApproval)} for it in body.policies}
    await audit_billing_action(
        session,
        ctx=ctx,
        property_id=pid,
        action="billing.discount_policies_updated",
        entity_ref=pid,
        metadata={"count": len(body.policies), "oldValues": old_pol_map, "newValues": new_pol_map},
        ip_address=request.client.host if request.client else "",
    )
    await session.commit()
    return await list_discount_policies(property_id=pid, ctx=ctx, session=session)


async def _apply_discount_credit_item(
    session: AsyncSession,
    *,
    org_id: str,
    prop_id: str,
    folio_id: str,
    folio_code: str,
    reservation_id: str,
    bill_id: str | None,
    currency: str,
    discount_amt: Decimal,
    label: str,
    actor_email: str,
) -> str:
    bdate, _ = await resolve_open_business_date(session, org_id=org_id, prop_id=prop_id)
    item_id = str(uuid4())
    win_no = 1
    if bill_id:
        b_row = (
            await session.execute(text("SELECT bill_number FROM bil.bills WHERE id = :bid"), {"bid": bill_id})
        ).mappings().first()
        if b_row:
            win_no = 2 if int(b_row["bill_number"]) == 2 else 1

    await session.execute(
        text(
            """
            INSERT INTO bil.folio_items (
                id, organization_id, folio_id, bill_id, label, amount, currency,
                is_credit, window_no, category, charge_date, service_date, business_date,
                quantity, unit_price, subtotal_amount, discount_amount, tax_amount,
                source_module, charge_status, posted_by
            )
            VALUES (
                :id, :org, :fid, :bid, :lbl, :amt, :cur,
                TRUE, :win, 'discount', :bd, :sd, :bd,
                1, :up, :up, :disc, 0.00,
                'discount', 'POSTED', :by
            )
            """
        ),
        {
            "id": item_id,
            "org": org_id,
            "fid": folio_id,
            "bid": bill_id,
            "lbl": label[:250],
            "amt": -abs(discount_amt),
            "cur": currency[:3],
            "win": win_no,
            "bd": bdate,
            "sd": date.today(),
            "up": abs(discount_amt),
            "disc": abs(discount_amt),
            "by": actor_email,
        },
    )
    await recompute_master_folio_and_bills(session, org_id=org_id, prop_id=prop_id, folio_id=folio_id, reservation_id=reservation_id)
    return item_id


@router.get("/api/v1/billing/discount-requests")
async def list_discount_requests(
    property_id: str | None = Query(default=None),
    status_filter: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("billing:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    prop = await resolve_billing_property(session, ctx, property_id)
    pid = str(prop["id"])
    clauses = ["dr.organization_id = :org", "dr.property_id = :pid"]
    params: dict[str, Any] = {"org": ctx.organization_id, "pid": pid}
    if status_filter and status_filter != "All":
        clauses.append("dr.status = :st")
        params["st"] = status_filter.upper()

    rows = (
        await session.execute(
            text(
                f"""
                SELECT dr.*, f.code AS folio_code, f.guest_name
                FROM bil.discount_requests dr
                JOIN bil.folios f ON f.id = dr.folio_id
                WHERE {' AND '.join(clauses)}
                ORDER BY dr.created_at DESC
                """
            ),
            params,
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "folioCode": r["folio_code"],
            "guestName": r["guest_name"],
            "billId": str(r["bill_id"]) if r.get("bill_id") else None,
            "folioItemId": str(r["folio_item_id"]) if r.get("folio_item_id") else None,
            "scope": r["scope"],
            "discountType": r["discount_type"],
            "discountValue": float(r["discount_value"]),
            "originalAmount": float(r["original_amount"]),
            "discountAmount": float(r["discount_amount"]),
            "reason": r["reason"],
            "requestedBy": r["requested_by"],
            "requestedByRole": r["requested_by_role"],
            "status": r["status"],
            "reviewedBy": r["reviewed_by"] or "",
            "decisionNote": r["decision_note"] or "",
            "appliedItemId": str(r["applied_item_id"]) if r.get("applied_item_id") else None,
            "createdAt": r["created_at"].isoformat() if r.get("created_at") else None,
        }
        for r in rows
    ]


@router.post("/api/v1/folios/{code}/discounts")
async def request_or_apply_folio_discount(
    code: str,
    body: DiscountApplyRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Apply a discount within role limits or queue it for manager approval."""
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    folio = (
        await session.execute(
            text(
                """
                SELECT id, property_id, reservation_id, guest_name, currency, total_amount, status
                FROM bil.folios
                WHERE organization_id = :org AND code = :code
                FOR UPDATE
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not folio:
        raise HTTPException(status_code=404, detail="Folio not found")

    pid = str(folio["property_id"])
    fid = str(folio["id"])
    bills = await ensure_default_bills_for_folio(session, org_id=ctx.organization_id, prop_id=pid, folio_id=fid, guest_name=folio["guest_name"])
    target_bill_id = body.billId or str(bills[0]["id"])
    target_bill = next((b for b in bills if str(b["id"]) == str(target_bill_id)), None)
    if target_bill and str(target_bill["status"]).upper() in ("FINALIZED", "CLOSED"):
        raise HTTPException(status_code=409, detail="Cannot apply discount to a finalized/closed bill; issue a credit note instead.")

    if body.scope.lower() == "item" and body.folioItemId:
        item = (
            await session.execute(
                text(
                    """
                    SELECT id, amount, bill_id FROM bil.folio_items
                    WHERE id = :iid AND folio_id = :fid AND organization_id = :org AND is_voided = FALSE
                    """
                ),
                {"iid": body.folioItemId, "fid": fid, "org": ctx.organization_id},
            )
        ).mappings().first()
        if not item:
            raise HTTPException(status_code=404, detail="Target charge item not found")
        orig_amt = d_money(item["amount"])
        if item.get("bill_id"):
            target_bill_id = str(item["bill_id"])
    else:
        orig_amt = d_money((target_bill["total_amount"] if target_bill else folio["total_amount"]) or folio["total_amount"])
        if orig_amt <= Decimal("0.00"):
            orig_amt = d_money(folio["total_amount"])

    policy_row = (
        await session.execute(
            text("SELECT * FROM bil.discount_policies WHERE organization_id = :org AND property_id = :pid AND role_name = :rn"),
            {"org": ctx.organization_id, "pid": pid, "rn": ctx.role},
        )
    ).mappings().first()

    try:
        ev = evaluate_discount_limit(
            role=ctx.role,
            original_amount=orig_amt,
            discount_type=body.discountType,
            discount_value=body.discountValue,
            configured_policy=dict(policy_row) if policy_row else None,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    disc_amt = d_money(ev["discountAmount"])
    req_id = str(uuid4())

    if ev["requiresApproval"]:
        await session.execute(
            text(
                """
                INSERT INTO bil.discount_requests (
                    id, organization_id, property_id, folio_id, bill_id, folio_item_id,
                    scope, discount_type, discount_value, original_amount, discount_amount,
                    reason, requested_by, requested_by_role, status
                )
                VALUES (
                    :id, :org, :pid, :fid, :bid, :iid,
                    :sc, :dt, :dv, :orig, :da,
                    :rsn, :rby, :role, 'PENDING_APPROVAL'
                )
                """
            ),
            {
                "id": req_id,
                "org": ctx.organization_id,
                "pid": pid,
                "fid": fid,
                "bid": target_bill_id,
                "iid": body.folioItemId,
                "sc": body.scope.lower(),
                "dt": ev["discountType"],
                "dv": body.discountValue,
                "orig": orig_amt,
                "da": disc_amt,
                "rsn": body.reason.strip(),
                "rby": ctx.email,
                "role": ctx.role,
            },
        )
        await audit_billing_action(
            session,
            ctx=ctx,
            property_id=pid,
            action="billing.discount_requested",
            entity_ref=code,
            metadata={"requestId": req_id, "discountAmount": float(disc_amt), "exceedsReason": ev["exceedsReason"]},
            reason=body.reason.strip(),
            ip_address=request.client.host if request.client else "",
        )
        await session.commit()
        return {
            "requestId": req_id,
            "status": "PENDING_APPROVAL",
            "requiresApproval": True,
            "discountAmount": float(disc_amt),
            "exceedsReason": ev["exceedsReason"],
        }

    lbl = f"Discount ({body.discountValue}{'%' if ev['discountType'] == 'percentage' else ' fixed'}): {body.reason.strip()} [Req: {ctx.email}]"
    applied_item_id = await _apply_discount_credit_item(
        session,
        org_id=ctx.organization_id,
        prop_id=pid,
        folio_id=fid,
        folio_code=code,
        reservation_id=folio["reservation_id"],
        bill_id=target_bill_id,
        currency=folio["currency"] or "USD",
        discount_amt=disc_amt,
        label=lbl,
        actor_email=ctx.email,
    )
    await session.execute(
        text(
            """
            INSERT INTO bil.discount_requests (
                id, organization_id, property_id, folio_id, bill_id, folio_item_id,
                scope, discount_type, discount_value, original_amount, discount_amount,
                reason, requested_by, requested_by_role, status, reviewed_by, reviewed_at, applied_item_id
            )
            VALUES (
                :id, :org, :pid, :fid, :bid, :iid,
                :sc, :dt, :dv, :orig, :da,
                :rsn, :rby, :role, 'APPROVED', :rby, NOW(), :aiid
            )
            """
        ),
        {
            "id": req_id,
            "org": ctx.organization_id,
            "pid": pid,
            "fid": fid,
            "bid": target_bill_id,
            "iid": body.folioItemId,
            "sc": body.scope.lower(),
            "dt": ev["discountType"],
            "dv": body.discountValue,
            "orig": orig_amt,
            "da": disc_amt,
            "rsn": body.reason.strip(),
            "rby": ctx.email,
            "role": ctx.role,
            "aiid": applied_item_id,
        },
    )
    await audit_billing_action(
        session,
        ctx=ctx,
        property_id=pid,
        action="billing.discount_applied",
        entity_ref=code,
        metadata={"requestId": req_id, "appliedItemId": applied_item_id, "discountAmount": float(disc_amt)},
        reason=body.reason.strip(),
        ip_address=request.client.host if request.client else "",
    )
    await session.commit()
    return {
        "requestId": req_id,
        "status": "APPROVED",
        "requiresApproval": False,
        "appliedItemId": applied_item_id,
        "discountAmount": float(disc_amt),
    }


@router.post("/api/v1/billing/discount-requests/{req_id}/approve")
async def approve_discount_request(
    req_id: str,
    body: ApprovalDecisionRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:discount:approve")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    req_row = (
        await session.execute(
            text("SELECT * FROM bil.discount_requests WHERE id = :id AND organization_id = :org FOR UPDATE"),
            {"id": req_id, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not req_row:
        raise HTTPException(status_code=404, detail="Discount request not found")
    if req_row["status"] != "PENDING_APPROVAL":
        raise HTTPException(status_code=409, detail=f"Discount request is already {req_row['status']}")

    pid = str(req_row["property_id"])
    pol = (
        await session.execute(
            text("SELECT allow_self_approval FROM bil.discount_policies WHERE organization_id = :org AND property_id = :pid AND role_name = :rn"),
            {"org": ctx.organization_id, "pid": pid, "rn": ctx.role},
        )
    ).mappings().first()
    allow_self = bool(pol["allow_self_approval"]) if pol else bool(DEFAULT_ROLE_DISCOUNT_LIMITS.get(ctx.role, {}).get("allowSelfApproval", False))
    if req_row["requested_by"].lower() == ctx.email.lower() and not allow_self:
        raise HTTPException(status_code=403, detail="Self-approval of restricted discount requests is not permitted.")

    folio = (
        await session.execute(
            text("SELECT id, code, reservation_id, currency FROM bil.folios WHERE id = :fid FOR UPDATE"),
            {"fid": str(req_row["folio_id"])},
        )
    ).mappings().first()
    disc_amt = d_money(req_row["discount_amount"])
    lbl = f"Approved Discount: {req_row['reason']} [Req: {req_row['requested_by']} · Appr: {ctx.email}]"
    applied_item_id = await _apply_discount_credit_item(
        session,
        org_id=ctx.organization_id,
        prop_id=pid,
        folio_id=str(folio["id"]),
        folio_code=folio["code"],
        reservation_id=folio["reservation_id"],
        bill_id=str(req_row["bill_id"]) if req_row.get("bill_id") else None,
        currency=folio["currency"] or "USD",
        discount_amt=disc_amt,
        label=lbl,
        actor_email=ctx.email,
    )
    await session.execute(
        text(
            """
            UPDATE bil.discount_requests
            SET status = 'APPROVED', reviewed_by = :by, reviewed_at = NOW(),
                decision_note = :dn, applied_item_id = :aiid
            WHERE id = :id
            """
        ),
        {"by": ctx.email, "dn": body.decisionNote.strip(), "aiid": applied_item_id, "id": req_id},
    )
    await audit_billing_action(
        session,
        ctx=ctx,
        property_id=pid,
        action="billing.discount_approved",
        entity_ref=folio["code"],
        metadata={"requestId": req_id, "appliedItemId": applied_item_id, "discountAmount": float(disc_amt)},
        reason=body.decisionNote.strip() or req_row["reason"],
        ip_address=request.client.host if request.client else "",
    )
    await session.commit()
    return {"requestId": req_id, "status": "APPROVED", "appliedItemId": applied_item_id, "discountAmount": float(disc_amt)}


@router.post("/api/v1/billing/discount-requests/{req_id}/reject")
async def reject_discount_request(
    req_id: str,
    body: ApprovalDecisionRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:discount:approve")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_billing_4_5_schemas(session)
    req_row = (
        await session.execute(
            text(
                """
                UPDATE bil.discount_requests
                SET status = 'REJECTED', reviewed_by = :by, reviewed_at = NOW(), decision_note = :dn
                WHERE id = :id AND organization_id = :org AND status = 'PENDING_APPROVAL'
                RETURNING property_id, folio_id
                """
            ),
            {"by": ctx.email, "dn": body.decisionNote.strip(), "id": req_id, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not req_row:
        raise HTTPException(status_code=404, detail="Pending discount request not found")
    await audit_billing_action(
        session,
        ctx=ctx,
        property_id=str(req_row["property_id"]),
        action="billing.discount_rejected",
        entity_ref=req_id,
        reason=body.decisionNote.strip() or "Rejected by manager",
        ip_address=request.client.host if request.client else "",
    )
    await session.commit()
    return {"requestId": req_id, "status": "REJECTED"}
