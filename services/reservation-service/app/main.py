from __future__ import annotations

import hashlib
import hmac
import importlib.util
import json
import os
import secrets
import sys
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from urllib.parse import urljoin
from uuid import UUID, uuid4

import httpx
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response, status
from pydantic import BaseModel, EmailStr, Field
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.cache import cache_delete_prefix, cache_get_json, cache_set_json, check_rate_limit
from vorvik_shared.database import AsyncSessionLocal, get_db_session, set_tenant_rls_context
from vorvik_shared.domain import (
    ALLOWED_RESERVATION_TRANSITIONS,
    BOOKING_STATUS_SPEC,
    normalize_booking_status,
    validate_reservation_transition,
    write_outbox_event,
)
from vorvik_shared.dormitory_locks import (
    RESTRICTING_OPERATIONAL_STATUSES,
    derive_effective_operational_status,
    expand_unavailable_dormitory_units,
    record_room_status_change,
    validate_unit_and_hierarchy_availability,
)
from vorvik_shared.email import send_booking_confirmation_email
from vorvik_shared.entitlements import get_org_entitlements, require_feature
from vorvik_shared.events import trigger_outbox_relay
from vorvik_shared.ical import ICalBlockEvent, build_room_ical_feed, parse_ical_events, validate_ical_import_url
from vorvik_shared.observability import setup_observability
from vorvik_shared.phase2_schema import ensure_phase2_schema
from vorvik_shared.phase5_schema import ensure_phase5_schema
from vorvik_shared.phase7_schema import ensure_phase7_schema
from vorvik_shared.phase12a_schema import ensure_phase12a_schema
from vorvik_shared.phase16_r1_schema import ensure_phase16_r1_schema
from vorvik_shared.phase17_r2_schema import ensure_phase17_r2_schema
from vorvik_shared.phase21_r3_schema import ensure_phase21_r3_schema
from vorvik_shared.phase22_r3_qr_schema import ensure_phase22_r3_qr_schema
from vorvik_shared.phase23_b4_schema import ensure_phase23_b4_schema
from vorvik_shared.phase26_b7_schema import ensure_phase26_b7_schema
from vorvik_shared.phase27_b8_schema import ensure_phase27_b8_schema
from vorvik_shared.cancellation import CancellationPolicySpec, evaluate_cancellation_policy, parse_policy_tiers
from vorvik_shared.pricing import PackageRule, PromoRule, RatePlanRule, calculate_stay_quote
from vorvik_shared.security import TenantContext, require_auth, require_permission
from vorvik_shared.stay_folio_sync import (
    compute_early_checkin_quote,
    compute_extension_financials,
    compute_late_checkout_quote,
    compute_room_move_financials,
    compute_tax_breakdown,
    load_property_stay_policy,
    local_hhmm_now,
    post_stay_folio_adjustment,
    record_stay_event,
    to_money,
)

DEFAULT_ORG_ID = "11111111-1111-1111-1111-111111111111"
ALDER_PROP_ID = "22222222-2222-2222-2222-222222222221"


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    return forwarded or (request.client.host if request.client else "unknown")


def _is_res_conflict_db_error(exc: BaseException) -> bool:
    """Return True when SQLAlchemy/asyncpg raises an exclusion, unique, deadlock, or serialization conflict."""
    orig = getattr(exc, "orig", None)
    sqlstate = getattr(orig, "sqlstate", None) or getattr(orig, "pgcode", None) or ""
    if str(sqlstate) in {"23P01", "23505", "40P01", "40001"}:
        return True
    err_msg = str(exc).lower()
    return any(
        tok in err_msg
        for tok in (
            "excl_res_no_double_booking",
            "23p01",
            "40p01",
            "deadlock detected",
            "could not serialize access",
            "duplicate key value",
        )
    )


async def init_reservation_schema() -> None:
    async with AsyncSessionLocal() as session:
        base_ready = (
            await session.execute(
                text(
                    """
                    SELECT (
                        to_regclass('res.reservations') IS NOT NULL
                        AND EXISTS (
                            SELECT 1 FROM information_schema.columns
                            WHERE table_schema = 'res' AND table_name = 'reservations' AND column_name = 'stay_range'
                        )
                        AND EXISTS (
                            SELECT 1 FROM pg_constraint WHERE conname = 'excl_res_no_double_booking'
                        )
                    )
                    """
                )
            )
        ).scalar()
        if not base_ready:
            for ddl in [
                """
                CREATE TABLE IF NOT EXISTS res.reservations (
                    id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                    organization_id     UUID NOT NULL,
                    property_id         UUID NOT NULL,
                    code                VARCHAR(32) NOT NULL UNIQUE,
                    guest_name          VARCHAR(160) NOT NULL,
                    guests_label        VARCHAR(64) NOT NULL DEFAULT '2 Adults',
                    email               VARCHAR(255) NOT NULL,
                    phone               VARCHAR(64) NOT NULL DEFAULT '',
                    room_number         VARCHAR(32) NOT NULL,
                    room_type           VARCHAR(80) NOT NULL,
                    check_in_date       DATE NOT NULL,
                    check_out_date      DATE NOT NULL,
                    dates_short         VARCHAR(32) NOT NULL,
                    dates_full          VARCHAR(32) NOT NULL,
                    nights              INT NOT NULL CHECK (nights > 0),
                    nightly_rate        NUMERIC(12, 2) NOT NULL CHECK (nightly_rate >= 0),
                    tax_amount          NUMERIC(12, 2) NOT NULL DEFAULT 0,
                    paid_amount         NUMERIC(12, 2) NOT NULL DEFAULT 0,
                    currency            CHAR(3) NOT NULL DEFAULT 'USD',
                    channel             VARCHAR(32) NOT NULL,
                    payment_status      VARCHAR(32) NOT NULL,
                    booking_status      VARCHAR(32) NOT NULL,
                    overview_status     VARCHAR(32) NOT NULL,
                    cancellation_reason TEXT,
                    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    CONSTRAINT chk_valid_stay_dates CHECK (check_out_date > check_in_date)
                )
                """,
                "CREATE SEQUENCE IF NOT EXISTS res.reservation_code_seq START WITH 8860",
                """
                ALTER TABLE res.reservations
                ADD COLUMN IF NOT EXISTS stay_range DATERANGE
                GENERATED ALWAYS AS (daterange(check_in_date, check_out_date, '[)')) STORED
                """,
                """
                DO $$
                BEGIN
                    IF NOT EXISTS (
                        SELECT 1 FROM pg_constraint WHERE conname = 'excl_res_no_double_booking'
                    ) THEN
                        ALTER TABLE res.reservations
                        ADD CONSTRAINT excl_res_no_double_booking
                        EXCLUDE USING gist (
                            property_id WITH =,
                            room_number WITH =,
                            stay_range WITH &&
                        ) WHERE (booking_status NOT IN ('Cancelled', 'Checked Out', 'No-Show'));
                    END IF;
                END$$
                """,
            ]:
                await session.execute(text(ddl))
        await ensure_phase2_schema(session)
        await ensure_phase5_schema(session)
        await ensure_phase12a_schema(session)
        await session.commit()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    try:
        await init_reservation_schema()
    except Exception:
        pass
    yield


app = FastAPI(title="VORWIK Reservation, Availability & Tape Chart Service", version="2.1.0", lifespan=lifespan)
setup_observability(app, "reservation-service")

_gd_spec = importlib.util.spec_from_file_location(
    "vorvik_res_group_dayuse", Path(__file__).resolve().parent / "group_dayuse.py"
)
assert _gd_spec is not None and _gd_spec.loader is not None
_gd_mod = importlib.util.module_from_spec(_gd_spec)
sys.modules["vorvik_res_group_dayuse"] = _gd_mod
_gd_spec.loader.exec_module(_gd_mod)
app.include_router(_gd_mod.router)

_mig_spec = importlib.util.spec_from_file_location(
    "vorvik_res_migrations", Path(__file__).resolve().parent / "migrations.py"
)
assert _mig_spec is not None and _mig_spec.loader is not None
_mig_mod = importlib.util.module_from_spec(_mig_spec)
sys.modules["vorvik_res_migrations"] = _mig_mod
_mig_spec.loader.exec_module(_mig_mod)
app.include_router(_mig_mod.router)

_res_schema_ready = False


@app.middleware("http")
async def _ensure_res_schema_once(request: Request, call_next):
    global _res_schema_ready
    if not _res_schema_ready and request.url.path != "/health":
        try:
            await init_reservation_schema()
            _res_schema_ready = True
        except Exception:
            pass
    return await call_next(request)


async def _resolve_property(
    session: AsyncSession,
    ctx: TenantContext,
    requested_property_id: str | None = None,
) -> dict:
    candidate = requested_property_id or ctx.active_property_id
    if candidate:
        row = (
            await session.execute(
                text(
                    """
                    SELECT id, slug, name, currency_code, tax_mode, tax_rate_pct,
                           service_charge_pct, business_date
                    FROM prop.properties
                    WHERE organization_id = :org AND (CAST(id AS text) = :cand OR slug = :cand)
                    """
                ),
                {"org": ctx.organization_id, "cand": candidate},
            )
        ).mappings().first()
        if not row:
            raise HTTPException(status_code=404, detail="Property not found in organization")
        ctx.assert_tenant_scope(ctx.organization_id, str(row["id"]))
        return dict(row)

    row = (
        await session.execute(
            text(
                """
                SELECT id, slug, name, currency_code, tax_mode, tax_rate_pct,
                       service_charge_pct, business_date
                FROM prop.properties
                WHERE organization_id = :org
                ORDER BY created_at ASC, rooms_count DESC
                LIMIT 1
                """
            ),
            {"org": ctx.organization_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="No properties configured for organization")
    ctx.assert_tenant_scope(ctx.organization_id, str(row["id"]))
    return dict(row)


async def _load_rate_plans_and_promo(
    session: AsyncSession,
    org_id: str,
    prop_id: str,
    promo_code: str | None,
) -> tuple[list[RatePlanRule], PromoRule | None]:
    plan_rows = (
        await session.execute(
            text(
                """
                SELECT id, name, room_type_id, start_date, end_date, days_of_week,
                       modifier_type, modifier_value, min_nights, max_nights, priority, is_active,
                       COALESCE(rule_type, 'season') AS rule_type,
                       advance_min_days, advance_max_days,
                       COALESCE(is_stackable, FALSE) AS is_stackable
                FROM prop.rate_plans
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()

    rules = [
        RatePlanRule(
            id=str(p["id"]),
            name=p["name"],
            room_type_id=str(p["room_type_id"]) if p["room_type_id"] else None,
            start_date=p["start_date"],
            end_date=p["end_date"],
            days_of_week=tuple(int(d) for d in (p["days_of_week"] or [0, 1, 2, 3, 4, 5, 6])),
            modifier_type=p["modifier_type"],
            modifier_value=Decimal(str(p["modifier_value"])),
            min_nights=int(p["min_nights"]),
            priority=int(p["priority"]),
            is_active=bool(p["is_active"]),
            rule_type=p.get("rule_type") or "season",
            advance_min_days=p.get("advance_min_days"),
            advance_max_days=p.get("advance_max_days"),
            max_nights=p.get("max_nights"),
            is_stackable=bool(p.get("is_stackable")),
        )
        for p in plan_rows
    ]

    promo_rule: PromoRule | None = None
    if promo_code and promo_code.strip():
        pr = (
            await session.execute(
                text(
                    """
                    SELECT code, discount_type, discount_value, valid_from, valid_to,
                           max_uses, current_uses, is_active,
                           COALESCE(min_nights, 1) AS min_nights,
                           COALESCE(min_subtotal, 0) AS min_subtotal
                    FROM prop.promo_codes
                    WHERE organization_id = :org AND property_id = :pid
                      AND code = :code AND is_active = TRUE
                    """
                ),
                {"org": org_id, "pid": prop_id, "code": promo_code.strip().upper()},
            )
        ).mappings().first()
        if pr:
            promo_rule = PromoRule(
                code=pr["code"],
                discount_type=pr["discount_type"],
                discount_value=Decimal(str(pr["discount_value"])),
                valid_from=pr["valid_from"],
                valid_to=pr["valid_to"],
                max_uses=pr["max_uses"],
                current_uses=int(pr["current_uses"] or 0),
                is_active=bool(pr["is_active"]),
                min_nights=int(pr.get("min_nights") or 1),
                min_subtotal=Decimal(str(pr.get("min_subtotal") or 0)),
            )
    return rules, promo_rule


async def _load_phase12a_pricing_context(
    session: AsyncSession,
    org_id: str,
    prop_id: str,
    check_in: date,
    check_out: date,
    meal_plan_code: str | None = None,
    corporate_code: str | None = None,
    package_code: str | None = None,
) -> dict:
    """Load per-date rate overrides/restrictions, meal plan supplements, packages, and corporate contract terms."""
    restr_rows = (
        await session.execute(
            text(
                """
                SELECT room_type_id, stay_date, override_rate, min_stay, is_cta, is_stop_sell, notes
                FROM prop.rate_restrictions
                WHERE organization_id = :org AND property_id = :pid
                  AND stay_date >= :ci AND stay_date < :co
                """
            ),
            {"org": org_id, "pid": prop_id, "ci": check_in, "co": check_out},
        )
    ).mappings().all()

    restrictions: dict[str, dict[date, dict]] = {}
    date_overrides: dict[str, dict[date, Decimal]] = {}
    for row in restr_rows:
        rt_id = str(row["room_type_id"])
        sd = row["stay_date"]
        restrictions.setdefault(rt_id, {})[sd] = {
            "minStay": int(row["min_stay"] or 1),
            "isCta": bool(row["is_cta"]),
            "isStopSell": bool(row["is_stop_sell"]),
            "notes": row["notes"] or "",
        }
        if row["override_rate"] is not None:
            date_overrides.setdefault(rt_id, {})[sd] = Decimal(str(row["override_rate"]))

    pkg_rule: PackageRule | None = None
    resolved_pkg_code = ""
    if package_code and package_code.strip():
        pk = (
            await session.execute(
                text(
                    """
                    SELECT code, name, pricing_mode, adult_price, child_price, flat_price,
                           discount_pct, meal_plan_code, min_nights, valid_from, valid_to,
                           room_type_id, is_active
                    FROM prop.packages
                    WHERE organization_id = :org AND property_id = :pid
                      AND UPPER(code) = :pc AND is_active = TRUE
                    LIMIT 1
                    """
                ),
                {"org": org_id, "pid": prop_id, "pc": package_code.strip().upper()},
            )
        ).mappings().first()
        if pk:
            resolved_pkg_code = pk["code"]
            pkg_rule = PackageRule(
                code=pk["code"],
                name=pk["name"],
                pricing_mode=pk["pricing_mode"],
                adult_price=Decimal(str(pk["adult_price"] or 0)),
                child_price=Decimal(str(pk["child_price"] or 0)),
                flat_price=Decimal(str(pk["flat_price"] or 0)),
                discount_pct=Decimal(str(pk["discount_pct"] or 0)),
                meal_plan_code=pk["meal_plan_code"],
                min_nights=int(pk["min_nights"] or 1),
                valid_from=pk["valid_from"],
                valid_to=pk["valid_to"],
                room_type_id=str(pk["room_type_id"]) if pk["room_type_id"] else None,
                is_active=bool(pk["is_active"]),
            )

    resolved_meal_code = pkg_rule.meal_plan_code if (pkg_rule and pkg_rule.meal_plan_code) else "RO"
    meal_supplement = Decimal("0.00")
    meal_child_supplement = Decimal("0.00")
    if not pkg_rule and meal_plan_code and meal_plan_code.strip():
        mp = (
            await session.execute(
                text(
                    """
                    SELECT code, adult_supplement, COALESCE(child_supplement, 0) AS child_supplement
                    FROM prop.meal_plans
                    WHERE organization_id = :org AND property_id = :pid
                      AND UPPER(code) = :mc AND is_active = TRUE
                    LIMIT 1
                    """
                ),
                {"org": org_id, "pid": prop_id, "mc": meal_plan_code.strip().upper()},
            )
        ).mappings().first()
        if mp:
            resolved_meal_code = mp["code"]
            meal_supplement = Decimal(str(mp["adult_supplement"] or 0))
            meal_child_supplement = Decimal(str(mp["child_supplement"] or 0))

    corp_id: str | None = None
    resolved_corp_code = ""
    corp_disc = Decimal("0.00")
    corp_fixed: Decimal | None = None
    if corporate_code and corporate_code.strip():
        ca = (
            await session.execute(
                text(
                    """
                    SELECT id, contract_code, discount_pct, fixed_rate_override
                    FROM prop.corporate_accounts
                    WHERE organization_id = :org AND property_id = :pid
                      AND UPPER(contract_code) = :cc AND is_active = TRUE
                    LIMIT 1
                    """
                ),
                {"org": org_id, "pid": prop_id, "cc": corporate_code.strip().upper()},
            )
        ).mappings().first()
        if ca:
            corp_id = str(ca["id"])
            resolved_corp_code = ca["contract_code"]
            corp_disc = Decimal(str(ca["discount_pct"] or 0))
            if ca["fixed_rate_override"] is not None:
                corp_fixed = Decimal(str(ca["fixed_rate_override"]))

    return {
        "restrictions": restrictions,
        "dateOverrides": date_overrides,
        "mealPlanCode": resolved_meal_code,
        "mealSupplement": meal_supplement,
        "mealChildSupplement": meal_child_supplement,
        "packageCode": resolved_pkg_code,
        "packageRule": pkg_rule,
        "corporateAccountId": corp_id,
        "corporateCode": resolved_corp_code,
        "corporateDiscountPct": corp_disc,
        "corporateFixedRate": corp_fixed,
    }


def _validate_stay_restrictions(
    restrictions_by_rt: dict[str, dict[date, dict]],
    rt_id: str | None,
    check_in: date,
    check_out: date,
) -> str | None:
    """Return human-readable restriction block reason if stop-sell, CTA, or min-stay blocks this booking."""
    if not rt_id:
        return None
    rt_map = restrictions_by_rt.get(str(rt_id), {})
    if not rt_map:
        return None
    nights = (check_out - check_in).days
    ci_rule = rt_map.get(check_in)
    if ci_rule:
        if ci_rule["isCta"]:
            return f"Closed to Arrival (CTA) is active on {check_in.isoformat()}"
        if nights < ci_rule["minStay"]:
            return f"Minimum stay of {ci_rule['minStay']} night(s) required starting {check_in.isoformat()}"
    for offset in range(nights):
        d = check_in + timedelta(days=offset)
        r = rt_map.get(d)
        if r and r["isStopSell"]:
            return f"Stop-Sell restriction is active on {d.isoformat()}"
    return None


def _require_audit_reason(raw: str | None, action_label: str) -> str:
    cleaned = (raw or "").strip()
    if len(cleaned) < 2:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"A valid reason (minimum 2 characters) is required to {action_label}.",
        )
    return cleaned[:500]


class CreateReservationRequest(BaseModel):
    guestName: str = Field(min_length=2, max_length=160)
    email: str = "guest@example.com"
    phone: str = ""
    guestsLabel: str = "2 Adults"
    adults: int = Field(default=2, ge=1, le=50)
    children: int = Field(default=0, ge=0, le=50)
    roomNumber: str
    roomType: str = ""
    roomTypeId: str | None = None
    nights: int | None = Field(default=None, ge=1, le=90)
    checkInDate: date = Field(default_factory=date.today)
    checkOutDate: date | None = None
    channel: str = "Direct"
    promoCode: str | None = None
    mealPlanCode: str | None = None
    packageCode: str | None = None
    corporateCode: str | None = None
    specialRequests: str = ""
    bookingStatus: str = Field(default="Confirmed", max_length=32)
    awaitingPaymentHours: int | None = Field(default=None, ge=1, le=720)
    reason: str = Field(default="", max_length=500)
    propertyId: str | None = None


class TransitionBookingStatusRequest(BaseModel):
    targetStatus: str = Field(min_length=3, max_length=32)
    reason: str = Field(default="", max_length=500)
    noShowFee: float = Field(default=0.0, ge=0.0)


class UpdateReservationRequest(BaseModel):
    reason: str = Field(min_length=2, max_length=500)
    guestName: str | None = Field(default=None, min_length=2, max_length=160)
    email: str | None = Field(default=None, max_length=255)
    phone: str | None = Field(default=None, max_length=64)
    guestsLabel: str | None = Field(default=None, max_length=64)
    channel: str | None = Field(default=None, max_length=32)
    roomNumber: str | None = Field(default=None, min_length=1, max_length=32)
    checkInDate: date | None = None
    checkOutDate: date | None = None
    specialRequests: str | None = Field(default=None, max_length=500)
    mealPlanCode: str | None = Field(default=None, max_length=16)
    rateStrategy: str = Field(default="keep_original", pattern="^(keep_original|use_target_rate|custom_rate)$")
    customNightlyRate: float | None = Field(default=None, ge=0.0)
    overrideDirtyRoom: bool = False


class ModifyNightsRequest(BaseModel):
    delta: int
    rateMode: str = Field(default="original_rate", pattern="^(original_rate|current_rate|custom_rate)$")
    customNightlyRate: float | None = Field(default=None, ge=0.0)
    earlyDepartureFee: float = Field(default=0.0, ge=0.0)
    reason: str = Field(default="", max_length=300)


class ExtendStayRequest(BaseModel):
    newCheckOutDate: date | None = None
    deltaNights: int | None = None
    rateMode: str = Field(default="original_rate", pattern="^(original_rate|current_rate|custom_rate)$")
    customNightlyRate: float | None = Field(default=None, ge=0.0)
    earlyDepartureFee: float = Field(default=0.0, ge=0.0)
    reason: str = Field(default="", max_length=300)


class MoveRoomRequest(BaseModel):
    newRoomNumber: str = Field(min_length=1, max_length=32)
    newCheckInDate: date | None = None
    newCheckOutDate: date | None = None
    reason: str = Field(default="Guest request / room move", max_length=300)
    rateStrategy: str = Field(default="keep_original", pattern="^(keep_original|use_target_rate|custom_rate)$")
    customNightlyRate: float | None = Field(default=None, ge=0.0)
    overrideDirtyRoom: bool = False


class CancelReservationRequest(BaseModel):
    reason: str = Field(min_length=2, max_length=500)
    applyPolicy: bool = True
    waiveFee: bool = False
    overrideFee: float | None = Field(default=None, ge=0.0)
    policyId: str | None = None
    autoPostBilling: bool = True
    cancelDate: date | None = None


class NoShowReservationRequest(BaseModel):
    reason: str = Field(min_length=2, max_length=500)
    noShowFee: float = Field(default=0.0, ge=0.0)


@app.get("/health")
async def health():
    return {"service": "reservation-service", "status": "ok"}


@app.get("/api/v1/availability/quote")
async def get_availability_quote(
    check_in: date = Query(...),
    check_out: date = Query(...),
    adults: int = Query(default=2, ge=1, le=50),
    children: int = Query(default=0, ge=0, le=50),
    promo_code: str | None = Query(default=None),
    meal_plan_code: str | None = Query(default=None),
    package_code: str | None = Query(default=None),
    corporate_code: str | None = Query(default=None),
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Real date-range availability engine excluding active stays AND OOO/Maintenance/iCal room blocks."""
    if check_out <= check_in:
        raise HTTPException(status_code=422, detail="check_out must be strictly after check_in")

    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_phase12a_schema(session)
    await ensure_phase16_r1_schema(session)
    await ensure_phase23_b4_schema(session)
    prop = await _resolve_property(session, ctx, property_id)
    prop_id = str(prop["id"])

    # Find rooms occupied by overlapping active reservations or active room blocks
    blocked_rows = (
        await session.execute(
            text(
                """
                SELECT DISTINCT room_number FROM res.reservations
                WHERE property_id = :pid
                  AND booking_status NOT IN ('Cancelled', 'Checked Out', 'No-Show')
                  AND stay_range && daterange(:ci, :co, '[)')
                UNION
                SELECT DISTINCT room_number FROM prop.room_blocks
                WHERE property_id = :pid
                  AND is_active = TRUE
                  AND block_range && daterange(:ci, :co, '[)')
                """
            ),
            {"pid": prop_id, "ci": check_in, "co": check_out},
        )
    ).all()
    direct_blocked = {r[0] for r in blocked_rows}

    room_rows = (
        await session.execute(
            text(
                """
                SELECT r.id, r.room_key, r.room_number, r.room_type, r.room_type_id,
                       r.category, r.parent_unit_id, r.unit_name,
                       r.floor, r.housekeeping, r.occupancy, r.operational_status,
                       COALESCE(r.base_rate_override, rt.base_rate, 0) AS effective_rate
                FROM prop.rooms r
                LEFT JOIN prop.room_types rt ON rt.id = r.room_type_id
                WHERE r.organization_id = :org AND r.property_id = :pid AND r.is_active = TRUE
                ORDER BY r.floor ASC, r.room_key ASC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()

    rt_rows = (
        await session.execute(
            text(
                """
                SELECT id, code, name, category, description, base_rate,
                       COALESCE(min_rate_floor, 0) AS min_rate_floor,
                       COALESCE(max_rate_ceiling, 100000) AS max_rate_ceiling,
                       max_adults, max_children,
                       COALESCE(base_occupancy, 2) AS base_occupancy,
                       COALESCE(extra_adult_rate, 0) AS extra_adult_rate,
                       COALESCE(extra_child_rate, 0) AS extra_child_rate,
                       bedroom_count, bed_config, size_sqm
                FROM prop.room_types
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                ORDER BY base_rate ASC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()

    rate_plans, promo_rule = await _load_rate_plans_and_promo(session, ctx.organization_id, prop_id, promo_code)

    unavailable_nums = expand_unavailable_dormitory_units(room_rows, direct_blocked, check_in, check_out)

    available_rooms_by_type: dict[str, list[dict]] = {}
    all_available_rooms: list[dict] = []
    for rm in room_rows:
        if rm["room_number"] in unavailable_nums:
            continue
        item = {
            "uuid": str(rm["id"]),
            "id": rm["room_key"],
            "number": rm["room_number"],
            "unitName": rm["unit_name"] or rm["room_number"],
            "type": rm["room_type"],
            "category": rm["category"] or "standard_room",
            "parentUnitId": str(rm["parent_unit_id"]) if rm["parent_unit_id"] else None,
            "roomTypeId": str(rm["room_type_id"]) if rm["room_type_id"] else None,
            "floor": rm["floor"],
            "housekeeping": rm["housekeeping"],
            "operationalStatus": derive_effective_operational_status(
                rm["occupancy"], rm["housekeeping"], rm["operational_status"]
            ),
            "baseRate": float(rm["effective_rate"] or 0),
        }
        all_available_rooms.append(item)
        key = str(rm["room_type_id"]) if rm["room_type_id"] else rm["room_type"]
        available_rooms_by_type.setdefault(key, []).append(item)

    p12a_ctx = await _load_phase12a_pricing_context(
        session, ctx.organization_id, prop_id, check_in, check_out, meal_plan_code, corporate_code, package_code
    )
    pkg_list_rows = (
        await session.execute(
            text(
                """
                SELECT code, name, description, pricing_mode, adult_price, child_price, flat_price, discount_pct, included_items
                FROM prop.packages
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                ORDER BY name ASC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()
    room_type_quotes = []
    for rt in rt_rows:
        rt_id = str(rt["id"])
        avail_list = available_rooms_by_type.get(rt_id, [])
        restr_note = _validate_stay_restrictions(p12a_ctx["restrictions"], rt_id, check_in, check_out)
        quote = calculate_stay_quote(
            base_rate=Decimal(str(rt["base_rate"])),
            check_in=check_in,
            check_out=check_out,
            room_type_id=rt_id,
            rate_plans=rate_plans,
            promo=promo_rule,
            tax_rate_pct=Decimal(str(prop["tax_rate_pct"] or 0)),
            service_charge_pct=Decimal(str(prop["service_charge_pct"] or 0)),
            tax_mode=prop["tax_mode"] or "exclusive",
            date_overrides=p12a_ctx["dateOverrides"].get(rt_id),
            rate_floor=Decimal(str(rt["min_rate_floor"] or 0)),
            rate_ceiling=Decimal(str(rt["max_rate_ceiling"] or 100000)),
            meal_supplement_per_night=p12a_ctx["mealSupplement"],
            meal_child_supplement_per_night=p12a_ctx["mealChildSupplement"],
            multiply_meal_by_party=True,
            corporate_discount_pct=p12a_ctx["corporateDiscountPct"],
            corporate_fixed_rate=p12a_ctx["corporateFixedRate"],
            adults=adults,
            children=children,
            base_occupancy=int(rt.get("base_occupancy") or 2),
            extra_adult_rate=Decimal(str(rt.get("extra_adult_rate") or 0)),
            extra_child_rate=Decimal(str(rt.get("extra_child_rate") or 0)),
            package=p12a_ctx["packageRule"],
        )
        room_type_quotes.append(
            {
                "id": rt_id,
                "code": rt["code"],
                "name": rt["name"],
                "category": rt["category"] or "standard_room",
                "description": rt["description"],
                "bedConfig": rt["bed_config"],
                "bedroomCount": int(rt["bedroom_count"] or 1),
                "maxAdults": rt["max_adults"],
                "maxChildren": rt["max_children"],
                "baseOccupancy": int(rt.get("base_occupancy") or 2),
                "extraAdultRate": float(rt.get("extra_adult_rate") or 0),
                "extraChildRate": float(rt.get("extra_child_rate") or 0),
                "totalCapacity": int(rt["max_adults"] or 2) + int(rt["max_children"] or 0),
                "sizeSqm": rt["size_sqm"],
                "baseRate": float(rt["base_rate"]),
                "minRateFloor": float(rt["min_rate_floor"] or 0),
                "maxRateCeiling": float(rt["max_rate_ceiling"] or 100000),
                "isSellable": restr_note is None,
                "restrictionNote": restr_note or "",
                "mealPlanCode": p12a_ctx["mealPlanCode"],
                "packageCode": p12a_ctx["packageCode"],
                "corporateCode": p12a_ctx["corporateCode"],
                "availableCount": len(avail_list),
                "availableRooms": avail_list,
                "quote": {
                    "nights": quote.nights,
                    "roomOnlySubtotal": float(quote.room_only_subtotal),
                    "occupancySurchargeTotal": float(quote.occupancy_surcharge_total),
                    "packageTotal": float(quote.package_total),
                    "packageApplied": quote.package_applied,
                    "specialOfferDiscountTotal": float(quote.special_offer_discount_total),
                    "roomSubtotal": float(quote.room_subtotal),
                    "discountAmount": float(quote.discount_amount),
                    "promoApplied": quote.promo_applied,
                    "serviceChargeAmount": float(quote.service_charge_amount),
                    "taxAmount": float(quote.tax_amount),
                    "totalAmount": float(quote.total_amount),
                    "taxMode": quote.tax_mode,
                    "nightlyBreakdown": [
                        {
                            "date": n.stay_date.isoformat(),
                            "effectiveRate": float(n.effective_rate),
                            "roomRate": float(n.room_rate),
                            "occupancySurcharge": float(n.occupancy_surcharge),
                            "packageSurcharge": float(n.package_surcharge),
                            "appliedPlan": n.applied_plan,
                        }
                        for n in quote.nightly_breakdown
                    ],
                },
            }
        )

    return {
        "propertyId": prop_id,
        "currencyCode": prop["currency_code"],
        "taxMode": prop["tax_mode"],
        "checkIn": check_in.isoformat(),
        "checkOut": check_out.isoformat(),
        "nights": (check_out - check_in).days,
        "adults": adults,
        "children": children,
        "packages": [
            {
                "code": p["code"],
                "name": p["name"],
                "description": p["description"],
                "pricingMode": p["pricing_mode"],
                "adultPrice": float(p["adult_price"] or 0),
                "childPrice": float(p["child_price"] or 0),
                "flatPrice": float(p["flat_price"] or 0),
                "discountPct": float(p["discount_pct"] or 0),
                "includedItems": list(p["included_items"] or []),
            }
            for p in pkg_list_rows
        ],
        "availableRoomCount": len(all_available_rooms),
        "availableRooms": all_available_rooms,
        "unavailableRoomNumbers": sorted(unavailable_nums),
        "roomTypes": room_type_quotes,
    }


@app.get("/api/v1/tape-chart")
async def get_tape_chart(
    start: date | None = Query(default=None),
    days: int = Query(default=14, ge=1, le=35),
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Visual Room Tape Chart calendar matrix: rooms × dates + active stays + OOO/Maintenance/iCal blocks."""
    await ensure_phase16_r1_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_property(session, ctx, property_id)
    prop_id = str(prop["id"])

    start_date = start or prop["business_date"] or date.today()
    end_date = start_date + timedelta(days=days)
    dates_list = [(start_date + timedelta(days=i)).isoformat() for i in range(days)]

    room_rows = (
        await session.execute(
            text(
                """
                SELECT r.id, r.room_key, r.room_number, r.room_type, r.room_type_id,
                       r.category, r.parent_unit_id, r.unit_name,
                       r.floor, r.occupancy, r.housekeeping, r.operational_status,
                       COALESCE(r.base_rate_override, rt.base_rate, 0) AS base_rate
                FROM prop.rooms r
                LEFT JOIN prop.room_types rt ON rt.id = r.room_type_id
                WHERE r.organization_id = :org AND r.property_id = :pid AND r.is_active = TRUE
                ORDER BY r.floor ASC, r.room_key ASC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()

    stay_rows = (
        await session.execute(
            text(
                """
                SELECT code, guest_name, email, phone, room_number, room_type,
                       check_in_date, check_out_date, nights, nightly_rate, tax_amount,
                       paid_amount, total_amount, channel, payment_status, booking_status,
                       special_requests, guest_id_type, guest_id_number,
                       COALESCE(group_code, '') AS group_code
                FROM res.reservations
                WHERE organization_id = :org
                  AND property_id = :pid
                  AND booking_status NOT IN ('Cancelled', 'No-Show')
                  AND stay_range && daterange(:sd, :ed, '[)')
                ORDER BY check_in_date ASC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "sd": start_date, "ed": end_date},
        )
    ).mappings().all()

    block_rows = (
        await session.execute(
            text(
                """
                SELECT id, room_number, block_type, start_date, end_date, reason, maintenance_ticket_id
                FROM prop.room_blocks
                WHERE organization_id = :org
                  AND property_id = :pid
                  AND is_active = TRUE
                  AND block_range && daterange(:sd, :ed, '[)')
                ORDER BY start_date ASC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "sd": start_date, "ed": end_date},
        )
    ).mappings().all()

    return {
        "property": {
            "uuid": prop_id,
            "slug": prop["slug"],
            "name": prop["name"],
            "currencyCode": prop["currency_code"],
            "businessDate": prop["business_date"].isoformat() if prop["business_date"] else date.today().isoformat(),
        },
        "startDate": start_date.isoformat(),
        "endDate": end_date.isoformat(),
        "days": days,
        "dates": dates_list,
        "rooms": [
            {
                "uuid": str(r["id"]),
                "id": r["room_key"],
                "number": r["room_number"],
                "unitName": r["unit_name"] or r["room_number"],
                "type": r["room_type"],
                "category": r["category"] or "standard_room",
                "parentUnitId": str(r["parent_unit_id"]) if r["parent_unit_id"] else None,
                "roomTypeId": str(r["room_type_id"]) if r["room_type_id"] else None,
                "floor": r["floor"],
                "occupancy": r["occupancy"],
                "housekeeping": r["housekeeping"],
                "operationalStatus": derive_effective_operational_status(
                    r["occupancy"], r["housekeeping"], r["operational_status"]
                ),
                "baseRate": float(r["base_rate"] or 0),
            }
            for r in room_rows
        ],
        "reservations": [
            {
                "id": s["code"],
                "guestName": s["guest_name"],
                "email": s["email"],
                "phone": s["phone"],
                "roomNumber": s["room_number"],
                "roomType": s["room_type"],
                "checkInDate": s["check_in_date"].isoformat(),
                "checkOutDate": s["check_out_date"].isoformat(),
                "nights": s["nights"],
                "nightlyRate": float(s["nightly_rate"]),
                "taxAmount": float(s["tax_amount"]),
                "paidAmount": float(s["paid_amount"]),
                "totalAmount": float(s["total_amount"] or (Decimal(str(s["nightly_rate"])) * s["nights"] + Decimal(str(s["tax_amount"])))),
                "channel": s["channel"],
                "paymentStatus": s["payment_status"],
                "bookingStatus": s["booking_status"],
                "specialRequests": s["special_requests"] or "",
                "hasGuestId": bool(s["guest_id_number"]),
                "groupCode": s.get("group_code") or "",
            }
            for s in stay_rows
        ],
        "blocks": [
            {
                "id": str(b["id"]),
                "roomNumber": b["room_number"],
                "blockType": b["block_type"],
                "startDate": b["start_date"].isoformat(),
                "endDate": b["end_date"].isoformat(),
                "reason": b["reason"],
                "maintenanceTicketId": str(b["maintenance_ticket_id"]) if b["maintenance_ticket_id"] else None,
            }
            for b in block_rows
        ],
    }


@app.get("/api/v1/reservations")
async def list_reservations(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase7_schema(session)
    await ensure_phase12a_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_property(session, ctx, property_id)
    prop_id = str(prop["id"])

    rows = (
        await session.execute(
            text(
                """
                SELECT code, guest_name, guests_label, email, phone, room_number, room_type,
                       check_in_date, check_out_date, dates_short, dates_full, nights,
                       nightly_rate, tax_amount, paid_amount, total_amount, discount_amount,
                       promo_code, channel, payment_status, booking_status, overview_status,
                       special_requests, guest_id_type, guest_id_number, guest_nationality,
                       checkin_token, COALESCE(pre_checkin_completed, FALSE) AS pre_checkin_completed,
                       COALESCE(guest_eta, '') AS guest_eta, COALESCE(vehicle_plate, '') AS vehicle_plate,
                       COALESCE(meal_plan_code, 'RO') AS meal_plan_code,
                       COALESCE(corporate_code, '') AS corporate_code,
                       COALESCE(cancellation_reason, '') AS cancellation_reason,
                       COALESCE(group_code, '') AS group_code
                FROM res.reservations
                WHERE organization_id = :org_id AND property_id = :pid
                ORDER BY created_at DESC
                """
            ),
            {"org_id": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()
    return [
        {
            "id": r["code"],
            "guestName": r["guest_name"],
            "guestsLabel": r["guests_label"],
            "email": r["email"],
            "phone": r["phone"],
            "roomNumber": r["room_number"],
            "roomType": r["room_type"],
            "checkInDate": r["check_in_date"].isoformat() if r["check_in_date"] else None,
            "checkOutDate": r["check_out_date"].isoformat() if r["check_out_date"] else None,
            "datesShort": r["dates_short"],
            "datesFull": r["dates_full"],
            "nights": r["nights"],
            "nightlyRate": float(r["nightly_rate"]),
            "taxAmount": float(r["tax_amount"]),
            "paidAmount": float(r["paid_amount"]),
            "totalAmount": float(r["total_amount"] or (Decimal(str(r["nightly_rate"])) * r["nights"] + Decimal(str(r["tax_amount"])))),
            "discountAmount": float(r["discount_amount"] or 0),
            "promoCode": r["promo_code"],
            "channel": r["channel"],
            "paymentStatus": r["payment_status"],
            "bookingStatus": r["booking_status"],
            "overviewStatus": r["overview_status"],
            "specialRequests": r["special_requests"] or "",
            "guestIdType": r["guest_id_type"] or "",
            "guestIdNumber": r["guest_id_number"] or "",
            "guestNationality": r["guest_nationality"] or "",
            "checkinToken": r["checkin_token"] or "",
            "preCheckinCompleted": bool(r["pre_checkin_completed"]),
            "guestEta": r["guest_eta"] or "",
            "vehiclePlate": r["vehicle_plate"] or "",
            "mealPlanCode": r["meal_plan_code"] or "RO",
            "corporateCode": r["corporate_code"] or "",
            "cancellationReason": r["cancellation_reason"] or "",
            "cancellationFeeAmount": float(r.get("cancellation_fee_amount") or 0),
            "refundAmount": float(r.get("refund_amount") or 0),
            "cancellationPolicyName": r.get("cancellation_policy_name") or "",
            "groupCode": r.get("group_code") or "",
        }
        for r in rows
    ]


@app.post("/api/v1/reservations", status_code=status.HTTP_201_CREATED)
async def create_reservation(
    body: CreateReservationRequest,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_phase12a_schema(session)
    await ensure_phase16_r1_schema(session)
    await ensure_phase21_r3_schema(session)
    await ensure_phase23_b4_schema(session)
    await ensure_phase26_b7_schema(session)
    try:
        initial_status = normalize_booking_status(body.bookingStatus)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    if initial_status not in ("Pending", "Awaiting payment", "Confirmed"):
        raise HTTPException(
            status_code=422,
            detail="New reservations may only start as 'Pending', 'Awaiting payment', or 'Confirmed'.",
        )
    payment_deadline = (
        datetime.now(timezone.utc) + timedelta(hours=body.awaitingPaymentHours)
        if (initial_status == "Awaiting payment" and body.awaitingPaymentHours)
        else None
    )
    prop = await _resolve_property(session, ctx, body.propertyId)
    prop_id = str(prop["id"])

    if idempotency_key:
        cached = (
            await session.execute(
                text(
                    """
                    SELECT response_body FROM public.idempotency_keys
                    WHERE organization_id = :org_id AND endpoint = 'POST:/api/v1/reservations'
                      AND idempotency_key = :ikey
                    """
                ),
                {"org_id": ctx.organization_id, "ikey": idempotency_key},
            )
        ).first()
        if cached:
            return cached[0]

    check_in = body.checkInDate
    if body.checkOutDate:
        if body.checkOutDate <= check_in:
            raise HTTPException(status_code=422, detail="checkOutDate must be strictly after checkInDate")
        check_out = body.checkOutDate
    else:
        nights_val = body.nights or 2
        check_out = check_in + timedelta(days=nights_val)

    await _sync_stale_property_channels(ctx.organization_id, prop_id)

    # 1. Enforce OOO / Maintenance / iCal room block collision check
    ooo_hit = (
        await session.execute(
            text(
                """
                SELECT block_type, start_date, end_date, reason
                FROM prop.room_blocks
                WHERE property_id = :pid
                  AND room_number = :rn
                  AND is_active = TRUE
                  AND block_range && daterange(:ci, :co, '[)')
                LIMIT 1
                """
            ),
            {"pid": prop_id, "rn": body.roomNumber, "ci": check_in, "co": check_out},
        )
    ).mappings().first()
    if ooo_hit:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=(
                f"Room {body.roomNumber} is blocked ({ooo_hit['block_type']}) from "
                f"{ooo_hit['start_date']} to {ooo_hit['end_date']}: {ooo_hit['reason']}"
            ),
        )

    # 2. Look up real room + room type rate from DB
    rm_row = (
        await session.execute(
            text(
                """
                SELECT r.id, r.room_number, r.room_type, r.room_type_id, r.housekeeping, r.occupancy,
                       COALESCE(r.base_rate_override, rt.base_rate, 150.00) AS base_rate,
                       COALESCE(rt.min_rate_floor, 0) AS min_rate_floor,
                       COALESCE(rt.max_rate_ceiling, 100000) AS max_rate_ceiling,
                       COALESCE(rt.base_occupancy, 2) AS base_occupancy,
                       COALESCE(rt.extra_adult_rate, 0) AS extra_adult_rate,
                       COALESCE(rt.extra_child_rate, 0) AS extra_child_rate
                FROM prop.rooms r
                LEFT JOIN prop.room_types rt ON rt.id = r.room_type_id
                WHERE r.organization_id = :org AND r.property_id = :pid
                  AND (r.room_number = :rn OR r.room_key = :rn) AND r.is_active = TRUE
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "rn": body.roomNumber},
        )
    ).mappings().first()

    resolved_room_num = rm_row["room_number"] if rm_row else body.roomNumber
    resolved_room_type = rm_row["room_type"] if rm_row else (body.roomType or "Standard Room")
    resolved_rt_id = str(rm_row["room_type_id"]) if (rm_row and rm_row["room_type_id"]) else body.roomTypeId
    resolved_hk = rm_row["housekeeping"] if rm_row else "Inspected"
    base_rate = Decimal(str(rm_row["base_rate"])) if rm_row else Decimal("200.00")
    rate_floor = Decimal(str(rm_row["min_rate_floor"] or 0)) if rm_row else Decimal("0.00")
    rate_ceiling = Decimal(str(rm_row["max_rate_ceiling"] or 100000)) if rm_row else Decimal("100000.00")
    base_occ = int(rm_row.get("base_occupancy") or 2) if rm_row else 2
    ex_adult = Decimal(str(rm_row.get("extra_adult_rate") or 0)) if rm_row else Decimal("0.00")
    ex_child = Decimal(str(rm_row.get("extra_child_rate") or 0)) if rm_row else Decimal("0.00")

    # 3. Enforce Rate Calendar restrictions (Stop-Sell, CTA, Min-Stay) & compute dynamic pricing
    p12a_ctx = await _load_phase12a_pricing_context(
        session, ctx.organization_id, prop_id, check_in, check_out, body.mealPlanCode, body.corporateCode, body.packageCode
    )
    restr_block = _validate_stay_restrictions(p12a_ctx["restrictions"], resolved_rt_id, check_in, check_out)
    if restr_block:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=restr_block)

    rate_plans, promo_rule = await _load_rate_plans_and_promo(session, ctx.organization_id, prop_id, body.promoCode)
    quote = calculate_stay_quote(
        base_rate=base_rate,
        check_in=check_in,
        check_out=check_out,
        room_type_id=resolved_rt_id,
        rate_plans=rate_plans,
        promo=promo_rule,
        tax_rate_pct=Decimal(str(prop["tax_rate_pct"] or 0)),
        service_charge_pct=Decimal(str(prop["service_charge_pct"] or 0)),
        tax_mode=prop["tax_mode"] or "exclusive",
        date_overrides=p12a_ctx["dateOverrides"].get(resolved_rt_id) if resolved_rt_id else None,
        rate_floor=rate_floor,
        rate_ceiling=rate_ceiling,
        meal_supplement_per_night=p12a_ctx["mealSupplement"],
        meal_child_supplement_per_night=p12a_ctx["mealChildSupplement"],
        multiply_meal_by_party=True,
        corporate_discount_pct=p12a_ctx["corporateDiscountPct"],
        corporate_fixed_rate=p12a_ctx["corporateFixedRate"],
        adults=body.adults,
        children=body.children,
        base_occupancy=base_occ,
        extra_adult_rate=ex_adult,
        extra_child_rate=ex_child,
        package=p12a_ctx["packageRule"],
    )

    avg_nightly = (quote.room_subtotal / Decimal(quote.nights)).quantize(Decimal("0.01"))
    seq_val = (await session.execute(text("SELECT nextval('res.reservation_code_seq')"))).scalar()
    code = f"VRV-{seq_val}"
    res_id = str(uuid4())
    dates_short = f"{check_in.strftime('%b %d')} – {check_out.strftime('%d')}"
    dates_full = f"{check_in.strftime('%b %d')} – {check_out.strftime('%b %d')}"
    breakdown_json = json.dumps(
        [
            {
                "date": n.stay_date.isoformat(),
                "baseRate": float(n.base_rate),
                "effectiveRate": float(n.effective_rate),
                "appliedPlan": n.applied_plan,
            }
            for n in quote.nightly_breakdown
        ]
    )

    # Serialize concurrent bookings on the unit & its dormitory hierarchy (hall <-> beds + blocks + OOO)
    await validate_unit_and_hierarchy_availability(
        session,
        prop_id,
        resolved_room_num,
        check_in,
        check_out,
    )

    try:
        await session.execute(
            text(
                """
                INSERT INTO res.reservations (
                    id, organization_id, property_id, room_type_id, code, guest_name, guests_label,
                    adults, children,
                    email, phone, room_number, room_type, check_in_date, check_out_date,
                    dates_short, dates_full, nights, nightly_rate, subtotal_amount,
                    discount_amount, promo_code, service_charge_amount, tax_amount,
                    total_amount, paid_amount, currency, nightly_breakdown, special_requests,
                    channel, payment_status, booking_status, overview_status,
                    meal_plan_code, package_code, package_amount, occupancy_surcharge_amount,
                    corporate_account_id, corporate_code, awaiting_payment_deadline, status_updated_by
                )
                VALUES (
                    :id, :org, :prop, :rt_id, :code, :gn, :gl,
                    :ad_cnt, :ch_cnt,
                    :em, :ph, :rn, :rt, :ci, :co,
                    :ds, :df, :n, :nr, :sub,
                    :disc, :promo, :svc, :tx,
                    :tot, 0, :cur, CAST(:brk AS jsonb), :req,
                    :ch, 'Pending', :bst, :ovst,
                    :mp, :pkg_c, :pkg_a, :occ_a,
                    :ca_id, :cc, :ap_dl, :upd_by
                )
                """
            ),
            {
                "id": res_id,
                "org": ctx.organization_id,
                "prop": prop_id,
                "rt_id": resolved_rt_id,
                "code": code,
                "gn": body.guestName.strip(),
                "gl": body.guestsLabel,
                "ad_cnt": body.adults,
                "ch_cnt": body.children,
                "em": body.email.strip(),
                "ph": body.phone.strip(),
                "rn": resolved_room_num,
                "rt": resolved_room_type,
                "ci": check_in,
                "co": check_out,
                "ds": dates_short,
                "df": dates_full,
                "n": quote.nights,
                "nr": avg_nightly,
                "sub": quote.room_subtotal,
                "disc": quote.discount_amount,
                "promo": quote.promo_applied,
                "svc": quote.service_charge_amount,
                "tx": quote.tax_amount,
                "tot": quote.total_amount,
                "cur": (prop["currency_code"] or "USD")[:3],
                "brk": breakdown_json,
                "req": body.specialRequests.strip(),
                "ch": body.channel,
                "bst": initial_status,
                "ovst": initial_status,
                "mp": p12a_ctx["mealPlanCode"],
                "pkg_c": p12a_ctx["packageCode"],
                "pkg_a": quote.package_total,
                "occ_a": quote.occupancy_surcharge_total,
                "ca_id": p12a_ctx["corporateAccountId"],
                "cc": p12a_ctx["corporateCode"],
                "ap_dl": payment_deadline,
                "upd_by": ctx.email,
            },
        )
    except (IntegrityError, DBAPIError) as exc:
        await session.rollback()
        if _is_res_conflict_db_error(exc):
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Room {resolved_room_num} is already booked for overlapping stay dates ({dates_full})",
            ) from exc
        raise

    # 4. Increment promo usage if applied
    if quote.promo_applied:
        await session.execute(
            text(
                """
                UPDATE prop.promo_codes SET current_uses = current_uses + 1
                WHERE property_id = :pid AND code = :c
                """
            ),
            {"pid": prop_id, "c": quote.promo_applied},
        )

    # 5. Check Guest CRM for DNR warning (email or phone) & auto-create Guest profile if new
    guest_row = (
        await session.execute(
            text(
                """
                SELECT id, vip_flag, do_not_rent, dnr_reason FROM gst.guests
                WHERE organization_id = :org
                  AND (LOWER(email) = LOWER(:em) OR (:ph <> '' AND phone = :ph))
                ORDER BY do_not_rent DESC
                LIMIT 1
                """
            ),
            {"org": ctx.organization_id, "em": body.email.strip(), "ph": body.phone.strip()},
        )
    ).mappings().first()
    dnr_warning = None
    if guest_row:
        if guest_row["do_not_rent"]:
            dnr_warning = guest_row["dnr_reason"] or "Guest is flagged Do-Not-Rent (DNR)"
    else:
        initials = "".join(p[0].upper() for p in body.guestName.strip().split()[:2]) or "GS"
        await session.execute(
            text(
                """
                INSERT INTO gst.guests (
                    organization_id, code, initials, full_name, tier, location,
                    status, email, phone, stays, last_visit, lifetime_spend,
                    preferences, staff_note, recent_stays
                )
                VALUES (
                    :org, :gcode, :init, :gn, 'First-Time', 'Direct Booking',
                    'Upcoming', :em, :ph, 1, :lv, 0,
                    '[]'::jsonb, '', '[]'::jsonb
                )
                ON CONFLICT (code) DO NOTHING
                """
            ),
            {
                "org": ctx.organization_id,
                "gcode": f"G-{secrets.token_hex(3).upper()}",
                "init": initials,
                "gn": body.guestName.strip(),
                "em": body.email.strip(),
                "ph": body.phone.strip(),
                "lv": check_in.strftime("%b %d, %Y"),
            },
        )

    # 6. Synchronous ACID sync to Front Desk arrivals queue (serverless-safe, no Kafka needed)
    await session.execute(
        text(
            """
            INSERT INTO ops.front_desk_items (
                organization_id, property_id, code, guest_name, meta,
                room, room_type, readiness, eta_or_time, balance, queue
            )
            VALUES (
                :org, :prop, :code, :gn, :meta,
                :rm, :rt, :rd, :eta, :bal, 'arrivals'
            )
            ON CONFLICT (code) DO NOTHING
            """
        ),
        {
            "org": ctx.organization_id,
            "prop": prop_id,
            "code": code,
            "gn": body.guestName.strip(),
            "meta": f"{body.channel} · {quote.nights} Nights",
            "rm": resolved_room_num,
            "rt": resolved_room_type,
            "rd": resolved_hk,
            "eta": check_in.strftime("%b %d"),
            "bal": quote.total_amount,
        },
    )

    # 7. Synchronous ACID auto-open Folio + itemized charges in Billing (serverless-safe, no Kafka needed)
    fol_seq = (await session.execute(text("SELECT nextval('bil.folio_code_seq')"))).scalar()
    folio_uuid = str(uuid4())
    curr3 = (prop["currency_code"] or "USD")[:3]
    folio_items = [
        (f"Room Charges ({quote.nights} nights · {resolved_room_type})", quote.room_only_subtotal, False)
    ]
    if quote.occupancy_surcharge_total > 0:
        folio_items.append((f"Extra Person Occupancy ({body.adults}A/{body.children}C)", quote.occupancy_surcharge_total, False))
    if quote.package_total > 0:
        pkg_lbl = quote.package_applied or f"Meal Plan ({p12a_ctx['mealPlanCode']})"
        folio_items.append((f"Package / Board ({pkg_lbl})", quote.package_total, False))
    if quote.discount_amount > 0:
        folio_items.append((f"Promo Discount ({quote.promo_applied})", -quote.discount_amount, True))
    if quote.service_charge_amount > 0:
        folio_items.append(("Service Charge", quote.service_charge_amount, False))
    if quote.tax_amount > 0:
        folio_items.append((f"Tax ({quote.tax_mode})", quote.tax_amount, False))

    try:
        async with session.begin_nested():
            await session.execute(
                text(
                    """
                    INSERT INTO bil.folios (
                        id, organization_id, property_id, code, reservation_id, guest_name,
                        room_label, stay_dates, currency, total_amount, balance_amount, status
                    )
                    VALUES (
                        :fid, :org, :prop, :fcode, :rcode, :gn,
                        :rm, :dates, :cur, :tot, :bal, 'Open'
                    )
                    ON CONFLICT (code) DO NOTHING
                    """
                ),
                {
                    "fid": folio_uuid,
                    "org": ctx.organization_id,
                    "prop": prop_id,
                    "fcode": f"FOL-{fol_seq}",
                    "rcode": code,
                    "gn": body.guestName.strip(),
                    "rm": resolved_room_num,
                    "dates": dates_full,
                    "cur": curr3,
                    "tot": quote.total_amount,
                    "bal": quote.total_amount,
                },
            )
            for lbl, amt, is_cred in folio_items:
                await session.execute(
                    text(
                        """
                        INSERT INTO bil.folio_items (
                            organization_id, folio_id, label, amount, currency, is_credit
                        )
                        VALUES (:org, :fid, :lbl, :amt, :cur, :cred)
                        """
                    ),
                    {
                        "org": ctx.organization_id,
                        "fid": folio_uuid,
                        "lbl": lbl,
                        "amt": amt,
                        "cur": curr3,
                        "cred": is_cred,
                    },
                )
    except Exception:
        pass

    creation_reason = (body.reason or "").strip() or f"{body.channel} booking created"
    response_payload = {
        "id": code,
        "guestName": body.guestName.strip(),
        "guestsLabel": body.guestsLabel,
        "email": body.email.strip(),
        "phone": body.phone.strip(),
        "roomNumber": resolved_room_num,
        "roomType": resolved_room_type,
        "checkInDate": check_in.isoformat(),
        "checkOutDate": check_out.isoformat(),
        "datesShort": dates_short,
        "datesFull": dates_full,
        "nights": quote.nights,
        "nightlyRate": float(avg_nightly),
        "taxAmount": float(quote.tax_amount),
        "totalAmount": float(quote.total_amount),
        "discountAmount": float(quote.discount_amount),
        "promoCode": quote.promo_applied,
        "paidAmount": 0.0,
        "channel": body.channel,
        "paymentStatus": "Pending",
        "bookingStatus": initial_status,
        "overviewStatus": initial_status,
        "awaitingPaymentDeadline": payment_deadline.isoformat() if payment_deadline else None,
        "reason": creation_reason,
        "dnrWarning": dnr_warning,
    }

    if idempotency_key:
        await session.execute(
            text(
                """
                INSERT INTO public.idempotency_keys (organization_id, endpoint, idempotency_key, response_status, response_body)
                VALUES (:org, 'POST:/api/v1/reservations', :ikey, 201, CAST(:body AS jsonb))
                ON CONFLICT DO NOTHING
                """
            ),
            {"org": ctx.organization_id, "ikey": idempotency_key, "body": json.dumps(response_payload)},
        )

    await record_stay_event(
        session,
        org_id=ctx.organization_id,
        prop_id=prop_id,
        reservation_code=code,
        event_type="created",
        room_number=resolved_room_num,
        new_co_date=check_out,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_name=ctx.full_name,
        actor_role=ctx.role,
        notes=creation_reason,
        metadata={"channel": body.channel, "dates": dates_full, "total": float(quote.total_amount)},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="reservation.created",
        entity_ref=code,
        reason=creation_reason,
        metadata={"room": resolved_room_num, "dates": dates_full, "total": float(quote.total_amount)},
        ip_address=_client_ip(request),
    )

    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=prop_id,
        aggregate_type="reservation",
        aggregate_id=UUID(res_id),
        event_type="reservation.created",
        payload={
            "code": code,
            "guest_name": body.guestName.strip(),
            "room_number": resolved_room_num,
            "room_type": resolved_room_type,
            "dates_short": dates_short,
            "dates_full": dates_full,
            "nights": quote.nights,
            "total_amount": str(quote.total_amount),
            "channel": body.channel,
        },
    )
    await session.commit()
    trigger_outbox_relay()
    return response_payload


async def _sync_checked_in_room_move_housekeeping(
    *,
    session: AsyncSession,
    ctx: TenantContext,
    request: Request,
    prop_id: str,
    code: str,
    guest_name: str,
    old_room: str,
    old_room_type: str,
    new_room: str,
) -> None:
    """Release old room as Dirty (+ urgent turnover HK task) and mark new room Occupied."""
    await ensure_phase17_r2_schema(session)
    old_rm_row = (
        await session.execute(
            text(
                "SELECT id, occupancy, housekeeping, operational_status FROM prop.rooms "
                "WHERE property_id = :pid AND room_number = :old_rm AND is_active = TRUE"
            ),
            {"pid": prop_id, "old_rm": old_room},
        )
    ).mappings().first()
    new_rm_row = (
        await session.execute(
            text(
                "SELECT id, occupancy, housekeeping, operational_status FROM prop.rooms "
                "WHERE property_id = :pid AND room_number = :new_rm AND is_active = TRUE"
            ),
            {"pid": prop_id, "new_rm": new_room},
        )
    ).mappings().first()
    await session.execute(
        text(
            """
            UPDATE prop.rooms SET occupancy = 'Available', housekeeping = 'Dirty', operational_status = 'Dirty', occupant_or_note = ''
            WHERE property_id = :pid AND room_number = :old_rm
            """
        ),
        {"pid": prop_id, "old_rm": old_room},
    )
    await session.execute(
        text(
            """
            UPDATE prop.rooms SET occupancy = 'Occupied', operational_status = 'Occupied', occupant_or_note = :gn
            WHERE property_id = :pid AND room_number = :new_rm
            """
        ),
        {"gn": guest_name, "pid": prop_id, "new_rm": new_room},
    )
    if old_rm_row:
        await record_room_status_change(
            session,
            organization_id=ctx.organization_id,
            property_id=prop_id,
            room_id=old_rm_row["id"],
            room_number=old_room,
            actor_id=ctx.user_id,
            actor_email=ctx.email,
            actor_name=ctx.full_name,
            actor_role=ctx.role,
            previous_state=derive_effective_operational_status(
                old_rm_row["occupancy"], old_rm_row["housekeeping"], old_rm_row["operational_status"]
            ),
            new_state="Dirty",
            reason=f"Room move out ({code} -> {new_room})",
            source="reservation",
            ip_address=_client_ip(request),
        )
    if new_rm_row:
        await record_room_status_change(
            session,
            organization_id=ctx.organization_id,
            property_id=prop_id,
            room_id=new_rm_row["id"],
            room_number=new_room,
            actor_id=ctx.user_id,
            actor_email=ctx.email,
            actor_name=ctx.full_name,
            actor_role=ctx.role,
            previous_state=derive_effective_operational_status(
                new_rm_row["occupancy"], new_rm_row["housekeeping"], new_rm_row["operational_status"]
            ),
            new_state="Occupied",
            reason=f"Room move in ({code})",
            source="reservation",
            ip_address=_client_ip(request),
        )
    await cache_set_json(
        f"room_status:version:{prop_id}",
        {"ts": datetime.now(timezone.utc).isoformat(), "room": new_room, "status": "Occupied"},
        ttl_seconds=3600,
    )
    hk_seq = (await session.execute(text("SELECT nextval('ops.housekeeping_code_seq')"))).scalar()
    await session.execute(
        text(
            """
            INSERT INTO ops.housekeeping_tasks (
                organization_id, property_id, code, room, room_type,
                task_type, subtitle, priority, assigned_staff, status, category
            )
            VALUES (
                :org, :pid, :hk_code, :old_rm, :old_rt,
                'Room Move Turnover', :sub, 'High', NULL, 'Dirty', 'cleaning'
            )
            """
        ),
        {
            "org": ctx.organization_id,
            "pid": prop_id,
            "hk_code": f"HK-{hk_seq}",
            "old_rm": old_room,
            "old_rt": old_room_type,
            "sub": f"Guest moved from {old_room} to {new_room} ({code})",
        },
    )


@app.post("/api/v1/reservations/{code}/move-room")
async def move_reservation_room(
    code: str,
    body: MoveRoomRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Atomic pre-arrival or mid-stay room/date move with rate adjustment, HK sync & mandatory audit reason."""
    clean_reason = _require_audit_reason(body.reason, "move a reservation")
    await ensure_phase16_r1_schema(session)
    await ensure_phase21_r3_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    res = (
        await session.execute(
            text(
                """
                SELECT id, property_id, guest_name, room_number, room_type, room_type_id,
                       check_in_date, check_out_date, dates_short, dates_full, nights, nightly_rate,
                       tax_amount, total_amount, currency, channel, booking_status
                FROM res.reservations
                WHERE organization_id = :org AND code = :code
                FOR UPDATE
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not res:
        raise HTTPException(status_code=404, detail="Reservation not found")
    if res["booking_status"] in ("Cancelled", "Checked Out", "No-Show"):
        raise HTTPException(status_code=409, detail=f"Cannot move room for {res['booking_status']} reservation")

    prop_id = str(res["property_id"])
    old_room = res["room_number"]
    old_ci: date = res["check_in_date"]
    old_co: date = res["check_out_date"]
    new_ci = body.newCheckInDate or old_ci
    if body.newCheckOutDate:
        new_co = body.newCheckOutDate
    elif body.newCheckInDate and body.newCheckInDate != old_ci:
        new_co = body.newCheckInDate + timedelta(days=int(res["nights"] or 1))
    else:
        new_co = old_co

    if new_co <= new_ci:
        raise HTTPException(status_code=422, detail="newCheckOutDate must be strictly after newCheckInDate")
    dates_changed = (new_ci != old_ci) or (new_co != old_co)
    if res["booking_status"] == "Checked In" and new_ci != old_ci:
        raise HTTPException(
            status_code=409,
            detail="Cannot shift check-in date for a Checked In stay; extend check-out date or move rooms instead.",
        )

    target = (
        await session.execute(
            text(
                """
                SELECT r.room_number, r.room_type, r.room_type_id, r.occupancy, r.housekeeping,
                       r.operational_status, r.base_rate_override, COALESCE(rt.base_rate, 0) AS type_base_rate
                FROM prop.rooms r
                LEFT JOIN prop.room_types rt ON rt.id = r.room_type_id
                WHERE r.organization_id = :org AND r.property_id = :pid
                  AND (r.room_number = :rn OR r.room_key = :rn) AND r.is_active = TRUE
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "rn": body.newRoomNumber.strip()},
        )
    ).mappings().first()
    if not target:
        raise HTTPException(status_code=404, detail=f"Target room '{body.newRoomNumber}' not found in property")

    room_changed = target["room_number"] != old_room
    if not room_changed and not dates_changed:
        raise HTTPException(status_code=409, detail=f"Guest is already assigned to {old_room} for those dates")

    op_status = derive_effective_operational_status(
        target.get("occupancy"), target.get("housekeeping"), target.get("operational_status")
    )
    if op_status in RESTRICTING_OPERATIONAL_STATUSES:
        raise HTTPException(status_code=409, detail=f"Target room {target['room_number']} is {op_status} and blocked")

    if room_changed and res["booking_status"] == "Checked In":
        target_hk = target["housekeeping"] or "Available"
        if target_hk not in ("Inspected", "Clean") and not body.overrideDirtyRoom:
            raise HTTPException(
                status_code=409,
                detail=f"Target room {target['room_number']} is '{target_hk}'. Housekeeping must inspect it first (or set overrideDirtyRoom).",
            )

    await validate_unit_and_hierarchy_availability(
        session,
        prop_id,
        target["room_number"],
        new_ci,
        new_co,
        exclude_reservation_id=str(res["id"]),
    )

    policy = await load_property_stay_policy(session, ctx.organization_id, prop_id)
    target_rate = (
        Decimal(str(target["base_rate_override"]))
        if target.get("base_rate_override") is not None
        else Decimal(str(target.get("type_base_rate") or res["nightly_rate"] or 0))
    )
    old_rate = to_money(res["nightly_rate"] or 0)
    old_nights = int(res["nights"] or max(1, (old_co - old_ci).days))
    new_nights = (new_co - new_ci).days

    if not dates_changed:
        move_fin = compute_room_move_financials(
            old_nightly_rate=old_rate,
            target_room_rate=target_rate,
            check_in_date=new_ci,
            check_out_date=new_co,
            strategy=body.rateStrategy,
            custom_nightly_rate=body.customNightlyRate,
            tax_rate_pct=policy["taxRatePct"],
            tax_mode=policy["taxMode"],
        )
    else:
        chosen_rate = old_rate
        if body.rateStrategy == "use_target_rate":
            chosen_rate = to_money(target_rate)
        elif body.rateStrategy == "custom_rate" and body.customNightlyRate is not None:
            chosen_rate = to_money(body.customNightlyRate)
        _, old_tax, old_gross = compute_tax_breakdown(
            to_money(old_rate * old_nights), policy["taxRatePct"], policy["taxMode"]
        )
        _, new_tax, new_gross = compute_tax_breakdown(
            to_money(chosen_rate * new_nights), policy["taxRatePct"], policy["taxMode"]
        )
        move_fin = {
            "strategy": body.rateStrategy,
            "oldNightlyRate": float(old_rate),
            "newNightlyRate": float(chosen_rate),
            "remainingNights": new_nights,
            "netDelta": float(to_money(chosen_rate * new_nights - old_rate * old_nights)),
            "taxDelta": float(to_money(new_tax - old_tax)),
            "grossDelta": float(to_money(new_gross - old_gross)),
        }

    new_ds = f"{new_ci.strftime('%b %d')}–{new_co.strftime('%d')}" if new_ci.month == new_co.month else f"{new_ci.strftime('%b %d')}–{new_co.strftime('%b %d')}"
    new_df = f"{new_ci.strftime('%b %d')} – {new_co.strftime('%b %d, %Y')}"

    try:
        await session.execute(
            text(
                """
                UPDATE res.reservations
                SET room_number = :new_rm,
                    room_type = :new_rt,
                    room_type_id = :new_rt_id,
                    check_in_date = :nci,
                    check_out_date = :nco,
                    nights = :stay_nights,
                    dates_short = :ds,
                    dates_full = :df,
                    nightly_rate = :nrate,
                    tax_amount = GREATEST(0, COALESCE(tax_amount, 0) + :tdelta),
                    room_move_count = COALESCE(room_move_count, 0) + 1
                WHERE id = :id
                """
            ),
            {
                "new_rm": target["room_number"],
                "new_rt": target["room_type"],
                "new_rt_id": str(target["room_type_id"]) if target["room_type_id"] else None,
                "nci": new_ci,
                "nco": new_co,
                "stay_nights": new_nights,
                "ds": new_ds,
                "df": new_df,
                "nrate": to_money(move_fin["newNightlyRate"]),
                "tdelta": to_money(move_fin["taxDelta"]),
                "id": str(res["id"]),
            },
        )
    except (IntegrityError, DBAPIError) as exc:
        await session.rollback()
        if _is_res_conflict_db_error(exc):
            raise HTTPException(
                status_code=409,
                detail=f"Cannot move to {target['room_number']}: overlapping reservation exists",
            ) from exc
        raise

    channel_lbl = res.get("channel") or "Direct"
    await session.execute(
        text(
            "UPDATE bil.folios SET room_label = :rm, stay_dates = :sd WHERE organization_id = :org AND reservation_id = :code"
        ),
        {"rm": target["room_number"], "sd": new_df, "org": ctx.organization_id, "code": code},
    )
    folio_sync: dict | None = None
    if move_fin["grossDelta"] != 0.0:
        direction = "Upgrade / Extension" if move_fin["grossDelta"] > 0 else "Adjustment Credit"
        lbl = (
            f"Move {direction}: {old_room} → {target['room_number']} ({new_ci.isoformat()} → {new_co.isoformat()})"
        )
        folio_sync = await post_stay_folio_adjustment(
            session,
            org_id=ctx.organization_id,
            prop_id=prop_id,
            reservation_code=code,
            guest_name=res["guest_name"],
            room_label=target["room_number"],
            stay_dates=new_df,
            currency=res.get("currency") or policy["currencyCode"],
            label=lbl,
            category="room" if move_fin["grossDelta"] > 0 else "room_adjustment",
            gross_amount=move_fin["grossDelta"],
            tax_amount=move_fin["taxDelta"],
            posted_by=ctx.email,
        )

    await session.execute(
        text(
            """
            UPDATE ops.front_desk_items
            SET room = :new_rm, room_type = :new_rt,
                meta = :meta,
                eta_or_time = :eta,
                readiness = CASE WHEN queue = 'in-house' THEN 'Occupied' ELSE :hk END
            WHERE organization_id = :org AND code = :code
            """
        ),
        {
            "new_rm": target["room_number"],
            "new_rt": target["room_type"],
            "meta": f"{channel_lbl} · {new_nights} Night{'s' if new_nights != 1 else ''}",
            "eta": new_co.strftime("%b %d") if res["booking_status"] == "Checked In" else new_ci.strftime("%b %d"),
            "hk": target["housekeeping"],
            "org": ctx.organization_id,
            "code": code,
        },
    )

    if room_changed and res["booking_status"] == "Checked In":
        await _sync_checked_in_room_move_housekeeping(
            session=session,
            ctx=ctx,
            request=request,
            prop_id=prop_id,
            code=code,
            guest_name=res["guest_name"],
            old_room=old_room,
            old_room_type=res["room_type"],
            new_room=target["room_number"],
        )

    await record_stay_event(
        session,
        org_id=ctx.organization_id,
        prop_id=prop_id,
        reservation_code=code,
        event_type="room_moved",
        room_number=target["room_number"],
        previous_room=old_room,
        previous_co_date=old_co,
        new_co_date=new_co,
        rate_delta=move_fin["grossDelta"],
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_name=ctx.full_name,
        actor_role=ctx.role,
        notes=f"{clean_reason} (strategy: {move_fin['strategy']})",
        metadata={**move_fin, "oldCheckIn": old_ci.isoformat(), "newCheckIn": new_ci.isoformat()},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="reservation.room_moved",
        entity_ref=code,
        metadata={
            "oldRoom": old_room,
            "newRoom": target["room_number"],
            "oldCheckIn": old_ci.isoformat(),
            "newCheckIn": new_ci.isoformat(),
            "newCheckOut": new_co.isoformat(),
            "rateStrategy": move_fin["strategy"],
            "grossDelta": move_fin["grossDelta"],
        },
        reason=clean_reason,
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {
        "id": code,
        "oldRoom": old_room,
        "newRoom": target["room_number"],
        "newRoomType": target["room_type"],
        "checkInDate": new_ci.isoformat(),
        "checkOutDate": new_co.isoformat(),
        "nights": new_nights,
        **move_fin,
        "balance": folio_sync["balance"] if folio_sync else None,
    }


@app.patch("/api/v1/reservations/{code}")
async def update_reservation(
    code: str,
    body: UpdateReservationRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Edit booking guest details, channel, dates, room or special requests — always with a mandatory audit reason."""
    clean_reason = _require_audit_reason(body.reason, "edit a reservation")
    await ensure_phase16_r1_schema(session)
    await ensure_phase21_r3_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)

    res = (
        await session.execute(
            text(
                """
                SELECT id, property_id, guest_name, guests_label, email, phone,
                       room_number, room_type, room_type_id, check_in_date, check_out_date,
                       dates_short, dates_full, nights, nightly_rate, tax_amount,
                       total_amount, currency, special_requests, channel,
                       COALESCE(meal_plan_code, 'RO') AS meal_plan_code, booking_status
                FROM res.reservations
                WHERE organization_id = :org AND code = :code
                FOR UPDATE
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not res:
        raise HTTPException(status_code=404, detail="Reservation not found")
    if res["booking_status"] in ("Cancelled", "Checked Out", "No-Show"):
        raise HTTPException(
            status_code=409,
            detail=f"Cannot edit reservation in '{res['booking_status']}' status",
        )

    prop_id = str(res["property_id"])
    old_ci: date = res["check_in_date"]
    old_co: date = res["check_out_date"]
    new_ci = body.checkInDate or old_ci
    new_co = body.checkOutDate or old_co
    if new_co <= new_ci:
        raise HTTPException(status_code=422, detail="checkOutDate must be strictly after checkInDate")
    if res["booking_status"] == "Checked In" and new_ci != old_ci:
        raise HTTPException(status_code=409, detail="Cannot edit check-in date after check-in")

    old_room = res["room_number"]
    req_room = body.roomNumber.strip() if body.roomNumber else old_room
    room_changed = req_room != old_room
    dates_changed = (new_ci != old_ci) or (new_co != old_co)

    resolved_room = old_room
    resolved_rt = res["room_type"]
    resolved_rt_id = str(res["room_type_id"]) if res.get("room_type_id") else None
    resolved_hk = "Clean"
    target_rate = to_money(res["nightly_rate"] or 0)

    if room_changed or dates_changed:
        target = (
            await session.execute(
                text(
                    """
                    SELECT r.room_number, r.room_type, r.room_type_id, r.occupancy, r.housekeeping,
                           r.operational_status, r.base_rate_override, COALESCE(rt.base_rate, 0) AS type_base_rate
                    FROM prop.rooms r
                    LEFT JOIN prop.room_types rt ON rt.id = r.room_type_id
                    WHERE r.organization_id = :org AND r.property_id = :pid
                      AND (r.room_number = :rn OR r.room_key = :rn) AND r.is_active = TRUE
                    """
                ),
                {"org": ctx.organization_id, "pid": prop_id, "rn": req_room},
            )
        ).mappings().first()
        if not target:
            raise HTTPException(status_code=404, detail=f"Target room '{req_room}' not found in property")
        resolved_room = target["room_number"]
        resolved_rt = target["room_type"]
        resolved_rt_id = str(target["room_type_id"]) if target.get("room_type_id") else None
        resolved_hk = target.get("housekeeping") or "Clean"
        room_changed = resolved_room != old_room

        op_status = derive_effective_operational_status(
            target.get("occupancy"), target.get("housekeeping"), target.get("operational_status")
        )
        if op_status in RESTRICTING_OPERATIONAL_STATUSES:
            raise HTTPException(status_code=409, detail=f"Unit {resolved_room} is {op_status} and unavailable")
        if room_changed and res["booking_status"] == "Checked In":
            if resolved_hk not in ("Inspected", "Clean") and not body.overrideDirtyRoom:
                raise HTTPException(
                    status_code=409,
                    detail=f"Target room {resolved_room} is '{resolved_hk}'. Inspect it first or set overrideDirtyRoom.",
                )
        await validate_unit_and_hierarchy_availability(
            session, prop_id, resolved_room, new_ci, new_co, exclude_reservation_id=str(res["id"])
        )
        target_rate = (
            Decimal(str(target["base_rate_override"]))
            if target.get("base_rate_override") is not None
            else Decimal(str(target.get("type_base_rate") or res["nightly_rate"] or 0))
        )

    new_guest = body.guestName.strip() if body.guestName is not None else res["guest_name"]
    new_email = body.email.strip() if body.email is not None else res["email"]
    new_phone = body.phone.strip() if body.phone is not None else res["phone"]
    new_guests_lbl = body.guestsLabel.strip() if body.guestsLabel is not None else res["guests_label"]
    new_channel = body.channel.strip() if body.channel is not None else res["channel"]
    new_special = body.specialRequests.strip() if body.specialRequests is not None else (res["special_requests"] or "")
    new_meal = body.mealPlanCode.strip() if body.mealPlanCode is not None else res["meal_plan_code"]

    old_nights = int(res["nights"] or max(1, (old_co - old_ci).days))
    new_nights = (new_co - new_ci).days
    old_rate = to_money(res["nightly_rate"] or 0)
    new_rate = old_rate
    if body.rateStrategy == "use_target_rate":
        new_rate = to_money(target_rate)
    elif body.rateStrategy == "custom_rate" and body.customNightlyRate is not None:
        new_rate = to_money(body.customNightlyRate)

    policy = await load_property_stay_policy(session, ctx.organization_id, prop_id)
    _, old_tax, old_gross = compute_tax_breakdown(to_money(old_rate * old_nights), policy["taxRatePct"], policy["taxMode"])
    _, new_tax, new_gross = compute_tax_breakdown(to_money(new_rate * new_nights), policy["taxRatePct"], policy["taxMode"])
    tax_delta = to_money(new_tax - old_tax)
    gross_delta = float(to_money(new_gross - old_gross))

    new_ds = f"{new_ci.strftime('%b %d')}–{new_co.strftime('%d')}" if new_ci.month == new_co.month else f"{new_ci.strftime('%b %d')}–{new_co.strftime('%b %d')}"
    new_df = f"{new_ci.strftime('%b %d')} – {new_co.strftime('%b %d, %Y')}"

    try:
        await session.execute(
            text(
                """
                UPDATE res.reservations
                SET guest_name = :gn,
                    guests_label = :gl,
                    email = :em,
                    phone = :ph,
                    channel = :ch,
                    special_requests = :req,
                    meal_plan_code = :mp,
                    room_number = :rm,
                    room_type = :rt,
                    room_type_id = :rtid,
                    check_in_date = :ci,
                    check_out_date = :co,
                    dates_short = :ds,
                    dates_full = :df,
                    nights = :n,
                    nightly_rate = :nrate,
                    tax_amount = GREATEST(0, COALESCE(tax_amount, 0) + :tdelta)
                WHERE id = :id
                """
            ),
            {
                "gn": new_guest,
                "gl": new_guests_lbl,
                "em": new_email,
                "ph": new_phone,
                "ch": new_channel,
                "req": new_special,
                "mp": new_meal,
                "rm": resolved_room,
                "rt": resolved_rt,
                "rtid": resolved_rt_id,
                "ci": new_ci,
                "co": new_co,
                "ds": new_ds,
                "df": new_df,
                "n": new_nights,
                "nrate": new_rate,
                "tdelta": tax_delta,
                "id": str(res["id"]),
            },
        )
    except (IntegrityError, DBAPIError) as exc:
        await session.rollback()
        if _is_res_conflict_db_error(exc):
            raise HTTPException(
                status_code=409,
                detail=f"Cannot update dates/room: {resolved_room} overlaps another active booking",
            ) from exc
        raise

    await session.execute(
        text(
            """
            UPDATE bil.folios
            SET guest_name = :gn, room_label = :rm, stay_dates = :sd
            WHERE organization_id = :org AND reservation_id = :code
            """
        ),
        {"gn": new_guest, "rm": resolved_room, "sd": new_df, "org": ctx.organization_id, "code": code},
    )
    folio_sync: dict | None = None
    if gross_delta != 0.0:
        folio_sync = await post_stay_folio_adjustment(
            session,
            org_id=ctx.organization_id,
            prop_id=prop_id,
            reservation_code=code,
            guest_name=new_guest,
            room_label=resolved_room,
            stay_dates=new_df,
            currency=res.get("currency") or policy["currencyCode"],
            label=f"Booking Modification ({new_ci.isoformat()} → {new_co.isoformat()}, {resolved_room})",
            category="room" if gross_delta > 0 else "room_adjustment",
            gross_amount=gross_delta,
            tax_amount=tax_delta,
            posted_by=ctx.email,
        )

    await session.execute(
        text(
            """
            UPDATE ops.front_desk_items
            SET guest_name = :gn,
                room = :rm,
                room_type = :rt,
                meta = :meta,
                eta_or_time = :eta
            WHERE organization_id = :org AND code = :code
            """
        ),
        {
            "gn": new_guest,
            "rm": resolved_room,
            "rt": resolved_rt,
            "meta": f"{new_channel} · {new_nights} Night{'s' if new_nights != 1 else ''}",
            "eta": new_co.strftime("%b %d") if res["booking_status"] == "Checked In" else new_ci.strftime("%b %d"),
            "org": ctx.organization_id,
            "code": code,
        },
    )

    if room_changed and res["booking_status"] == "Checked In":
        await _sync_checked_in_room_move_housekeeping(
            session=session,
            ctx=ctx,
            request=request,
            prop_id=prop_id,
            code=code,
            guest_name=new_guest,
            old_room=old_room,
            old_room_type=res["room_type"],
            new_room=resolved_room,
        )

    changed_meta = {
        "guestName": new_guest,
        "channel": new_channel,
        "roomNumber": resolved_room,
        "checkInDate": new_ci.isoformat(),
        "checkOutDate": new_co.isoformat(),
        "nights": new_nights,
        "grossDelta": gross_delta,
    }
    await record_stay_event(
        session,
        org_id=ctx.organization_id,
        prop_id=prop_id,
        reservation_code=code,
        event_type="edited",
        room_number=resolved_room,
        previous_room=old_room if room_changed else "",
        previous_co_date=old_co,
        new_co_date=new_co,
        rate_delta=gross_delta,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_name=ctx.full_name,
        actor_role=ctx.role,
        notes=clean_reason,
        metadata=changed_meta,
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="reservation.updated",
        entity_ref=code,
        reason=clean_reason,
        metadata=changed_meta,
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {
        "id": code,
        "guestName": new_guest,
        "email": new_email,
        "phone": new_phone,
        "channel": new_channel,
        "roomNumber": resolved_room,
        "roomType": resolved_rt,
        "checkInDate": new_ci.isoformat(),
        "checkOutDate": new_co.isoformat(),
        "nights": new_nights,
        "nightlyRate": float(new_rate),
        "grossDelta": gross_delta,
        "balance": folio_sync["balance"] if folio_sync else None,
        "reason": clean_reason,
    }


async def _apply_stay_extension_change(
    *,
    session: AsyncSession,
    ctx: TenantContext,
    request: Request,
    code: str,
    new_co_date: date | None,
    delta_nights: int | None,
    rate_mode: str,
    custom_nightly_rate: float | None,
    early_departure_fee: float,
    reason: str,
) -> dict:
    await ensure_phase16_r1_schema(session)
    await ensure_phase21_r3_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text(
                """
                SELECT id, guest_name, check_in_date, check_out_date, nights, property_id,
                       room_number, room_type, room_type_id, nightly_rate, tax_amount,
                       total_amount, currency, channel, booking_status
                FROM res.reservations
                WHERE organization_id = :org_id AND code = :code
                FOR UPDATE
                """
            ),
            {"org_id": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Reservation not found")
    if row["booking_status"] in ("Cancelled", "Checked Out", "No-Show"):
        raise HTTPException(
            status_code=409,
            detail=f"Cannot modify dates for a '{row['booking_status']}' reservation.",
        )

    ci: date = row["check_in_date"]
    old_co: date = row["check_out_date"]
    old_nights = int(row["nights"] or (old_co - ci).days or 1)

    if new_co_date is not None:
        new_co = new_co_date
        new_nights = (new_co - ci).days
    elif delta_nights is not None:
        new_nights = max(1, old_nights + delta_nights)
        new_co = ci + timedelta(days=new_nights)
    else:
        raise HTTPException(status_code=422, detail="Provide newCheckOutDate or deltaNights.")

    if new_nights < 1 or new_co <= ci:
        raise HTTPException(status_code=422, detail="Check-out date must be at least 1 night after check-in date.")
    if new_co == old_co:
        return {
            "id": code,
            "nights": old_nights,
            "checkOutDate": old_co.isoformat(),
            "deltaNights": 0,
            "netTotalDelta": 0.0,
        }

    prop_id = str(row["property_id"])
    await validate_unit_and_hierarchy_availability(
        session,
        prop_id,
        row["room_number"],
        ci,
        new_co,
        exclude_reservation_id=str(row["id"]),
    )

    policy = await load_property_stay_policy(session, ctx.organization_id, prop_id)
    effective_rate = Decimal(str(row["nightly_rate"] or 0))
    if rate_mode == "custom_rate" and custom_nightly_rate is not None:
        effective_rate = to_money(custom_nightly_rate)
    elif rate_mode == "current_rate":
        rt_row = (
            await session.execute(
                text(
                    "SELECT COALESCE(r.base_rate_override, rt.base_rate, :fallback) AS live_rate "
                    "FROM prop.rooms r LEFT JOIN prop.room_types rt ON rt.id = r.room_type_id "
                    "WHERE r.property_id = :pid AND r.room_number = :rm LIMIT 1"
                ),
                {"pid": prop_id, "rm": row["room_number"], "fallback": effective_rate},
            )
        ).mappings().first()
        if rt_row and rt_row["live_rate"] is not None:
            effective_rate = to_money(rt_row["live_rate"])

    fin = compute_extension_financials(
        old_nights=old_nights,
        new_nights=new_nights,
        effective_rate=effective_rate,
        early_departure_fee=early_departure_fee if new_nights < old_nights else 0.0,
        tax_rate_pct=policy["taxRatePct"],
        tax_mode=policy["taxMode"],
    )

    dates_short = f"{ci.strftime('%b %d')} – {new_co.strftime('%d')}"
    dates_full = f"{ci.strftime('%b %d')} – {new_co.strftime('%b %d')}"
    try:
        await session.execute(
            text(
                """
                UPDATE res.reservations
                SET nights = :n,
                    check_out_date = :co,
                    dates_short = :ds,
                    dates_full = :df,
                    tax_amount = GREATEST(0, COALESCE(tax_amount, 0) + :tax_delta)
                WHERE id = :id
                """
            ),
            {
                "n": new_nights,
                "co": new_co,
                "ds": dates_short,
                "df": dates_full,
                "tax_delta": to_money(fin["roomTaxDelta"] + fin["earlyDepartureTax"]),
                "id": str(row["id"]),
            },
        )
    except (IntegrityError, DBAPIError) as exc:
        await session.rollback()
        if _is_res_conflict_db_error(exc):
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Cannot extend stay: room is booked for overlapping dates",
            ) from exc
        raise

    # Post folio charge/credit line + recalculate folio & front desk balance
    channel_lbl = row.get("channel") or "Direct"
    await session.execute(
        text(
            """
            UPDATE ops.front_desk_items
            SET meta = :meta, eta_or_time = :eta
            WHERE organization_id = :org AND code = :code
            """
        ),
        {
            "meta": f"{channel_lbl} · {new_nights} Night{'s' if new_nights != 1 else ''}",
            "eta": new_co.strftime("%b %d") if row["booking_status"] == "Checked In" else ci.strftime("%b %d"),
            "org": ctx.organization_id,
            "code": code,
        },
    )
    await session.execute(
        text(
            "UPDATE bil.folios SET stay_dates = :sd WHERE organization_id = :org AND reservation_id = :code"
        ),
        {"sd": dates_full, "org": ctx.organization_id, "code": code},
    )

    folio_res = None
    if fin["roomGrossDelta"] != 0.0:
        sign_lbl = f"+{fin['deltaNights']}" if fin["deltaNights"] > 0 else f"{fin['deltaNights']}"
        adj_title = (
            f"Stay Extension ({sign_lbl} Night{'s' if abs(fin['deltaNights']) != 1 else ''} → {new_co.isoformat()})"
            if fin["deltaNights"] > 0
            else f"Early Departure Room Credit ({sign_lbl} Night{'s' if abs(fin['deltaNights']) != 1 else ''} → {new_co.isoformat()})"
        )
        folio_res = await post_stay_folio_adjustment(
            session,
            org_id=ctx.organization_id,
            prop_id=prop_id,
            reservation_code=code,
            guest_name=row["guest_name"],
            room_label=row["room_number"],
            stay_dates=dates_full,
            currency=row.get("currency") or policy["currencyCode"],
            label=adj_title,
            category="room" if fin["deltaNights"] > 0 else "room_adjustment",
            gross_amount=fin["roomGrossDelta"],
            tax_amount=fin["roomTaxDelta"],
            posted_by=ctx.email,
        )
    if fin["earlyDepartureGross"] > 0.0:
        folio_res = await post_stay_folio_adjustment(
            session,
            org_id=ctx.organization_id,
            prop_id=prop_id,
            reservation_code=code,
            guest_name=row["guest_name"],
            room_label=row["room_number"],
            stay_dates=dates_full,
            currency=row.get("currency") or policy["currencyCode"],
            label=f"Early Departure Fee ({old_co.isoformat()} → {new_co.isoformat()})",
            category="fee",
            gross_amount=fin["earlyDepartureGross"],
            tax_amount=fin["earlyDepartureTax"],
            posted_by=ctx.email,
        )

    evt_type = "stay_extended" if fin["deltaNights"] > 0 else "stay_shortened"
    await record_stay_event(
        session,
        org_id=ctx.organization_id,
        prop_id=prop_id,
        reservation_code=code,
        event_type=evt_type,
        room_number=row["room_number"],
        previous_co_date=old_co,
        new_co_date=new_co,
        fee_amount=fin["earlyDepartureGross"],
        rate_delta=fin["roomGrossDelta"],
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_name=ctx.full_name,
        actor_role=ctx.role,
        notes=reason or f"{old_nights} → {new_nights} nights ({rate_mode})",
        metadata=fin,
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action=f"reservation.{evt_type}",
        entity_ref=code,
        reason=reason,
        metadata={
            "oldCheckOut": old_co.isoformat(),
            "newCheckOut": new_co.isoformat(),
            "deltaNights": fin["deltaNights"],
            "netTotalDelta": fin["netTotalDelta"],
        },
        ip_address=_client_ip(request),
    )
    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=row["property_id"],
        aggregate_type="reservation",
        aggregate_id=UUID(str(row["id"])),
        event_type="reservation.modified",
        payload={"code": code, "nights": new_nights, "checkOutDate": new_co.isoformat()},
    )
    await session.commit()
    trigger_outbox_relay()
    return {
        "id": code,
        "nights": new_nights,
        "previousCheckOutDate": old_co.isoformat(),
        "checkOutDate": new_co.isoformat(),
        "datesShort": dates_short,
        "datesFull": dates_full,
        **fin,
        "totalAmount": folio_res["total"] if folio_res else float(row.get("total_amount") or 0),
        "balance": folio_res["balance"] if folio_res else None,
    }


@app.patch("/api/v1/reservations/{code}/nights")
async def update_reservation_nights(
    code: str,
    body: ModifyNightsRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    return await _apply_stay_extension_change(
        session=session,
        ctx=ctx,
        request=request,
        code=code,
        new_co_date=None,
        delta_nights=body.delta,
        rate_mode=body.rateMode,
        custom_nightly_rate=body.customNightlyRate,
        early_departure_fee=body.earlyDepartureFee,
        reason=body.reason,
    )


@app.post("/api/v1/reservations/{code}/extend-stay")
async def extend_or_shorten_stay(
    code: str,
    body: ExtendStayRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Enterprise Stay Extension / Early Departure with rate mode & automatic folio charge/credit sync."""
    return await _apply_stay_extension_change(
        session=session,
        ctx=ctx,
        request=request,
        code=code,
        new_co_date=body.newCheckOutDate,
        delta_nights=body.deltaNights,
        rate_mode=body.rateMode,
        custom_nightly_rate=body.customNightlyRate,
        early_departure_fee=body.earlyDepartureFee,
        reason=body.reason,
    )


@app.post("/api/v1/reservations/{code}/cancel")
async def cancel_reservation(
    code: str,
    body: CancelReservationRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    clean_reason = _require_audit_reason(body.reason, "cancel a reservation")
    await ensure_phase21_r3_schema(session)
    await ensure_phase27_b8_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text(
                """
                SELECT id, booking_status, property_id, room_number, cancellation_reason,
                       room_type_id, channel, check_in_date, nights, nightly_rate,
                       tax_amount, total_amount, paid_amount, currency,
                       cancellation_policy_id, cancellation_policy_name,
                       cancellation_fee_amount, refund_amount
                FROM res.reservations
                WHERE organization_id = :org_id AND code = :code
                FOR UPDATE
                """
            ),
            {"org_id": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Reservation not found")

    if row["booking_status"] == "Cancelled":
        return {
            "id": code,
            "bookingStatus": "Cancelled",
            "cancellationReason": row.get("cancellation_reason") or "",
            "cancellationFee": float(row.get("cancellation_fee_amount") or 0),
            "refundAmount": float(row.get("refund_amount") or 0),
            "policyName": row.get("cancellation_policy_name") or None,
            "idempotent": True,
        }

    try:
        validate_reservation_transition(row["booking_status"], "Cancelled")
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc

    nights = max(1, int(row.get("nights") or 1))
    nr = Decimal(str(row.get("nightly_rate") or 0))
    tot = Decimal(str(row.get("total_amount") or (nr * nights + Decimal(str(row.get("tax_amount") or 0)))))
    paid = Decimal(str(row.get("paid_amount") or 0))
    curr = (row.get("currency") or "USD")[:3]

    penalty_fee = Decimal("0.00")
    refund_amt = Decimal("0.00")
    additional_due = Decimal("0.00")
    pol_id = str(row["cancellation_policy_id"]) if row.get("cancellation_policy_id") else None
    pol_name = row.get("cancellation_policy_name") or "No Policy Applied"
    matched_lbl = "Manual Cancellation"
    days_before: int | None = None
    explanation = clean_reason

    if (body.applyPolicy or body.overrideFee is not None) and row.get("check_in_date") is not None:
        pol = await _resolve_reservation_cancellation_policy(
            session,
            ctx.organization_id,
            str(row["property_id"]),
            policy_id=body.policyId or pol_id,
            room_type_id=str(row["room_type_id"]) if row.get("room_type_id") else None,
            channel=row.get("channel") or "Direct",
        )
        ev = evaluate_cancellation_policy(
            policy=pol,
            check_in_date=row["check_in_date"],
            cancel_date=body.cancelDate,
            total_amount=tot,
            nightly_rate=nr,
            nights=nights,
            paid_amount=paid,
            waive_fee=body.waiveFee,
            override_fee=Decimal(str(body.overrideFee)) if body.overrideFee is not None else None,
        )
        penalty_fee = ev.penalty_fee
        refund_amt = ev.refund_amount
        additional_due = ev.additional_charge_due
        pol_id = pol.id if pol else None
        pol_name = ev.policy_name
        matched_lbl = ev.matched_rule_label
        days_before = ev.days_before_arrival
        explanation = ev.explanation
    elif paid > Decimal("0.00"):
        refund_amt = paid.quantize(Decimal("0.01"))

    await session.execute(
        text(
            """
            UPDATE res.reservations
            SET booking_status = 'Cancelled',
                overview_status = 'Cancelled',
                cancellation_reason = :reason,
                cancellation_policy_id = CAST(:cpid AS UUID),
                cancellation_policy_name = :cpname,
                cancellation_fee_amount = :cfee,
                refund_amount = :rfnd,
                payment_status = CASE WHEN :rfnd > 0 THEN 'Refunded' ELSE payment_status END,
                cancelled_at = NOW(),
                status_updated_at = NOW(),
                status_updated_by = :by
            WHERE id = :id
            """
        ),
        {
            "reason": clean_reason,
            "cpid": pol_id,
            "cpname": pol_name[:160],
            "cfee": penalty_fee,
            "rfnd": refund_amt,
            "by": ctx.email or "system",
            "id": str(row["id"]),
        },
    )
    if body.autoPostBilling and row.get("check_in_date") is not None:
        await _sync_cancellation_folio(
            session,
            org_id=ctx.organization_id,
            reservation_code=code,
            penalty_fee=penalty_fee,
            refund_amount=refund_amt,
            currency=curr,
            policy_label=matched_lbl,
            actor_email=ctx.email or "system",
        )
    await session.execute(
        text("DELETE FROM ops.front_desk_items WHERE organization_id = :org AND code = :code"),
        {"org": ctx.organization_id, "code": code},
    )
    await record_stay_event(
        session,
        org_id=ctx.organization_id,
        prop_id=str(row["property_id"]),
        reservation_code=code,
        event_type="cancelled",
        room_number=row.get("room_number") or "",
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_name=ctx.full_name,
        actor_role=ctx.role,
        notes=f"{clean_reason} [{matched_lbl} | Fee: {curr} {penalty_fee:.2f} | Refund: {curr} {refund_amt:.2f}]",
        metadata={
            "policyId": pol_id,
            "policyName": pol_name,
            "matchedRuleLabel": matched_lbl,
            "daysBeforeArrival": days_before,
            "penaltyFee": float(penalty_fee),
            "refundAmount": float(refund_amt),
            "additionalChargeDue": float(additional_due),
            "waiveFee": body.waiveFee,
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(row["property_id"]),
        action="reservation.cancelled",
        entity_ref=code,
        old_values={"bookingStatus": row.get("booking_status"), "cancellationFee": 0.0, "refundAmount": 0.0},
        new_values={"bookingStatus": "Cancelled", "cancellationFee": float(penalty_fee), "refundAmount": float(refund_amt)},
        reason=f"{clean_reason} (Fee {curr} {penalty_fee:.2f}, Refund {curr} {refund_amt:.2f})",
        ip_address=_client_ip(request),
    )
    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=row["property_id"],
        aggregate_type="reservation",
        aggregate_id=UUID(str(row["id"])),
        event_type="reservation.cancelled",
        payload={
            "code": code,
            "reason": clean_reason,
            "policyName": pol_name,
            "penaltyFee": float(penalty_fee),
            "refundAmount": float(refund_amt),
        },
    )
    await session.commit()
    trigger_outbox_relay()
    return {
        "id": code,
        "bookingStatus": "Cancelled",
        "cancellationReason": clean_reason,
        "policyId": pol_id,
        "policyName": pol_name,
        "matchedRuleLabel": matched_lbl,
        "daysBeforeArrival": days_before,
        "cancellationFee": float(penalty_fee),
        "refundAmount": float(refund_amt),
        "additionalChargeDue": float(additional_due),
        "explanation": explanation,
    }


async def _resolve_reservation_cancellation_policy(
    session: AsyncSession,
    org_id: str | UUID,
    prop_id: str,
    *,
    policy_id: str | None = None,
    room_type_id: str | None = None,
    channel: str = "Direct",
) -> CancellationPolicySpec | None:
    """Resolve explicit -> room_type/channel -> property default CancellationPolicySpec cleanly."""
    rows = (
        await session.execute(
            text(
                """
                SELECT id, name, description, channel, room_type_id, is_default,
                       tiers, no_show_fee_type, no_show_fee_value
                FROM prop.cancellation_policies
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                ORDER BY is_default DESC, created_at DESC
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()
    if not rows:
        return None

    chosen = None
    if policy_id:
        chosen = next((r for r in rows if str(r["id"]) == str(policy_id)), None)
    if not chosen and room_type_id:
        chosen = next(
            (
                r
                for r in rows
                if str(r.get("room_type_id") or "") == str(room_type_id)
                and (r.get("channel") in (None, "", "All", channel))
            ),
            None,
        )
    if not chosen:
        chosen = next((r for r in rows if r.get("channel") == channel), None)
    if not chosen:
        chosen = next((r for r in rows if r.get("is_default")), rows[0])

    return CancellationPolicySpec(
        id=str(chosen["id"]),
        name=chosen["name"],
        description=chosen.get("description") or "",
        tiers=parse_policy_tiers(chosen.get("tiers") or []),
        no_show_fee_type=chosen.get("no_show_fee_type") or "first_night",
        no_show_fee_value=Decimal(str(chosen.get("no_show_fee_value") or 1)),
    )


async def _sync_cancellation_folio(
    session: AsyncSession,
    *,
    org_id: str | UUID,
    reservation_code: str,
    penalty_fee: Decimal,
    refund_amount: Decimal,
    currency: str,
    policy_label: str,
    actor_email: str,
) -> None:
    """Adjust open folio on cancellation: write-off unconsumed stay, post penalty fee & automatic refund credit."""
    folio = (
        await session.execute(
            text(
                "SELECT id, total_amount, balance_amount, currency FROM bil.folios "
                "WHERE organization_id = :org AND reservation_id = :rc LIMIT 1 FOR UPDATE"
            ),
            {"org": org_id, "rc": reservation_code},
        )
    ).mappings().first()
    if not folio:
        return

    fid = str(folio["id"])
    curr = (folio.get("currency") or currency or "USD")[:3]
    old_tot = to_money(folio.get("total_amount") or 0)
    old_bal = to_money(folio.get("balance_amount") or 0)
    paid = max(Decimal("0.00"), old_tot - old_bal)

    if old_tot > penalty_fee:
        waive_amt = (old_tot - penalty_fee).quantize(Decimal("0.01"))
        await session.execute(
            text(
                """
                INSERT INTO bil.folio_items (
                    organization_id, folio_id, label, amount, currency, is_credit, category, posted_by
                )
                VALUES (:org, :fid, :lbl, :amt, :cur, TRUE, 'adjustment', :by)
                """
            ),
            {
                "org": org_id,
                "fid": fid,
                "lbl": f"Cancelled Stay Reversal ({policy_label})"[:250],
                "amt": -waive_amt,
                "cur": curr,
                "by": actor_email,
            },
        )
    if penalty_fee > Decimal("0.00"):
        await session.execute(
            text(
                """
                INSERT INTO bil.folio_items (
                    organization_id, folio_id, label, amount, currency, is_credit, category, posted_by
                )
                VALUES (:org, :fid, :lbl, :amt, :cur, FALSE, 'fee', :by)
                """
            ),
            {
                "org": org_id,
                "fid": fid,
                "lbl": f"Cancellation Penalty ({policy_label})"[:250],
                "amt": penalty_fee,
                "cur": curr,
                "by": actor_email,
            },
        )
    if refund_amount > Decimal("0.00"):
        await session.execute(
            text(
                """
                INSERT INTO bil.folio_items (
                    organization_id, folio_id, label, amount, currency, is_credit, category, posted_by
                )
                VALUES (:org, :fid, :lbl, :amt, :cur, FALSE, 'refund', :by)
                """
            ),
            {
                "org": org_id,
                "fid": fid,
                "lbl": f"Auto Cancellation Refund ({policy_label})"[:250],
                "amt": refund_amount,
                "cur": curr,
                "by": actor_email,
            },
        )

    new_bal = max(Decimal("0.00"), (penalty_fee - paid).quantize(Decimal("0.01")))
    new_st = "Refunded" if refund_amount > Decimal("0.00") else ("Settled" if new_bal <= Decimal("0.01") else "Open")
    await session.execute(
        text(
            "UPDATE bil.folios SET total_amount = :tot, balance_amount = :bal, status = :st "
            "WHERE id = :fid AND organization_id = :org"
        ),
        {"tot": penalty_fee, "bal": new_bal, "st": new_st, "fid": fid, "org": org_id},
    )


@app.get("/api/v1/reservations/{code}/cancellation-quote")
async def preview_reservation_cancellation(
    code: str,
    cancel_date: date | None = Query(default=None),
    policy_id: str | None = Query(default=None),
    waive_fee: bool = Query(default=False),
    ctx: TenantContext = Depends(require_permission("reservations:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """Live B8 pre-cancellation preview: computes penalty fee & automatic refund from active policy tiers."""
    await ensure_phase27_b8_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text(
                """
                SELECT id, property_id, room_type_id, channel, check_in_date, check_out_date,
                       nights, nightly_rate, tax_amount, total_amount, paid_amount, currency,
                       booking_status, cancellation_policy_id
                FROM res.reservations
                WHERE organization_id = :org_id AND code = :code
                """
            ),
            {"org_id": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Reservation not found")

    nights = max(1, int(row.get("nights") or 1))
    nr = Decimal(str(row.get("nightly_rate") or 0))
    tot = Decimal(str(row.get("total_amount") or (nr * nights + Decimal(str(row.get("tax_amount") or 0)))))
    paid = Decimal(str(row.get("paid_amount") or 0))

    pol = await _resolve_reservation_cancellation_policy(
        session,
        ctx.organization_id,
        str(row["property_id"]),
        policy_id=policy_id or (str(row["cancellation_policy_id"]) if row.get("cancellation_policy_id") else None),
        room_type_id=str(row["room_type_id"]) if row.get("room_type_id") else None,
        channel=row.get("channel") or "Direct",
    )
    ev = evaluate_cancellation_policy(
        policy=pol,
        check_in_date=row["check_in_date"],
        cancel_date=cancel_date,
        total_amount=tot,
        nightly_rate=nr,
        nights=nights,
        paid_amount=paid,
        waive_fee=waive_fee,
    )
    return {
        "id": code,
        "bookingStatus": row["booking_status"],
        "currency": row.get("currency") or "USD",
        "checkInDate": row["check_in_date"].isoformat() if row.get("check_in_date") else None,
        "totalAmount": float(tot),
        "paidAmount": float(paid),
        "policyId": pol.id if pol else None,
        "policyName": ev.policy_name,
        "daysBeforeArrival": ev.days_before_arrival,
        "matchedRuleLabel": ev.matched_rule_label,
        "feeType": ev.fee_type,
        "penaltyFee": float(ev.penalty_fee),
        "refundAmount": float(ev.refund_amount),
        "additionalChargeDue": float(ev.additional_charge_due),
        "retainedPaidAmount": float(ev.retained_paid_amount),
        "explanation": ev.explanation,
    }


@app.get("/api/v1/reservations/statuses/meta")
async def get_booking_status_meta(
    ctx: TenantContext = Depends(require_auth),
):
    """Return all 7 canonical B7 booking statuses, UI color tokens, and allowed lifecycle transitions."""
    return {
        "statuses": BOOKING_STATUS_SPEC,
        "transitions": {k: sorted(v) for k, v in ALLOWED_RESERVATION_TRANSITIONS.items()},
    }


@app.post("/api/v1/reservations/{code}/status")
async def transition_booking_status(
    code: str,
    body: TransitionBookingStatusRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Unified B7 Reservation State Machine transition across all 7 statuses with inventory/room sync & audit."""
    await ensure_phase21_r3_schema(session)
    await ensure_phase26_b7_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    try:
        target_status = normalize_booking_status(body.targetStatus)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    row = (
        await session.execute(
            text(
                """
                SELECT id, property_id, room_number, room_type, guest_name, dates_full, currency,
                       check_in_date, check_out_date, booking_status, cancellation_reason
                FROM res.reservations
                WHERE organization_id = :org_id AND code = :code
                FOR UPDATE
                """
            ),
            {"org_id": ctx.organization_id, "code": code.strip()},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Reservation not found")

    prev_status = row["booking_status"] or "Confirmed"
    if prev_status == target_status:
        return {
            "id": code,
            "previousStatus": prev_status,
            "bookingStatus": target_status,
            "reason": body.reason.strip(),
            "idempotent": True,
        }

    try:
        validate_reservation_transition(prev_status, target_status)
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc

    reason_required = (
        target_status in ("Cancelled", "No-Show")
        or (prev_status in ("Cancelled", "Checked Out", "No-Show"))
        or (prev_status == "Confirmed" and target_status in ("Pending", "Awaiting payment"))
        or (prev_status == "Checked In" and target_status == "Confirmed")
    )
    clean_reason = (body.reason or "").strip()
    if reason_required:
        clean_reason = _require_audit_reason(body.reason, f"transition status to '{target_status}'")

    # Check room availability if reinstating fromCancelled/No-Show/Checked-Out back into active pipeline
    if prev_status in ("Cancelled", "Checked Out", "No-Show") and row.get("room_number") and row.get("check_in_date") and row.get("check_out_date"):
        await ensure_phase16_r1_schema(session)
        await validate_unit_and_hierarchy_availability(
            session,
            str(row["property_id"]),
            row["room_number"],
            row["check_in_date"],
            row["check_out_date"],
            exclude_reservation_id=str(row["id"]),
        )

    await session.execute(
        text(
            """
            UPDATE res.reservations
            SET booking_status = :tgt,
                overview_status = :ov,
                cancellation_reason = CASE WHEN :rs <> '' THEN :rs ELSE cancellation_reason END,
                status_updated_at = NOW(),
                status_updated_by = :by
            WHERE id = :id AND organization_id = :org
            """
        ),
        {
            "tgt": target_status,
            "ov": "In-House" if target_status == "Checked In" else target_status,
            "rs": clean_reason,
            "by": ctx.email,
            "id": str(row["id"]),
            "org": ctx.organization_id,
        },
    )

    # Sync ops.front_desk_items & prop.rooms cleanly
    if target_status in ("Cancelled", "No-Show"):
        await session.execute(
            text("DELETE FROM ops.front_desk_items WHERE organization_id = :org AND code = :code"),
            {"org": ctx.organization_id, "code": code},
        )
    elif target_status == "Checked In":
        await session.execute(
            text("UPDATE ops.front_desk_items SET queue = 'in_house' WHERE organization_id = :org AND code = :code"),
            {"org": ctx.organization_id, "code": code},
        )
        if row.get("room_number"):
            await session.execute(
                text(
                    "UPDATE prop.rooms SET occupancy = 'Occupied', operational_status = 'Occupied' "
                    "WHERE organization_id = :org AND property_id = :pid AND room_number = :rm"
                ),
                {"org": ctx.organization_id, "pid": str(row["property_id"]), "rm": row["room_number"]},
            )
    elif target_status == "Checked Out":
        await session.execute(
            text("UPDATE ops.front_desk_items SET queue = 'departed' WHERE organization_id = :org AND code = :code"),
            {"org": ctx.organization_id, "code": code},
        )
        if row.get("room_number"):
            await session.execute(
                text(
                    "UPDATE prop.rooms SET occupancy = 'Available', housekeeping = 'Dirty', operational_status = 'Dirty' "
                    "WHERE organization_id = :org AND property_id = :pid AND room_number = :rm"
                ),
                {"org": ctx.organization_id, "pid": str(row["property_id"]), "rm": row["room_number"]},
            )
    elif prev_status == "Checked In" and target_status == "Confirmed" and row.get("room_number"):
        await session.execute(
            text("UPDATE ops.front_desk_items SET queue = 'arrivals' WHERE organization_id = :org AND code = :code"),
            {"org": ctx.organization_id, "code": code},
        )
        await session.execute(
            text(
                "UPDATE prop.rooms SET occupancy = 'Reserved' "
                "WHERE organization_id = :org AND property_id = :pid AND room_number = :rm AND occupancy = 'Occupied'"
            ),
            {"org": ctx.organization_id, "pid": str(row["property_id"]), "rm": row["room_number"]},
        )

    await record_stay_event(
        session,
        org_id=ctx.organization_id,
        prop_id=str(row["property_id"]),
        reservation_code=code,
        event_type=f"status_{target_status.lower().replace(' ', '_').replace('-', '_')}",
        room_number=row.get("room_number") or "",
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_name=ctx.full_name,
        actor_role=ctx.role,
        notes=clean_reason or f"{prev_status} -> {target_status}",
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(row["property_id"]),
        action="reservation.status_changed",
        entity_ref=code,
        reason=clean_reason or f"{prev_status} -> {target_status}",
        ip_address=_client_ip(request),
        metadata={"previousStatus": prev_status, "newStatus": target_status},
    )
    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=row["property_id"],
        aggregate_type="reservation",
        aggregate_id=UUID(str(row["id"])),
        event_type="reservation.status_changed",
        payload={"code": code, "previousStatus": prev_status, "newStatus": target_status, "reason": clean_reason},
    )
    await session.commit()
    trigger_outbox_relay()
    return {
        "id": code,
        "previousStatus": prev_status,
        "bookingStatus": target_status,
        "reason": clean_reason,
    }


@app.post("/api/v1/reservations/{code}/no-show")
async def mark_reservation_no_show(
    code: str,
    body: NoShowReservationRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Mark a Confirmed reservation as No-Show with mandatory reason & optional No-Show folio fee."""
    clean_reason = _require_audit_reason(body.reason, "mark a reservation as No-Show")
    await ensure_phase21_r3_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text(
                """
                SELECT id, property_id, guest_name, room_number, dates_full, currency,
                       booking_status, cancellation_reason
                FROM res.reservations
                WHERE organization_id = :org_id AND code = :code
                FOR UPDATE
                """
            ),
            {"org_id": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Reservation not found")

    if row["booking_status"] == "No-Show":
        return {
            "id": code,
            "bookingStatus": "No-Show",
            "cancellationReason": row.get("cancellation_reason") or "",
            "noShowFeePosted": 0.0,
            "idempotent": True,
        }

    try:
        validate_reservation_transition(row["booking_status"], "No-Show")
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc

    prop_id = str(row["property_id"])
    await session.execute(
        text(
            """
            UPDATE res.reservations
            SET booking_status = 'No-Show',
                overview_status = 'No-Show',
                cancellation_reason = :reason
            WHERE id = :id
            """
        ),
        {"reason": clean_reason, "id": str(row["id"])},
    )
    await session.execute(
        text("DELETE FROM ops.front_desk_items WHERE organization_id = :org AND code = :code"),
        {"org": ctx.organization_id, "code": code},
    )

    fee_posted = 0.0
    folio_sync: dict | None = None
    if body.noShowFee > 0:
        policy = await load_property_stay_policy(session, ctx.organization_id, prop_id)
        _, fee_tax, fee_gross = compute_tax_breakdown(
            to_money(body.noShowFee), policy["taxRatePct"], policy["taxMode"]
        )
        fee_posted = float(fee_gross)
        if fee_posted > 0:
            folio_sync = await post_stay_folio_adjustment(
                session,
                org_id=ctx.organization_id,
                prop_id=prop_id,
                reservation_code=code,
                guest_name=row["guest_name"],
                room_label=row.get("room_number") or "TBD",
                stay_dates=row.get("dates_full") or "",
                currency=row.get("currency") or policy["currencyCode"],
                label=f"No-Show Penalty ({clean_reason[:60]})",
                category="fee",
                gross_amount=fee_posted,
                tax_amount=fee_tax,
                posted_by=ctx.email,
            )

    await record_stay_event(
        session,
        org_id=ctx.organization_id,
        prop_id=prop_id,
        reservation_code=code,
        event_type="no_show",
        room_number=row.get("room_number") or "",
        fee_amount=fee_posted,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_name=ctx.full_name,
        actor_role=ctx.role,
        notes=clean_reason,
        metadata={"noShowFeePosted": fee_posted},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="reservation.no_show",
        entity_ref=code,
        reason=clean_reason,
        metadata={"roomNumber": row.get("room_number") or "", "noShowFeePosted": fee_posted},
        ip_address=_client_ip(request),
    )
    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=row["property_id"],
        aggregate_type="reservation",
        aggregate_id=UUID(str(row["id"])),
        event_type="reservation.no_show",
        payload={"code": code, "reason": clean_reason, "noShowFeePosted": fee_posted},
    )
    await session.commit()
    trigger_outbox_relay()
    return {
        "id": code,
        "bookingStatus": "No-Show",
        "cancellationReason": clean_reason,
        "noShowFeePosted": fee_posted,
        "balance": folio_sync["balance"] if folio_sync else None,
    }


# ---------------------------------------------------------------------------
# Phase 4: Public Direct Booking Engine (/book/[hotel-slug]) — Zero Auth,
# Redis Cached + Burst Rate Limited + ACID Zero-Double-Booking + Resend Email
# ---------------------------------------------------------------------------
class PublicBookRequest(BaseModel):
    roomTypeId: str = Field(min_length=4, max_length=64)
    checkInDate: date
    checkOutDate: date
    adults: int = Field(default=2, ge=1, le=20)
    children: int = Field(default=0, ge=0, le=20)
    guestName: str = Field(min_length=2, max_length=160)
    email: EmailStr
    phone: str = Field(default="", max_length=64)
    promoCode: str | None = Field(default=None, max_length=40)
    packageCode: str | None = Field(default=None, max_length=32)
    mealPlanCode: str | None = Field(default=None, max_length=16)
    specialRequests: str = Field(default="", max_length=500)


async def _load_public_property(session: AsyncSession, slug: str) -> dict:
    await ensure_phase7_schema(session)
    row = (
        await session.execute(
            text(
                """
                SELECT id, organization_id, slug, name, legal_name, city, country, address,
                       check_in_time, check_out_time, currency_code, tax_mode,
                       tax_rate_pct, service_charge_pct, booking_enabled, rooms_count,
                       COALESCE(owner_phone, '') AS owner_phone,
                       COALESCE(google_review_url, '') AS google_review_url,
                       COALESCE(map_url, '') AS map_url,
                       COALESCE(website_tagline, '') AS website_tagline,
                       COALESCE(website_about, '') AS website_about,
                       COALESCE(website_theme, 'emerald') AS website_theme,
                       COALESCE(website_amenities, '[]'::jsonb) AS website_amenities,
                       COALESCE(website_instagram, '') AS website_instagram,
                       COALESCE(website_email, '') AS website_email,
                       COALESCE(website_hero_image, '') AS website_hero_image,
                       COALESCE(website_gallery, '[]'::jsonb) AS website_gallery,
                       COALESCE(website_reviews, '[]'::jsonb) AS website_reviews
                FROM prop.properties
                WHERE LOWER(slug) = LOWER(:slug)
                LIMIT 1
                """
            ),
            {"slug": slug.strip()},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Hotel not found")
    return dict(row)


@app.get("/api/v1/public/hotels/{slug}")
async def public_hotel_profile(
    slug: str,
    response: Response,
    session: AsyncSession = Depends(get_db_session),
):
    """Public hotel storefront metadata + room catalog (cached in Upstash Redis)."""
    cache_key = f"pub:hotel:{slug.lower().strip()}"
    cached = await cache_get_json(cache_key)
    if cached is not None:
        response.headers["X-Cache"] = "HIT"
        return cached

    prop = await _load_public_property(session, slug)
    prop_id = str(prop["id"])
    org_id = str(prop["organization_id"])
    await ensure_phase16_r1_schema(session)
    await set_tenant_rls_context(session, org_id)
    ent = await get_org_entitlements(session, org_id)
    is_suspended = ent.get("status") == "Suspended"
    direct_booking_ok = (not is_suspended) and bool(ent["features"].get("direct_booking", False))
    website_ok = (not is_suspended) and bool(ent["features"].get("hotel_website", False))

    rt_rows = (
        await session.execute(
            text(
                """
                SELECT id, code, name, category, description, base_rate,
                       COALESCE(min_rate_floor, 0) AS min_rate_floor,
                       COALESCE(max_rate_ceiling, 100000) AS max_rate_ceiling,
                       max_adults, max_children,
                       COALESCE(base_occupancy, 2) AS base_occupancy,
                       COALESCE(extra_adult_rate, 0) AS extra_adult_rate,
                       COALESCE(extra_child_rate, 0) AS extra_child_rate,
                       bedroom_count, bed_config, size_sqm, amenities, COALESCE(image_url, '') AS image_url
                FROM prop.room_types
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                ORDER BY base_rate ASC
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()

    rt_photo_rows = (
        await session.execute(
            text(
                """
                SELECT room_type_id, url, caption, is_primary
                FROM prop.accommodation_photos
                WHERE organization_id = :org AND property_id = :pid AND room_type_id IS NOT NULL
                ORDER BY is_primary DESC, sort_order ASC, created_at ASC
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()
    rt_photos_map: dict[str, list[dict]] = {}
    for pr in rt_photo_rows:
        rt_photos_map.setdefault(str(pr["room_type_id"]), []).append(
            {"url": pr["url"], "caption": pr["caption"] or "", "isPrimary": bool(pr["is_primary"])}
        )

    reviews_list = list(prop.get("website_reviews") or []) if website_ok else []
    review_count = len(reviews_list)
    avg_rating = (
        round(sum(float(r.get("rating", 5)) for r in reviews_list if isinstance(r, dict)) / review_count, 1)
        if review_count > 0
        else None
    )

    payload = {
        "slug": prop["slug"],
        "name": prop["name"],
        "legalName": prop["legal_name"] or prop["name"],
        "city": prop["city"] or "",
        "country": prop["country"] or "",
        "address": prop["address"] or "",
        "checkInTime": prop["check_in_time"] or "15:00",
        "checkOutTime": prop["check_out_time"] or "11:00",
        "currencyCode": prop["currency_code"] or "USD",
        "taxMode": prop["tax_mode"] or "exclusive",
        "taxRatePct": float(prop["tax_rate_pct"] or 0),
        "serviceChargePct": float(prop["service_charge_pct"] or 0),
        "bookingEnabled": bool(prop["booking_enabled"]) and direct_booking_ok,
        "websiteEnabled": website_ok,
        "roomsCount": int(prop["rooms_count"] or 0),
        "tagline": (prop.get("website_tagline") or "") if website_ok else "",
        "about": (prop.get("website_about") or "") if website_ok else "",
        "theme": (prop.get("website_theme") or "emerald") if website_ok else "emerald",
        "amenities": list(prop.get("website_amenities") or []) if website_ok else [],
        "instagram": (prop.get("website_instagram") or "") if website_ok else "",
        "contactEmail": (prop.get("website_email") or "") if website_ok else "",
        "whatsappPhone": prop.get("owner_phone") or "",
        "mapUrl": prop.get("map_url") or "",
        "googleReviewUrl": prop.get("google_review_url") or "",
        "heroImage": (prop.get("website_hero_image") or "") if website_ok else "",
        "gallery": list(prop.get("website_gallery") or []) if website_ok else [],
        "reviews": reviews_list,
        "reviewCount": review_count,
        "avgRating": avg_rating,
        "roomTypes": [
            {
                "id": str(rt["id"]),
                "code": rt["code"],
                "name": rt["name"],
                "category": rt["category"] or "standard_room",
                "description": rt["description"] or "",
                "baseRate": float(rt["base_rate"] or 0),
                "maxAdults": int(rt["max_adults"] or 2),
                "maxChildren": int(rt["max_children"] or 0),
                "bedroomCount": int(rt["bedroom_count"] or 1),
                "bedConfig": rt["bed_config"] or "Queen Bed",
                "sizeSqm": int(rt["size_sqm"] or 26),
                "amenities": list(rt["amenities"] or []),
                "imageUrl": (
                    (rt_photos_map.get(str(rt["id"]), [{}])[0].get("url") or rt["image_url"] or "")
                    if website_ok
                    else ""
                ),
                "photos": rt_photos_map.get(str(rt["id"]), []) if website_ok else [],
            }
            for rt in rt_rows
        ],
    }
    await cache_set_json(cache_key, payload, ttl_seconds=60)
    response.headers["X-Cache"] = "MISS"
    return payload


@app.get("/api/v1/public/hotels/{slug}/availability")
async def public_hotel_availability(
    slug: str,
    request: Request,
    response: Response,
    check_in: date = Query(...),
    check_out: date = Query(...),
    adults: int = Query(default=2, ge=1, le=20),
    children: int = Query(default=0, ge=0, le=20),
    promo_code: str | None = Query(default=None),
    package_code: str | None = Query(default=None),
    meal_plan_code: str | None = Query(default=None),
    session: AsyncSession = Depends(get_db_session),
):
    """Live date-range availability & dynamic rate quote for guests (rate-limited)."""
    rl = await check_rate_limit(f"pub:avail:{_client_ip(request)}", limit=60, window_seconds=60)
    response.headers["X-RateLimit-Limit"] = str(rl.limit)
    response.headers["X-RateLimit-Remaining"] = str(rl.remaining)
    if not rl.allowed:
        raise HTTPException(
            status_code=429,
            detail="Too many availability searches. Please try again shortly.",
            headers={"Retry-After": str(rl.retry_after)},
        )

    if check_in < date.today():
        raise HTTPException(status_code=422, detail="check_in cannot be in the past")
    if check_out <= check_in:
        raise HTTPException(status_code=422, detail="check_out must be strictly after check_in")
    nights = (check_out - check_in).days
    if nights > 60:
        raise HTTPException(status_code=422, detail="Online bookings support stays up to 60 nights")

    prop = await _load_public_property(session, slug)
    if not prop["booking_enabled"]:
        raise HTTPException(status_code=403, detail="Direct online bookings are currently paused for this property")

    prop_id = str(prop["id"])
    org_id = str(prop["organization_id"])
    await require_feature(session, org_id, "direct_booking")
    await _sync_stale_property_channels(org_id, prop_id)
    await ensure_phase12a_schema(session)
    await ensure_phase16_r1_schema(session)
    await ensure_phase23_b4_schema(session)
    await ensure_phase27_b8_schema(session)
    await set_tenant_rls_context(session, org_id)

    blocked_rows = (
        await session.execute(
            text(
                """
                SELECT DISTINCT room_number FROM res.reservations
                WHERE property_id = :pid
                  AND booking_status NOT IN ('Cancelled', 'Checked Out', 'No-Show')
                  AND stay_range && daterange(:ci, :co, '[)')
                UNION
                SELECT DISTINCT room_number FROM prop.room_blocks
                WHERE property_id = :pid
                  AND is_active = TRUE
                  AND block_range && daterange(:ci, :co, '[)')
                """
            ),
            {"pid": prop_id, "ci": check_in, "co": check_out},
        )
    ).all()
    direct_blocked = {r[0] for r in blocked_rows}

    room_rows = (
        await session.execute(
            text(
                """
                SELECT id, room_number, room_type, room_type_id, category, parent_unit_id,
                       occupancy, housekeeping, operational_status
                FROM prop.rooms
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()

    unavailable_nums = expand_unavailable_dormitory_units(room_rows, direct_blocked, check_in, check_out)

    avail_counts: dict[str, int] = {}
    for rm in room_rows:
        if rm["room_number"] in unavailable_nums:
            continue
        k = str(rm["room_type_id"]) if rm["room_type_id"] else rm["room_type"]
        avail_counts[k] = avail_counts.get(k, 0) + 1

    rt_rows = (
        await session.execute(
            text(
                """
                SELECT id, code, name, category, description, base_rate,
                       COALESCE(min_rate_floor, 0) AS min_rate_floor,
                       COALESCE(max_rate_ceiling, 100000) AS max_rate_ceiling,
                       max_adults, max_children,
                       COALESCE(base_occupancy, 2) AS base_occupancy,
                       COALESCE(extra_adult_rate, 0) AS extra_adult_rate,
                       COALESCE(extra_child_rate, 0) AS extra_child_rate,
                       bedroom_count, bed_config, size_sqm, amenities, COALESCE(image_url, '') AS image_url
                FROM prop.room_types
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                ORDER BY base_rate ASC
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()

    rt_photo_rows = (
        await session.execute(
            text(
                """
                SELECT room_type_id, url, caption, is_primary
                FROM prop.accommodation_photos
                WHERE organization_id = :org AND property_id = :pid AND room_type_id IS NOT NULL
                ORDER BY is_primary DESC, sort_order ASC, created_at ASC
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()
    rt_photos_map: dict[str, list[dict]] = {}
    for pr in rt_photo_rows:
        rt_photos_map.setdefault(str(pr["room_type_id"]), []).append(
            {"url": pr["url"], "caption": pr["caption"] or "", "isPrimary": bool(pr["is_primary"])}
        )

    rate_plans, promo_rule = await _load_rate_plans_and_promo(session, org_id, prop_id, promo_code)
    p12a_ctx = await _load_phase12a_pricing_context(
        session, org_id, prop_id, check_in, check_out, meal_plan_code, None, package_code
    )
    pub_pkgs = (
        await session.execute(
            text(
                """
                SELECT code, name, description, pricing_mode, adult_price, child_price, flat_price, discount_pct, included_items
                FROM prop.packages
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                ORDER BY name ASC
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()
    promo_clean = (promo_code or "").strip().upper()
    promo_valid = bool(promo_clean and promo_rule is not None)
    promo_message = (
        f"Promo {promo_rule.code} applied!"
        if promo_valid and promo_rule
        else (f"Promo code '{promo_clean}' is invalid or expired" if promo_clean else "")
    )

    total_guests = adults + children
    results = []
    for rt in rt_rows:
        rt_id = str(rt["id"])
        cap_adults = int(rt["max_adults"] or 2)
        cap_total = cap_adults + int(rt["max_children"] or 0)
        fits_party = cap_adults >= adults and cap_total >= total_guests
        cnt = avail_counts.get(rt_id, avail_counts.get(rt["name"], 0))
        restr_note = _validate_stay_restrictions(p12a_ctx["restrictions"], rt_id, check_in, check_out)
        quote = calculate_stay_quote(
            base_rate=Decimal(str(rt["base_rate"])),
            check_in=check_in,
            check_out=check_out,
            room_type_id=rt_id,
            rate_plans=rate_plans,
            promo=promo_rule,
            tax_rate_pct=Decimal(str(prop["tax_rate_pct"] or 0)),
            service_charge_pct=Decimal(str(prop["service_charge_pct"] or 0)),
            tax_mode=prop["tax_mode"] or "exclusive",
            date_overrides=p12a_ctx["dateOverrides"].get(rt_id),
            rate_floor=Decimal(str(rt.get("min_rate_floor") or 0)),
            rate_ceiling=Decimal(str(rt.get("max_rate_ceiling") or 100000)),
            meal_supplement_per_night=p12a_ctx["mealSupplement"],
            meal_child_supplement_per_night=p12a_ctx["mealChildSupplement"],
            multiply_meal_by_party=True,
            adults=adults,
            children=children,
            base_occupancy=int(rt.get("base_occupancy") or 2),
            extra_adult_rate=Decimal(str(rt.get("extra_adult_rate") or 0)),
            extra_child_rate=Decimal(str(rt.get("extra_child_rate") or 0)),
            package=p12a_ctx["packageRule"],
        )
        results.append(
            {
                "id": rt_id,
                "code": rt["code"],
                "name": rt["name"],
                "category": rt["category"] or "standard_room",
                "description": rt["description"] or "",
                "bedConfig": rt["bed_config"] or "Queen Bed",
                "bedroomCount": int(rt["bedroom_count"] or 1),
                "maxAdults": cap_adults,
                "maxChildren": int(rt["max_children"] or 0),
                "baseOccupancy": int(rt.get("base_occupancy") or 2),
                "extraAdultRate": float(rt.get("extra_adult_rate") or 0),
                "extraChildRate": float(rt.get("extra_child_rate") or 0),
                "sizeSqm": int(rt["size_sqm"] or 26),
                "amenities": list(rt["amenities"] or []),
                "imageUrl": (rt_photos_map.get(rt_id, [{}])[0].get("url") or rt["image_url"] or ""),
                "photos": rt_photos_map.get(rt_id, []),
                "baseRate": float(rt["base_rate"] or 0),
                "availableCount": cnt if (fits_party and restr_note is None) else 0,
                "fitsParty": fits_party,
                "restrictionNote": restr_note or "",
                "quote": {
                    "nights": quote.nights,
                    "averageNightlyRate": float(quote.room_subtotal / Decimal(quote.nights)),
                    "roomOnlySubtotal": float(quote.room_only_subtotal),
                    "occupancySurchargeTotal": float(quote.occupancy_surcharge_total),
                    "packageTotal": float(quote.package_total),
                    "packageApplied": quote.package_applied,
                    "roomSubtotal": float(quote.room_subtotal),
                    "discountAmount": float(quote.discount_amount),
                    "promoApplied": quote.promo_applied,
                    "serviceChargeAmount": float(quote.service_charge_amount),
                    "taxAmount": float(quote.tax_amount),
                    "totalAmount": float(quote.total_amount),
                    "taxMode": quote.tax_mode,
                    "nightlyBreakdown": [
                        {
                            "date": n.stay_date.isoformat(),
                            "effectiveRate": float(n.effective_rate),
                            "appliedPlan": n.applied_plan,
                        }
                        for n in quote.nightly_breakdown
                    ],
                },
            }
        )

    default_pol = await _resolve_reservation_cancellation_policy(session, org_id, prop_id)

    return {
        "hotel": {
            "slug": prop["slug"],
            "name": prop["name"],
            "city": prop["city"] or "",
            "country": prop["country"] or "",
            "address": prop["address"] or "",
            "checkInTime": prop["check_in_time"] or "15:00",
            "checkOutTime": prop["check_out_time"] or "11:00",
            "currencyCode": prop["currency_code"] or "USD",
            "taxMode": prop["tax_mode"] or "exclusive",
            "taxRatePct": float(prop["tax_rate_pct"] or 0),
        },
        "checkInDate": check_in.isoformat(),
        "checkOutDate": check_out.isoformat(),
        "nights": nights,
        "adults": adults,
        "children": children,
        "promoCode": promo_clean or None,
        "promoValid": promo_valid,
        "promoMessage": promo_message,
        "cancellationPolicy": (
            {
                "id": default_pol.id,
                "name": default_pol.name,
                "description": default_pol.description,
                "tiers": [
                    {
                        "minDaysBefore": t.min_days_before,
                        "maxDaysBefore": t.max_days_before,
                        "feeType": t.fee_type,
                        "feeValue": float(t.fee_value),
                        "label": t.label,
                    }
                    for t in default_pol.tiers
                ],
            }
            if default_pol
            else None
        ),
        "packages": [
            {
                "code": p["code"],
                "name": p["name"],
                "description": p["description"],
                "pricingMode": p["pricing_mode"],
                "adultPrice": float(p["adult_price"] or 0),
                "childPrice": float(p["child_price"] or 0),
                "flatPrice": float(p["flat_price"] or 0),
                "discountPct": float(p["discount_pct"] or 0),
                "includedItems": list(p["included_items"] or []),
            }
            for p in pub_pkgs
        ],
        "roomTypes": results,
    }


@app.post("/api/v1/public/hotels/{slug}/book", status_code=status.HTTP_201_CREATED)
async def public_direct_book(
    slug: str,
    body: PublicBookRequest,
    request: Request,
    response: Response,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    session: AsyncSession = Depends(get_db_session),
):
    """Commission-free public direct booking: burst rate-limited, ACID zero-double-booking, instant Folio & Resend email."""
    client_ip = _client_ip(request)
    rl = await check_rate_limit(f"pub:book:{client_ip}:{slug.lower()}", limit=8, window_seconds=60)
    response.headers["X-RateLimit-Limit"] = str(rl.limit)
    response.headers["X-RateLimit-Remaining"] = str(rl.remaining)
    if not rl.allowed:
        raise HTTPException(
            status_code=429,
            detail="Too many booking requests from your network. Please wait a minute before trying again.",
            headers={"Retry-After": str(rl.retry_after)},
        )

    if body.checkInDate < date.today():
        raise HTTPException(status_code=422, detail="Check-in date cannot be in the past")
    if body.checkOutDate <= body.checkInDate:
        raise HTTPException(status_code=422, detail="Check-out date must be strictly after check-in date")
    if (body.checkOutDate - body.checkInDate).days > 60:
        raise HTTPException(status_code=422, detail="Online bookings support stays up to 60 nights")

    prop = await _load_public_property(session, slug)
    if not prop["booking_enabled"]:
        raise HTTPException(status_code=403, detail="Direct online bookings are currently paused for this property")

    prop_id = str(prop["id"])
    org_id = str(prop["organization_id"])
    await require_feature(session, org_id, "direct_booking")
    await _sync_stale_property_channels(org_id, prop_id)
    await ensure_phase16_r1_schema(session)
    await set_tenant_rls_context(session, org_id)
    if idempotency_key:
        cached = (
            await session.execute(
                text(
                    """
                    SELECT response_body FROM public.idempotency_keys
                    WHERE organization_id = :org AND endpoint = :ep AND idempotency_key = :ikey
                    """
                ),
                {"org": org_id, "ep": endpoint_tag, "ikey": idempotency_key},
            )
        ).first()
        if cached:
            return cached[0]

    rt = (
        await session.execute(
            text(
                """
                SELECT id, name, base_rate, max_adults, max_children,
                       COALESCE(min_rate_floor, 0) AS min_rate_floor,
                       COALESCE(max_rate_ceiling, 100000) AS max_rate_ceiling,
                       COALESCE(base_occupancy, 2) AS base_occupancy,
                       COALESCE(extra_adult_rate, 0) AS extra_adult_rate,
                       COALESCE(extra_child_rate, 0) AS extra_child_rate
                FROM prop.room_types
                WHERE organization_id = :org AND property_id = :pid AND CAST(id AS text) = :rtid AND is_active = TRUE
                """
            ),
            {"org": org_id, "pid": prop_id, "rtid": body.roomTypeId},
        )
    ).mappings().first()
    if not rt:
        raise HTTPException(status_code=404, detail="Selected room type not found")

    if body.adults > int(rt["max_adults"] or 2) or (body.adults + body.children) > (
        int(rt["max_adults"] or 2) + int(rt["max_children"] or 0)
    ):
        raise HTTPException(status_code=422, detail="Party size exceeds room type maximum capacity")

    # Find candidate physical units of this type, propagating Dormitory Hall <-> Bed locks & Hall OOO/Maintenance
    direct_blocked_rows = (
        await session.execute(
            text(
                """
                SELECT DISTINCT room_number FROM res.reservations
                WHERE property_id = :pid
                  AND booking_status NOT IN ('Cancelled', 'Checked Out', 'No-Show')
                  AND stay_range && daterange(:ci, :co, '[)')
                UNION
                SELECT DISTINCT room_number FROM prop.room_blocks
                WHERE property_id = :pid
                  AND is_active = TRUE
                  AND block_range && daterange(:ci, :co, '[)')
                """
            ),
            {"pid": prop_id, "ci": body.checkInDate, "co": body.checkOutDate},
        )
    ).all()
    all_prop_rooms = (
        await session.execute(
            text(
                """
                SELECT id, room_number, room_type, room_type_id, category, parent_unit_id,
                       occupancy, housekeeping, operational_status
                FROM prop.rooms
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                ORDER BY CASE housekeeping WHEN 'Inspected' THEN 0 WHEN 'Clean' THEN 1 ELSE 2 END, room_number ASC
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()
    expanded_unavail = expand_unavailable_dormitory_units(
        all_prop_rooms, {r[0] for r in direct_blocked_rows}, body.checkInDate, body.checkOutDate
    )
    candidates = [
        rm
        for rm in all_prop_rooms
        if (str(rm["room_type_id"] or "") == str(rt["id"]) or rm["room_type"] == rt["name"])
        and rm["room_number"] not in expanded_unavail
    ]

    if not candidates:
        raise HTTPException(
            status_code=409,
            detail=f"No {rt['name']} rooms remain available for {body.checkInDate} to {body.checkOutDate}.",
        )

    await ensure_phase12a_schema(session)
    await ensure_phase23_b4_schema(session)
    rate_plans, promo_rule = await _load_rate_plans_and_promo(session, org_id, prop_id, body.promoCode)
    p12a_ctx = await _load_phase12a_pricing_context(
        session, org_id, prop_id, body.checkInDate, body.checkOutDate, body.mealPlanCode, None, body.packageCode
    )
    restr_block = _validate_stay_restrictions(p12a_ctx["restrictions"], str(rt["id"]), body.checkInDate, body.checkOutDate)
    if restr_block:
        raise HTTPException(status_code=409, detail=restr_block)
    quote = calculate_stay_quote(
        base_rate=Decimal(str(rt["base_rate"])),
        check_in=body.checkInDate,
        check_out=body.checkOutDate,
        room_type_id=str(rt["id"]),
        rate_plans=rate_plans,
        promo=promo_rule,
        tax_rate_pct=Decimal(str(prop["tax_rate_pct"] or 0)),
        service_charge_pct=Decimal(str(prop["service_charge_pct"] or 0)),
        tax_mode=prop["tax_mode"] or "exclusive",
        date_overrides=p12a_ctx["dateOverrides"].get(str(rt["id"])),
        rate_floor=Decimal(str(rt.get("min_rate_floor") or 0)),
        rate_ceiling=Decimal(str(rt.get("max_rate_ceiling") or 100000)),
        meal_supplement_per_night=p12a_ctx["mealSupplement"],
        meal_child_supplement_per_night=p12a_ctx["mealChildSupplement"],
        multiply_meal_by_party=True,
        adults=body.adults,
        children=body.children,
        base_occupancy=int(rt.get("base_occupancy") or 2),
        extra_adult_rate=Decimal(str(rt.get("extra_adult_rate") or 0)),
        extra_child_rate=Decimal(str(rt.get("extra_child_rate") or 0)),
        package=p12a_ctx["packageRule"],
    )

    seq_val = (await session.execute(text("SELECT nextval('res.reservation_code_seq')"))).scalar()
    code = f"VRV-{seq_val}"
    res_uuid = str(uuid4())
    dates_short = f"{body.checkInDate.strftime('%b %d')} – {body.checkOutDate.strftime('%d')}"
    dates_full = f"{body.checkInDate.strftime('%b %d')} – {body.checkOutDate.strftime('%b %d')}"
    guests_label = f"{body.adults} Adult{'s' if body.adults > 1 else ''}" + (
        f", {body.children} Child{'ren' if body.children > 1 else ''}" if body.children > 0 else ""
    )
    avg_nightly = (quote.room_subtotal / Decimal(quote.nights)).quantize(Decimal("0.01"))
    curr3 = (prop["currency_code"] or "USD")[:3]
    breakdown_json = json.dumps(
        [{"date": n.stay_date.isoformat(), "rate": float(n.effective_rate), "plan": n.applied_plan} for n in quote.nightly_breakdown]
    )

    assigned_room = None
    assigned_hk = "Inspected"
    for cand in candidates:
        try:
            async with session.begin_nested():
                await validate_unit_and_hierarchy_availability(
                    session, prop_id, cand["room_number"], body.checkInDate, body.checkOutDate
                )
                await session.execute(
                    text(
                        """
                        INSERT INTO res.reservations (
                            id, organization_id, property_id, room_type_id, code, guest_name, guests_label,
                            adults, children,
                            email, phone, room_number, room_type, check_in_date, check_out_date,
                            dates_short, dates_full, nights, nightly_rate, subtotal_amount, tax_amount,
                            service_charge_amount, discount_amount, total_amount, promo_code,
                            meal_plan_code, package_code, package_amount, occupancy_surcharge_amount,
                            paid_amount, currency, nightly_breakdown, special_requests, channel,
                            payment_status, booking_status, overview_status
                        )
                        VALUES (
                            :id, :org, :prop, :rt_id, :code, :gn, :gl,
                            :ad_cnt, :ch_cnt,
                            :em, :ph, :rn, :rt, :ci, :co,
                            :ds, :df, :n, :nr, :sub, :tax,
                            :svc, :disc, :tot, :promo,
                            :mpc, :pkg_c, :pkg_a, :occ_a,
                            0, :cur, CAST(:brk AS jsonb), :req, 'Direct Web',
                            'Pending', 'Confirmed', 'Confirmed'
                        )
                        """
                    ),
                    {
                        "id": res_uuid,
                        "org": org_id,
                        "prop": prop_id,
                        "rt_id": str(rt["id"]),
                        "code": code,
                        "gn": body.guestName.strip(),
                        "gl": guests_label,
                        "ad_cnt": body.adults,
                        "ch_cnt": body.children,
                        "em": str(body.email).strip(),
                        "ph": body.phone.strip(),
                        "rn": cand["room_number"],
                        "rt": rt["name"],
                        "ci": body.checkInDate,
                        "co": body.checkOutDate,
                        "ds": dates_short,
                        "df": dates_full,
                        "n": quote.nights,
                        "nr": avg_nightly,
                        "sub": quote.room_subtotal,
                        "tax": quote.tax_amount,
                        "svc": quote.service_charge_amount,
                        "disc": quote.discount_amount,
                        "tot": quote.total_amount,
                        "promo": quote.promo_applied,
                        "mpc": p12a_ctx["mealPlanCode"],
                        "pkg_c": p12a_ctx["packageCode"],
                        "pkg_a": quote.package_total,
                        "occ_a": quote.occupancy_surcharge_total,
                        "cur": curr3,
                        "brk": breakdown_json,
                        "req": body.specialRequests.strip(),
                    },
                )
            assigned_room = cand["room_number"]
            assigned_hk = cand["housekeeping"] or "Inspected"
            break
        except (IntegrityError, DBAPIError, HTTPException) as exc:
            if isinstance(exc, HTTPException) and exc.status_code == 409:
                continue
            if _is_res_conflict_db_error(exc):
                continue
            raise

    if not assigned_room:
        await session.rollback()
        raise HTTPException(
            status_code=409,
            detail="The last available room of this category was just booked by another guest. Please pick another room or date.",
        )

    if quote.promo_applied:
        await session.execute(
            text("UPDATE prop.promo_codes SET current_uses = current_uses + 1 WHERE property_id = :pid AND code = :c"),
            {"pid": prop_id, "c": quote.promo_applied},
        )

    # Sync Guest CRM
    guest_exists = (
        await session.execute(
            text("SELECT id FROM gst.guests WHERE organization_id = :org AND LOWER(email) = LOWER(:em) LIMIT 1"),
            {"org": org_id, "em": str(body.email).strip()},
        )
    ).first()
    if not guest_exists:
        initials = "".join(p[0].upper() for p in body.guestName.strip().split()[:2]) or "GS"
        await session.execute(
            text(
                """
                INSERT INTO gst.guests (
                    organization_id, code, initials, full_name, tier, location,
                    status, email, phone, stays, last_visit, lifetime_spend,
                    preferences, staff_note, recent_stays
                )
                VALUES (
                    :org, :gcode, :init, :gn, 'First-Time', 'Direct Web',
                    'Upcoming', :em, :ph, 1, :lv, 0,
                    '[]'::jsonb, '', '[]'::jsonb
                )
                ON CONFLICT (code) DO NOTHING
                """
            ),
            {
                "org": org_id,
                "gcode": f"G-{secrets.token_hex(3).upper()}",
                "init": initials,
                "gn": body.guestName.strip(),
                "em": str(body.email).strip(),
                "ph": body.phone.strip(),
                "lv": body.checkInDate.strftime("%b %d, %Y"),
            },
        )

    # Synchronous ACID Front Desk arrival queue
    await session.execute(
        text(
            """
            INSERT INTO ops.front_desk_items (
                organization_id, property_id, code, guest_name, meta,
                room, room_type, readiness, eta_or_time, balance, queue
            )
            VALUES (
                :org, :prop, :code, :gn, :meta,
                :rm, :rt, :rd, :eta, :bal, 'arrivals'
            )
            ON CONFLICT (code) DO NOTHING
            """
        ),
        {
            "org": org_id,
            "prop": prop_id,
            "code": code,
            "gn": body.guestName.strip(),
            "meta": f"Direct Web · {quote.nights} Nights",
            "rm": assigned_room,
            "rt": rt["name"],
            "rd": assigned_hk,
            "eta": body.checkInDate.strftime("%b %d"),
            "bal": quote.total_amount,
        },
    )

    # Synchronous ACID auto-open Folio
    fol_seq = (await session.execute(text("SELECT nextval('bil.folio_code_seq')"))).scalar()
    folio_code = f"FOL-{fol_seq}"
    folio_uuid = str(uuid4())
    folio_items = [(f"Room Charges ({quote.nights} nights · {rt['name']})", quote.room_only_subtotal, False)]
    if quote.occupancy_surcharge_total > 0:
        folio_items.append((f"Extra Person Occupancy ({body.adults}A/{body.children}C)", quote.occupancy_surcharge_total, False))
    if quote.package_total > 0:
        pkg_lbl = quote.package_applied or f"Meal Plan ({p12a_ctx['mealPlanCode']})"
        folio_items.append((f"Package / Board ({pkg_lbl})", quote.package_total, False))
    if quote.discount_amount > 0:
        folio_items.append((f"Promo Discount ({quote.promo_applied})", -quote.discount_amount, True))
    if quote.service_charge_amount > 0:
        folio_items.append(("Service Charge", quote.service_charge_amount, False))
    if quote.tax_amount > 0:
        folio_items.append((f"Tax ({quote.tax_mode})", quote.tax_amount, False))

    try:
        async with session.begin_nested():
            await session.execute(
                text(
                    """
                    INSERT INTO bil.folios (
                        id, organization_id, property_id, code, reservation_id, guest_name,
                        room_label, stay_dates, currency, total_amount, balance_amount, status
                    )
                    VALUES (:fid, :org, :prop, :fcode, :rcode, :gn, :rm, :dates, :cur, :tot, :bal, 'Open')
                    ON CONFLICT (code) DO NOTHING
                    """
                ),
                {
                    "fid": folio_uuid,
                    "org": org_id,
                    "prop": prop_id,
                    "fcode": folio_code,
                    "rcode": code,
                    "gn": body.guestName.strip(),
                    "rm": assigned_room,
                    "dates": dates_full,
                    "cur": curr3,
                    "tot": quote.total_amount,
                    "bal": quote.total_amount,
                },
            )
            for lbl, amt, is_cred in folio_items:
                await session.execute(
                    text(
                        """
                        INSERT INTO bil.folio_items (
                            organization_id, folio_id, label, amount, currency, is_credit
                        )
                        VALUES (:org, :fid, :lbl, :amt, :cur, :cred)
                        """
                    ),
                    {"org": org_id, "fid": folio_uuid, "lbl": lbl, "amt": amt, "cur": curr3, "cred": is_cred},
                )
    except Exception:
        pass

    await record_audit_log(
        session,
        organization_id=org_id,
        actor_id=None,
        actor_email=str(body.email).strip(),
        actor_role="Guest",
        property_id=prop_id,
        action="reservation.direct_web_booked",
        entity_ref=code,
        metadata={
            "roomNumber": assigned_room,
            "roomType": rt["name"],
            "totalAmount": float(quote.total_amount),
            "promoCode": quote.promo_applied,
        },
        ip_address=client_ip,
    )
    await write_outbox_event(
        session,
        organization_id=org_id,
        property_id=prop_id,
        aggregate_type="reservation",
        aggregate_id=UUID(res_uuid),
        event_type="reservation.created",
        payload={"code": code, "channel": "Direct Web", "room_number": assigned_room, "total_amount": str(quote.total_amount)},
    )

    email_result = await send_booking_confirmation_email(
        to_email=str(body.email).strip(),
        guest_name=body.guestName.strip(),
        confirmation_code=code,
        hotel_name=prop["name"],
        hotel_address=", ".join(p for p in [prop["address"], prop["city"], prop["country"]] if p),
        check_in_date=body.checkInDate.isoformat(),
        check_out_date=body.checkOutDate.isoformat(),
        check_in_time=prop["check_in_time"] or "15:00",
        check_out_time=prop["check_out_time"] or "11:00",
        room_type=rt["name"],
        room_number=assigned_room,
        nights=quote.nights,
        currency=curr3,
        subtotal=float(quote.room_subtotal),
        discount_amount=float(quote.discount_amount),
        tax_amount=float(quote.tax_amount + quote.service_charge_amount),
        total_amount=float(quote.total_amount),
        special_requests=body.specialRequests,
    )

    receipt = {
        "confirmationCode": code,
        "folioCode": folio_code,
        "status": "Confirmed",
        "channel": "Direct Web",
        "hotelSlug": prop["slug"],
        "hotelName": prop["name"],
        "hotelAddress": ", ".join(p for p in [prop["address"], prop["city"], prop["country"]] if p),
        "checkInTime": prop["check_in_time"] or "15:00",
        "checkOutTime": prop["check_out_time"] or "11:00",
        "guestName": body.guestName.strip(),
        "email": str(body.email).strip(),
        "guestsLabel": guests_label,
        "roomType": rt["name"],
        "roomNumber": assigned_room,
        "checkInDate": body.checkInDate.isoformat(),
        "checkOutDate": body.checkOutDate.isoformat(),
        "nights": quote.nights,
        "currencyCode": curr3,
        "roomSubtotal": float(quote.room_subtotal),
        "discountAmount": float(quote.discount_amount),
        "promoApplied": quote.promo_applied,
        "serviceChargeAmount": float(quote.service_charge_amount),
        "taxAmount": float(quote.tax_amount),
        "totalAmount": float(quote.total_amount),
        "taxMode": quote.tax_mode,
        "nightlyBreakdown": [
            {"date": n.stay_date.isoformat(), "effectiveRate": float(n.effective_rate), "appliedPlan": n.applied_plan}
            for n in quote.nightly_breakdown
        ],
        "emailDelivery": email_result,
    }

    if idempotency_key:
        await session.execute(
            text(
                """
                INSERT INTO public.idempotency_keys (organization_id, endpoint, idempotency_key, response_status, response_body)
                VALUES (:org, :ep, :ikey, 201, CAST(:body AS jsonb))
                ON CONFLICT DO NOTHING
                """
            ),
            {"org": org_id, "ep": endpoint_tag, "ikey": idempotency_key, "body": json.dumps(receipt)},
        )

    await session.commit()
    await cache_delete_prefix(f"analytics:{org_id}:")
    trigger_outbox_relay()
    return receipt


# ---------------------------------------------------------------------------
# Phase 5: Free Two-Way OTA iCal Sync (Booking.com / Airbnb / Vrbo / Expedia)
# + Future-Ready Channex / Direct OTA API Webhook Adapter
# ---------------------------------------------------------------------------
ALLOWED_CHANNELS = {"booking_com", "airbnb", "vrbo", "expedia", "google_calendar", "channex", "custom"}
CHANNEL_LABELS = {
    "booking_com": "Booking.com",
    "airbnb": "Airbnb",
    "vrbo": "Vrbo",
    "expedia": "Expedia",
    "google_calendar": "Google Calendar",
    "channex": "Channex API",
    "custom": "Custom iCal",
}


class CreateChannelConnectionRequest(BaseModel):
    propertyId: str | None = None
    roomNumber: str = Field(min_length=1, max_length=32)
    channelName: str = Field(default="booking_com")
    providerType: str = Field(default="ical")  # ical | channex_api
    label: str = Field(default="", max_length=120)
    importUrl: str = Field(default="", max_length=2000)


class UpdateChannelConnectionRequest(BaseModel):
    importUrl: str | None = Field(default=None, max_length=2000)
    label: str | None = Field(default=None, max_length=120)
    isActive: bool | None = None


def _public_api_origin(request: Request) -> str:
    env_origin = os.getenv("PUBLIC_API_ORIGIN", "").rstrip("/")
    if env_origin:
        return env_origin
    host = request.headers.get("host", "api.vorwik.com")
    scheme = request.headers.get("x-forwarded-proto", "https")
    if "localhost" in host or "127.0.0.1" in host:
        scheme = "http"
    return f"{scheme}://{host}"


def _serialize_channel_row(r: dict, api_origin: str) -> dict:
    token = r["export_token"]
    return {
        "id": str(r["id"]),
        "roomNumber": r["room_number"],
        "channelName": r["channel_name"],
        "channelLabel": CHANNEL_LABELS.get(r["channel_name"], r["channel_name"]),
        "providerType": r["provider_type"],
        "label": r["label"] or f"{CHANNEL_LABELS.get(r['channel_name'], r['channel_name'])} · {r['room_number']}",
        "exportToken": token,
        "exportUrl": f"{api_origin}/api/v1/ical/{token}.ics",
        "importUrl": r["import_url"] or "",
        "lastSyncedAt": r["last_synced_at"].isoformat() if r["last_synced_at"] else None,
        "lastSyncStatus": r["last_sync_status"] or "Never",
        "lastSyncEvents": int(r["last_sync_events"] or 0),
        "collisionCount": int(r["collision_count"] or 0),
        "lastError": r["last_error"] or "",
        "isActive": bool(r["is_active"]),
    }


@app.get("/api/v1/ical/{export_token}.ics")
async def export_room_ical_feed(
    export_token: str,
    session: AsyncSession = Depends(get_db_session),
):
    """Public RFC 5545 .ics export feed per room (paste into Booking.com / Airbnb / Vrbo). Zero guest PII."""
    conn = (
        await session.execute(
            text(
                """
                SELECT c.id, c.organization_id, c.property_id, c.room_number, p.name AS hotel_name
                FROM res.channel_connections c
                JOIN prop.properties p ON p.id = c.property_id
                WHERE c.export_token = :tok AND c.is_active = TRUE
                LIMIT 1
                """
            ),
            {"tok": export_token.strip()},
        )
    ).mappings().first()
    if not conn:
        raise HTTPException(status_code=404, detail="iCal feed not found")

    org_id = str(conn["organization_id"])
    prop_id = str(conn["property_id"])
    conn_id = str(conn["id"])
    room_num = conn["room_number"]
    await set_tenant_rls_context(session, org_id)
    await ensure_phase5_schema(session)

    cutoff = date.today() - timedelta(days=7)
    res_rows = (
        await session.execute(
            text(
                """
                SELECT code, check_in_date, check_out_date
                FROM res.reservations
                WHERE organization_id = :org
                  AND property_id = :pid
                  AND room_number = :rn
                  AND booking_status NOT IN ('Cancelled', 'Checked Out', 'No-Show')
                  AND check_out_date >= :cutoff
                ORDER BY check_in_date ASC
                """
            ),
            {"org": org_id, "pid": prop_id, "rn": room_num, "cutoff": cutoff},
        )
    ).mappings().all()

    # Export OOO, other OTA channels' ICAL blocks (excluding THIS connection_id to prevent echo loops), & Stop-Sells
    blk_rows = (
        await session.execute(
            text(
                """
                SELECT id, block_type, start_date, end_date
                FROM prop.room_blocks
                WHERE organization_id = :org
                  AND property_id = :pid
                  AND room_number = :rn
                  AND is_active = TRUE
                  AND (
                      block_type IN ('OOO', 'MAINTENANCE', 'OWNER')
                      OR (block_type = 'ICAL' AND (channel_connection_id IS NULL OR CAST(channel_connection_id AS text) <> :cid))
                  )
                  AND end_date >= :cutoff
                ORDER BY start_date ASC
                """
            ),
            {"org": org_id, "pid": prop_id, "rn": room_num, "cid": conn_id, "cutoff": cutoff},
        )
    ).mappings().all()

    stop_sell_dates: list[date] = []
    rm_rt = (
        await session.execute(
            text(
                """
                SELECT room_type_id FROM prop.rooms
                WHERE organization_id = :org AND property_id = :pid AND room_number = :rn
                LIMIT 1
                """
            ),
            {"org": org_id, "pid": prop_id, "rn": room_num},
        )
    ).first()
    if rm_rt and rm_rt[0]:
        ss_rows = (
            await session.execute(
                text(
                    """
                    SELECT stay_date FROM prop.rate_restrictions
                    WHERE organization_id = :org AND property_id = :pid
                      AND room_type_id = :rtid AND is_stop_sell = TRUE AND stay_date >= :cutoff
                    ORDER BY stay_date ASC
                    """
                ),
                {"org": org_id, "pid": prop_id, "rtid": str(rm_rt[0]), "cutoff": cutoff},
            )
        ).all()
        stop_sell_dates = [row[0] for row in ss_rows]

    events: list[ICalBlockEvent] = []
    for r in res_rows:
        events.append(
            ICalBlockEvent(
                uid=f"res-{r['code']}",
                start_date=r["check_in_date"],
                end_date=r["check_out_date"],
                summary="Reserved - VORWIK",
            )
        )
    for b in blk_rows:
        prefix = "ooo" if b["block_type"] == "OOO" else "ext"
        summary = (
            "Not Available (Maintenance) - VORWIK"
            if b["block_type"] == "OOO"
            else "Not Available (Other Channel) - VORWIK"
        )
        events.append(
            ICalBlockEvent(
                uid=f"{prefix}-{b['id']}",
                start_date=b["start_date"],
                end_date=b["end_date"],
                summary=summary,
            )
        )
    if stop_sell_dates:
        seg_start = stop_sell_dates[0]
        seg_prev = stop_sell_dates[0]
        for sd in stop_sell_dates[1:]:
            if sd == seg_prev + timedelta(days=1):
                seg_prev = sd
            else:
                events.append(
                    ICalBlockEvent(
                        uid=f"stopsell-{room_num}-{seg_start.isoformat()}",
                        start_date=seg_start,
                        end_date=seg_prev + timedelta(days=1),
                        summary="Not Available (Stop Sell) - VORWIK",
                    )
                )
                seg_start = sd
                seg_prev = sd
        events.append(
            ICalBlockEvent(
                uid=f"stopsell-{room_num}-{seg_start.isoformat()}",
                start_date=seg_start,
                end_date=seg_prev + timedelta(days=1),
                summary="Not Available (Stop Sell) - VORWIK",
            )
        )

    ics_body = build_room_ical_feed(
        hotel_name=conn["hotel_name"],
        room_number=room_num,
        events=events,
    )
    return Response(
        content=ics_body,
        media_type="text/calendar; charset=utf-8",
        headers={
            "Content-Disposition": f'inline; filename="vorwik-{room_num.replace(" ", "-")}.ics"',
            "Cache-Control": "no-cache, no-store, max-age=0, must-revalidate",
            "Pragma": "no-cache",
        },
    )


@app.get("/api/v1/channels")
async def list_channel_connections(
    request: Request,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("rooms:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "ota_ical_sync")
    prop = await _resolve_property(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT id, room_number, channel_name, provider_type, label, export_token,
                       import_url, last_synced_at, last_sync_status, last_sync_events,
                       collision_count, last_error, is_active
                FROM res.channel_connections
                WHERE organization_id = :org AND property_id = :pid
                ORDER BY room_number ASC, created_at DESC
                """
            ),
            {"org": ctx.organization_id, "pid": str(prop["id"])},
        )
    ).mappings().all()
    origin = _public_api_origin(request)
    return [_serialize_channel_row(dict(r), origin) for r in rows]


@app.post("/api/v1/channels", status_code=status.HTTP_201_CREATED)
async def create_channel_connection(
    body: CreateChannelConnectionRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "ota_ical_sync")
    prop = await _resolve_property(session, ctx, body.propertyId)
    prop_id = str(prop["id"])

    ch_name = body.channelName.strip().lower()
    if ch_name not in ALLOWED_CHANNELS:
        raise HTTPException(status_code=422, detail=f"Unsupported channelName: {body.channelName}")
    prov_type = body.providerType.strip().lower()
    if prov_type not in ("ical", "channex_api"):
        raise HTTPException(status_code=422, detail="providerType must be 'ical' or 'channex_api'")

    rm = (
        await session.execute(
            text(
                "SELECT room_number FROM prop.rooms WHERE organization_id = :org AND property_id = :pid AND (room_number = :rn OR room_key = :rn) AND is_active = TRUE"
            ),
            {"org": ctx.organization_id, "pid": prop_id, "rn": body.roomNumber.strip()},
        )
    ).first()
    if not rm:
        raise HTTPException(status_code=404, detail=f"Active room '{body.roomNumber}' not found in property")
    real_room = rm[0]

    clean_import = ""
    if body.importUrl.strip():
        try:
            clean_import = validate_ical_import_url(body.importUrl)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

    conn_id = str(uuid4())
    export_token = secrets.token_urlsafe(24)
    lbl = body.label.strip() or f"{CHANNEL_LABELS.get(ch_name, ch_name)} · {real_room}"

    row = (
        await session.execute(
            text(
                """
                INSERT INTO res.channel_connections (
                    id, organization_id, property_id, room_number, channel_name,
                    provider_type, label, export_token, import_url
                )
                VALUES (:id, :org, :pid, :rn, :ch, :pt, :lbl, :tok, :url)
                RETURNING id, room_number, channel_name, provider_type, label, export_token,
                          import_url, last_synced_at, last_sync_status, last_sync_events,
                          collision_count, last_error, is_active
                """
            ),
            {
                "id": conn_id,
                "org": ctx.organization_id,
                "pid": prop_id,
                "rn": real_room,
                "ch": ch_name,
                "pt": prov_type,
                "lbl": lbl,
                "tok": export_token,
                "url": clean_import,
            },
        )
    ).mappings().first()

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="channel.connected",
        entity_ref=real_room,
        metadata={"channelName": ch_name, "providerType": prov_type, "hasImportUrl": bool(clean_import)},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return _serialize_channel_row(dict(row), _public_api_origin(request))


@app.patch("/api/v1/channels/{conn_id}")
async def update_channel_connection(
    conn_id: str,
    body: UpdateChannelConnectionRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    clean_url = None
    if body.importUrl is not None:
        if body.importUrl.strip():
            try:
                clean_url = validate_ical_import_url(body.importUrl)
            except ValueError as exc:
                raise HTTPException(status_code=422, detail=str(exc)) from exc
        else:
            clean_url = ""

    row = (
        await session.execute(
            text(
                """
                UPDATE res.channel_connections
                SET import_url = COALESCE(:url, import_url),
                    label = COALESCE(:lbl, label),
                    is_active = COALESCE(:act, is_active)
                WHERE organization_id = :org AND CAST(id AS text) = :cid
                RETURNING id, room_number, channel_name, provider_type, label, export_token,
                          import_url, last_synced_at, last_sync_status, last_sync_events,
                          collision_count, last_error, is_active
                """
            ),
            {
                "url": clean_url,
                "lbl": body.label.strip() if body.label is not None else None,
                "act": body.isActive,
                "org": ctx.organization_id,
                "cid": conn_id,
            },
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Channel connection not found")
    await session.commit()
    return _serialize_channel_row(dict(row), _public_api_origin(request))


@app.delete("/api/v1/channels/{conn_id}")
async def delete_channel_connection(
    conn_id: str,
    request: Request,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    deleted = (
        await session.execute(
            text(
                "DELETE FROM res.channel_connections WHERE organization_id = :org AND CAST(id AS text) = :cid RETURNING property_id, room_number, channel_name"
            ),
            {"org": ctx.organization_id, "cid": conn_id},
        )
    ).mappings().first()
    if not deleted:
        raise HTTPException(status_code=404, detail="Channel connection not found")

    await session.execute(
        text("DELETE FROM prop.room_blocks WHERE organization_id = :org AND CAST(channel_connection_id AS text) = :cid"),
        {"org": ctx.organization_id, "cid": conn_id},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(deleted["property_id"]),
        action="channel.disconnected",
        entity_ref=deleted["room_number"],
        metadata={"channelName": deleted["channel_name"]},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"deleted": True, "id": conn_id}


async def _fetch_verified_ical(url: str, *, timeout_seconds: float = 10.0) -> str:
    """Fetch external .ics feed while re-validating every HTTP redirect target against SSRF."""
    current = validate_ical_import_url(url)
    headers = {
        "User-Agent": "VORWIK-PMS-iCalSync/2.0 (+https://www.vorwik.com)",
        "Accept": "text/calendar, text/plain, */*",
    }
    async with httpx.AsyncClient(timeout=timeout_seconds, follow_redirects=False) as client:
        for _ in range(5):
            resp = await client.get(current, headers=headers)
            if resp.status_code in (301, 302, 303, 307, 308):
                loc = (resp.headers.get("location") or "").strip()
                if not loc:
                    break
                current = validate_ical_import_url(urljoin(current, loc))
                continue
            resp.raise_for_status()
            if len(resp.content) > 5 * 1024 * 1024:
                raise ValueError("Remote iCal feed exceeds 5 MB safety limit")
            return resp.text
    raise ValueError("Too many redirects while fetching external iCal feed")


async def _execute_channel_ical_sync(
    session: AsyncSession, conn: dict, *, timeout_seconds: float = 10.0
) -> dict:
    """Fetch external .ics feed, replace channel's ICAL room_blocks cleanly, and detect collisions."""
    await ensure_phase5_schema(session)
    conn_id = str(conn["id"])
    org_id = str(conn["organization_id"])
    prop_id = str(conn["property_id"])
    room_num = conn["room_number"]
    import_url = (conn["import_url"] or "").strip()
    ch_label = CHANNEL_LABELS.get(conn["channel_name"], conn["channel_name"])

    if not import_url:
        raise HTTPException(status_code=422, detail="No external importUrl configured on this connection")

    try:
        safe_url = validate_ical_import_url(import_url)
    except ValueError as exc:
        await session.execute(
            text(
                "UPDATE res.channel_connections SET last_synced_at = NOW(), last_sync_status = 'Error', last_error = :err WHERE id = :cid"
            ),
            {"err": str(exc)[:300], "cid": conn_id},
        )
        await session.commit()
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    try:
        ics_text = await _fetch_verified_ical(safe_url, timeout_seconds=timeout_seconds)
        parsed_events = parse_ical_events(ics_text)
    except Exception as exc:
        err_msg = f"iCal fetch/parse failed: {str(exc)[:240]}"
        await session.execute(
            text(
                "UPDATE res.channel_connections SET last_synced_at = NOW(), last_sync_status = 'Error', last_error = :err WHERE id = :cid"
            ),
            {"err": err_msg, "cid": conn_id},
        )
        await session.commit()
        raise HTTPException(status_code=502, detail=err_msg) from exc

    cutoff_day = date.today() - timedelta(days=1)
    future_events = [e for e in parsed_events if e.end_date > cutoff_day]

    # Replace previous blocks owned by this channel_connection_id (removes cancelled external OTA bookings cleanly)
    prev_deleted = (
        await session.execute(
            text("DELETE FROM prop.room_blocks WHERE organization_id = :org AND channel_connection_id = :cid"),
            {"org": org_id, "cid": conn_id},
        )
    ).rowcount or 0

    collisions: list[dict] = []
    imported = 0
    for ev in future_events:
        # Detect collision with existing active VORWIK reservations on the same room
        overlap = (
            await session.execute(
                text(
                    """
                    SELECT code, guest_name, check_in_date, check_out_date
                    FROM res.reservations
                    WHERE organization_id = :org
                      AND property_id = :pid
                      AND room_number = :rn
                      AND booking_status NOT IN ('Cancelled', 'Checked Out', 'No-Show')
                      AND stay_range && daterange(:sd, :ed, '[)')
                    LIMIT 1
                    """
                ),
                {"org": org_id, "pid": prop_id, "rn": room_num, "sd": ev.start_date, "ed": ev.end_date},
            )
        ).mappings().first()
        if overlap:
            collisions.append(
                {
                    "externalUid": ev.uid,
                    "externalDates": f"{ev.start_date.isoformat()} to {ev.end_date.isoformat()}",
                    "vorwikReservationCode": overlap["code"],
                    "vorwikGuest": overlap["guest_name"],
                }
            )
        else:
            other_blk = (
                await session.execute(
                    text(
                        """
                        SELECT block_type, reason
                        FROM prop.room_blocks
                        WHERE organization_id = :org
                          AND property_id = :pid
                          AND room_number = :rn
                          AND is_active = TRUE
                          AND (channel_connection_id IS NULL OR CAST(channel_connection_id AS text) <> :cid)
                          AND block_range && daterange(:sd, :ed, '[)')
                        LIMIT 1
                        """
                    ),
                    {"org": org_id, "pid": prop_id, "rn": room_num, "cid": conn_id, "sd": ev.start_date, "ed": ev.end_date},
                )
            ).mappings().first()
            if other_blk:
                collisions.append(
                    {
                        "externalUid": ev.uid,
                        "externalDates": f"{ev.start_date.isoformat()} to {ev.end_date.isoformat()}",
                        "vorwikReservationCode": f"{other_blk['block_type']}-BLOCK",
                        "vorwikGuest": str(other_blk["reason"] or "Overlaps existing block")[:80],
                    }
                )

        try:
            async with session.begin_nested():
                await session.execute(
                    text(
                        """
                        INSERT INTO prop.room_blocks (
                            organization_id, property_id, room_number, block_type,
                            start_date, end_date, reason, is_active,
                            channel_connection_id, external_uid
                        )
                        VALUES (
                            :org, :pid, :rn, 'ICAL',
                            :sd, :ed, :reason, TRUE,
                            :cid, :uid
                        )
                        """
                    ),
                    {
                        "org": org_id,
                        "pid": prop_id,
                        "rn": room_num,
                        "sd": ev.start_date,
                        "ed": ev.end_date,
                        "reason": f"{ch_label}: {ev.summary}",
                        "cid": conn_id,
                        "uid": ev.uid,
                    },
                )
            imported += 1
        except (IntegrityError, DBAPIError):
            collisions.append(
                {
                    "externalUid": ev.uid,
                    "externalDates": f"{ev.start_date.isoformat()} to {ev.end_date.isoformat()}",
                    "vorwikReservationCode": "BLOCK-OVERLAP",
                    "vorwikGuest": "Overlaps existing OOO or external OTA block",
                }
            )

    sync_status = "Collision" if collisions else "Synced"
    await session.execute(
        text(
            """
            UPDATE res.channel_connections
            SET last_synced_at = NOW(),
                last_sync_status = :st,
                last_sync_events = :cnt,
                collision_count = :cols,
                last_error = ''
            WHERE id = :cid
            """
        ),
        {"st": sync_status, "cnt": imported, "cols": len(collisions), "cid": conn_id},
    )
    if collisions:
        await record_audit_log(
            session,
            organization_id=org_id,
            actor_id=None,
            actor_email="ical-sync@vorwik.com",
            actor_role="System",
            property_id=prop_id,
            action="channel.ical_collision",
            entity_ref=room_num,
            metadata={"channel": conn["channel_name"], "collisions": collisions[:5]},
        )
    return {
        "connectionId": conn_id,
        "roomNumber": room_num,
        "channelLabel": ch_label,
        "status": sync_status,
        "importedEvents": imported,
        "removedPrevious": int(prev_deleted),
        "collisions": collisions,
        "syncedAt": datetime.now(timezone.utc).isoformat(),
    }


async def _sync_stale_property_channels(org_id: str, prop_id: str, max_age_seconds: int = 180) -> None:
    """Just-in-time background-style pull for stale OTA iCal feeds before booking/availability checks."""
    rl = await check_rate_limit(f"ical:jit:{prop_id}", limit=1, window_seconds=max_age_seconds)
    if not rl.allowed:
        return
    try:
        async with AsyncSessionLocal() as s:
            await set_tenant_rls_context(s, org_id)
            stale_rows = (
                await s.execute(
                    text(
                        """
                        SELECT id, organization_id, property_id, room_number, channel_name, import_url
                        FROM res.channel_connections
                        WHERE organization_id = :org AND property_id = :pid
                          AND is_active = TRUE AND provider_type = 'ical' AND import_url <> ''
                          AND (last_synced_at IS NULL OR last_synced_at < NOW() - (:age || ' seconds')::interval)
                        LIMIT 12
                        """
                    ),
                    {"org": org_id, "pid": prop_id, "age": int(max_age_seconds)},
                )
            ).mappings().all()
            for row in stale_rows:
                try:
                    await _execute_channel_ical_sync(s, dict(row), timeout_seconds=4.5)
                    await s.commit()
                except Exception:
                    await s.rollback()
    except Exception:
        pass


@app.post("/api/v1/channels/{conn_id}/sync")
async def sync_channel_connection(
    conn_id: str,
    request: Request,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    """Trigger immediate two-way iCal import sync for a single OTA channel connection."""
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "ota_ical_sync")
    conn = (
        await session.execute(
            text(
                """
                SELECT id, organization_id, property_id, room_number, channel_name, import_url
                FROM res.channel_connections
                WHERE organization_id = :org AND CAST(id AS text) = :cid AND is_active = TRUE
                """
            ),
            {"org": ctx.organization_id, "cid": conn_id},
        )
    ).mappings().first()
    if not conn:
        raise HTTPException(status_code=404, detail="Channel connection not found")

    result = await _execute_channel_ical_sync(session, dict(conn))
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(conn["property_id"]),
        action="channel.ical_synced",
        entity_ref=conn["room_number"],
        metadata={"channel": conn["channel_name"], "importedEvents": result["importedEvents"], "collisions": len(result["collisions"])},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return result


@app.api_route("/api/v1/channels/sync-all", methods=["GET", "POST"])
async def sync_all_channels(
    request: Request,
    x_cron_secret: str | None = Header(default=None, alias="X-Cron-Secret"),
    session: AsyncSession = Depends(get_db_session),
):
    """Vercel Cron (GET Bearer CRON_SECRET) or manual batch iCal sync across active connections."""
    expected_secret = os.getenv("CRON_SECRET", "").strip()
    auth_hdr = request.headers.get("Authorization", "")
    bearer_tok = auth_hdr[7:].strip() if auth_hdr.startswith("Bearer ") else ""
    authorized = bool(
        expected_secret
        and (
            (x_cron_secret and hmac.compare_digest(x_cron_secret, expected_secret))
            or (bearer_tok and hmac.compare_digest(bearer_tok, expected_secret))
        )
    )
    org_filter = None

    if not authorized:
        # Allow authenticated Owner/Manager JWT as fallback
        if bearer_tok:
            from vorvik_shared.security import decode_access_token

            ctx = decode_access_token(bearer_tok)
            if ctx.has_permission("rooms:manage"):
                authorized = True
                org_filter = ctx.organization_id
    if not authorized:
        raise HTTPException(status_code=401, detail="Unauthorized cron/batch sync trigger")

    if org_filter:
        await set_tenant_rls_context(session, org_filter)
        rows = (
            await session.execute(
                text(
                    """
                    SELECT id, organization_id, property_id, room_number, channel_name, import_url
                    FROM res.channel_connections
                    WHERE organization_id = :org AND is_active = TRUE AND import_url <> ''
                    """
                ),
                {"org": org_filter},
            )
        ).mappings().all()
    else:
        rows = (
            await session.execute(
                text(
                    """
                    SELECT id, organization_id, property_id, room_number, channel_name, import_url
                    FROM res.channel_connections
                    WHERE is_active = TRUE AND import_url <> ''
                    LIMIT 100
                    """
                )
            )
        ).mappings().all()

    results = []
    for row in rows:
        try:
            await set_tenant_rls_context(session, str(row["organization_id"]))
            res = await _execute_channel_ical_sync(session, dict(row))
            await session.commit()
            results.append(res)
        except Exception as exc:
            await session.rollback()
            results.append({"connectionId": str(row["id"]), "status": "Error", "error": str(exc)[:200]})
    return {"syncedCount": len(results), "results": results}


class OtaWebhookPayload(BaseModel):
    provider: str = Field(default="channex")
    propertySlug: str
    externalBookingId: str = Field(min_length=2, max_length=120)
    action: str = Field(default="block")  # block | cancel
    roomNumber: str
    checkInDate: date
    checkOutDate: date
    guestName: str = Field(default="OTA Guest")


@app.post("/api/v1/webhooks/ota")
async def ota_channel_webhook(
    request: Request,
    x_vorvik_ota_signature: str | None = Header(default=None, alias="X-Vorvik-OTA-Signature"),
    session: AsyncSession = Depends(get_db_session),
):
    """Channex / Direct OTA API webhook receiver (HMAC-SHA256 verified) for instant API-based blocks."""
    from vorvik_shared.security import resolve_webhook_secret

    raw = await request.body()
    secret = resolve_webhook_secret("OTA_WEBHOOK_SECRET", "vorvik-ota-webhook-dev")
    expected = hmac.new(secret, raw, hashlib.sha256).hexdigest()
    if not x_vorvik_ota_signature or not hmac.compare_digest(x_vorvik_ota_signature, expected):
        raise HTTPException(status_code=401, detail="Invalid OTA webhook signature")

    payload = OtaWebhookPayload.model_validate_json(raw)
    prop = await _load_public_property(session, payload.propertySlug)
    org_id = str(prop["organization_id"])
    prop_id = str(prop["id"])
    await set_tenant_rls_context(session, org_id)

    ext_uid = f"{payload.provider}:{payload.externalBookingId}"
    if payload.action.lower() == "cancel":
        await session.execute(
            text("DELETE FROM prop.room_blocks WHERE organization_id = :org AND property_id = :pid AND external_uid = :uid"),
            {"org": org_id, "pid": prop_id, "uid": ext_uid},
        )
        await session.commit()
        return {"received": True, "action": "cancelled", "externalUid": ext_uid}

    if payload.checkOutDate <= payload.checkInDate:
        raise HTTPException(status_code=422, detail="checkOutDate must be after checkInDate")

    await session.execute(
        text("DELETE FROM prop.room_blocks WHERE organization_id = :org AND property_id = :pid AND external_uid = :uid"),
        {"org": org_id, "pid": prop_id, "uid": ext_uid},
    )
    await session.execute(
        text(
            """
            INSERT INTO prop.room_blocks (
                organization_id, property_id, room_number, block_type,
                start_date, end_date, reason, is_active, external_uid
            )
            VALUES (
                :org, :pid, :rn, 'ICAL',
                :sd, :ed, :reason, TRUE, :uid
            )
            """
        ),
        {
            "org": org_id,
            "pid": prop_id,
            "rn": payload.roomNumber,
            "sd": payload.checkInDate,
            "ed": payload.checkOutDate,
            "reason": f"{payload.provider.upper()} API: {payload.guestName} ({payload.externalBookingId})",
            "uid": ext_uid,
        },
    )
    await session.commit()
    return {"received": True, "action": "blocked", "externalUid": ext_uid, "roomNumber": payload.roomNumber}


# ---------------------------------------------------------------------------
# Phase 7 Sprint C: Pre-Arrival Self Check-In (/checkin/[token]) & Stay Receipt (/stay/[token])
# ---------------------------------------------------------------------------
class PublicPreCheckinSubmit(BaseModel):
    guestIdType: str = Field(default="Passport", min_length=2, max_length=32)
    guestIdNumber: str = Field(min_length=3, max_length=80)
    guestNationality: str = Field(min_length=2, max_length=80)
    guestAddress: str = Field(default="", max_length=300)
    guestEta: str = Field(default="", max_length=32)
    vehiclePlate: str = Field(default="", max_length=40)
    specialRequests: str = Field(default="", max_length=500)
    guestSignature: str = Field(min_length=2, max_length=160)


@app.post("/api/v1/reservations/{code}/checkin-link")
async def generate_reservation_checkin_link(
    code: str,
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Mint or return the unguessable guest Pre-Arrival Check-In & Post-Stay Receipt token."""
    await ensure_phase7_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text(
                """
                SELECT id, code, checkin_token, COALESCE(pre_checkin_completed, FALSE) AS pre_checkin_completed
                FROM res.reservations
                WHERE organization_id = :org AND code = :code
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Reservation not found")

    token = row["checkin_token"]
    if not token:
        token = secrets.token_urlsafe(24)
        await session.execute(
            text("UPDATE res.reservations SET checkin_token = :tok WHERE id = :id"),
            {"tok": token, "id": str(row["id"])},
        )
        await session.commit()

    return {
        "reservationCode": row["code"],
        "checkinToken": token,
        "checkinUrl": f"https://vorwik.com/checkin/{token}",
        "stayUrl": f"https://vorwik.com/stay/{token}",
        "preCheckinCompleted": bool(row["pre_checkin_completed"]),
    }


@app.get("/api/v1/public/checkin/{token}")
async def public_get_pre_checkin(
    token: str,
    session: AsyncSession = Depends(get_db_session),
):
    """Public pre-arrival registration view (never returns already-stored passport numbers)."""
    await ensure_phase7_schema(session)
    row = (
        await session.execute(
            text(
                """
                SELECT r.code, r.guest_name, r.room_type, r.room_number,
                       r.check_in_date, r.check_out_date, r.nights, r.guests_label,
                       r.booking_status, COALESCE(r.pre_checkin_completed, FALSE) AS pre_checkin_completed,
                       COALESCE(r.guest_eta, '') AS guest_eta,
                       COALESCE(r.special_requests, '') AS special_requests,
                       p.name AS property_name, p.city, p.country, p.check_in_time, p.check_out_time,
                       COALESCE(p.map_url, '') AS map_url
                FROM res.reservations r
                JOIN prop.properties p ON p.id = r.property_id
                WHERE r.checkin_token = :tok
                """
            ),
            {"tok": token},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Check-in link is invalid or expired")
    if row["booking_status"] in ("Cancelled", "No-Show"):
        raise HTTPException(status_code=410, detail="This reservation is no longer active")
    return {
        "reservationCode": row["code"],
        "guestName": row["guest_name"],
        "roomType": row["room_type"],
        "checkInDate": row["check_in_date"].isoformat() if row["check_in_date"] else "",
        "checkOutDate": row["check_out_date"].isoformat() if row["check_out_date"] else "",
        "nights": int(row["nights"] or 1),
        "guestsLabel": row["guests_label"] or "2 Adults",
        "bookingStatus": row["booking_status"],
        "preCheckinCompleted": bool(row["pre_checkin_completed"]),
        "guestEta": row["guest_eta"] or "",
        "specialRequests": row["special_requests"] or "",
        "propertyName": row["property_name"],
        "city": row["city"] or "",
        "country": row["country"] or "",
        "checkInTime": row["check_in_time"] or "15:00",
        "checkOutTime": row["check_out_time"] or "11:00",
        "mapUrl": row["map_url"] or "",
    }


@app.post("/api/v1/public/checkin/{token}")
async def public_submit_pre_checkin(
    token: str,
    body: PublicPreCheckinSubmit,
    request: Request,
    session: AsyncSession = Depends(get_db_session),
):
    """Public pre-arrival check-in submission (writes legal ID, nationality, ETA & signature)."""
    await ensure_phase7_schema(session)
    rl = await check_rate_limit(f"rl:precheckin:{_client_ip(request)}", limit=20, window_seconds=60)
    if not rl.allowed:
        raise HTTPException(status_code=429, detail="Too many requests. Please wait a minute.")

    row = (
        await session.execute(
            text(
                """
                SELECT id, organization_id, property_id, code, booking_status
                FROM res.reservations
                WHERE checkin_token = :tok
                """
            ),
            {"tok": token},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Check-in link is invalid or expired")
    if row["booking_status"] in ("Cancelled", "No-Show", "Checked Out"):
        raise HTTPException(status_code=409, detail="Pre-arrival check-in is closed for this reservation")

    org_id = str(row["organization_id"])
    await set_tenant_rls_context(session, org_id)

    await session.execute(
        text(
            """
            UPDATE res.reservations
            SET guest_id_type = :idt,
                guest_id_number = :idn,
                guest_nationality = :nat,
                guest_address = :addr,
                guest_eta = :eta,
                vehicle_plate = :veh,
                special_requests = CASE WHEN :req != '' THEN :req ELSE special_requests END,
                guest_signature = :sig,
                pre_checkin_completed = TRUE,
                pre_checkin_at = NOW()
            WHERE id = :id
            """
        ),
        {
            "idt": body.guestIdType.strip(),
            "idn": body.guestIdNumber.strip(),
            "nat": body.guestNationality.strip(),
            "addr": body.guestAddress.strip(),
            "eta": body.guestEta.strip(),
            "veh": body.vehiclePlate.strip().upper(),
            "req": body.specialRequests.strip(),
            "sig": body.guestSignature.strip(),
            "id": str(row["id"]),
        },
    )
    if body.guestEta.strip():
        try:
            async with session.begin_nested():
                await session.execute(
                    text(
                        """
                        UPDATE ops.front_desk_items
                        SET eta_or_time = :eta
                        WHERE organization_id = :org AND code = :code
                        """
                    ),
                    {"eta": f"ETA {body.guestEta.strip()}", "org": org_id, "code": row["code"]},
                )
        except Exception:
            pass

    await record_audit_log(
        session,
        organization_id=org_id,
        actor_id=None,
        actor_email="guest-self-checkin",
        actor_role="Guest",
        property_id=str(row["property_id"]),
        action="reservation.pre_checkin_completed",
        entity_ref=row["code"],
        metadata={"idType": body.guestIdType.strip(), "nationality": body.guestNationality.strip(), "eta": body.guestEta.strip()},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {
        "status": "completed",
        "reservationCode": row["code"],
        "preCheckinCompleted": True,
        "message": "Pre-arrival check-in completed. Present your ID briefly at reception for 5-second key handover.",
    }


class PublicStayQrRequestCreate(BaseModel):
    requestType: str = Field(pattern="^(stay_extension|early_checkin|late_checkout|room_change|express_checkout)$")
    newCheckOutDate: date | None = None
    requestedTime: str = Field(default="", max_length=10)
    targetRoomType: str = Field(default="", max_length=80)
    notes: str = Field(default="", max_length=500)
    source: str = Field(default="stay_qr", pattern="^(stay_qr|room_qr)$")


class PublicRoomStayVerifyRequest(BaseModel):
    guestLastName: str = Field(min_length=2, max_length=100)


@app.get("/api/v1/public/stay/{token}")
async def public_get_stay_receipt_and_review(
    token: str,
    session: AsyncSession = Depends(get_db_session),
):
    """Public Mews/Cloudbeds Guest Self-Service Stay Portal (Receipt + Live Folio + Extension/Time/Upgrade QR Actions)."""
    await ensure_phase7_schema(session)
    await ensure_phase21_r3_schema(session)
    await ensure_phase22_r3_qr_schema(session)
    row = (
        await session.execute(
            text(
                """
                SELECT r.id, r.organization_id, r.property_id, r.code, r.guest_name, r.room_type, r.room_number,
                       r.check_in_date, r.check_out_date, r.nights, COALESCE(r.nightly_rate, 0) AS nightly_rate,
                       COALESCE(NULLIF(r.total_amount, 0), r.nightly_rate * r.nights + r.tax_amount) AS total_amount,
                       COALESCE(r.paid_amount, 0) AS paid_amount, r.booking_status,
                       COALESCE(r.pre_checkin_completed, FALSE) AS pre_checkin_completed,
                       COALESCE(r.early_checkin_approved, FALSE) AS early_checkin_approved,
                       COALESCE(r.early_checkin_time, '') AS early_checkin_time,
                       COALESCE(r.late_checkout_approved, FALSE) AS late_checkout_approved,
                       COALESCE(r.late_checkout_time, '') AS late_checkout_time,
                       p.slug AS property_slug, p.name AS property_name, p.city, p.country,
                       p.currency_code, p.timezone, p.tax_mode, COALESCE(p.tax_rate_pct, 0) AS tax_rate_pct,
                       COALESCE(p.check_in_time, '15:00') AS check_in_time,
                       COALESCE(p.check_out_time, '11:00') AS check_out_time,
                       COALESCE(p.late_checkout_cutoff_time, '14:00') AS late_checkout_cutoff_time,
                       COALESCE(p.early_checkin_fee_type, 'percent_nightly') AS early_checkin_fee_type,
                       COALESCE(p.early_checkin_fee_value, 50) AS early_checkin_fee_value,
                       COALESCE(p.late_checkout_fee_type, 'percent_nightly') AS late_checkout_fee_type,
                       COALESCE(p.late_checkout_fee_value, 50) AS late_checkout_fee_value,
                       COALESCE(p.google_review_url, '') AS google_review_url,
                       COALESCE(p.map_url, '') AS map_url,
                       COALESCE(p.returning_promo_code, '') AS returning_promo_code
                FROM res.reservations r
                JOIN prop.properties p ON p.id = r.property_id
                WHERE r.checkin_token = :tok
                """
            ),
            {"tok": token},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Stay summary link not found")

    org_id = str(row["organization_id"])
    prop_id = str(row["property_id"])
    await set_tenant_rls_context(session, org_id)

    total_amt = round(float(row["total_amount"] or 0), 2)
    paid_amt = round(float(row["paid_amount"] or 0), 2)
    balance_amt = round(max(0.0, total_amt - paid_amt), 2)
    nightly_rate = round(float(row["nightly_rate"] or 0), 2)

    folio = (
        await session.execute(
            text(
                """
                SELECT id, balance_amount, total_amount
                FROM bil.folios
                WHERE organization_id = :org AND reservation_id = :code
                LIMIT 1
                """
            ),
            {"org": org_id, "code": row["code"]},
        )
    ).mappings().first()
    folio_items = []
    if folio:
        total_amt = round(float(folio["total_amount"] or total_amt), 2)
        balance_amt = round(float(folio["balance_amount"] or 0), 2)
        fi_rows = (
            await session.execute(
                text(
                    """
                    SELECT label, category, amount, charge_date
                    FROM bil.folio_items
                    WHERE organization_id = :org AND folio_id = :fid AND COALESCE(is_voided, FALSE) = FALSE
                    ORDER BY created_at ASC
                    """
                ),
                {"org": org_id, "fid": str(folio["id"])},
            )
        ).mappings().all()
        folio_items = [
            {
                "label": i["label"],
                "category": i.get("category") or "charge",
                "amount": round(float(i["amount"] or 0), 2),
                "chargeDate": i["charge_date"].isoformat() if i.get("charge_date") else None,
            }
            for i in fi_rows
        ]

    rt_rows = (
        await session.execute(
            text(
                """
                SELECT id, name, category, base_rate
                FROM prop.room_types
                WHERE organization_id = :org AND property_id = :pid
                ORDER BY base_rate ASC
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()

    qr_rows = (
        await session.execute(
            text(
                """
                SELECT id, request_type, requested_check_out, delta_nights, requested_time,
                       target_room_type, quoted_amount, currency, guest_notes, status,
                       fee_waived, staff_notes, created_at
                FROM ops.stay_qr_requests
                WHERE organization_id = :org AND reservation_code = :code
                ORDER BY created_at DESC
                LIMIT 20
                """
            ),
            {"org": org_id, "code": row["code"]},
        )
    ).mappings().all()

    now_hhmm = local_hhmm_now(row["timezone"])
    early_q = compute_early_checkin_quote(
        standard_checkin_time=row["check_in_time"],
        fee_type=row["early_checkin_fee_type"],
        fee_value=row["early_checkin_fee_value"],
        nightly_rate=nightly_rate,
        check_in_date=row["check_in_date"],
        arrival_hhmm=now_hhmm,
        tax_rate_pct=row["tax_rate_pct"],
        tax_mode=row["tax_mode"],
    )
    late_q = compute_late_checkout_quote(
        standard_checkout_time=row["check_out_time"],
        cutoff_time=row["late_checkout_cutoff_time"],
        fee_type=row["late_checkout_fee_type"],
        fee_value=row["late_checkout_fee_value"],
        nightly_rate=nightly_rate,
        check_out_date=row["check_out_date"],
        departure_hhmm="15:00",
        tax_rate_pct=row["tax_rate_pct"],
        tax_mode=row["tax_mode"],
    )

    return {
        "reservationCode": row["code"],
        "guestName": row["guest_name"],
        "roomType": row["room_type"],
        "roomNumber": row["room_number"],
        "checkInDate": row["check_in_date"].isoformat() if row["check_in_date"] else "",
        "checkOutDate": row["check_out_date"].isoformat() if row["check_out_date"] else "",
        "nights": int(row["nights"] or 1),
        "nightlyRate": nightly_rate,
        "totalAmount": total_amt,
        "paidAmount": paid_amt,
        "balanceAmount": balance_amt,
        "currencyCode": row["currency_code"] or "USD",
        "taxMode": row["tax_mode"] or "exclusive",
        "taxRatePct": float(row["tax_rate_pct"] or 0),
        "bookingStatus": row["booking_status"],
        "preCheckinCompleted": bool(row["pre_checkin_completed"]),
        "earlyCheckinApproved": bool(row["early_checkin_approved"]),
        "earlyCheckinTime": row["early_checkin_time"] or "",
        "lateCheckoutApproved": bool(row["late_checkout_approved"]),
        "lateCheckoutTime": row["late_checkout_time"] or "",
        "checkInTime": row["check_in_time"] or "15:00",
        "checkOutTime": row["check_out_time"] or "11:00",
        "lateCheckoutCutoffTime": row["late_checkout_cutoff_time"] or "14:00",
        "earlyCheckinQuote": early_q,
        "lateCheckoutQuote": late_q,
        "folioItems": folio_items,
        "roomTypes": [
            {
                "id": str(rt["id"]),
                "name": rt["name"],
                "category": rt.get("category") or "standard_room",
                "baseRate": round(float(rt["base_rate"] or 0), 2),
                "nightlyDiff": round(float(rt["base_rate"] or 0) - nightly_rate, 2),
            }
            for rt in rt_rows
        ],
        "requests": [
            {
                "id": str(q["id"]),
                "requestType": q["request_type"],
                "requestedCheckOut": q["requested_check_out"].isoformat() if q["requested_check_out"] else None,
                "deltaNights": int(q["delta_nights"] or 0),
                "requestedTime": q["requested_time"] or "",
                "targetRoomType": q["target_room_type"] or "",
                "quotedAmount": round(float(q["quoted_amount"] or 0), 2),
                "currency": q["currency"] or (row["currency_code"] or "USD"),
                "guestNotes": q["guest_notes"] or "",
                "status": q["status"],
                "feeWaived": bool(q["fee_waived"]),
                "staffNotes": q["staff_notes"] or "",
                "createdAt": q["created_at"].isoformat() if q["created_at"] else None,
            }
            for q in qr_rows
        ],
        "propertySlug": row["property_slug"],
        "propertyName": row["property_name"],
        "city": row["city"] or "",
        "country": row["country"] or "",
        "googleReviewUrl": row["google_review_url"] or "",
        "mapUrl": row["map_url"] or "",
        "returningPromoCode": row["returning_promo_code"] or "",
        "rebookUrl": f"https://vorwik.com/book/{row['property_slug']}"
        + (f"?promo={row['returning_promo_code']}" if row["returning_promo_code"] else ""),
    }


@app.get("/api/v1/public/stay/{token}/quote-extension")
async def public_quote_stay_extension(
    token: str,
    new_check_out: date = Query(...),
    session: AsyncSession = Depends(get_db_session),
):
    """Live availability & pricing quote for a guest scanning QR to extend their stay."""
    await ensure_phase16_r1_schema(session)
    row = (
        await session.execute(
            text(
                """
                SELECT r.id, r.organization_id, r.property_id, r.code, r.room_number,
                       r.check_in_date, r.check_out_date, r.nights, COALESCE(r.nightly_rate, 0) AS nightly_rate,
                       COALESCE(r.total_amount, 0) AS total_amount, r.booking_status,
                       p.currency_code, p.tax_mode, COALESCE(p.tax_rate_pct, 0) AS tax_rate_pct
                FROM res.reservations r
                JOIN prop.properties p ON p.id = r.property_id
                WHERE r.checkin_token = :tok
                LIMIT 1
                """
            ),
            {"tok": token},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Stay link not found")
    if row["booking_status"] in ("Cancelled", "No-Show", "Checked Out"):
        raise HTTPException(status_code=409, detail="Extensions are closed for completed stays.")

    ci: date = row["check_in_date"]
    old_co: date = row["check_out_date"]
    if new_check_out <= ci:
        raise HTTPException(status_code=422, detail="New check-out date must be after check-in date.")

    await set_tenant_rls_context(session, str(row["organization_id"]))
    available = True
    conflict_reason = ""
    if new_check_out > old_co and row["room_number"]:
        try:
            await validate_unit_and_hierarchy_availability(
                session,
                str(row["property_id"]),
                row["room_number"],
                ci,
                new_check_out,
                exclude_reservation_id=str(row["id"]),
            )
        except HTTPException as exc:
            available = False
            conflict_reason = str(exc.detail)

    old_nights = int(row["nights"] or (old_co - ci).days or 1)
    new_nights = (new_check_out - ci).days
    fin = compute_extension_financials(
        old_nights=old_nights,
        new_nights=new_nights,
        effective_rate=float(row["nightly_rate"] or 0),
        tax_rate_pct=float(row["tax_rate_pct"] or 0),
        tax_mode=row["tax_mode"] or "exclusive",
    )
    return {
        "available": available,
        "conflictReason": conflict_reason,
        "oldCheckOutDate": old_co.isoformat(),
        "newCheckOutDate": new_check_out.isoformat(),
        "oldNights": old_nights,
        "newNights": new_nights,
        "deltaNights": fin["deltaNights"],
        "nightlyRate": float(row["nightly_rate"] or 0),
        "roomNetDelta": fin["roomNetDelta"],
        "roomTaxDelta": fin["roomTaxDelta"],
        "roomGrossDelta": fin["roomGrossDelta"],
        "newProjectedTotal": round(float(row["total_amount"] or 0) + fin["roomGrossDelta"], 2),
        "currencyCode": row["currency_code"] or "USD",
    }


@app.post("/api/v1/public/stay/{token}/request", status_code=status.HTTP_201_CREATED)
async def public_submit_stay_qr_request(
    token: str,
    body: PublicStayQrRequestCreate,
    request: Request,
    session: AsyncSession = Depends(get_db_session),
):
    """Submit a guest self-service Stay Extension, Early C/I, Late C/O, Room Upgrade, or Express C/O request."""
    await ensure_phase16_r1_schema(session)
    await ensure_phase21_r3_schema(session)
    await ensure_phase22_r3_qr_schema(session)

    rl = await check_rate_limit(f"rl:stayqr:{_client_ip(request)}", limit=25, window_seconds=60)
    if not rl.allowed:
        raise HTTPException(status_code=429, detail="Too many requests. Please wait a minute.")

    row = (
        await session.execute(
            text(
                """
                SELECT r.id, r.organization_id, r.property_id, r.code, r.guest_name, r.room_number,
                       r.check_in_date, r.check_out_date, r.nights, COALESCE(r.nightly_rate, 0) AS nightly_rate,
                       r.booking_status,
                       p.currency_code, p.tax_mode, COALESCE(p.tax_rate_pct, 0) AS tax_rate_pct,
                       COALESCE(p.check_in_time, '15:00') AS check_in_time,
                       COALESCE(p.check_out_time, '11:00') AS check_out_time,
                       COALESCE(p.late_checkout_cutoff_time, '14:00') AS late_checkout_cutoff_time,
                       COALESCE(p.early_checkin_fee_type, 'percent_nightly') AS early_checkin_fee_type,
                       COALESCE(p.early_checkin_fee_value, 50) AS early_checkin_fee_value,
                       COALESCE(p.late_checkout_fee_type, 'percent_nightly') AS late_checkout_fee_type,
                       COALESCE(p.late_checkout_fee_value, 50) AS late_checkout_fee_value
                FROM res.reservations r
                JOIN prop.properties p ON p.id = r.property_id
                WHERE r.checkin_token = :tok
                LIMIT 1
                """
            ),
            {"tok": token},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Stay link not found")
    if row["booking_status"] in ("Cancelled", "No-Show", "Checked Out"):
        raise HTTPException(status_code=409, detail="Self-service changes are closed for this reservation.")

    org_id = str(row["organization_id"])
    prop_id = str(row["property_id"])
    await set_tenant_rls_context(session, org_id)

    curr = row["currency_code"] or "USD"
    tax_mode = row["tax_mode"] or "exclusive"
    tax_pct = float(row["tax_rate_pct"] or 0)
    nightly = float(row["nightly_rate"] or 0)
    delta_nights = 0
    quoted_amt = 0.0
    req_time = body.requestedTime.strip()[:10]
    req_co = body.newCheckOutDate
    target_rt = body.targetRoomType.strip()

    if body.requestType == "stay_extension":
        if not req_co:
            raise HTTPException(status_code=422, detail="Select a new check-out date to extend stay.")
        ci: date = row["check_in_date"]
        old_co: date = row["check_out_date"]
        if req_co <= ci or req_co == old_co:
            raise HTTPException(status_code=422, detail="Choose a different check-out date after check-in.")
        if req_co > old_co and row["room_number"]:
            await validate_unit_and_hierarchy_availability(
                session,
                prop_id,
                row["room_number"],
                ci,
                req_co,
                exclude_reservation_id=str(row["id"]),
            )
        old_n = int(row["nights"] or (old_co - ci).days or 1)
        new_n = (req_co - ci).days
        fin = compute_extension_financials(
            old_nights=old_n,
            new_nights=new_n,
            effective_rate=nightly,
            tax_rate_pct=tax_pct,
            tax_mode=tax_mode,
        )
        delta_nights = fin["deltaNights"]
        quoted_amt = fin["netTotalDelta"]
    elif body.requestType == "early_checkin":
        req_time = req_time or "11:00"
        q = compute_early_checkin_quote(
            standard_checkin_time=row["check_in_time"],
            fee_type=row["early_checkin_fee_type"],
            fee_value=row["early_checkin_fee_value"],
            nightly_rate=nightly,
            check_in_date=row["check_in_date"],
            arrival_hhmm=req_time,
            tax_rate_pct=tax_pct,
            tax_mode=tax_mode,
        )
        quoted_amt = q["suggestedGrossAmount"]
    elif body.requestType == "late_checkout":
        req_time = req_time or "15:00"
        q = compute_late_checkout_quote(
            standard_checkout_time=row["check_out_time"],
            cutoff_time=row["late_checkout_cutoff_time"],
            fee_type=row["late_checkout_fee_type"],
            fee_value=row["late_checkout_fee_value"],
            nightly_rate=nightly,
            check_out_date=row["check_out_date"],
            departure_hhmm=req_time,
            tax_rate_pct=tax_pct,
            tax_mode=tax_mode,
        )
        quoted_amt = q["suggestedGrossAmount"]
    elif body.requestType == "room_change":
        if not target_rt:
            raise HTTPException(status_code=422, detail="Select target room category for upgrade / move.")
        rt_row = (
            await session.execute(
                text(
                    "SELECT base_rate FROM prop.room_types WHERE organization_id = :org AND property_id = :pid AND name = :nm LIMIT 1"
                ),
                {"org": org_id, "pid": prop_id, "nm": target_rt},
            )
        ).mappings().first()
        tgt_rate = float(rt_row["base_rate"] or nightly) if rt_row else nightly
        mv = compute_room_move_financials(
            old_nightly_rate=nightly,
            target_room_rate=tgt_rate,
            check_in_date=row["check_in_date"],
            check_out_date=row["check_out_date"],
            strategy="use_target_rate",
            tax_rate_pct=tax_pct,
            tax_mode=tax_mode,
        )
        quoted_amt = mv["grossDelta"]
    elif body.requestType == "express_checkout":
        if row["booking_status"] != "Checked In":
            raise HTTPException(status_code=409, detail="Express check-out is only available while checked in.")

    req_id = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO ops.stay_qr_requests (
                id, organization_id, property_id, reservation_code, guest_name, room_number,
                source, request_type, requested_check_out, delta_nights, requested_time,
                target_room_type, quoted_amount, currency, guest_notes, status
            )
            VALUES (
                :id, :org, :pid, :rcode, :gn, :rm,
                :src, :rtype, :rco, :dn, :rtm,
                :trt, :qamt, :cur, :notes, 'pending'
            )
            """
        ),
        {
            "id": req_id,
            "org": org_id,
            "pid": prop_id,
            "rcode": row["code"],
            "gn": row["guest_name"],
            "rm": row["room_number"] or "",
            "src": body.source,
            "rtype": body.requestType,
            "rco": req_co,
            "dn": delta_nights,
            "rtm": req_time,
            "trt": target_rt,
            "qamt": to_money(quoted_amt),
            "cur": curr,
            "notes": body.notes.strip(),
        },
    )

    await record_stay_event(
        session,
        org_id=org_id,
        prop_id=prop_id,
        reservation_code=row["code"],
        event_type="guest_qr_requested",
        room_number=row["room_number"] or "",
        new_co_date=req_co,
        fee_amount=quoted_amt,
        actor_email="guest-qr-portal",
        actor_name=row["guest_name"],
        actor_role="Guest",
        notes=f"Guest QR {body.requestType.replace('_', ' ')} submitted ({curr} {quoted_amt:.2f})",
    )
    await record_audit_log(
        session,
        organization_id=org_id,
        actor_id=None,
        actor_email="guest-qr-portal",
        actor_role="Guest",
        property_id=prop_id,
        action=f"guest.qr_{body.requestType}_requested",
        entity_ref=row["code"],
        metadata={"requestId": req_id, "quotedAmount": quoted_amt, "source": body.source},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {
        "id": req_id,
        "requestType": body.requestType,
        "status": "pending",
        "quotedAmount": quoted_amt,
        "currency": curr,
        "message": "Request sent to Front Desk! You will see live approval updates here.",
    }


@app.post("/api/v1/public/stay/room/{slug}/{room_number}/verify")
async def public_verify_room_stay_qr(
    slug: str,
    room_number: str,
    body: PublicRoomStayVerifyRequest,
    request: Request,
    session: AsyncSession = Depends(get_db_session),
):
    """Verify in-room QR guest by last name and return their personal Stay Pass portal token."""
    await ensure_phase7_schema(session)
    rl = await check_rate_limit(f"rl:roomstay:{_client_ip(request)}", limit=20, window_seconds=60)
    if not rl.allowed:
        raise HTTPException(status_code=429, detail="Too many verification attempts. Please wait a minute.")

    prop = (
        await session.execute(
            text("SELECT id, organization_id FROM prop.properties WHERE slug = :slug LIMIT 1"),
            {"slug": slug},
        )
    ).mappings().first()
    if not prop:
        raise HTTPException(status_code=404, detail="Property not found")

    org_id = str(prop["organization_id"])
    prop_id = str(prop["id"])
    await set_tenant_rls_context(session, org_id)

    norm_rm = room_number.strip().lower()
    active_stay = (
        await session.execute(
            text(
                """
                SELECT id, code, guest_name, room_number, check_out_date, checkin_token
                FROM res.reservations
                WHERE organization_id = :org AND property_id = :pid
                  AND booking_status = 'Checked In'
                  AND (LOWER(room_number) = :rm OR LOWER(REPLACE(room_number, ' ', '')) = LOWER(REPLACE(:rm, ' ', '')))
                ORDER BY checked_in_at DESC NULLS LAST, created_at DESC
                LIMIT 1
                """
            ),
            {"org": org_id, "pid": prop_id, "rm": norm_rm},
        )
    ).mappings().first()
    if not active_stay:
        raise HTTPException(status_code=403, detail="No active checked-in stay found in this room.")

    entered_last = body.guestLastName.strip().lower()
    guest_tokens = [t.lower() for t in (active_stay["guest_name"] or "").replace(",", " ").split() if t]
    if not guest_tokens or (entered_last not in guest_tokens and entered_last not in (active_stay["guest_name"] or "").lower()):
        raise HTTPException(status_code=403, detail="Last name does not match the registered guest in this room.")

    tok = active_stay["checkin_token"]
    if not tok:
        tok = secrets.token_urlsafe(24)
        await session.execute(
            text("UPDATE res.reservations SET checkin_token = :tok WHERE id = :id"),
            {"tok": tok, "id": str(active_stay["id"])},
        )
        await session.commit()

    return {
        "stayToken": tok,
        "reservationCode": active_stay["code"],
        "guestName": active_stay["guest_name"],
        "roomNumber": active_stay["room_number"],
        "checkOutDate": active_stay["check_out_date"].isoformat() if active_stay["check_out_date"] else "",
    }
