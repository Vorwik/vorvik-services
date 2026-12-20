from __future__ import annotations

import importlib.util
import json
import re
import secrets
import sys
from contextlib import asynccontextmanager
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from uuid import UUID, uuid4

from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.cache import cache_delete, cache_delete_prefix, cache_get_json, cache_set_json
from vorvik_shared.database import AsyncSessionLocal, get_db_session, set_tenant_rls_context
from vorvik_shared.domain import write_outbox_event
from vorvik_shared.dormitory_locks import (
    VALID_OPERATIONAL_STATUSES,
    apply_parent_hall_operational_restriction,
    derive_effective_operational_status,
    operational_status_to_flags,
    record_room_status_change,
    validate_room_status_transition,
)
from vorvik_shared.entitlements import require_feature, require_quota
from vorvik_shared.observability import setup_observability
from vorvik_shared.phase7_schema import ensure_phase7_schema
from vorvik_shared.phase12a_schema import ensure_phase12a_schema
from vorvik_shared.phase16_r1_schema import ensure_phase16_r1_schema
from vorvik_shared.phase21_r3_schema import ensure_phase21_r3_schema
from vorvik_shared.phase23_b4_schema import ensure_phase23_b4_schema
from vorvik_shared.phase27_b8_schema import ensure_phase27_b8_schema
from vorvik_shared.phase17_r2_schema import ensure_phase17_r2_schema
from vorvik_shared.cancellation import CancellationPolicySpec, evaluate_cancellation_policy, parse_policy_tiers
from vorvik_shared.pricing import PackageRule, PromoRule, RatePlanRule, calculate_stay_quote
from vorvik_shared.security import TenantContext, require_auth, require_permission

DEFAULT_ORG_ID = "11111111-1111-1111-1111-111111111111"
ALDER_PROP_ID = "22222222-2222-2222-2222-222222222221"

CURRENCY_LABELS = {
    "USD": "USD ($)",
    "EUR": "EUR (€)",
    "GBP": "GBP (£)",
    "CHF": "CHF (Fr)",
    "LKR": "LKR (Rs)",
    "INR": "INR (₹)",
    "AED": "AED (د.إ)",
    "AUD": "AUD (A$)",
    "CAD": "CAD (C$)",
    "SGD": "SGD (S$)",
}


def _slugify(name: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", name.strip().lower()).strip("-")
    return slug[:48] or "property"


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    return forwarded or (request.client.host if request.client else "unknown")


async def init_property_schema() -> None:
    async with AsyncSessionLocal() as session:
        for ddl in [
            """
            CREATE TABLE IF NOT EXISTS prop.properties (
                id                   UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                organization_id      UUID NOT NULL,
                slug                 VARCHAR(64) NOT NULL,
                name                 VARCHAR(160) NOT NULL,
                legal_name           VARCHAR(200) NOT NULL DEFAULT '',
                tax_id               VARCHAR(64) NOT NULL DEFAULT '',
                address              TEXT NOT NULL DEFAULT '',
                rooms_count          INT NOT NULL DEFAULT 0,
                city                 VARCHAR(120) NOT NULL,
                country              VARCHAR(80) NOT NULL DEFAULT '',
                timezone             VARCHAR(64) NOT NULL DEFAULT 'UTC',
                check_in_time        VARCHAR(10) NOT NULL DEFAULT '15:00',
                check_out_time       VARCHAR(10) NOT NULL DEFAULT '11:00',
                currency             VARCHAR(20) NOT NULL DEFAULT 'USD ($)',
                currency_code        VARCHAR(8) NOT NULL DEFAULT 'USD',
                tax_mode             VARCHAR(16) NOT NULL DEFAULT 'exclusive',
                vat_rate             VARCHAR(10) NOT NULL DEFAULT '0.0',
                tax_rate_pct         NUMERIC(5,2) NOT NULL DEFAULT 0.00,
                service_charge_pct   NUMERIC(5,2) NOT NULL DEFAULT 0.00,
                city_tax             VARCHAR(10) NOT NULL DEFAULT '0.00',
                business_date        DATE NOT NULL DEFAULT CURRENT_DATE,
                channel_sync         BOOLEAN NOT NULL DEFAULT FALSE,
                auto_assign_hk       BOOLEAN NOT NULL DEFAULT TRUE,
                booking_enabled      BOOLEAN NOT NULL DEFAULT TRUE,
                onboarding_completed BOOLEAN NOT NULL DEFAULT FALSE,
                ota_commission_pct   NUMERIC(5,2) NOT NULL DEFAULT 18.00,
                owner_phone          VARCHAR(40) NOT NULL DEFAULT '',
                google_review_url    TEXT NOT NULL DEFAULT '',
                map_url              TEXT NOT NULL DEFAULT '',
                returning_promo_code VARCHAR(40) NOT NULL DEFAULT '',
                created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE (organization_id, slug)
            )
            """,
            """
            ALTER TABLE prop.properties
                ADD COLUMN IF NOT EXISTS legal_name VARCHAR(200) NOT NULL DEFAULT '',
                ADD COLUMN IF NOT EXISTS tax_id VARCHAR(64) NOT NULL DEFAULT '',
                ADD COLUMN IF NOT EXISTS address TEXT NOT NULL DEFAULT '',
                ADD COLUMN IF NOT EXISTS country VARCHAR(80) NOT NULL DEFAULT '',
                ADD COLUMN IF NOT EXISTS currency_code VARCHAR(8) NOT NULL DEFAULT 'USD',
                ADD COLUMN IF NOT EXISTS tax_mode VARCHAR(16) NOT NULL DEFAULT 'exclusive',
                ADD COLUMN IF NOT EXISTS tax_rate_pct NUMERIC(5,2) NOT NULL DEFAULT 0.00,
                ADD COLUMN IF NOT EXISTS service_charge_pct NUMERIC(5,2) NOT NULL DEFAULT 0.00,
                ADD COLUMN IF NOT EXISTS business_date DATE NOT NULL DEFAULT CURRENT_DATE,
                ADD COLUMN IF NOT EXISTS booking_enabled BOOLEAN NOT NULL DEFAULT TRUE,
                ADD COLUMN IF NOT EXISTS onboarding_completed BOOLEAN NOT NULL DEFAULT FALSE,
                ADD COLUMN IF NOT EXISTS ota_commission_pct NUMERIC(5,2) NOT NULL DEFAULT 18.00,
                ADD COLUMN IF NOT EXISTS owner_phone VARCHAR(40) NOT NULL DEFAULT '',
                ADD COLUMN IF NOT EXISTS google_review_url TEXT NOT NULL DEFAULT '',
                ADD COLUMN IF NOT EXISTS map_url TEXT NOT NULL DEFAULT '',
                ADD COLUMN IF NOT EXISTS returning_promo_code VARCHAR(40) NOT NULL DEFAULT '',
                ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            """,
            """
            CREATE TABLE IF NOT EXISTS prop.room_types (
                id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                organization_id UUID NOT NULL,
                property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
                code            VARCHAR(32) NOT NULL,
                name            VARCHAR(120) NOT NULL,
                description     TEXT NOT NULL DEFAULT '',
                base_rate       NUMERIC(12,2) NOT NULL DEFAULT 100.00,
                max_adults      INT NOT NULL DEFAULT 2,
                max_children    INT NOT NULL DEFAULT 1,
                bed_config      VARCHAR(120) NOT NULL DEFAULT 'Queen Bed',
                size_sqm        INT NOT NULL DEFAULT 26,
                amenities       JSONB NOT NULL DEFAULT '[]'::jsonb,
                is_active       BOOLEAN NOT NULL DEFAULT TRUE,
                created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE (property_id, code)
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS prop.rooms (
                id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                organization_id     UUID NOT NULL,
                property_id         UUID NOT NULL REFERENCES prop.properties(id),
                room_type_id        UUID REFERENCES prop.room_types(id) ON DELETE SET NULL,
                room_key            VARCHAR(16) NOT NULL,
                room_number         VARCHAR(32) NOT NULL,
                room_type           VARCHAR(80) NOT NULL,
                floor               INT NOT NULL,
                details             VARCHAR(255) NOT NULL,
                occupancy           VARCHAR(32) NOT NULL,
                housekeeping        VARCHAR(32) NOT NULL,
                occupant_or_note    VARCHAR(160) NOT NULL DEFAULT '',
                current_reservation JSONB,
                base_rate_override  NUMERIC(12,2),
                is_active           BOOLEAN NOT NULL DEFAULT TRUE,
                created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE (property_id, room_number)
            )
            """,
            """
            ALTER TABLE prop.rooms
                ADD COLUMN IF NOT EXISTS room_type_id UUID REFERENCES prop.room_types(id) ON DELETE SET NULL,
                ADD COLUMN IF NOT EXISTS base_rate_override NUMERIC(12,2),
                ADD COLUMN IF NOT EXISTS is_active BOOLEAN NOT NULL DEFAULT TRUE,
                ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            """,
            """
            CREATE TABLE IF NOT EXISTS prop.room_status_history (
                id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                organization_id UUID NOT NULL,
                room_id         UUID NOT NULL REFERENCES prop.rooms(id),
                actor_id        UUID,
                previous_state  VARCHAR(64) NOT NULL,
                new_state       VARCHAR(64) NOT NULL,
                changed_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS prop.rate_plans (
                id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                organization_id UUID NOT NULL,
                property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
                room_type_id    UUID REFERENCES prop.room_types(id) ON DELETE CASCADE,
                name            VARCHAR(120) NOT NULL,
                start_date      DATE NOT NULL,
                end_date        DATE NOT NULL,
                days_of_week    JSONB NOT NULL DEFAULT '[0,1,2,3,4,5,6]'::jsonb,
                modifier_type   VARCHAR(16) NOT NULL DEFAULT 'fixed',
                modifier_value  NUMERIC(12,2) NOT NULL,
                min_nights      INT NOT NULL DEFAULT 1,
                priority        INT NOT NULL DEFAULT 10,
                is_active       BOOLEAN NOT NULL DEFAULT TRUE,
                created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS prop.promo_codes (
                id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                organization_id UUID NOT NULL,
                property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
                code            VARCHAR(40) NOT NULL,
                description     VARCHAR(200) NOT NULL DEFAULT '',
                discount_type   VARCHAR(16) NOT NULL DEFAULT 'percent',
                discount_value  NUMERIC(12,2) NOT NULL,
                valid_from      DATE,
                valid_to        DATE,
                max_uses        INT,
                current_uses    INT NOT NULL DEFAULT 0,
                is_active       BOOLEAN NOT NULL DEFAULT TRUE,
                created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE (property_id, code)
            )
            """,
        ]:
            await session.execute(text(ddl))

        # Backfill Alder House sandbox properties & room types idempotently
        await session.execute(
            text(
                """
                UPDATE prop.properties
                SET onboarding_completed = TRUE,
                    currency_code = 'CHF',
                    tax_rate_pct = 3.80,
                    country = CASE WHEN country = '' THEN 'Switzerland' ELSE country END,
                    legal_name = CASE WHEN legal_name = '' THEN name || ' Hospitality AG' ELSE legal_name END
                WHERE organization_id = :org
                """
            ),
            {"org": DEFAULT_ORG_ID},
        )
        await session.execute(
            text(
                """
                INSERT INTO prop.room_types (
                    organization_id, property_id, code, name, base_rate,
                    max_adults, max_children, bed_config, size_sqm, amenities
                )
                SELECT DISTINCT
                    r.organization_id,
                    r.property_id,
                    UPPER(REGEXP_REPLACE(LEFT(r.room_type, 16), '[^A-Za-z0-9]+', '_', 'g')),
                    r.room_type,
                    CASE
                        WHEN r.room_type ILIKE '%Suite%' THEN 420.00
                        WHEN r.room_type ILIKE '%Deluxe%' THEN 280.00
                        WHEN r.room_type ILIKE '%Superior%' THEN 220.00
                        ELSE 165.00
                    END,
                    CASE WHEN r.room_type ILIKE '%Suite%' THEN 4 ELSE 2 END,
                    CASE WHEN r.room_type ILIKE '%Suite%' THEN 2 ELSE 1 END,
                    CASE
                        WHEN r.room_type ILIKE '%Twin%' THEN '2 Twin Beds'
                        WHEN r.room_type ILIKE '%King%' OR r.room_type ILIKE '%Suite%' THEN 'King Bed'
                        ELSE 'Queen Bed'
                    END,
                    CASE
                        WHEN r.room_type ILIKE '%Suite%' THEN 54
                        WHEN r.room_type ILIKE '%Deluxe%' THEN 34
                        WHEN r.room_type ILIKE '%Superior%' THEN 30
                        ELSE 26
                    END,
                    '["High-Speed Wi-Fi","Air Conditioning","Smart TV","In-Room Safe"]'::jsonb
                FROM prop.rooms r
                ON CONFLICT (property_id, code) DO NOTHING
                """
            )
        )
        await session.execute(
            text(
                """
                UPDATE prop.rooms r
                SET room_type_id = rt.id
                FROM prop.room_types rt
                WHERE r.property_id = rt.property_id
                  AND r.room_type = rt.name
                  AND r.room_type_id IS NULL
                """
            )
        )
        await ensure_phase12a_schema(session)
        await ensure_phase16_r1_schema(session)
        await session.commit()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    try:
        await init_property_schema()
    except Exception:
        pass
    yield


app = FastAPI(title="VORWIK Property, Rooms & Rates Service", version="2.0.0", lifespan=lifespan)
setup_observability(app, "property-service")

_rc_spec = importlib.util.spec_from_file_location(
    "vorvik_prop_revenue_controls", Path(__file__).resolve().parent / "revenue_controls.py"
)
assert _rc_spec is not None and _rc_spec.loader is not None
_rc_mod = importlib.util.module_from_spec(_rc_spec)
sys.modules["vorvik_prop_revenue_controls"] = _rc_mod
_rc_spec.loader.exec_module(_rc_mod)
app.include_router(_rc_mod.router)

_r1_spec = importlib.util.spec_from_file_location(
    "vorvik_prop_r1_accommodations", Path(__file__).resolve().parent / "r1_accommodations.py"
)
assert _r1_spec is not None and _r1_spec.loader is not None
_r1_mod = importlib.util.module_from_spec(_r1_spec)
sys.modules["vorvik_prop_r1_accommodations"] = _r1_mod
_r1_spec.loader.exec_module(_r1_mod)
app.include_router(_r1_mod.router)

_prop_schema_ready = False


@app.middleware("http")
async def _ensure_prop_schema_once(request: Request, call_next):
    global _prop_schema_ready
    if not _prop_schema_ready and request.url.path != "/health":
        try:
            await init_property_schema()
            _prop_schema_ready = True
        except Exception:
            pass
    return await call_next(request)


async def _resolve_property_id(
    session: AsyncSession,
    ctx: TenantContext,
    requested_property_id: str | None = None,
) -> str:
    """Resolve and authorize the target property UUID for this organization."""
    candidate = requested_property_id or ctx.active_property_id
    if candidate:
        row = (
            await session.execute(
                text(
                    """
                    SELECT id FROM prop.properties
                    WHERE organization_id = :org AND (CAST(id AS text) = :cand OR slug = :cand)
                    """
                ),
                {"org": ctx.organization_id, "cand": candidate},
            )
        ).first()
        if not row:
            raise HTTPException(status_code=404, detail="Property not found in organization")
        prop_id = str(row[0])
        ctx.assert_tenant_scope(ctx.organization_id, prop_id)
        return prop_id

    row = (
        await session.execute(
            text(
                """
                SELECT id FROM prop.properties
                WHERE organization_id = :org
                ORDER BY created_at ASC, rooms_count DESC
                LIMIT 1
                """
            ),
            {"org": ctx.organization_id},
        )
    ).first()
    if not row:
        raise HTTPException(status_code=404, detail="No properties configured for this organization")
    prop_id = str(row[0])
    ctx.assert_tenant_scope(ctx.organization_id, prop_id)
    return prop_id


async def _sync_rooms_count(session: AsyncSession, property_id: str) -> int:
    cnt = (
        await session.execute(
            text("SELECT COUNT(*) FROM prop.rooms WHERE property_id = :pid AND is_active = TRUE"),
            {"pid": property_id},
        )
    ).scalar() or 0
    await session.execute(
        text("UPDATE prop.properties SET rooms_count = :cnt WHERE id = :pid"),
        {"cnt": cnt, "pid": property_id},
    )
    return int(cnt)


class CreatePropertyRequest(BaseModel):
    name: str = Field(min_length=2, max_length=160)
    legalName: str = Field(default="", max_length=200)
    taxId: str = Field(default="", max_length=64)
    address: str = Field(default="", max_length=300)
    city: str = Field(min_length=2, max_length=120)
    country: str = Field(default="", max_length=80)
    timezone: str = Field(default="UTC", max_length=64)
    currencyCode: str = Field(default="USD", min_length=3, max_length=8)
    taxMode: str = Field(default="exclusive")
    taxRatePct: Decimal = Field(default=Decimal("10.00"), ge=Decimal("0"), le=Decimal("50"))
    serviceChargePct: Decimal = Field(default=Decimal("0.00"), ge=Decimal("0"), le=Decimal("30"))
    checkInTime: str = Field(default="15:00", max_length=10)
    checkOutTime: str = Field(default="11:00", max_length=10)


class UpdateSettingsRequest(BaseModel):
    name: str | None = None
    legalName: str | None = None
    taxId: str | None = None
    address: str | None = None
    city: str | None = None
    country: str | None = None
    timezone: str | None = None
    checkInTime: str
    checkOutTime: str
    currency: str
    currencyCode: str | None = None
    taxMode: str | None = None
    vatRate: str
    taxRatePct: Decimal | None = None
    serviceChargePct: Decimal | None = None
    cityTax: str = "0.00"
    channelSync: bool = False
    autoAssignHk: bool = True
    bookingEnabled: bool | None = None
    onboardingCompleted: bool | None = None
    otaCommissionPct: Decimal | None = Field(default=None, ge=Decimal("0"), le=Decimal("45"))
    ownerPhone: str | None = Field(default=None, max_length=40)
    googleReviewUrl: str | None = Field(default=None, max_length=500)
    mapUrl: str | None = Field(default=None, max_length=500)
    returningPromoCode: str | None = Field(default=None, max_length=40)
    earlyCheckinFeeType: str | None = Field(default=None, pattern="^(percent_nightly|flat|none)$")
    earlyCheckinFeeValue: Decimal | None = Field(default=None, ge=Decimal("0"))
    lateCheckoutFeeType: str | None = Field(default=None, pattern="^(percent_nightly|flat|none)$")
    lateCheckoutFeeValue: Decimal | None = Field(default=None, ge=Decimal("0"))
    lateCheckoutCutoffTime: str | None = Field(default=None, max_length=10)


class RoomTypeCreateRequest(BaseModel):
    propertyId: str | None = None
    code: str = Field(min_length=1, max_length=32)
    name: str = Field(min_length=2, max_length=120)
    category: str = Field(default="standard_room", max_length=24)
    description: str = Field(default="", max_length=1000)
    baseRate: Decimal = Field(ge=Decimal("0"))
    minRateFloor: Decimal = Field(default=Decimal("0.00"), ge=Decimal("0"))
    maxRateCeiling: Decimal = Field(default=Decimal("100000.00"), ge=Decimal("1"))
    maxAdults: int = Field(default=2, ge=1, le=50)
    maxChildren: int = Field(default=1, ge=0, le=50)
    baseOccupancy: int = Field(default=2, ge=1, le=50)
    extraAdultRate: Decimal = Field(default=Decimal("0.00"), ge=Decimal("0"))
    extraChildRate: Decimal = Field(default=Decimal("0.00"), ge=Decimal("0"))
    bedroomCount: int = Field(default=1, ge=1, le=30)
    bedConfig: str = Field(default="Queen Bed", max_length=120)
    sizeSqm: int = Field(default=26, ge=2, le=2000)
    amenities: list[str] = Field(default_factory=list)
    facilityIds: list[str] | None = None


class RoomTypeUpdateRequest(BaseModel):
    name: str | None = None
    category: str | None = None
    description: str | None = None
    baseRate: Decimal | None = Field(default=None, ge=Decimal("0"))
    minRateFloor: Decimal | None = Field(default=None, ge=Decimal("0"))
    maxRateCeiling: Decimal | None = Field(default=None, ge=Decimal("1"))
    maxAdults: int | None = Field(default=None, ge=1, le=50)
    maxChildren: int | None = Field(default=None, ge=0, le=50)
    baseOccupancy: int | None = Field(default=None, ge=1, le=50)
    extraAdultRate: Decimal | None = Field(default=None, ge=Decimal("0"))
    extraChildRate: Decimal | None = Field(default=None, ge=Decimal("0"))
    bedroomCount: int | None = Field(default=None, ge=1, le=30)
    bedConfig: str | None = None
    sizeSqm: int | None = Field(default=None, ge=2, le=2000)
    amenities: list[str] | None = None
    facilityIds: list[str] | None = None


class CreateRoomRequest(BaseModel):
    propertyId: str | None = None
    roomNumber: str = Field(min_length=1, max_length=32)
    roomTypeId: str
    category: str | None = None
    unitName: str = Field(default="", max_length=120)
    description: str = Field(default="", max_length=2000)
    floor: int = Field(default=1, ge=-5, le=200)
    locationLabel: str = Field(default="", max_length=120)
    details: str = Field(default="", max_length=255)
    maxAdults: int | None = Field(default=None, ge=1, le=50)
    maxChildren: int | None = Field(default=None, ge=0, le=50)
    bedroomCount: int | None = Field(default=None, ge=1, le=30)
    bedConfig: str = Field(default="", max_length=120)
    baseRateOverride: Decimal | None = Field(default=None, ge=Decimal("0"))
    includeFacilityIds: list[str] = Field(default_factory=list)


class BulkCreateRoomsRequest(BaseModel):
    propertyId: str | None = None
    roomTypeId: str
    floor: int = Field(ge=-5, le=200)
    startNumber: int = Field(ge=1, le=99999)
    count: int = Field(ge=1, le=100)
    prefix: str = Field(default="RM ", max_length=12)
    details: str = Field(default="", max_length=255)


class UpdateRoomRequest(BaseModel):
    propertyId: str | None = None
    roomNumber: str | None = None
    roomTypeId: str | None = None
    unitName: str | None = Field(default=None, max_length=120)
    description: str | None = Field(default=None, max_length=2000)
    floor: int | None = None
    locationLabel: str | None = Field(default=None, max_length=120)
    details: str | None = None
    maxAdults: int | None = Field(default=None, ge=1, le=50)
    maxChildren: int | None = Field(default=None, ge=0, le=50)
    bedroomCount: int | None = Field(default=None, ge=1, le=30)
    bedConfig: str | None = Field(default=None, max_length=120)
    baseRateOverride: Decimal | None = None
    operationalStatus: str | None = None
    includeFacilityIds: list[str] | None = None
    excludeFacilityIds: list[str] | None = None


class UpdateHousekeepingRequest(BaseModel):
    housekeeping: str


class CreateRatePlanRequest(BaseModel):
    propertyId: str | None = None
    roomTypeId: str | None = None
    name: str = Field(min_length=2, max_length=120)
    startDate: date
    endDate: date
    daysOfWeek: list[int] = Field(default_factory=lambda: [0, 1, 2, 3, 4, 5, 6])
    modifierType: str = Field(default="percent")  # fixed | percent | delta
    modifierValue: Decimal
    minNights: int = Field(default=1, ge=1, le=90)
    maxNights: int | None = Field(default=None, ge=1, le=365)
    priority: int = Field(default=10, ge=1, le=100)
    ruleType: str = Field(default="season", pattern="^(season|holiday|weekend|weekday|special_offer)$")
    advanceMinDays: int | None = Field(default=None, ge=0, le=730)
    advanceMaxDays: int | None = Field(default=None, ge=0, le=730)
    isStackable: bool = False


class CreatePromoCodeRequest(BaseModel):
    propertyId: str | None = None
    code: str = Field(min_length=2, max_length=40)
    description: str = Field(default="", max_length=200)
    discountType: str = Field(default="percent")  # percent | fixed
    discountValue: Decimal = Field(ge=Decimal("0"))
    validFrom: date | None = None
    validTo: date | None = None
    maxUses: int | None = Field(default=None, ge=1)
    minNights: int = Field(default=1, ge=1, le=90)
    minSubtotal: Decimal = Field(default=Decimal("0.00"), ge=Decimal("0"))


class CreatePackageRequest(BaseModel):
    propertyId: str | None = None
    code: str = Field(min_length=2, max_length=32)
    name: str = Field(min_length=2, max_length=140)
    description: str = Field(default="", max_length=400)
    mealPlanCode: str | None = Field(default=None, max_length=16)
    includedItems: list[str] = Field(default_factory=list)
    pricingMode: str = Field(default="per_person_per_night", pattern="^(per_person_per_night|per_room_per_night|flat_per_stay)$")
    adultPrice: Decimal = Field(default=Decimal("0.00"), ge=Decimal("0"))
    childPrice: Decimal = Field(default=Decimal("0.00"), ge=Decimal("0"))
    flatPrice: Decimal = Field(default=Decimal("0.00"), ge=Decimal("0"))
    discountPct: Decimal = Field(default=Decimal("0.00"), ge=Decimal("0"), le=Decimal("100"))
    minNights: int = Field(default=1, ge=1, le=90)
    validFrom: date | None = None
    validTo: date | None = None
    roomTypeId: str | None = None


class QuotePreviewRequest(BaseModel):
    propertyId: str | None = None
    roomTypeId: str
    checkIn: date
    checkOut: date
    adults: int = Field(default=2, ge=1, le=50)
    children: int = Field(default=0, ge=0, le=50)
    mealPlanCode: str | None = None
    packageCode: str | None = None
    promoCode: str | None = None


@app.get("/health")
async def health():
    return {"service": "property-service", "status": "ok"}


@app.get("/api/v1/properties")
async def list_properties(
    response: Response,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    cache_key = f"properties:{ctx.organization_id}:{','.join(sorted(ctx.property_ids))}"
    cached = await cache_get_json(cache_key)
    if cached is not None:
        response.headers["X-Cache"] = "HIT"
        return cached

    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_phase21_r3_schema(session)
    rows = (
        await session.execute(
            text(
                """
                SELECT id, slug, name, legal_name, tax_id, address, rooms_count, city, country,
                       timezone, check_in_time, check_out_time, currency, currency_code, tax_mode,
                       vat_rate, tax_rate_pct, service_charge_pct, city_tax, business_date,
                       channel_sync, auto_assign_hk, booking_enabled, onboarding_completed,
                       COALESCE(ota_commission_pct, 18.00) AS ota_commission_pct,
                       COALESCE(owner_phone, '') AS owner_phone,
                       COALESCE(google_review_url, '') AS google_review_url,
                       COALESCE(map_url, '') AS map_url,
                       COALESCE(returning_promo_code, '') AS returning_promo_code,
                       COALESCE(early_checkin_fee_type, 'percent_nightly') AS early_checkin_fee_type,
                       COALESCE(early_checkin_fee_value, 50.00) AS early_checkin_fee_value,
                       COALESCE(late_checkout_fee_type, 'percent_nightly') AS late_checkout_fee_type,
                       COALESCE(late_checkout_fee_value, 50.00) AS late_checkout_fee_value,
                       COALESCE(late_checkout_cutoff_time, '14:00') AS late_checkout_cutoff_time
                FROM prop.properties
                WHERE organization_id = :org_id
                ORDER BY created_at ASC, rooms_count DESC
                """
            ),
            {"org_id": ctx.organization_id},
        )
    ).mappings().all()

    allowed = set(str(p) for p in ctx.property_ids)
    has_wildcard = "*" in allowed
    payload = [
        {
            "uuid": str(r["id"]),
            "id": r["slug"],
            "slug": r["slug"],
            "name": r["name"],
            "legalName": r["legal_name"],
            "taxId": r["tax_id"],
            "address": r["address"],
            "roomsCount": r["rooms_count"],
            "city": r["city"],
            "country": r["country"],
            "timezone": r["timezone"],
            "checkInTime": r["check_in_time"],
            "checkOutTime": r["check_out_time"],
            "currency": r["currency"],
            "currencyCode": r["currency_code"],
            "taxMode": r["tax_mode"],
            "vatRate": r["vat_rate"],
            "taxRatePct": float(r["tax_rate_pct"] or 0),
            "serviceChargePct": float(r["service_charge_pct"] or 0),
            "cityTax": r["city_tax"],
            "businessDate": r["business_date"].isoformat() if r["business_date"] else date.today().isoformat(),
            "channelSync": bool(r["channel_sync"]),
            "autoAssignHk": bool(r["auto_assign_hk"]),
            "bookingEnabled": bool(r["booking_enabled"]),
            "onboardingCompleted": bool(r["onboarding_completed"]),
            "otaCommissionPct": float(r["ota_commission_pct"] if r["ota_commission_pct"] is not None else 18.0),
            "ownerPhone": r["owner_phone"] or "",
            "googleReviewUrl": r["google_review_url"] or "",
            "mapUrl": r["map_url"] or "",
            "returningPromoCode": r["returning_promo_code"] or "",
            "earlyCheckinFeeType": r["early_checkin_fee_type"] or "percent_nightly",
            "earlyCheckinFeeValue": float(r["early_checkin_fee_value"] if r["early_checkin_fee_value"] is not None else 50.0),
            "lateCheckoutFeeType": r["late_checkout_fee_type"] or "percent_nightly",
            "lateCheckoutFeeValue": float(r["late_checkout_fee_value"] if r["late_checkout_fee_value"] is not None else 50.0),
            "lateCheckoutCutoffTime": r["late_checkout_cutoff_time"] or "14:00",
        }
        for r in rows
        if has_wildcard or str(r["id"]) in allowed
    ]
    await cache_set_json(cache_key, payload, ttl_seconds=30)
    response.headers["X-Cache"] = "MISS"
    return payload


@app.post("/api/v1/properties", status_code=status.HTTP_201_CREATED)
async def create_property(
    body: CreatePropertyRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("property:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    tax_mode = body.taxMode.lower()
    if tax_mode not in ("exclusive", "inclusive"):
        raise HTTPException(status_code=422, detail="taxMode must be 'exclusive' or 'inclusive'")

    await set_tenant_rls_context(session, ctx.organization_id)
    props_used = int(
        (
            await session.execute(
                text("SELECT COUNT(*) FROM prop.properties WHERE organization_id = :org"),
                {"org": ctx.organization_id},
            )
        ).scalar()
        or 0
    )
    await require_quota(session, ctx.organization_id, quota_key="maxProperties", current_count=props_used, increment=1)

    base_slug = _slugify(body.name)
    slug = base_slug
    dup = await session.execute(text("SELECT 1 FROM prop.properties WHERE slug = :s"), {"s": slug})
    if dup.first():
        slug = f"{base_slug}-{secrets.token_hex(2)}"

    prop_id = str(uuid4())
    curr_code = body.currencyCode.upper().strip()
    curr_label = CURRENCY_LABELS.get(curr_code, curr_code)

    await session.execute(
        text(
            """
            INSERT INTO prop.properties (
                id, organization_id, slug, name, legal_name, tax_id, address,
                rooms_count, city, country, timezone, check_in_time, check_out_time,
                currency, currency_code, tax_mode, vat_rate, tax_rate_pct,
                service_charge_pct, city_tax, channel_sync, auto_assign_hk,
                booking_enabled, onboarding_completed
            )
            VALUES (
                :id, :org, :slug, :name, :legal, :tax_id, :addr,
                0, :city, :country, :tz, :ci, :co,
                :cur_lbl, :cur_code, :tax_mode, :vat_str, :tax_pct,
                :svc_pct, '0.00', FALSE, TRUE, TRUE, FALSE
            )
            """
        ),
        {
            "id": prop_id,
            "org": ctx.organization_id,
            "slug": slug,
            "name": body.name.strip(),
            "legal": (body.legalName or body.name).strip(),
            "tax_id": body.taxId.strip(),
            "addr": body.address.strip(),
            "city": body.city.strip(),
            "country": body.country.strip(),
            "tz": body.timezone.strip() or "UTC",
            "ci": body.checkInTime.strip(),
            "co": body.checkOutTime.strip(),
            "cur_lbl": curr_label,
            "cur_code": curr_code,
            "tax_mode": tax_mode,
            "vat_str": str(body.taxRatePct),
            "tax_pct": body.taxRatePct,
            "svc_pct": body.serviceChargePct,
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="property.created",
        entity_ref=slug,
        metadata={"name": body.name.strip(), "city": body.city.strip(), "currency": curr_code},
        ip_address=_client_ip(request),
    )
    await session.commit()
    await cache_delete_prefix(f"properties:{ctx.organization_id}")
    return {"uuid": prop_id, "id": slug, "slug": slug, "name": body.name.strip(), "city": body.city.strip()}


@app.put("/api/v1/properties/{slug}/settings")
async def update_property_settings(
    slug: str,
    body: UpdateSettingsRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("property:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_phase21_r3_schema(session)
    curr_code = (body.currencyCode or body.currency.split(" ")[0] or "USD").upper()[:8]
    tax_mode = (body.taxMode or "exclusive").lower()
    if tax_mode not in ("exclusive", "inclusive"):
        raise HTTPException(status_code=422, detail="taxMode must be 'exclusive' or 'inclusive'")

    try:
        tax_pct = body.taxRatePct if body.taxRatePct is not None else Decimal(body.vatRate or "0")
    except Exception:
        tax_pct = Decimal("0.00")

    res = (
        await session.execute(
            text(
                """
                UPDATE prop.properties
                SET name = COALESCE(:name, name),
                    legal_name = COALESCE(:legal, legal_name),
                    tax_id = COALESCE(:tax_id, tax_id),
                    address = COALESCE(:addr, address),
                    city = COALESCE(:city, city),
                    country = COALESCE(:country, country),
                    timezone = COALESCE(:tz, timezone),
                    check_in_time = :ci,
                    check_out_time = :co,
                    currency = :cur,
                    currency_code = :cur_code,
                    tax_mode = :tax_mode,
                    vat_rate = :vat,
                    tax_rate_pct = :tax_pct,
                    service_charge_pct = COALESCE(:svc_pct, service_charge_pct),
                    city_tax = :city_tax,
                    channel_sync = :sync,
                    auto_assign_hk = :hk,
                    booking_enabled = COALESCE(:bk, booking_enabled),
                    onboarding_completed = COALESCE(:onb, onboarding_completed),
                    ota_commission_pct = COALESCE(:ota_pct, ota_commission_pct),
                    owner_phone = COALESCE(:owner_phone, owner_phone),
                    google_review_url = COALESCE(:review_url, google_review_url),
                    map_url = COALESCE(:map_url, map_url),
                    returning_promo_code = COALESCE(:ret_promo, returning_promo_code),
                    early_checkin_fee_type = COALESCE(:eci_type, early_checkin_fee_type),
                    early_checkin_fee_value = COALESCE(:eci_val, early_checkin_fee_value),
                    late_checkout_fee_type = COALESCE(:lco_type, late_checkout_fee_type),
                    late_checkout_fee_value = COALESCE(:lco_val, late_checkout_fee_value),
                    late_checkout_cutoff_time = COALESCE(:lco_cut, late_checkout_cutoff_time)
                WHERE organization_id = :org_id AND (slug = :slug OR CAST(id AS text) = :slug)
                RETURNING id, slug
                """
            ),
            {
                "name": body.name.strip() if body.name else None,
                "legal": body.legalName.strip() if body.legalName is not None else None,
                "tax_id": body.taxId.strip() if body.taxId is not None else None,
                "addr": body.address.strip() if body.address is not None else None,
                "city": body.city.strip() if body.city else None,
                "country": body.country.strip() if body.country is not None else None,
                "tz": body.timezone.strip() if body.timezone else None,
                "ci": body.checkInTime,
                "co": body.checkOutTime,
                "cur": body.currency,
                "cur_code": curr_code,
                "tax_mode": tax_mode,
                "vat": str(tax_pct),
                "tax_pct": tax_pct,
                "svc_pct": body.serviceChargePct,
                "city_tax": body.cityTax,
                "sync": body.channelSync,
                "hk": body.autoAssignHk,
                "bk": body.bookingEnabled,
                "onb": body.onboardingCompleted,
                "ota_pct": body.otaCommissionPct,
                "owner_phone": body.ownerPhone.strip() if body.ownerPhone is not None else None,
                "review_url": body.googleReviewUrl.strip() if body.googleReviewUrl is not None else None,
                "map_url": body.mapUrl.strip() if body.mapUrl is not None else None,
                "ret_promo": body.returningPromoCode.strip().upper() if body.returningPromoCode is not None else None,
                "eci_type": body.earlyCheckinFeeType,
                "eci_val": body.earlyCheckinFeeValue,
                "lco_type": body.lateCheckoutFeeType,
                "lco_val": body.lateCheckoutFeeValue,
                "lco_cut": body.lateCheckoutCutoffTime.strip() if body.lateCheckoutCutoffTime is not None else None,
                "org_id": ctx.organization_id,
                "slug": slug,
            },
        )
    ).mappings().first()
    if not res:
        raise HTTPException(status_code=404, detail="Property not found")

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(res["id"]),
        action="property.settings_updated",
        entity_ref=res["slug"],
        metadata={"currencyCode": curr_code, "taxMode": tax_mode, "taxRatePct": float(tax_pct)},
        ip_address=_client_ip(request),
    )
    await session.commit()
    await cache_delete_prefix(f"properties:{ctx.organization_id}")
    await cache_delete_prefix(f"analytics:{ctx.organization_id}:")
    await cache_delete_prefix(f"pub:hotel:{res['slug']}")
    return {"status": "updated", "slug": res["slug"], "uuid": str(res["id"])}


@app.post("/api/v1/properties/{slug}/complete-onboarding")
async def complete_onboarding(
    slug: str,
    request: Request,
    ctx: TenantContext = Depends(require_permission("property:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    res = (
        await session.execute(
            text(
                """
                UPDATE prop.properties
                SET onboarding_completed = TRUE
                WHERE organization_id = :org AND (slug = :slug OR CAST(id AS text) = :slug)
                RETURNING id, slug
                """
            ),
            {"org": ctx.organization_id, "slug": slug},
        )
    ).mappings().first()
    if not res:
        raise HTTPException(status_code=404, detail="Property not found")

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(res["id"]),
        action="property.onboarding_completed",
        entity_ref=res["slug"],
        ip_address=_client_ip(request),
    )
    await session.commit()
    await cache_delete_prefix(f"properties:{ctx.organization_id}")
    return {"status": "completed", "slug": res["slug"], "onboardingCompleted": True}


# ---------------------------------------------------------------------------
# Room Types CRUD
# ---------------------------------------------------------------------------
@app.get("/api/v1/room-types")
async def list_room_types(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12a_schema(session)
    await ensure_phase16_r1_schema(session)
    await ensure_phase23_b4_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT rt.id, rt.property_id, rt.code, rt.name, rt.category, rt.description, rt.base_rate,
                       COALESCE(rt.min_rate_floor, 0) AS min_rate_floor,
                       COALESCE(rt.max_rate_ceiling, 100000) AS max_rate_ceiling,
                       rt.max_adults, rt.max_children,
                       COALESCE(rt.base_occupancy, 2) AS base_occupancy,
                       COALESCE(rt.extra_adult_rate, 0) AS extra_adult_rate,
                       COALESCE(rt.extra_child_rate, 0) AS extra_child_rate,
                       rt.bedroom_count, rt.bed_config, rt.size_sqm,
                       rt.amenities, COALESCE(rt.image_url, '') AS image_url,
                       (SELECT COUNT(*) FROM prop.rooms r WHERE r.room_type_id = rt.id AND r.is_active = TRUE) AS room_count
                FROM prop.room_types rt
                WHERE rt.organization_id = :org AND rt.property_id = :pid AND rt.is_active = TRUE
                ORDER BY rt.base_rate ASC, rt.name ASC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()
    rt_fac_map, _ = await _r1_mod.load_effective_facilities_maps(session, ctx.organization_id, prop_id)
    rt_photos_map, _ = await _r1_mod.load_photos_maps(session, ctx.organization_id, prop_id)

    result = []
    for r in rows:
        rt_id = str(r["id"])
        facs = rt_fac_map.get(rt_id, [])
        photos = rt_photos_map.get(rt_id, [])
        amen = [f["name"] for f in facs] if facs else list(r["amenities"] or [])
        primary_photo = photos[0]["url"] if photos else (r["image_url"] or "")
        result.append(
            {
                "id": rt_id,
                "propertyId": str(r["property_id"]),
                "code": r["code"],
                "name": r["name"],
                "category": r["category"] or "standard_room",
                "description": r["description"],
                "baseRate": float(r["base_rate"]),
                "minRateFloor": float(r["min_rate_floor"] or 0),
                "maxRateCeiling": float(r["max_rate_ceiling"] or 100000),
                "maxAdults": r["max_adults"],
                "maxChildren": r["max_children"],
                "baseOccupancy": int(r["base_occupancy"] or 2),
                "extraAdultRate": float(r["extra_adult_rate"] or 0),
                "extraChildRate": float(r["extra_child_rate"] or 0),
                "totalCapacity": int(r["max_adults"] or 2) + int(r["max_children"] or 0),
                "bedroomCount": int(r["bedroom_count"] or 1),
                "bedConfig": r["bed_config"],
                "sizeSqm": r["size_sqm"],
                "amenities": amen,
                "facilities": facs,
                "facilityIds": [f["id"] for f in facs],
                "primaryPhotoUrl": primary_photo,
                "photos": photos,
                "roomCount": int(r["room_count"] or 0),
            }
        )
    return result


@app.post("/api/v1/room-types", status_code=status.HTTP_201_CREATED)
async def create_room_type(
    body: RoomTypeCreateRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12a_schema(session)
    await ensure_phase16_r1_schema(session)
    await ensure_phase23_b4_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    if body.category not in _r1_mod.VALID_CATEGORIES:
        raise HTTPException(
            status_code=422,
            detail=f"category must be one of {', '.join(_r1_mod.VALID_CATEGORIES)}",
        )
    prop_id = await _resolve_property_id(session, ctx, body.propertyId)
    code = re.sub(r"[^A-Z0-9_-]+", "_", body.code.strip().upper())[:32]
    if not code:
        raise HTTPException(status_code=422, detail="Invalid room type code")

    dup = await session.execute(
        text("SELECT id FROM prop.room_types WHERE property_id = :pid AND code = :code"),
        {"pid": prop_id, "code": code},
    )
    if dup.first():
        raise HTTPException(status_code=409, detail=f"Room type code '{code}' already exists for this property")

    if body.minRateFloor > body.maxRateCeiling:
        raise HTTPException(status_code=422, detail="minRateFloor cannot exceed maxRateCeiling")
    if body.baseRate < body.minRateFloor or body.baseRate > body.maxRateCeiling:
        raise HTTPException(
            status_code=422,
            detail=f"Rate guardrail: baseRate ({body.baseRate}) must stay between {body.minRateFloor} and {body.maxRateCeiling}",
        )

    rt_id = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO prop.room_types (
                id, organization_id, property_id, code, name, category, description,
                base_rate, min_rate_floor, max_rate_ceiling, max_adults, max_children,
                base_occupancy, extra_adult_rate, extra_child_rate,
                bedroom_count, bed_config, size_sqm, amenities
            )
            VALUES (
                :id, :org, :pid, :code, :name, :cat, :desc,
                :rate, :rfloor, :rceil, :adults, :children,
                :base_occ, :ex_ad, :ex_ch,
                :bcount, :bed, :sqm, CAST(:amen AS jsonb)
            )
            """
        ),
        {
            "id": rt_id,
            "org": ctx.organization_id,
            "pid": prop_id,
            "code": code,
            "name": body.name.strip(),
            "cat": body.category,
            "desc": body.description.strip(),
            "rate": body.baseRate,
            "rfloor": body.minRateFloor,
            "rceil": body.maxRateCeiling,
            "adults": body.maxAdults,
            "children": body.maxChildren,
            "base_occ": min(body.baseOccupancy, body.maxAdults),
            "ex_ad": body.extraAdultRate,
            "ex_ch": body.extraChildRate,
            "bcount": body.bedroomCount,
            "bed": body.bedConfig.strip(),
            "sqm": body.sizeSqm,
            "amen": json.dumps(body.amenities),
        },
    )
    synced_names = await _r1_mod.sync_room_type_facilities_and_cache(
        session,
        ctx.organization_id,
        prop_id,
        rt_id,
        facility_ids=body.facilityIds,
        amenity_names=body.amenities if body.facilityIds is None else None,
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="room_type.created",
        entity_ref=code,
        metadata={"name": body.name.strip(), "category": body.category, "baseRate": float(body.baseRate)},
        ip_address=_client_ip(request),
    )
    await session.commit()
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    return {
        "id": rt_id,
        "propertyId": prop_id,
        "code": code,
        "name": body.name.strip(),
        "category": body.category,
        "description": body.description.strip(),
        "baseRate": float(body.baseRate),
        "minRateFloor": float(body.minRateFloor),
        "maxRateCeiling": float(body.maxRateCeiling),
        "maxAdults": body.maxAdults,
        "maxChildren": body.maxChildren,
        "baseOccupancy": min(body.baseOccupancy, body.maxAdults),
        "extraAdultRate": float(body.extraAdultRate),
        "extraChildRate": float(body.extraChildRate),
        "totalCapacity": body.maxAdults + body.maxChildren,
        "bedroomCount": body.bedroomCount,
        "bedConfig": body.bedConfig.strip(),
        "sizeSqm": body.sizeSqm,
        "amenities": synced_names or body.amenities,
        "roomCount": 0,
    }


@app.patch("/api/v1/room-types/{rt_id}")
async def update_room_type(
    rt_id: str,
    body: RoomTypeUpdateRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12a_schema(session)
    await ensure_phase16_r1_schema(session)
    await ensure_phase23_b4_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    if body.category is not None and body.category not in _r1_mod.VALID_CATEGORIES:
        raise HTTPException(
            status_code=422,
            detail=f"category must be one of {', '.join(_r1_mod.VALID_CATEGORIES)}",
        )
    cur_rt = (
        await session.execute(
            text(
                "SELECT base_rate, COALESCE(min_rate_floor, 0) AS min_rate_floor, COALESCE(max_rate_ceiling, 100000) AS max_rate_ceiling "
                "FROM prop.room_types WHERE organization_id = :org AND id = :id AND is_active = TRUE"
            ),
            {"org": ctx.organization_id, "id": rt_id},
        )
    ).mappings().first()
    if not cur_rt:
        raise HTTPException(status_code=404, detail="Room type not found")

    eff_floor = body.minRateFloor if body.minRateFloor is not None else Decimal(str(cur_rt["min_rate_floor"]))
    eff_ceil = body.maxRateCeiling if body.maxRateCeiling is not None else Decimal(str(cur_rt["max_rate_ceiling"]))
    eff_rate = body.baseRate if body.baseRate is not None else Decimal(str(cur_rt["base_rate"]))
    if eff_floor > eff_ceil:
        raise HTTPException(status_code=422, detail="minRateFloor cannot exceed maxRateCeiling")
    if eff_rate < eff_floor or eff_rate > eff_ceil:
        raise HTTPException(
            status_code=422,
            detail=f"Rate guardrail triggered: baseRate ({eff_rate}) must stay between {eff_floor} and {eff_ceil}",
        )

    row = (
        await session.execute(
            text(
                """
                UPDATE prop.room_types
                SET name = COALESCE(:name, name),
                    category = COALESCE(:cat, category),
                    description = COALESCE(:desc, description),
                    base_rate = COALESCE(:rate, base_rate),
                    min_rate_floor = COALESCE(:rfloor, min_rate_floor),
                    max_rate_ceiling = COALESCE(:rceil, max_rate_ceiling),
                    max_adults = COALESCE(:adults, max_adults),
                    max_children = COALESCE(:children, max_children),
                    base_occupancy = COALESCE(:base_occ, base_occupancy),
                    extra_adult_rate = COALESCE(:ex_ad, extra_adult_rate),
                    extra_child_rate = COALESCE(:ex_ch, extra_child_rate),
                    bedroom_count = COALESCE(:bcount, bedroom_count),
                    bed_config = COALESCE(:bed, bed_config),
                    size_sqm = COALESCE(:sqm, size_sqm),
                    amenities = COALESCE(CAST(:amen AS jsonb), amenities)
                WHERE organization_id = :org AND id = :id AND is_active = TRUE
                RETURNING id, property_id, code, name, category, description, base_rate,
                          min_rate_floor, max_rate_ceiling,
                          max_adults, max_children,
                          COALESCE(base_occupancy, 2) AS base_occupancy,
                          COALESCE(extra_adult_rate, 0) AS extra_adult_rate,
                          COALESCE(extra_child_rate, 0) AS extra_child_rate,
                          bedroom_count, bed_config, size_sqm, amenities
                """
            ),
            {
                "name": body.name.strip() if body.name else None,
                "cat": body.category,
                "desc": body.description.strip() if body.description is not None else None,
                "rate": body.baseRate,
                "rfloor": body.minRateFloor,
                "rceil": body.maxRateCeiling,
                "adults": body.maxAdults,
                "children": body.maxChildren,
                "base_occ": body.baseOccupancy,
                "ex_ad": body.extraAdultRate,
                "ex_ch": body.extraChildRate,
                "bcount": body.bedroomCount,
                "bed": body.bedConfig.strip() if body.bedConfig else None,
                "sqm": body.sizeSqm,
                "amen": json.dumps(body.amenities) if body.amenities is not None else None,
                "org": ctx.organization_id,
                "id": rt_id,
            },
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Room type not found")

    if body.facilityIds is not None or body.amenities is not None:
        await _r1_mod.sync_room_type_facilities_and_cache(
            session,
            ctx.organization_id,
            str(row["property_id"]),
            rt_id,
            facility_ids=body.facilityIds,
            amenity_names=body.amenities if body.facilityIds is None else None,
        )

    if body.name:
        await session.execute(
            text("UPDATE prop.rooms SET room_type = :name WHERE room_type_id = :id AND organization_id = :org"),
            {"name": row["name"], "id": rt_id, "org": ctx.organization_id},
        )

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(row["property_id"]),
        action="room_type.updated",
        entity_ref=row["code"],
        old_values={
            "name": cur_rt.get("name"),
            "baseRate": float(cur_rt["base_rate"]) if cur_rt.get("base_rate") is not None else None,
            "minRateFloor": float(cur_rt["min_rate_floor"]) if cur_rt.get("min_rate_floor") is not None else None,
            "maxRateCeiling": float(cur_rt["max_rate_ceiling"]) if cur_rt.get("max_rate_ceiling") is not None else None,
        },
        new_values={
            "name": row["name"],
            "baseRate": float(row["base_rate"]),
            "minRateFloor": float(row["min_rate_floor"]) if row.get("min_rate_floor") is not None else None,
            "maxRateCeiling": float(row["max_rate_ceiling"]) if row.get("max_rate_ceiling") is not None else None,
        },
        metadata={"name": row["name"], "baseRate": float(row["base_rate"])},
        ip_address=_client_ip(request),
    )
    await session.commit()
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    return {
        "id": str(row["id"]),
        "propertyId": str(row["property_id"]),
        "code": row["code"],
        "name": row["name"],
        "category": row["category"] or "standard_room",
        "description": row["description"],
        "baseRate": float(row["base_rate"]),
        "minRateFloor": float(row["min_rate_floor"] or 0),
        "maxRateCeiling": float(row["max_rate_ceiling"] or 100000),
        "maxAdults": row["max_adults"],
        "maxChildren": row["max_children"],
        "baseOccupancy": int(row["base_occupancy"] or 2),
        "extraAdultRate": float(row["extra_adult_rate"] or 0),
        "extraChildRate": float(row["extra_child_rate"] or 0),
        "totalCapacity": int(row["max_adults"] or 2) + int(row["max_children"] or 0),
        "bedroomCount": int(row["bedroom_count"] or 1),
        "bedConfig": row["bed_config"],
        "sizeSqm": row["size_sqm"],
        "amenities": list(row["amenities"] or []),
    }


@app.delete("/api/v1/room-types/{rt_id}")
async def delete_room_type(
    rt_id: str,
    request: Request,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    linked = (
        await session.execute(
            text("SELECT COUNT(*) FROM prop.rooms WHERE room_type_id = :id AND organization_id = :org AND is_active = TRUE"),
            {"id": rt_id, "org": ctx.organization_id},
        )
    ).scalar() or 0
    if linked > 0:
        raise HTTPException(
            status_code=409,
            detail=f"Cannot delete room type with {linked} active accommodation units. Reassign or deactivate those units first.",
        )

    res_linked = (
        await session.execute(
            text(
                "SELECT COUNT(*) FROM res.reservations WHERE room_type_id = :id AND organization_id = :org "
                "AND booking_status NOT IN ('Cancelled', 'Checked Out', 'No-Show')"
            ),
            {"id": rt_id, "org": ctx.organization_id},
        )
    ).scalar() or 0
    if res_linked > 0:
        raise HTTPException(
            status_code=409,
            detail=f"Cannot delete room type referenced by {res_linked} active reservation(s).",
        )

    row = (
        await session.execute(
            text(
                """
                UPDATE prop.room_types SET is_active = FALSE
                WHERE organization_id = :org AND id = :id
                RETURNING property_id, code
                """
            ),
            {"org": ctx.organization_id, "id": rt_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Room type not found")

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(row["property_id"]),
        action="room_type.deleted",
        entity_ref=row["code"],
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"status": "deleted", "id": rt_id}


# ---------------------------------------------------------------------------
# Rooms & Multi-Category Inventory CRUD + Bulk Room Generator
# ---------------------------------------------------------------------------
@app.get("/api/v1/rooms")
async def list_rooms(
    response: Response,
    property_id: str | None = Query(default=None),
    category: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase16_r1_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, property_id)
    cache_key = f"rooms:{ctx.organization_id}:{prop_id}"
    cached = await cache_get_json(cache_key)
    if cached is not None:
        response.headers["X-Cache"] = "HIT"
        if category and category != "all":
            return [u for u in cached if u.get("category") == category]
        return cached

    rows = (
        await session.execute(
            text(
                """
                SELECT r.id, r.property_id, r.room_type_id, r.room_key, r.room_number,
                       r.room_type, r.category, r.parent_unit_id, r.unit_name, r.description,
                       r.floor, r.location_label, r.details, r.occupancy, r.housekeeping, r.operational_status,
                       r.occupant_or_note, r.current_reservation,
                       COALESCE(r.base_rate_override, rt.base_rate, 0) AS effective_rate,
                       r.base_rate_override,
                       COALESCE(r.max_adults, rt.max_adults, 2) AS eff_max_adults,
                       COALESCE(r.max_children, rt.max_children, 0) AS eff_max_children,
                       r.total_capacity AS raw_total_capacity,
                       COALESCE(r.bedroom_count, rt.bedroom_count, 1) AS eff_bedroom_count,
                       COALESCE(NULLIF(r.bed_config, ''), rt.bed_config, 'Queen Bed') AS eff_bed_config,
                       rt.amenities AS rt_amenities,
                       COALESCE(rt.image_url, '') AS rt_image_url,
                       h.room_key AS parent_hall_key,
                       h.room_number AS parent_hall_number,
                       h.unit_name AS parent_hall_name,
                       h.occupancy AS parent_hall_occ,
                       h.housekeeping AS parent_hall_hk,
                       h.operational_status AS parent_hall_op
                FROM prop.rooms r
                LEFT JOIN prop.room_types rt ON rt.id = r.room_type_id
                LEFT JOIN prop.rooms h ON h.id = r.parent_unit_id
                WHERE r.organization_id = :org_id AND r.property_id = :pid AND r.is_active = TRUE
                ORDER BY
                    CASE r.category
                        WHEN 'standard_room' THEN 0
                        WHEN 'villa' THEN 1
                        WHEN 'dormitory_hall' THEN 2
                        ELSE 3
                    END,
                    r.floor ASC,
                    r.room_key ASC
                """
            ),
            {"org_id": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()

    rt_fac_map, unit_ov_map = await _r1_mod.load_effective_facilities_maps(session, ctx.organization_id, prop_id)
    rt_photos_map, unit_photos_map = await _r1_mod.load_photos_maps(session, ctx.organization_id, prop_id)

    hall_op_map: dict[str, str] = {}
    for r in rows:
        if r["category"] == "dormitory_hall":
            hall_op_map[str(r["id"])] = derive_effective_operational_status(
                r["occupancy"], r["housekeeping"], r["operational_status"]
            )

    hall_bed_counts: dict[str, int] = {}
    hall_avail_bed_counts: dict[str, int] = {}
    hall_status_breakdowns: dict[str, dict[str, int]] = {
        hid: {st: 0 for st in VALID_OPERATIONAL_STATUSES} for hid in hall_op_map
    }
    for r in rows:
        if r["category"] == "dormitory_bed" and r["parent_unit_id"]:
            hid = str(r["parent_unit_id"])
            hall_bed_counts[hid] = hall_bed_counts.get(hid, 0) + 1
            hall_op = hall_op_map.get(hid)
            raw_bed_op = derive_effective_operational_status(r["occupancy"], r["housekeeping"], r["operational_status"])
            eff_bed_op = apply_parent_hall_operational_restriction(raw_bed_op, hall_op)
            if hid in hall_status_breakdowns:
                hall_status_breakdowns[hid][eff_bed_op] = hall_status_breakdowns[hid].get(eff_bed_op, 0) + 1
            if eff_bed_op == "Available":
                hall_avail_bed_counts[hid] = hall_avail_bed_counts.get(hid, 0) + 1

    payload = []
    for r in rows:
        rid = str(r["id"])
        rt_id = str(r["room_type_id"]) if r["room_type_id"] else ""
        cat = r["category"] or "standard_room"
        raw_op_status = derive_effective_operational_status(r["occupancy"], r["housekeeping"], r["operational_status"])
        parent_hall_op: str | None = None
        if cat == "dormitory_bed" and r["parent_unit_id"]:
            parent_hall_op = hall_op_map.get(str(r["parent_unit_id"])) or derive_effective_operational_status(
                r["parent_hall_occ"], r["parent_hall_hk"], r["parent_hall_op"]
            )
        op_status = apply_parent_hall_operational_restriction(raw_op_status, parent_hall_op)
        effective_occ = (
            op_status
            if parent_hall_op in ("Blocked", "Maintenance") and r["occupancy"] not in ("Blocked", "Maintenance", "Out of Order")
            else ("Blocked" if r["occupancy"] == "Out of Order" else r["occupancy"])
        )

        inherited_facs = rt_fac_map.get(rt_id, [])
        overrides = unit_ov_map.get(rid, {"include": [], "exclude": [], "includeObjs": []})
        excl_ids = set(overrides["exclude"])
        seen: set[str] = set()
        eff_fac_names: list[str] = []
        eff_fac_ids: list[str] = []
        for f in inherited_facs:
            if f["id"] not in excl_ids:
                seen.add(f["id"])
                eff_fac_names.append(f["name"])
                eff_fac_ids.append(f["id"])
        for f in overrides["includeObjs"]:
            if f["id"] not in seen:
                seen.add(f["id"])
                eff_fac_names.append(f["name"])
                eff_fac_ids.append(f["id"])
        if not eff_fac_names and r["rt_amenities"] and not excl_ids:
            eff_fac_names = list(r["rt_amenities"] or [])

        own_photos = unit_photos_map.get(rid, [])
        inherited_photos = rt_photos_map.get(rt_id, [])
        combined_photos = own_photos if own_photos else inherited_photos
        primary_photo = combined_photos[0]["url"] if combined_photos else (r["rt_image_url"] or "")

        max_adults = int(r["eff_max_adults"] or 2)
        max_children = int(r["eff_max_children"] or 0)
        total_cap = int(r["raw_total_capacity"] if r["raw_total_capacity"] is not None else (max_adults + max_children))

        payload.append(
            {
                "uuid": rid,
                "propertyId": str(r["property_id"]),
                "roomTypeId": rt_id or None,
                "id": r["room_key"],
                "number": r["room_number"],
                "unitName": r["unit_name"] or r["room_number"],
                "type": r["room_type"],
                "category": cat,
                "parentUnitId": str(r["parent_unit_id"]) if r["parent_unit_id"] else None,
                "parentHallKey": r["parent_hall_key"],
                "parentHallNumber": r["parent_hall_number"],
                "parentHallName": r["parent_hall_name"],
                "parentHallOperationalStatus": parent_hall_op,
                "description": r["description"] or "",
                "floor": r["floor"],
                "locationLabel": r["location_label"] or "",
                "details": r["details"],
                "occupancy": effective_occ,
                "housekeeping": r["housekeeping"],
                "operationalStatus": op_status,
                "occupantOrNote": r["occupant_or_note"],
                "currentReservation": r["current_reservation"],
                "baseRate": float(r["effective_rate"] or 0),
                "baseRateOverride": float(r["base_rate_override"]) if r["base_rate_override"] is not None else None,
                "maxAdults": max_adults,
                "maxChildren": max_children,
                "totalCapacity": total_cap,
                "bedroomCount": int(r["eff_bedroom_count"] or 1),
                "bedConfig": r["eff_bed_config"],
                "bedCount": hall_bed_counts.get(rid, 0) if cat == "dormitory_hall" else None,
                "availableBedCount": hall_avail_bed_counts.get(rid, 0) if cat == "dormitory_hall" else None,
                "hallStatusSummary": hall_status_breakdowns.get(rid) if cat == "dormitory_hall" else None,
                "facilities": eff_fac_names,
                "facilityIds": eff_fac_ids,
                "unitFacilityOverrides": {
                    "includeFacilityIds": overrides["include"],
                    "excludeFacilityIds": overrides["exclude"],
                },
                "primaryPhotoUrl": primary_photo,
                "photos": combined_photos,
            }
        )
    await cache_set_json(cache_key, payload, ttl_seconds=30)
    response.headers["X-Cache"] = "MISS"
    if category and category != "all":
        return [u for u in payload if u.get("category") == category]
    return payload


@app.post("/api/v1/rooms", status_code=status.HTTP_201_CREATED)
async def create_room(
    body: CreateRoomRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase16_r1_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    rooms_used = int(
        (
            await session.execute(
                text("SELECT COUNT(*) FROM prop.rooms WHERE organization_id = :org AND is_active = TRUE"),
                {"org": ctx.organization_id},
            )
        ).scalar()
        or 0
    )
    await require_quota(session, ctx.organization_id, quota_key="maxRooms", current_count=rooms_used, increment=1)
    prop_id = await _resolve_property_id(session, ctx, body.propertyId)

    rt = (
        await session.execute(
            text(
                """
                SELECT id, name, category, bed_config, bedroom_count, max_adults, max_children, size_sqm, base_rate
                FROM prop.room_types
                WHERE id = :rt_id AND organization_id = :org AND property_id = :pid AND is_active = TRUE
                """
            ),
            {"rt_id": body.roomTypeId, "org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().first()
    if not rt:
        raise HTTPException(status_code=404, detail="Room type not found for this property")

    cat = body.category or rt["category"] or "standard_room"
    if cat not in _r1_mod.VALID_CATEGORIES or cat == "dormitory_bed":
        raise HTTPException(
            status_code=422,
            detail="Use standard_room, dormitory_hall, or villa here; dormitory beds are created inside their parent hall.",
        )

    room_num = body.roomNumber.strip()
    room_key = re.sub(r"[^A-Za-z0-9-]+", "", room_num.replace("RM ", "").replace("Room ", ""))[:16] or room_num[:16]
    dup = await session.execute(
        text("SELECT id FROM prop.rooms WHERE property_id = :pid AND (room_number = :num OR room_key = :rk)"),
        {"pid": prop_id, "num": room_num, "rk": room_key},
    )
    if dup.first():
        raise HTTPException(status_code=409, detail=f"Accommodation '{room_num}' already exists in this property")

    eff_adults = body.maxAdults if body.maxAdults is not None else int(rt["max_adults"] or 2)
    eff_children = body.maxChildren if body.maxChildren is not None else int(rt["max_children"] or 0)
    eff_bcount = body.bedroomCount if body.bedroomCount is not None else int(rt["bedroom_count"] or 1)
    eff_bconfig = body.bedConfig.strip() or rt["bed_config"] or "Queen Bed"
    details = body.details.strip() or f"{eff_bconfig} · Floor {body.floor} · {rt['size_sqm']} m²"
    unit_name = body.unitName.strip() or room_num
    room_uuid = str(uuid4())

    await session.execute(
        text(
            """
            INSERT INTO prop.rooms (
                id, organization_id, property_id, room_type_id, room_key, room_number,
                room_type, category, unit_name, description, floor, location_label,
                details, occupancy, housekeeping, operational_status, occupant_or_note,
                base_rate_override, max_adults, max_children, total_capacity, bedroom_count, bed_config
            )
            VALUES (
                :id, :org, :pid, :rt_id, :rk, :num,
                :rtype, :cat, :uname, :desc, :fl, :loc,
                :det, 'Available', 'Inspected', 'Available', '',
                :override, :mad, :mch, :tcap, :bcount, :bconf
            )
            """
        ),
        {
            "id": room_uuid,
            "org": ctx.organization_id,
            "pid": prop_id,
            "rt_id": str(rt["id"]),
            "rk": room_key,
            "num": room_num,
            "rtype": rt["name"],
            "cat": cat,
            "uname": unit_name,
            "desc": body.description.strip(),
            "fl": body.floor,
            "loc": body.locationLabel.strip(),
            "det": details[:255],
            "override": body.baseRateOverride,
            "mad": eff_adults,
            "mch": eff_children,
            "tcap": eff_adults + eff_children,
            "bcount": eff_bcount,
            "bconf": eff_bconfig,
        },
    )
    if body.includeFacilityIds:
        for fid in dict.fromkeys(body.includeFacilityIds):
            await session.execute(
                text(
                    """
                    INSERT INTO prop.room_unit_facilities (organization_id, room_id, facility_id, state)
                    VALUES (:org, :rid, :fid, 'include')
                    ON CONFLICT DO NOTHING
                    """
                ),
                {"org": ctx.organization_id, "rid": room_uuid, "fid": fid},
            )
    await _sync_rooms_count(session, prop_id)
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="room.created",
        entity_ref=room_num,
        metadata={"roomType": rt["name"], "category": cat, "floor": body.floor},
        ip_address=_client_ip(request),
    )
    await session.commit()
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    await cache_delete_prefix(f"properties:{ctx.organization_id}")
    return {
        "uuid": room_uuid,
        "id": room_key,
        "number": room_num,
        "unitName": unit_name,
        "type": rt["name"],
        "category": cat,
        "roomTypeId": str(rt["id"]),
        "floor": body.floor,
        "locationLabel": body.locationLabel.strip(),
        "details": details,
        "description": body.description.strip(),
        "maxAdults": eff_adults,
        "maxChildren": eff_children,
        "totalCapacity": eff_adults + eff_children,
        "bedroomCount": eff_bcount,
        "bedConfig": eff_bconfig,
        "occupancy": "Available",
        "housekeeping": "Inspected",
        "operationalStatus": "Available",
        "occupantOrNote": "",
        "baseRate": float(body.baseRateOverride if body.baseRateOverride is not None else rt["base_rate"]),
    }


@app.patch("/api/v1/rooms/{room_key}")
async def update_room(
    room_key: str,
    body: UpdateRoomRequest,
    request: Request,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase16_r1_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, body.propertyId or property_id)

    cur = (
        await session.execute(
            text(
                """
                SELECT id, room_number, room_type_id, room_type, category,
                       occupancy, housekeeping, operational_status, max_adults, max_children
                FROM prop.rooms
                WHERE organization_id = :org AND property_id = :pid
                  AND (room_key = :rk OR room_number = :rk) AND is_active = TRUE
                FOR UPDATE
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "rk": room_key},
        )
    ).mappings().first()
    if not cur:
        raise HTTPException(status_code=404, detail="Accommodation unit not found")

    if body.roomNumber and body.roomNumber.strip() != cur["room_number"]:
        has_res = (
            await session.execute(
                text("SELECT COUNT(*) FROM res.reservations WHERE property_id = :pid AND room_number = :rn"),
                {"pid": prop_id, "rn": cur["room_number"]},
            )
        ).scalar() or 0
        if int(has_res) > 0:
            raise HTTPException(
                status_code=409,
                detail="Cannot change unit number because active/historical reservations reference it; edit unitName instead.",
            )
        dup = (
            await session.execute(
                text("SELECT 1 FROM prop.rooms WHERE property_id = :pid AND room_number = :rn AND id <> :id"),
                {"pid": prop_id, "rn": body.roomNumber.strip(), "id": str(cur["id"])},
            )
        ).first()
        if dup:
            raise HTTPException(status_code=409, detail=f"Unit '{body.roomNumber.strip()}' already exists")

    new_rt_name = cur["room_type"]
    new_rt_id = cur["room_type_id"]
    if body.roomTypeId:
        rt = (
            await session.execute(
                text("SELECT id, name FROM prop.room_types WHERE id = :id AND property_id = :pid AND is_active = TRUE"),
                {"id": body.roomTypeId, "pid": prop_id},
            )
        ).mappings().first()
        if not rt:
            raise HTTPException(status_code=404, detail="Target room type not found in property")
        new_rt_id = rt["id"]
        new_rt_name = rt["name"]

    prev_op = derive_effective_operational_status(cur["occupancy"], cur["housekeeping"], cur["operational_status"])
    next_op, next_occ, next_hk = (
        operational_status_to_flags(body.operationalStatus)
        if body.operationalStatus is not None
        else (prev_op, cur["occupancy"], cur["housekeeping"])
    )
    new_adults = body.maxAdults if body.maxAdults is not None else cur["max_adults"]
    new_children = body.maxChildren if body.maxChildren is not None else cur["max_children"]
    new_total = (new_adults + new_children) if (new_adults is not None and new_children is not None) else None

    await session.execute(
        text(
            """
            UPDATE prop.rooms
            SET room_number = COALESCE(:rn, room_number),
                room_type_id = :rtid,
                room_type = :rtname,
                unit_name = COALESCE(:uname, unit_name),
                description = COALESCE(:desc, description),
                floor = COALESCE(:fl, floor),
                location_label = COALESCE(:loc, location_label),
                details = COALESCE(:det, details),
                max_adults = COALESCE(:mad, max_adults),
                max_children = COALESCE(:mch, max_children),
                total_capacity = COALESCE(:tcap, total_capacity),
                bedroom_count = COALESCE(:bcount, bedroom_count),
                bed_config = COALESCE(:bconf, bed_config),
                base_rate_override = COALESCE(:rate, base_rate_override),
                operational_status = :op,
                occupancy = :occ,
                housekeeping = :hk
            WHERE id = :id
            """
        ),
        {
            "rn": body.roomNumber.strip() if body.roomNumber else None,
            "rtid": str(new_rt_id) if new_rt_id else None,
            "rtname": new_rt_name,
            "uname": body.unitName.strip() if body.unitName is not None else None,
            "desc": body.description.strip() if body.description is not None else None,
            "fl": body.floor,
            "loc": body.locationLabel.strip() if body.locationLabel is not None else None,
            "det": body.details.strip() if body.details is not None else None,
            "mad": new_adults,
            "mch": new_children,
            "tcap": new_total,
            "bcount": body.bedroomCount,
            "bconf": body.bedConfig.strip() if body.bedConfig is not None else None,
            "rate": body.baseRateOverride,
            "op": next_op,
            "occ": next_occ,
            "hk": next_hk,
            "id": str(cur["id"]),
        },
    )

    if body.includeFacilityIds is not None or body.excludeFacilityIds is not None:
        room_id = str(cur["id"])
        await session.execute(
            text("DELETE FROM prop.room_unit_facilities WHERE organization_id = :org AND room_id = :rid"),
            {"org": ctx.organization_id, "rid": room_id},
        )
        excl = set(body.excludeFacilityIds or [])
        incl = set(body.includeFacilityIds or []) - excl
        for fid in incl:
            await session.execute(
                text(
                    "INSERT INTO prop.room_unit_facilities (organization_id, room_id, facility_id, state) "
                    "VALUES (:org, :rid, :fid, 'include') ON CONFLICT DO NOTHING"
                ),
                {"org": ctx.organization_id, "rid": room_id, "fid": fid},
            )
        for fid in excl:
            await session.execute(
                text(
                    "INSERT INTO prop.room_unit_facilities (organization_id, room_id, facility_id, state) "
                    "VALUES (:org, :rid, :fid, 'exclude') ON CONFLICT DO NOTHING"
                ),
                {"org": ctx.organization_id, "rid": room_id, "fid": fid},
            )

    if next_op != prev_op:
        await session.execute(
            text(
                "INSERT INTO prop.room_status_history (organization_id, room_id, actor_id, previous_state, new_state) "
                "VALUES (:org, :rid, :actor, :prev_s, :new_s)"
            ),
            {
                "org": ctx.organization_id,
                "rid": str(cur["id"]),
                "actor": ctx.user_id,
                "prev_s": prev_op,
                "new_s": next_op,
            },
        )

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="room.updated",
        entity_ref=body.roomNumber.strip() if body.roomNumber else cur["room_number"],
        metadata={"operationalStatus": next_op},
        ip_address=_client_ip(request),
    )
    await session.commit()
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    return {"id": room_key, "operationalStatus": next_op}


@app.post("/api/v1/rooms/bulk", status_code=status.HTTP_201_CREATED)
async def bulk_create_rooms(
    body: BulkCreateRoomsRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    """Commercial Bulk Room Generator (e.g., Floor 2: RM 201..RM 215)."""
    await set_tenant_rls_context(session, ctx.organization_id)
    rooms_used = int(
        (
            await session.execute(
                text("SELECT COUNT(*) FROM prop.rooms WHERE organization_id = :org AND is_active = TRUE"),
                {"org": ctx.organization_id},
            )
        ).scalar()
        or 0
    )
    await require_quota(session, ctx.organization_id, quota_key="maxRooms", current_count=rooms_used, increment=body.count)
    prop_id = await _resolve_property_id(session, ctx, body.propertyId)

    rt = (
        await session.execute(
            text(
                """
                SELECT id, name, bed_config, size_sqm, base_rate
                FROM prop.room_types
                WHERE id = :rt_id AND organization_id = :org AND property_id = :pid AND is_active = TRUE
                """
            ),
            {"rt_id": body.roomTypeId, "org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().first()
    if not rt:
        raise HTTPException(status_code=404, detail="Room type not found for this property")

    details = body.details.strip() or f"{rt['bed_config']} · Floor {body.floor} · {rt['size_sqm']} m²"
    created: list[str] = []
    skipped: list[str] = []

    for i in range(body.count):
        num_val = body.startNumber + i
        room_key = str(num_val)
        room_num = f"{body.prefix}{num_val}".strip()
        res = await session.execute(
            text(
                """
                INSERT INTO prop.rooms (
                    organization_id, property_id, room_type_id, room_key, room_number,
                    room_type, floor, details, occupancy, housekeeping, occupant_or_note
                )
                VALUES (
                    :org, :pid, :rt_id, :rk, :num,
                    :rtype, :fl, :det, 'Available', 'Inspected', ''
                )
                ON CONFLICT (property_id, room_number) DO NOTHING
                RETURNING room_number
                """
            ),
            {
                "org": ctx.organization_id,
                "pid": prop_id,
                "rt_id": str(rt["id"]),
                "rk": room_key,
                "num": room_num,
                "rtype": rt["name"],
                "fl": body.floor,
                "det": details,
            },
        )
        if res.first():
            created.append(room_num)
        else:
            skipped.append(room_num)

    total_rooms = await _sync_rooms_count(session, prop_id)
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="room.bulk_created",
        entity_ref=f"floor-{body.floor}",
        metadata={"createdCount": len(created), "skippedCount": len(skipped), "roomType": rt["name"]},
        ip_address=_client_ip(request),
    )
    await session.commit()
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    await cache_delete_prefix(f"properties:{ctx.organization_id}")
    return {
        "created": created,
        "skipped": skipped,
        "createdCount": len(created),
        "totalPropertyRooms": total_rooms,
    }


@app.delete("/api/v1/rooms/{room_key}")
async def delete_room(
    room_key: str,
    request: Request,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase16_r1_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, property_id)
    row = (
        await session.execute(
            text(
                """
                SELECT id, room_number, occupancy, category FROM prop.rooms
                WHERE organization_id = :org AND property_id = :pid
                  AND (room_key = :rk OR room_number = :rk) AND is_active = TRUE
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "rk": room_key},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Room not found")
    if row["occupancy"] == "Occupied":
        raise HTTPException(status_code=409, detail="Cannot deactivate an occupied unit. Check out the guest first.")

    res_cnt = int(
        (
            await session.execute(
                text("SELECT COUNT(*) FROM res.reservations WHERE property_id = :pid AND room_number = :rn"),
                {"pid": prop_id, "rn": row["room_number"]},
            )
        ).scalar()
        or 0
    )
    if res_cnt > 0:
        raise HTTPException(
            status_code=409,
            detail=(
                f"Cannot delete {row['room_number']}: referenced by {res_cnt} active or historical reservation(s). "
                "Set status to Out of Order instead to preserve history."
            ),
        )

    if row["category"] == "dormitory_hall":
        child_cnt = int(
            (
                await session.execute(
                    text("SELECT COUNT(*) FROM prop.rooms WHERE parent_unit_id = :hid AND is_active = TRUE"),
                    {"hid": str(row["id"])},
                )
            ).scalar()
            or 0
        )
        if child_cnt > 0:
            raise HTTPException(
                status_code=409,
                detail=f"Cannot delete dormitory hall with {child_cnt} active beds. Remove unused beds first.",
            )

    await session.execute(
        text("UPDATE prop.rooms SET is_active = FALSE WHERE id = :id"),
        {"id": str(row["id"])},
    )
    await _sync_rooms_count(session, prop_id)
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="room.deactivated",
        entity_ref=row["room_number"],
        ip_address=_client_ip(request),
    )
    await session.commit()
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    await cache_delete_prefix(f"properties:{ctx.organization_id}")
    return {"status": "deactivated", "id": room_key}


@app.patch("/api/v1/rooms/{room_key}/housekeeping")
async def update_room_housekeeping(
    room_key: str,
    body: UpdateHousekeepingRequest,
    request: Request,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    if not (
        ctx.has_permission("operations:housekeeping")
        or ctx.has_permission("rooms:manage")
        or ctx.has_permission("operations:manage")
    ):
        raise HTTPException(status_code=403, detail="Housekeeping or Management permission required")
    await ensure_phase17_r2_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, property_id)
    prev = (
        await session.execute(
            text(
                """
                SELECT id, property_id, room_number, category, parent_unit_id, occupancy, housekeeping, operational_status
                FROM prop.rooms
                WHERE organization_id = :org_id AND property_id = :pid
                  AND (room_key = :rk OR room_number = :rk) AND is_active = TRUE
                FOR UPDATE
                """
            ),
            {"org_id": ctx.organization_id, "pid": prop_id, "rk": room_key},
        )
    ).mappings().first()
    if not prev:
        raise HTTPException(status_code=404, detail="Room not found")

    prev_op = derive_effective_operational_status(prev["occupancy"], prev["housekeeping"], prev["operational_status"])
    hk_clean = body.housekeeping.strip()
    if hk_clean == "Clean":
        target_op = "Inspected"
    elif hk_clean in ("Dirty", "Cleaning", "Inspected", "Maintenance"):
        target_op = hk_clean
    else:
        raise HTTPException(status_code=422, detail=f"Unsupported housekeeping state '{body.housekeeping}'")

    parent_hall_op: str | None = None
    parent_hall_label: str | None = None
    if prev["category"] == "dormitory_bed" and prev["parent_unit_id"]:
        hall = (
            await session.execute(
                text(
                    "SELECT room_number, unit_name, occupancy, housekeeping, operational_status "
                    "FROM prop.rooms WHERE id = :hid AND is_active = TRUE"
                ),
                {"hid": str(prev["parent_unit_id"])},
            )
        ).mappings().first()
        if hall:
            parent_hall_op = derive_effective_operational_status(
                hall["occupancy"], hall["housekeeping"], hall["operational_status"]
            )
            parent_hall_label = hall["unit_name"] or hall["room_number"]

    validate_room_status_transition(
        ctx,
        prev_op,
        target_op,
        f"Housekeeping update ({hk_clean})",
        category=prev["category"] or "standard_room",
        unit_label=prev["room_number"],
        parent_hall_status=parent_hall_op,
        parent_hall_label=parent_hall_label,
    )
    next_op, next_occ, next_hk = operational_status_to_flags(target_op)
    if hk_clean == "Clean":
        next_hk = "Clean"

    await session.execute(
        text(
            "UPDATE prop.rooms SET housekeeping = :hk, operational_status = :op, occupancy = :occ WHERE id = :id"
        ),
        {"hk": next_hk, "op": next_op, "occ": next_occ, "id": str(prev["id"])},
    )
    if next_op != prev_op:
        await record_room_status_change(
            session,
            organization_id=ctx.organization_id,
            property_id=prop_id,
            room_id=prev["id"],
            room_number=prev["room_number"],
            actor_id=ctx.user_id,
            actor_email=ctx.email,
            actor_name=ctx.full_name,
            actor_role=ctx.role,
            previous_state=prev_op,
            new_state=next_op,
            reason=f"Housekeeping readiness updated to {hk_clean}",
            source="housekeeping",
            ip_address=_client_ip(request),
        )
    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=prev["property_id"],
        aggregate_type="room",
        aggregate_id=UUID(str(prev["id"])),
        event_type="room.status_changed",
        payload={"room_key": room_key, "housekeeping": next_hk, "operationalStatus": next_op},
    )
    await session.commit()
    await cache_set_json(
        f"room_status:version:{prop_id}",
        {"ts": datetime.now(timezone.utc).isoformat(), "room": prev["room_number"], "status": next_op},
        ttl_seconds=3600,
    )
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    return {"id": room_key, "housekeeping": next_hk, "operationalStatus": next_op}


@app.post("/api/v1/rooms/{room_key}/toggle-ooo")
async def toggle_room_ooo(
    room_key: str,
    request: Request,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase17_r2_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, property_id)
    prev = (
        await session.execute(
            text(
                """
                SELECT id, property_id, room_number, occupancy, housekeeping, operational_status, category, parent_unit_id
                FROM prop.rooms
                WHERE organization_id = :org_id AND property_id = :pid
                  AND (room_key = :rk OR room_number = :rk) AND is_active = TRUE
                FOR UPDATE
                """
            ),
            {"org_id": ctx.organization_id, "pid": prop_id, "rk": room_key},
        )
    ).mappings().first()
    if not prev:
        raise HTTPException(status_code=404, detail="Room not found")

    prev_op = derive_effective_operational_status(prev["occupancy"], prev["housekeeping"], prev["operational_status"])
    is_blocked = prev_op in ("Blocked", "Out of Order", "Maintenance")
    target_status = "Available" if is_blocked else "Blocked"

    parent_hall_op: str | None = None
    parent_hall_label: str | None = None
    if prev["category"] == "dormitory_bed" and prev["parent_unit_id"]:
        hall = (
            await session.execute(
                text(
                    "SELECT room_number, unit_name, occupancy, housekeeping, operational_status "
                    "FROM prop.rooms WHERE id = :hid AND is_active = TRUE"
                ),
                {"hid": str(prev["parent_unit_id"])},
            )
        ).mappings().first()
        if hall:
            parent_hall_op = derive_effective_operational_status(
                hall["occupancy"], hall["housekeeping"], hall["operational_status"]
            )
            parent_hall_label = hall["unit_name"] or hall["room_number"]

    reason_text = "Returned to service" if is_blocked else "Marked Blocked from inventory"
    validate_room_status_transition(
        ctx,
        prev_op,
        target_status,
        reason_text,
        category=prev["category"] or "standard_room",
        unit_label=prev["room_number"],
        parent_hall_status=parent_hall_op,
        parent_hall_label=parent_hall_label,
    )

    next_op, next_occ, next_hk = operational_status_to_flags(target_status)
    await session.execute(
        text("UPDATE prop.rooms SET occupancy = :occ, housekeeping = :hk, operational_status = :op WHERE id = :id"),
        {"occ": next_occ, "hk": next_hk, "op": next_op, "id": str(prev["id"])},
    )
    await record_room_status_change(
        session,
        organization_id=ctx.organization_id,
        property_id=prop_id,
        room_id=prev["id"],
        room_number=prev["room_number"],
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_name=ctx.full_name,
        actor_role=ctx.role,
        previous_state=prev_op,
        new_state=next_op,
        reason=reason_text,
        source="manual",
        ip_address=_client_ip(request),
    )
    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=prev["property_id"],
        aggregate_type="room",
        aggregate_id=UUID(str(prev["id"])),
        event_type="room.status_changed",
        payload={"room_key": room_key, "occupancy": next_occ, "housekeeping": next_hk, "operationalStatus": next_op},
    )
    await session.commit()
    await cache_set_json(
        f"room_status:version:{prop_id}",
        {"ts": datetime.now(timezone.utc).isoformat(), "room": prev["room_number"], "status": next_op},
        ttl_seconds=3600,
    )
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    return {"id": room_key, "occupancy": next_occ, "housekeeping": next_hk, "operationalStatus": next_op}


# ---------------------------------------------------------------------------
# Rate Plans & Promo Codes + Quote Preview
# ---------------------------------------------------------------------------
@app.get("/api/v1/rate-plans")
async def list_rate_plans(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase23_b4_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT rp.id, rp.property_id, rp.room_type_id, rt.name AS room_type_name,
                       rp.name, rp.start_date, rp.end_date, rp.days_of_week,
                       rp.modifier_type, rp.modifier_value, rp.min_nights, rp.max_nights,
                       rp.priority, rp.is_active,
                       COALESCE(rp.rule_type, 'season') AS rule_type,
                       rp.advance_min_days, rp.advance_max_days,
                       COALESCE(rp.is_stackable, FALSE) AS is_stackable
                FROM prop.rate_plans rp
                LEFT JOIN prop.room_types rt ON rt.id = rp.room_type_id
                WHERE rp.organization_id = :org AND rp.property_id = :pid AND rp.is_active = TRUE
                ORDER BY rp.priority DESC, rp.start_date ASC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "propertyId": str(r["property_id"]),
            "roomTypeId": str(r["room_type_id"]) if r["room_type_id"] else None,
            "roomTypeName": r["room_type_name"] or "All Room Types",
            "name": r["name"],
            "startDate": r["start_date"].isoformat(),
            "endDate": r["end_date"].isoformat(),
            "daysOfWeek": list(r["days_of_week"] or [0, 1, 2, 3, 4, 5, 6]),
            "modifierType": r["modifier_type"],
            "modifierValue": float(r["modifier_value"]),
            "minNights": r["min_nights"],
            "maxNights": r["max_nights"],
            "priority": r["priority"],
            "ruleType": r["rule_type"] or "season",
            "advanceMinDays": r["advance_min_days"],
            "advanceMaxDays": r["advance_max_days"],
            "isStackable": bool(r["is_stackable"]),
        }
        for r in rows
    ]


@app.post("/api/v1/rate-plans", status_code=status.HTTP_201_CREATED)
async def create_rate_plan(
    body: CreateRatePlanRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    if body.endDate < body.startDate:
        raise HTTPException(status_code=422, detail="endDate must be on or after startDate")
    if body.modifierType not in ("fixed", "percent", "delta"):
        raise HTTPException(status_code=422, detail="modifierType must be 'fixed', 'percent', or 'delta'")

    await ensure_phase23_b4_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "rate_plans_promos")
    prop_id = await _resolve_property_id(session, ctx, body.propertyId)

    if body.roomTypeId:
        rt_ok = await session.execute(
            text("SELECT 1 FROM prop.room_types WHERE id = :id AND property_id = :pid AND organization_id = :org"),
            {"id": body.roomTypeId, "pid": prop_id, "org": ctx.organization_id},
        )
        if not rt_ok.first():
            raise HTTPException(status_code=404, detail="Room type not found in property")

    plan_id = str(uuid4())
    stack_flag = bool(body.isStackable or body.ruleType == "special_offer")
    await session.execute(
        text(
            """
            INSERT INTO prop.rate_plans (
                id, organization_id, property_id, room_type_id, name,
                start_date, end_date, days_of_week, modifier_type, modifier_value,
                min_nights, max_nights, priority, rule_type, advance_min_days,
                advance_max_days, is_stackable
            )
            VALUES (
                :id, :org, :pid, :rt_id, :name,
                :sd, :ed, CAST(:dow AS jsonb), :mtype, :mval,
                :min_n, :max_n, :prio, :rtype, :adv_min, :adv_max, :stack
            )
            """
        ),
        {
            "id": plan_id,
            "org": ctx.organization_id,
            "pid": prop_id,
            "rt_id": body.roomTypeId,
            "name": body.name.strip(),
            "sd": body.startDate,
            "ed": body.endDate,
            "dow": json.dumps(sorted(set(d for d in body.daysOfWeek if 0 <= d <= 6))),
            "mtype": body.modifierType,
            "mval": body.modifierValue,
            "min_n": body.minNights,
            "max_n": body.maxNights,
            "prio": body.priority,
            "rtype": body.ruleType,
            "adv_min": body.advanceMinDays,
            "adv_max": body.advanceMaxDays,
            "stack": stack_flag,
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="rate_plan.created",
        entity_ref=body.name.strip(),
        metadata={
            "modifierType": body.modifierType,
            "modifierValue": float(body.modifierValue),
            "ruleType": body.ruleType,
            "isStackable": stack_flag,
        },
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"id": plan_id, "name": body.name.strip(), "ruleType": body.ruleType, "status": "created"}


@app.delete("/api/v1/rate-plans/{plan_id}")
async def delete_rate_plan(
    plan_id: str,
    request: Request,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text(
                """
                UPDATE prop.rate_plans SET is_active = FALSE
                WHERE id = :id AND organization_id = :org
                RETURNING property_id, name
                """
            ),
            {"id": plan_id, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Rate plan not found")
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(row["property_id"]),
        action="rate_plan.deleted",
        entity_ref=row["name"],
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"status": "deleted", "id": plan_id}


@app.get("/api/v1/promo-codes")
async def list_promo_codes(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase23_b4_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT id, code, description, discount_type, discount_value,
                       valid_from, valid_to, max_uses, current_uses, is_active,
                       COALESCE(min_nights, 1) AS min_nights,
                       COALESCE(min_subtotal, 0) AS min_subtotal
                FROM prop.promo_codes
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                ORDER BY created_at DESC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "code": r["code"],
            "description": r["description"],
            "discountType": r["discount_type"],
            "discountValue": float(r["discount_value"]),
            "validFrom": r["valid_from"].isoformat() if r["valid_from"] else None,
            "validTo": r["valid_to"].isoformat() if r["valid_to"] else None,
            "maxUses": r["max_uses"],
            "currentUses": r["current_uses"],
            "minNights": int(r["min_nights"] or 1),
            "minSubtotal": float(r["min_subtotal"] or 0),
        }
        for r in rows
    ]


@app.post("/api/v1/promo-codes", status_code=status.HTTP_201_CREATED)
async def create_promo_code(
    body: CreatePromoCodeRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    if body.discountType not in ("percent", "fixed"):
        raise HTTPException(status_code=422, detail="discountType must be 'percent' or 'fixed'")
    if body.discountType == "percent" and body.discountValue > Decimal("100"):
        raise HTTPException(status_code=422, detail="Percent discount cannot exceed 100%")

    await ensure_phase23_b4_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "rate_plans_promos")
    prop_id = await _resolve_property_id(session, ctx, body.propertyId)
    code = re.sub(r"[^A-Z0-9_-]+", "", body.code.strip().upper())[:40]
    if len(code) < 2:
        raise HTTPException(status_code=422, detail="Promo code must be at least 2 alphanumeric characters")

    dup = await session.execute(
        text("SELECT 1 FROM prop.promo_codes WHERE property_id = :pid AND code = :c"),
        {"pid": prop_id, "c": code},
    )
    if dup.first():
        raise HTTPException(status_code=409, detail=f"Promo code '{code}' already exists")

    promo_id = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO prop.promo_codes (
                id, organization_id, property_id, code, description,
                discount_type, discount_value, valid_from, valid_to, max_uses,
                min_nights, min_subtotal
            )
            VALUES (:id, :org, :pid, :code, :desc, :dtype, :dval, :vf, :vt, :mu, :mn, :ms)
            """
        ),
        {
            "id": promo_id,
            "org": ctx.organization_id,
            "pid": prop_id,
            "code": code,
            "desc": body.description.strip(),
            "dtype": body.discountType,
            "dval": body.discountValue,
            "vf": body.validFrom,
            "vt": body.validTo,
            "mu": body.maxUses,
            "mn": body.minNights,
            "ms": body.minSubtotal,
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="promo_code.created",
        entity_ref=code,
        metadata={"discountType": body.discountType, "discountValue": float(body.discountValue)},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"id": promo_id, "code": code, "status": "created"}


@app.delete("/api/v1/promo-codes/{promo_id}")
async def delete_promo_code(
    promo_id: str,
    request: Request,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text(
                """
                UPDATE prop.promo_codes SET is_active = FALSE
                WHERE id = :id AND organization_id = :org
                RETURNING property_id, code
                """
            ),
            {"id": promo_id, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Promo code not found")
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(row["property_id"]),
        action="promo_code.deleted",
        entity_ref=row["code"],
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"status": "deleted", "id": promo_id}


@app.get("/api/v1/packages")
async def list_packages(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase23_b4_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT p.id, p.code, p.name, p.description, p.meal_plan_code, p.included_items,
                       p.pricing_mode, p.adult_price, p.child_price, p.flat_price, p.discount_pct,
                       p.min_nights, p.valid_from, p.valid_to, p.room_type_id,
                       COALESCE(rt.name, 'All Room Types') AS room_type_name
                FROM prop.packages p
                LEFT JOIN prop.room_types rt ON rt.id = p.room_type_id
                WHERE p.organization_id = :org AND p.property_id = :pid AND p.is_active = TRUE
                ORDER BY p.created_at DESC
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
            "mealPlanCode": r["meal_plan_code"],
            "includedItems": list(r["included_items"] or []),
            "pricingMode": r["pricing_mode"],
            "adultPrice": float(r["adult_price"] or 0),
            "childPrice": float(r["child_price"] or 0),
            "flatPrice": float(r["flat_price"] or 0),
            "discountPct": float(r["discount_pct"] or 0),
            "minNights": int(r["min_nights"] or 1),
            "validFrom": r["valid_from"].isoformat() if r["valid_from"] else None,
            "validTo": r["valid_to"].isoformat() if r["valid_to"] else None,
            "roomTypeId": str(r["room_type_id"]) if r["room_type_id"] else None,
            "roomTypeName": r["room_type_name"],
        }
        for r in rows
    ]


@app.post("/api/v1/packages", status_code=status.HTTP_201_CREATED)
async def create_package(
    body: CreatePackageRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase23_b4_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, body.propertyId)
    code = re.sub(r"[^A-Z0-9_-]+", "_", body.code.strip().upper())[:32]
    if len(code) < 2:
        raise HTTPException(status_code=422, detail="Package code must be at least 2 characters")

    pkg_id = str(uuid4())
    row = (
        await session.execute(
            text(
                """
                INSERT INTO prop.packages (
                    id, organization_id, property_id, code, name, description,
                    meal_plan_code, included_items, pricing_mode,
                    adult_price, child_price, flat_price, discount_pct,
                    min_nights, valid_from, valid_to, room_type_id, is_active
                )
                VALUES (
                    :id, :org, :pid, :code, :nm, :desc,
                    :mpc, CAST(:items AS jsonb), :pmode,
                    :ap, :cp, :fp, :dpct,
                    :mn, :vf, :vt, :rtid, TRUE
                )
                ON CONFLICT (property_id, code) DO UPDATE SET
                    name = EXCLUDED.name,
                    description = EXCLUDED.description,
                    meal_plan_code = EXCLUDED.meal_plan_code,
                    included_items = EXCLUDED.included_items,
                    pricing_mode = EXCLUDED.pricing_mode,
                    adult_price = EXCLUDED.adult_price,
                    child_price = EXCLUDED.child_price,
                    flat_price = EXCLUDED.flat_price,
                    discount_pct = EXCLUDED.discount_pct,
                    min_nights = EXCLUDED.min_nights,
                    valid_from = EXCLUDED.valid_from,
                    valid_to = EXCLUDED.valid_to,
                    room_type_id = EXCLUDED.room_type_id,
                    is_active = TRUE
                RETURNING id, code, name, pricing_mode
                """
            ),
            {
                "id": pkg_id,
                "org": ctx.organization_id,
                "pid": prop_id,
                "code": code,
                "nm": body.name.strip(),
                "desc": body.description.strip(),
                "mpc": body.mealPlanCode.strip().upper() if body.mealPlanCode else None,
                "items": json.dumps([i.strip() for i in body.includedItems if i.strip()]),
                "pmode": body.pricingMode,
                "ap": body.adultPrice,
                "cp": body.childPrice,
                "fp": body.flatPrice,
                "dpct": body.discountPct,
                "mn": body.minNights,
                "vf": body.validFrom,
                "vt": body.validTo,
                "rtid": body.roomTypeId,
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
        action="package.upserted",
        entity_ref=code,
        metadata={"name": body.name.strip(), "pricingMode": body.pricingMode},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"id": str(row["id"]), "code": row["code"], "name": row["name"], "status": "saved"}


@app.delete("/api/v1/packages/{pkg_id}")
async def delete_package(
    pkg_id: str,
    request: Request,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase23_b4_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text(
                """
                UPDATE prop.packages SET is_active = FALSE
                WHERE id = :id AND organization_id = :org
                RETURNING property_id, code
                """
            ),
            {"id": pkg_id, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Package not found")
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(row["property_id"]),
        action="package.deleted",
        entity_ref=row["code"],
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"status": "deleted", "id": pkg_id}


# ---------------------------------------------------------------------------
# B8 Cancellation Policy Engine (Days Before Arrival Tiers & Preview)
# ---------------------------------------------------------------------------
class CancellationTierInput(BaseModel):
    minDaysBefore: int = Field(ge=0, le=3650)
    maxDaysBefore: int | None = Field(default=None, ge=0, le=3650)
    feeType: str = Field(pattern="^(free|first_night|n_nights|percent_total|fixed|full_stay)$")
    feeValue: float = Field(default=0.0, ge=0.0)
    label: str = Field(default="", max_length=120)


class CreateCancellationPolicyRequest(BaseModel):
    propertyId: str | None = None
    name: str = Field(min_length=2, max_length=140)
    code: str = Field(default="", max_length=32)
    description: str = Field(default="", max_length=400)
    channel: str = Field(default="All", max_length=32)
    roomTypeId: str | None = None
    isDefault: bool = False
    noShowFeeType: str = Field(default="first_night", pattern="^(free|first_night|n_nights|percent_total|fixed|full_stay)$")
    noShowFeeValue: float = Field(default=1.0, ge=0.0)
    tiers: list[CancellationTierInput] = Field(min_length=1, max_length=20)


class UpdateCancellationPolicyRequest(BaseModel):
    name: str | None = Field(default=None, min_length=2, max_length=140)
    description: str | None = Field(default=None, max_length=400)
    channel: str | None = Field(default=None, max_length=32)
    roomTypeId: str | None = None
    isDefault: bool | None = None
    noShowFeeType: str | None = Field(default=None, pattern="^(free|first_night|n_nights|percent_total|fixed|full_stay)$")
    noShowFeeValue: float | None = Field(default=None, ge=0.0)
    tiers: list[CancellationTierInput] | None = None


class CancelPreviewRequest(BaseModel):
    propertyId: str | None = None
    policyId: str | None = None
    checkInDate: date
    cancelDate: date | None = None
    totalAmount: float = Field(gt=0)
    nightlyRate: float = Field(default=0.0, ge=0.0)
    nights: int = Field(default=1, ge=1, le=365)
    paidAmount: float = Field(default=0.0, ge=0.0)


@app.get("/api/v1/cancellation-policies")
async def list_cancellation_policies(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase27_b8_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT cp.id, cp.code, cp.name, cp.description, cp.channel, cp.room_type_id,
                       COALESCE(rt.name, 'All Room Types') AS room_type_name,
                       cp.is_default, cp.tiers, cp.no_show_fee_type, cp.no_show_fee_value
                FROM prop.cancellation_policies cp
                LEFT JOIN prop.room_types rt ON rt.id = cp.room_type_id
                WHERE cp.organization_id = :org AND cp.property_id = :pid AND cp.is_active = TRUE
                ORDER BY cp.is_default DESC, cp.created_at DESC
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
            "channel": r["channel"] or "All",
            "roomTypeId": str(r["room_type_id"]) if r["room_type_id"] else None,
            "roomTypeName": r["room_type_name"],
            "isDefault": bool(r["is_default"]),
            "tiers": list(r["tiers"] or []),
            "noShowFeeType": r["no_show_fee_type"],
            "noShowFeeValue": float(r["no_show_fee_value"] or 0),
        }
        for r in rows
    ]


@app.post("/api/v1/cancellation-policies", status_code=status.HTTP_201_CREATED)
async def create_cancellation_policy(
    body: CreateCancellationPolicyRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase27_b8_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, body.propertyId)

    if body.isDefault:
        await session.execute(
            text(
                "UPDATE prop.cancellation_policies SET is_default = FALSE "
                "WHERE organization_id = :org AND property_id = :pid"
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )

    pid = str(uuid4())
    code = (body.code.strip().upper() or f"CXL-{secrets.token_hex(2).upper()}")[:32]
    tiers_json = json.dumps([t.model_dump() for t in body.tiers])

    await session.execute(
        text(
            """
            INSERT INTO prop.cancellation_policies (
                id, organization_id, property_id, code, name, description,
                channel, room_type_id, is_default, tiers, no_show_fee_type, no_show_fee_value
            )
            VALUES (
                :id, :org, :pid, :code, :nm, :desc,
                :ch, :rtid, :isdef, CAST(:tiers AS jsonb), :nsft, :nsfv
            )
            """
        ),
        {
            "id": pid,
            "org": ctx.organization_id,
            "pid": prop_id,
            "code": code,
            "nm": body.name.strip(),
            "desc": body.description.strip(),
            "ch": body.channel.strip() or "All",
            "rtid": body.roomTypeId,
            "isdef": body.isDefault,
            "tiers": tiers_json,
            "nsft": body.noShowFeeType,
            "nsfv": body.noShowFeeValue,
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="cancellation_policy.created",
        entity_ref=code,
        metadata={"name": body.name.strip(), "isDefault": body.isDefault, "tiersCount": len(body.tiers)},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"id": pid, "code": code, "name": body.name.strip(), "isDefault": body.isDefault}


@app.patch("/api/v1/cancellation-policies/{policy_id}")
async def update_cancellation_policy(
    policy_id: str,
    body: UpdateCancellationPolicyRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase27_b8_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    cur = (
        await session.execute(
            text("SELECT property_id, name FROM prop.cancellation_policies WHERE id = :id AND organization_id = :org AND is_active = TRUE"),
            {"id": policy_id, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not cur:
        raise HTTPException(status_code=404, detail="Cancellation policy not found")

    if body.isDefault is True:
        await session.execute(
            text(
                "UPDATE prop.cancellation_policies SET is_default = FALSE "
                "WHERE organization_id = :org AND property_id = :pid"
            ),
            {"org": ctx.organization_id, "pid": str(cur["property_id"])},
        )

    tiers_json = json.dumps([t.model_dump() for t in body.tiers]) if body.tiers is not None else None
    await session.execute(
        text(
            """
            UPDATE prop.cancellation_policies
            SET name = COALESCE(:nm, name),
                description = COALESCE(:desc, description),
                channel = COALESCE(:ch, channel),
                room_type_id = COALESCE(:rtid, room_type_id),
                is_default = COALESCE(:isdef, is_default),
                no_show_fee_type = COALESCE(:nsft, no_show_fee_type),
                no_show_fee_value = COALESCE(:nsfv, no_show_fee_value),
                tiers = CASE WHEN :tiers IS NOT NULL THEN CAST(:tiers AS jsonb) ELSE tiers END,
                updated_at = NOW()
            WHERE id = :id AND organization_id = :org
            """
        ),
        {
            "id": policy_id,
            "org": ctx.organization_id,
            "nm": body.name.strip() if body.name else None,
            "desc": body.description.strip() if body.description is not None else None,
            "ch": body.channel.strip() if body.channel else None,
            "rtid": body.roomTypeId,
            "isdef": body.isDefault,
            "nsft": body.noShowFeeType,
            "nsfv": body.noShowFeeValue,
            "tiers": tiers_json,
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(cur["property_id"]),
        action="cancellation_policy.updated",
        entity_ref=policy_id,
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"id": policy_id, "status": "updated"}


@app.delete("/api/v1/cancellation-policies/{policy_id}")
async def delete_cancellation_policy(
    policy_id: str,
    request: Request,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase27_b8_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text(
                "UPDATE prop.cancellation_policies SET is_active = FALSE, is_default = FALSE "
                "WHERE id = :id AND organization_id = :org RETURNING property_id, code"
            ),
            {"id": policy_id, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Cancellation policy not found")
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(row["property_id"]),
        action="cancellation_policy.deleted",
        entity_ref=row["code"] or policy_id,
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"status": "deleted", "id": policy_id}


@app.post("/api/v1/cancellation-policies/preview")
async def preview_cancellation_policy(
    body: CancelPreviewRequest,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Live B8 calculator preview: penalty fee & refund due for a reservation & cancel date."""
    await ensure_phase27_b8_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, body.propertyId)

    if body.policyId:
        pol_row = (
            await session.execute(
                text(
                    "SELECT id, name, description, tiers, no_show_fee_type, no_show_fee_value "
                    "FROM prop.cancellation_policies WHERE id = :id AND organization_id = :org AND is_active = TRUE"
                ),
                {"id": body.policyId, "org": ctx.organization_id},
            )
        ).mappings().first()
    else:
        pol_row = (
            await session.execute(
                text(
                    "SELECT id, name, description, tiers, no_show_fee_type, no_show_fee_value "
                    "FROM prop.cancellation_policies WHERE organization_id = :org AND property_id = :pid "
                    "AND is_active = TRUE ORDER BY is_default DESC, created_at DESC LIMIT 1"
                ),
                {"org": ctx.organization_id, "pid": prop_id},
            )
        ).mappings().first()

    spec = (
        CancellationPolicySpec(
            id=str(pol_row["id"]),
            name=pol_row["name"],
            description=pol_row.get("description") or "",
            tiers=parse_policy_tiers(pol_row.get("tiers") or []),
            no_show_fee_type=pol_row.get("no_show_fee_type") or "first_night",
            no_show_fee_value=Decimal(str(pol_row.get("no_show_fee_value") or 1)),
        )
        if pol_row
        else None
    )
    ev = evaluate_cancellation_policy(
        policy=spec,
        check_in_date=body.checkInDate,
        cancel_date=body.cancelDate,
        total_amount=body.totalAmount,
        nightly_rate=body.nightlyRate,
        nights=body.nights,
        paid_amount=body.paidAmount,
    )
    return {
        "policyId": spec.id if spec else None,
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


@app.post("/api/v1/rate-plans/quote")
async def preview_rate_quote(
    body: QuotePreviewRequest,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Live commercial Decimal rate calculator preview (per room type, night, person count, offers, packages & promo)."""
    if body.checkOut <= body.checkIn:
        raise HTTPException(status_code=422, detail="checkOut must be after checkIn")

    await ensure_phase12a_schema(session)
    await ensure_phase23_b4_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, body.propertyId)

    prop = (
        await session.execute(
            text(
                """
                SELECT currency_code, tax_mode, tax_rate_pct, service_charge_pct
                FROM prop.properties WHERE id = :pid AND organization_id = :org
                """
            ),
            {"pid": prop_id, "org": ctx.organization_id},
        )
    ).mappings().first()
    rt = (
        await session.execute(
            text(
                """
                SELECT id, name, base_rate,
                       COALESCE(min_rate_floor, 0) AS min_rate_floor,
                       COALESCE(max_rate_ceiling, 100000) AS max_rate_ceiling,
                       COALESCE(base_occupancy, 2) AS base_occupancy,
                       COALESCE(extra_adult_rate, 0) AS extra_adult_rate,
                       COALESCE(extra_child_rate, 0) AS extra_child_rate
                FROM prop.room_types
                WHERE id = :rt_id AND property_id = :pid AND organization_id = :org AND is_active = TRUE
                """
            ),
            {"rt_id": body.roomTypeId, "pid": prop_id, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not prop or not rt:
        raise HTTPException(status_code=404, detail="Property or room type not found")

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
                WHERE property_id = :pid AND organization_id = :org AND is_active = TRUE
                """
            ),
            {"pid": prop_id, "org": ctx.organization_id},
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

    cal_rows = (
        await session.execute(
            text(
                """
                SELECT stay_date, override_rate
                FROM prop.rate_restrictions
                WHERE organization_id = :org AND property_id = :pid AND room_type_id = :rtid
                  AND stay_date >= :ci AND stay_date < :co AND override_rate IS NOT NULL
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "rtid": str(rt["id"]), "ci": body.checkIn, "co": body.checkOut},
        )
    ).mappings().all()
    date_overrides = {r["stay_date"]: Decimal(str(r["override_rate"])) for r in cal_rows}

    promo_rule: PromoRule | None = None
    if body.promoCode:
        pr = (
            await session.execute(
                text(
                    """
                    SELECT code, discount_type, discount_value, valid_from, valid_to,
                           max_uses, current_uses, is_active,
                           COALESCE(min_nights, 1) AS min_nights,
                           COALESCE(min_subtotal, 0) AS min_subtotal
                    FROM prop.promo_codes
                    WHERE property_id = :pid AND organization_id = :org AND code = :c AND is_active = TRUE
                    """
                ),
                {"pid": prop_id, "org": ctx.organization_id, "c": body.promoCode.strip().upper()},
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

    pkg_rule: PackageRule | None = None
    if body.packageCode:
        pk = (
            await session.execute(
                text(
                    """
                    SELECT code, name, pricing_mode, adult_price, child_price, flat_price,
                           discount_pct, meal_plan_code, min_nights, valid_from, valid_to,
                           room_type_id, is_active
                    FROM prop.packages
                    WHERE organization_id = :org AND property_id = :pid AND UPPER(code) = :c AND is_active = TRUE
                    LIMIT 1
                    """
                ),
                {"org": ctx.organization_id, "pid": prop_id, "c": body.packageCode.strip().upper()},
            )
        ).mappings().first()
        if pk:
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

    meal_ad_supp = Decimal("0.00")
    meal_ch_supp = Decimal("0.00")
    if not pkg_rule and body.mealPlanCode and body.mealPlanCode.strip().upper() != "RO":
        mp = (
            await session.execute(
                text(
                    """
                    SELECT adult_supplement, child_supplement
                    FROM prop.meal_plans
                    WHERE organization_id = :org AND property_id = :pid
                      AND UPPER(code) = :mc AND is_active = TRUE
                    LIMIT 1
                    """
                ),
                {"org": ctx.organization_id, "pid": prop_id, "mc": body.mealPlanCode.strip().upper()},
            )
        ).mappings().first()
        if mp:
            meal_ad_supp = Decimal(str(mp["adult_supplement"] or 0))
            meal_ch_supp = Decimal(str(mp["child_supplement"] or 0))

    quote = calculate_stay_quote(
        base_rate=Decimal(str(rt["base_rate"])),
        check_in=body.checkIn,
        check_out=body.checkOut,
        room_type_id=str(rt["id"]),
        rate_plans=rules,
        promo=promo_rule,
        tax_rate_pct=Decimal(str(prop["tax_rate_pct"] or 0)),
        service_charge_pct=Decimal(str(prop["service_charge_pct"] or 0)),
        tax_mode=prop["tax_mode"] or "exclusive",
        date_overrides=date_overrides or None,
        rate_floor=Decimal(str(rt["min_rate_floor"] or 0)),
        rate_ceiling=Decimal(str(rt["max_rate_ceiling"] or 100000)),
        adults=body.adults,
        children=body.children,
        base_occupancy=int(rt["base_occupancy"] or 2),
        extra_adult_rate=Decimal(str(rt["extra_adult_rate"] or 0)),
        extra_child_rate=Decimal(str(rt["extra_child_rate"] or 0)),
        meal_supplement_per_night=meal_ad_supp,
        meal_child_supplement_per_night=meal_ch_supp,
        multiply_meal_by_party=True,
        package=pkg_rule,
    )
    return {
        "currencyCode": prop["currency_code"],
        "roomTypeName": rt["name"],
        "nights": quote.nights,
        "adults": body.adults,
        "children": body.children,
        "nightlyBreakdown": [
            {
                "date": n.stay_date.isoformat(),
                "baseRate": float(n.base_rate),
                "roomRate": float(n.room_rate),
                "occupancySurcharge": float(n.occupancy_surcharge),
                "packageSurcharge": float(n.package_surcharge),
                "effectiveRate": float(n.effective_rate),
                "appliedPlan": n.applied_plan,
                "offerApplied": n.offer_applied,
            }
            for n in quote.nightly_breakdown
        ],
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
    }


# ---------------------------------------------------------------------------
# Boutique Hotel Website Builder (Photos, Story, Amenities & Guest Reviews)
# ---------------------------------------------------------------------------
class WebsitePhotoItem(BaseModel):
    id: str = Field(min_length=1, max_length=64)
    url: str = Field(min_length=5, max_length=500_000)
    caption: str = Field(default="", max_length=160)


class WebsiteReviewItem(BaseModel):
    id: str = Field(min_length=1, max_length=64)
    guestName: str = Field(min_length=2, max_length=120)
    country: str = Field(default="", max_length=80)
    rating: int = Field(default=5, ge=1, le=5)
    quote: str = Field(min_length=5, max_length=1000)
    source: str = Field(default="Google", max_length=40)
    date: str = Field(default="", max_length=32)


class UpdateWebsiteRequest(BaseModel):
    tagline: str = Field(default="", max_length=200)
    about: str = Field(default="", max_length=4000)
    theme: str = Field(default="emerald", max_length=24)
    amenities: list[str] = Field(default_factory=list)
    instagram: str = Field(default="", max_length=255)
    contactEmail: str = Field(default="", max_length=160)
    heroImage: str = Field(default="", max_length=500_000)
    gallery: list[WebsitePhotoItem] = Field(default_factory=list, max_length=8)
    reviews: list[WebsiteReviewItem] = Field(default_factory=list, max_length=24)
    roomTypeImages: dict[str, str] = Field(default_factory=dict)


@app.get("/api/v1/properties/{slug}/website")
async def get_property_website(
    slug: str,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Fetch boutique hotel website content, uploaded photos, room photos, and featured reviews."""
    await ensure_phase7_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "hotel_website")
    row = (
        await session.execute(
            text(
                """
                SELECT id, slug, name, city, country, address, currency_code,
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
                WHERE organization_id = :org AND (slug = :slug OR CAST(id AS text) = :slug)
                LIMIT 1
                """
            ),
            {"org": ctx.organization_id, "slug": slug},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Property not found")

    rt_rows = (
        await session.execute(
            text(
                """
                SELECT id, code, name, base_rate, COALESCE(image_url, '') AS image_url
                FROM prop.room_types
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                ORDER BY base_rate ASC
                """
            ),
            {"org": ctx.organization_id, "pid": str(row["id"])},
        )
    ).mappings().all()

    return {
        "slug": row["slug"],
        "name": row["name"],
        "city": row["city"] or "",
        "country": row["country"] or "",
        "tagline": row["website_tagline"] or "",
        "about": row["website_about"] or "",
        "theme": row["website_theme"] or "emerald",
        "amenities": list(row["website_amenities"] or []),
        "instagram": row["website_instagram"] or "",
        "contactEmail": row["website_email"] or "",
        "whatsappPhone": row["owner_phone"] or "",
        "googleReviewUrl": row["google_review_url"] or "",
        "mapUrl": row["map_url"] or "",
        "heroImage": row["website_hero_image"] or "",
        "gallery": list(row["website_gallery"] or []),
        "reviews": list(row["website_reviews"] or []),
        "roomTypes": [
            {
                "id": str(rt["id"]),
                "code": rt["code"],
                "name": rt["name"],
                "baseRate": float(rt["base_rate"] or 0),
                "imageUrl": rt["image_url"] or "",
            }
            for rt in rt_rows
        ],
    }


@app.put("/api/v1/properties/{slug}/website")
async def update_property_website(
    slug: str,
    body: UpdateWebsiteRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("property:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    """Save & publish boutique hotel website (photos, room photos, story, theme, amenities, reviews)."""
    await ensure_phase7_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "hotel_website")
    theme = body.theme.strip().lower()
    if theme not in ("emerald", "coastal", "terracotta", "charcoal"):
        theme = "emerald"

    clean_amenities = [a.strip()[:60] for a in body.amenities if a.strip()][:20]
    gallery_json = json.dumps([g.model_dump() for g in body.gallery[:8]])
    reviews_json = json.dumps([r.model_dump() for r in body.reviews[:24]])

    res = (
        await session.execute(
            text(
                """
                UPDATE prop.properties
                SET website_tagline = :tag,
                    website_about = :abt,
                    website_theme = :thm,
                    website_amenities = CAST(:amen AS jsonb),
                    website_instagram = :ig,
                    website_email = :em,
                    website_hero_image = :hero,
                    website_gallery = CAST(:gal AS jsonb),
                    website_reviews = CAST(:rev AS jsonb)
                WHERE organization_id = :org AND (slug = :slug OR CAST(id AS text) = :slug)
                RETURNING id, slug
                """
            ),
            {
                "tag": body.tagline.strip(),
                "abt": body.about.strip(),
                "thm": theme,
                "amen": json.dumps(clean_amenities),
                "ig": body.instagram.strip(),
                "em": body.contactEmail.strip(),
                "hero": body.heroImage.strip(),
                "gal": gallery_json,
                "rev": reviews_json,
                "org": ctx.organization_id,
                "slug": slug,
            },
        )
    ).mappings().first()
    if not res:
        raise HTTPException(status_code=404, detail="Property not found")

    prop_id = str(res["id"])
    for rt_id, img_url in (body.roomTypeImages or {}).items():
        if len(img_url) <= 500_000:
            await session.execute(
                text(
                    """
                    UPDATE prop.room_types
                    SET image_url = :img
                    WHERE id = :rtid AND organization_id = :org AND property_id = :pid
                    """
                ),
                {"img": img_url.strip(), "rtid": rt_id, "org": ctx.organization_id, "pid": prop_id},
            )

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="property.website_published",
        entity_ref=res["slug"],
        metadata={"theme": theme, "galleryCount": len(body.gallery[:8]), "reviewCount": len(body.reviews[:24])},
        ip_address=_client_ip(request),
    )
    await session.commit()
    await cache_delete_prefix(f"pub:hotel:{res['slug']}")
    return {
        "status": "published",
        "slug": res["slug"],
        "websiteUrl": f"https://vorwik.com/hotel/{res['slug']}",
        "bookingUrl": f"https://vorwik.com/book/{res['slug']}",
    }
