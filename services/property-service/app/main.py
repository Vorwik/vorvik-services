from __future__ import annotations

import importlib.util
import json
import re
import secrets
import sys
from contextlib import asynccontextmanager
from datetime import date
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
from vorvik_shared.entitlements import require_feature, require_quota
from vorvik_shared.observability import setup_observability
from vorvik_shared.phase7_schema import ensure_phase7_schema
from vorvik_shared.phase12a_schema import ensure_phase12a_schema
from vorvik_shared.pricing import PromoRule, RatePlanRule, calculate_stay_quote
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


class RoomTypeCreateRequest(BaseModel):
    propertyId: str | None = None
    code: str = Field(min_length=1, max_length=32)
    name: str = Field(min_length=2, max_length=120)
    description: str = Field(default="", max_length=1000)
    baseRate: Decimal = Field(ge=Decimal("0"))
    minRateFloor: Decimal = Field(default=Decimal("0.00"), ge=Decimal("0"))
    maxRateCeiling: Decimal = Field(default=Decimal("100000.00"), ge=Decimal("1"))
    maxAdults: int = Field(default=2, ge=1, le=20)
    maxChildren: int = Field(default=1, ge=0, le=20)
    bedConfig: str = Field(default="Queen Bed", max_length=120)
    sizeSqm: int = Field(default=26, ge=5, le=2000)
    amenities: list[str] = Field(default_factory=list)


class RoomTypeUpdateRequest(BaseModel):
    name: str | None = None
    description: str | None = None
    baseRate: Decimal | None = Field(default=None, ge=Decimal("0"))
    minRateFloor: Decimal | None = Field(default=None, ge=Decimal("0"))
    maxRateCeiling: Decimal | None = Field(default=None, ge=Decimal("1"))
    maxAdults: int | None = Field(default=None, ge=1, le=20)
    maxChildren: int | None = Field(default=None, ge=0, le=20)
    bedConfig: str | None = None
    sizeSqm: int | None = Field(default=None, ge=5, le=2000)
    amenities: list[str] | None = None


class CreateRoomRequest(BaseModel):
    propertyId: str | None = None
    roomNumber: str = Field(min_length=1, max_length=32)
    roomTypeId: str
    floor: int = Field(default=1, ge=-5, le=200)
    details: str = Field(default="", max_length=255)
    baseRateOverride: Decimal | None = Field(default=None, ge=Decimal("0"))


class BulkCreateRoomsRequest(BaseModel):
    propertyId: str | None = None
    roomTypeId: str
    floor: int = Field(ge=-5, le=200)
    startNumber: int = Field(ge=1, le=99999)
    count: int = Field(ge=1, le=100)
    prefix: str = Field(default="RM ", max_length=12)
    details: str = Field(default="", max_length=255)


class UpdateRoomRequest(BaseModel):
    roomNumber: str | None = None
    roomTypeId: str | None = None
    floor: int | None = None
    details: str | None = None
    baseRateOverride: Decimal | None = None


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
    priority: int = Field(default=10, ge=1, le=100)


class CreatePromoCodeRequest(BaseModel):
    propertyId: str | None = None
    code: str = Field(min_length=2, max_length=40)
    description: str = Field(default="", max_length=200)
    discountType: str = Field(default="percent")  # percent | fixed
    discountValue: Decimal = Field(ge=Decimal("0"))
    validFrom: date | None = None
    validTo: date | None = None
    maxUses: int | None = Field(default=None, ge=1)


class QuotePreviewRequest(BaseModel):
    propertyId: str | None = None
    roomTypeId: str
    checkIn: date
    checkOut: date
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
                       COALESCE(returning_promo_code, '') AS returning_promo_code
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
                    returning_promo_code = COALESCE(:ret_promo, returning_promo_code)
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
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT rt.id, rt.property_id, rt.code, rt.name, rt.description, rt.base_rate,
                       COALESCE(rt.min_rate_floor, 0) AS min_rate_floor,
                       COALESCE(rt.max_rate_ceiling, 100000) AS max_rate_ceiling,
                       rt.max_adults, rt.max_children, rt.bed_config, rt.size_sqm, rt.amenities,
                       (SELECT COUNT(*) FROM prop.rooms r WHERE r.room_type_id = rt.id AND r.is_active = TRUE) AS room_count
                FROM prop.room_types rt
                WHERE rt.organization_id = :org AND rt.property_id = :pid AND rt.is_active = TRUE
                ORDER BY rt.base_rate ASC, rt.name ASC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()

    return [
        {
            "id": str(r["id"]),
            "propertyId": str(r["property_id"]),
            "code": r["code"],
            "name": r["name"],
            "description": r["description"],
            "baseRate": float(r["base_rate"]),
            "minRateFloor": float(r["min_rate_floor"] or 0),
            "maxRateCeiling": float(r["max_rate_ceiling"] or 100000),
            "maxAdults": r["max_adults"],
            "maxChildren": r["max_children"],
            "bedConfig": r["bed_config"],
            "sizeSqm": r["size_sqm"],
            "amenities": list(r["amenities"] or []),
            "roomCount": int(r["room_count"] or 0),
        }
        for r in rows
    ]


@app.post("/api/v1/room-types", status_code=status.HTTP_201_CREATED)
async def create_room_type(
    body: RoomTypeCreateRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12a_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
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
                id, organization_id, property_id, code, name, description,
                base_rate, min_rate_floor, max_rate_ceiling, max_adults, max_children, bed_config, size_sqm, amenities
            )
            VALUES (
                :id, :org, :pid, :code, :name, :desc,
                :rate, :rfloor, :rceil, :adults, :children, :bed, :sqm, CAST(:amen AS jsonb)
            )
            """
        ),
        {
            "id": rt_id,
            "org": ctx.organization_id,
            "pid": prop_id,
            "code": code,
            "name": body.name.strip(),
            "desc": body.description.strip(),
            "rate": body.baseRate,
            "rfloor": body.minRateFloor,
            "rceil": body.maxRateCeiling,
            "adults": body.maxAdults,
            "children": body.maxChildren,
            "bed": body.bedConfig.strip(),
            "sqm": body.sizeSqm,
            "amen": json.dumps(body.amenities),
        },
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
        metadata={"name": body.name.strip(), "baseRate": float(body.baseRate)},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {
        "id": rt_id,
        "propertyId": prop_id,
        "code": code,
        "name": body.name.strip(),
        "description": body.description.strip(),
        "baseRate": float(body.baseRate),
        "minRateFloor": float(body.minRateFloor),
        "maxRateCeiling": float(body.maxRateCeiling),
        "maxAdults": body.maxAdults,
        "maxChildren": body.maxChildren,
        "bedConfig": body.bedConfig.strip(),
        "sizeSqm": body.sizeSqm,
        "amenities": body.amenities,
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
    await set_tenant_rls_context(session, ctx.organization_id)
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
                    description = COALESCE(:desc, description),
                    base_rate = COALESCE(:rate, base_rate),
                    min_rate_floor = COALESCE(:rfloor, min_rate_floor),
                    max_rate_ceiling = COALESCE(:rceil, max_rate_ceiling),
                    max_adults = COALESCE(:adults, max_adults),
                    max_children = COALESCE(:children, max_children),
                    bed_config = COALESCE(:bed, bed_config),
                    size_sqm = COALESCE(:sqm, size_sqm),
                    amenities = COALESCE(CAST(:amen AS jsonb), amenities)
                WHERE organization_id = :org AND id = :id AND is_active = TRUE
                RETURNING id, property_id, code, name, description, base_rate,
                          min_rate_floor, max_rate_ceiling,
                          max_adults, max_children, bed_config, size_sqm, amenities
                """
            ),
            {
                "name": body.name.strip() if body.name else None,
                "desc": body.description.strip() if body.description is not None else None,
                "rate": body.baseRate,
                "rfloor": body.minRateFloor,
                "rceil": body.maxRateCeiling,
                "adults": body.maxAdults,
                "children": body.maxChildren,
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
        "description": row["description"],
        "baseRate": float(row["base_rate"]),
        "minRateFloor": float(row["min_rate_floor"] or 0),
        "maxRateCeiling": float(row["max_rate_ceiling"] or 100000),
        "maxAdults": row["max_adults"],
        "maxChildren": row["max_children"],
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
            detail=f"Cannot delete room type with {linked} active rooms. Reassign or deactivate those rooms first.",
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
# Rooms CRUD + Bulk Room Generator
# ---------------------------------------------------------------------------
@app.get("/api/v1/rooms")
async def list_rooms(
    response: Response,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, property_id)
    cache_key = f"rooms:{ctx.organization_id}:{prop_id}"
    cached = await cache_get_json(cache_key)
    if cached is not None:
        response.headers["X-Cache"] = "HIT"
        return cached

    rows = (
        await session.execute(
            text(
                """
                SELECT r.id, r.property_id, r.room_type_id, r.room_key, r.room_number,
                       r.room_type, r.floor, r.details, r.occupancy, r.housekeeping,
                       r.occupant_or_note, r.current_reservation,
                       COALESCE(r.base_rate_override, rt.base_rate, 0) AS effective_rate,
                       r.base_rate_override
                FROM prop.rooms r
                LEFT JOIN prop.room_types rt ON rt.id = r.room_type_id
                WHERE r.organization_id = :org_id AND r.property_id = :pid AND r.is_active = TRUE
                ORDER BY r.floor ASC, r.room_key ASC
                """
            ),
            {"org_id": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()
    payload = [
        {
            "uuid": str(r["id"]),
            "propertyId": str(r["property_id"]),
            "roomTypeId": str(r["room_type_id"]) if r["room_type_id"] else None,
            "id": r["room_key"],
            "number": r["room_number"],
            "type": r["room_type"],
            "floor": r["floor"],
            "details": r["details"],
            "occupancy": r["occupancy"],
            "housekeeping": r["housekeeping"],
            "occupantOrNote": r["occupant_or_note"],
            "currentReservation": r["current_reservation"],
            "baseRate": float(r["effective_rate"] or 0),
            "baseRateOverride": float(r["base_rate_override"]) if r["base_rate_override"] is not None else None,
        }
        for r in rows
    ]
    await cache_set_json(cache_key, payload, ttl_seconds=30)
    response.headers["X-Cache"] = "MISS"
    return payload


@app.post("/api/v1/rooms", status_code=status.HTTP_201_CREATED)
async def create_room(
    body: CreateRoomRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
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

    room_num = body.roomNumber.strip()
    room_key = re.sub(r"[^A-Za-z0-9-]+", "", room_num.replace("RM ", "").replace("Room ", ""))[:16] or room_num[:16]
    dup = await session.execute(
        text("SELECT id FROM prop.rooms WHERE property_id = :pid AND (room_number = :num OR room_key = :rk)"),
        {"pid": prop_id, "num": room_num, "rk": room_key},
    )
    if dup.first():
        raise HTTPException(status_code=409, detail=f"Room '{room_num}' already exists in this property")

    details = body.details.strip() or f"{rt['bed_config']} · Floor {body.floor} · {rt['size_sqm']} m²"
    room_uuid = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO prop.rooms (
                id, organization_id, property_id, room_type_id, room_key, room_number,
                room_type, floor, details, occupancy, housekeeping, occupant_or_note, base_rate_override
            )
            VALUES (
                :id, :org, :pid, :rt_id, :rk, :num,
                :rtype, :fl, :det, 'Available', 'Inspected', '', :override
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
            "fl": body.floor,
            "det": details,
            "override": body.baseRateOverride,
        },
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
        metadata={"roomType": rt["name"], "floor": body.floor},
        ip_address=_client_ip(request),
    )
    await session.commit()
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    await cache_delete_prefix(f"properties:{ctx.organization_id}")
    return {
        "uuid": room_uuid,
        "id": room_key,
        "number": room_num,
        "type": rt["name"],
        "roomTypeId": str(rt["id"]),
        "floor": body.floor,
        "details": details,
        "occupancy": "Available",
        "housekeeping": "Inspected",
        "occupantOrNote": "",
        "baseRate": float(body.baseRateOverride if body.baseRateOverride is not None else rt["base_rate"]),
    }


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
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, property_id)
    row = (
        await session.execute(
            text(
                """
                SELECT id, room_number, occupancy FROM prop.rooms
                WHERE organization_id = :org AND property_id = :pid AND room_key = :rk AND is_active = TRUE
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "rk": room_key},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Room not found")
    if row["occupancy"] == "Occupied":
        raise HTTPException(status_code=409, detail="Cannot deactivate an occupied room. Check out the guest first.")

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
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, property_id)
    prev = (
        await session.execute(
            text(
                """
                SELECT id, property_id, housekeeping FROM prop.rooms
                WHERE organization_id = :org_id AND property_id = :pid AND room_key = :rk AND is_active = TRUE
                FOR UPDATE
                """
            ),
            {"org_id": ctx.organization_id, "pid": prop_id, "rk": room_key},
        )
    ).mappings().first()
    if not prev:
        raise HTTPException(status_code=404, detail="Room not found")

    await session.execute(
        text("UPDATE prop.rooms SET housekeeping = :hk WHERE id = :id"),
        {"hk": body.housekeeping, "id": str(prev["id"])},
    )
    await session.execute(
        text(
            """
            INSERT INTO prop.room_status_history (organization_id, room_id, actor_id, previous_state, new_state)
            VALUES (:org_id, :room_id, :actor_id, :prev_s, :new_s)
            """
        ),
        {
            "org_id": ctx.organization_id,
            "room_id": str(prev["id"]),
            "actor_id": ctx.user_id,
            "prev_s": prev["housekeeping"],
            "new_s": body.housekeeping,
        },
    )
    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=prev["property_id"],
        aggregate_type="room",
        aggregate_id=UUID(str(prev["id"])),
        event_type="room.status_changed",
        payload={"room_key": room_key, "housekeeping": body.housekeeping},
    )
    await session.commit()
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    return {"id": room_key, "housekeeping": body.housekeeping}


@app.post("/api/v1/rooms/{room_key}/toggle-ooo")
async def toggle_room_ooo(
    room_key: str,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, property_id)
    prev = (
        await session.execute(
            text(
                """
                SELECT id, property_id, occupancy FROM prop.rooms
                WHERE organization_id = :org_id AND property_id = :pid AND room_key = :rk AND is_active = TRUE
                FOR UPDATE
                """
            ),
            {"org_id": ctx.organization_id, "pid": prop_id, "rk": room_key},
        )
    ).mappings().first()
    if not prev:
        raise HTTPException(status_code=404, detail="Room not found")

    is_ooo = prev["occupancy"] == "Out of Order"
    next_occ = "Available" if is_ooo else "Out of Order"
    next_hk = "Inspected" if is_ooo else "Maintenance"
    await session.execute(
        text("UPDATE prop.rooms SET occupancy = :occ, housekeeping = :hk WHERE id = :id"),
        {"occ": next_occ, "hk": next_hk, "id": str(prev["id"])},
    )
    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=prev["property_id"],
        aggregate_type="room",
        aggregate_id=UUID(str(prev["id"])),
        event_type="room.status_changed",
        payload={"room_key": room_key, "occupancy": next_occ, "housekeeping": next_hk},
    )
    await session.commit()
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    return {"id": room_key, "occupancy": next_occ, "housekeeping": next_hk}


# ---------------------------------------------------------------------------
# Rate Plans & Promo Codes + Quote Preview
# ---------------------------------------------------------------------------
@app.get("/api/v1/rate-plans")
async def list_rate_plans(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT rp.id, rp.property_id, rp.room_type_id, rt.name AS room_type_name,
                       rp.name, rp.start_date, rp.end_date, rp.days_of_week,
                       rp.modifier_type, rp.modifier_value, rp.min_nights, rp.priority, rp.is_active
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
            "priority": r["priority"],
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
    await session.execute(
        text(
            """
            INSERT INTO prop.rate_plans (
                id, organization_id, property_id, room_type_id, name,
                start_date, end_date, days_of_week, modifier_type, modifier_value,
                min_nights, priority
            )
            VALUES (
                :id, :org, :pid, :rt_id, :name,
                :sd, :ed, CAST(:dow AS jsonb), :mtype, :mval, :min_n, :prio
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
            "prio": body.priority,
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
        metadata={"modifierType": body.modifierType, "modifierValue": float(body.modifierValue)},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"id": plan_id, "name": body.name.strip(), "status": "created"}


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
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_property_id(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT id, code, description, discount_type, discount_value,
                       valid_from, valid_to, max_uses, current_uses, is_active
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
                discount_type, discount_value, valid_from, valid_to, max_uses
            )
            VALUES (:id, :org, :pid, :code, :desc, :dtype, :dval, :vf, :vt, :mu)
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


@app.post("/api/v1/rate-plans/quote")
async def preview_rate_quote(
    body: QuotePreviewRequest,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Live commercial Decimal rate calculator preview for staff & onboarding QA."""
    if body.checkOut <= body.checkIn:
        raise HTTPException(status_code=422, detail="checkOut must be after checkIn")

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
                SELECT id, name, base_rate FROM prop.room_types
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
                       modifier_type, modifier_value, min_nights, priority, is_active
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
        )
        for p in plan_rows
    ]

    promo_rule: PromoRule | None = None
    if body.promoCode:
        pr = (
            await session.execute(
                text(
                    """
                    SELECT code, discount_type, discount_value, valid_from, valid_to, max_uses, current_uses, is_active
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
            )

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
    )
    return {
        "currencyCode": prop["currency_code"],
        "roomTypeName": rt["name"],
        "nights": quote.nights,
        "nightlyBreakdown": [
            {
                "date": n.stay_date.isoformat(),
                "baseRate": float(n.base_rate),
                "effectiveRate": float(n.effective_rate),
                "appliedPlan": n.applied_plan,
            }
            for n in quote.nightly_breakdown
        ],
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
