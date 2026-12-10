from __future__ import annotations

import hashlib
import os
import re
import secrets
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from uuid import UUID, uuid4

from fastapi import Cookie, Depends, FastAPI, HTTPException, Query, Request, Response, status
from pydantic import BaseModel, EmailStr, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.cache import check_rate_limit
from vorvik_shared.config import get_settings
from vorvik_shared.database import AsyncSessionLocal, get_db_session, set_tenant_rls_context
from vorvik_shared.domain import write_outbox_event
from vorvik_shared.email import send_sales_inquiry_notification_email, send_staff_invitation_email
from vorvik_shared.entitlements import (
    DEFAULT_PLATFORM_ORG_ID,
    FEATURE_LABELS,
    get_org_entitlements,
    invalidate_all_entitlements,
    invalidate_org_entitlements,
    require_feature,
    require_quota,
)
from vorvik_shared.observability import setup_observability
from vorvik_shared.phase6_schema import ensure_phase6_schema
from vorvik_shared.phase12c_schema import ensure_phase12c_schema
from vorvik_shared.security import (
    ROLE_PERMISSIONS,
    TenantContext,
    create_access_token,
    generate_refresh_token,
    hash_password,
    hash_refresh_token,
    require_auth,
    require_permission,
    require_superadmin,
    verify_password,
)

DEFAULT_ORG_ID = "11111111-1111-1111-1111-111111111111"
ALDER_PROP_ID = "22222222-2222-2222-2222-222222222221"
REFRESH_COOKIE_NAME = "vorvik_refresh_token"
PUBLIC_SITE_URL = os.getenv("PUBLIC_SITE_URL", "https://vorwik.com").rstrip("/")


def _slugify(name: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", name.strip().lower()).strip("-")
    return slug[:48] or "hotel"


def _permissions_for_role(role: str) -> list[str]:
    return sorted(ROLE_PERMISSIONS.get(role, set()))


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    return forwarded or (request.client.host if request.client else "unknown")


async def init_iam_schema() -> None:
    async with AsyncSessionLocal() as session:
        for ddl in [
            """
            CREATE TABLE IF NOT EXISTS iam.users (
                id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                organization_id UUID NOT NULL,
                code            VARCHAR(32) NOT NULL,
                full_name       VARCHAR(160) NOT NULL,
                email           VARCHAR(255) NOT NULL UNIQUE,
                password_hash   TEXT NOT NULL,
                role            VARCHAR(40) NOT NULL,
                properties_label VARCHAR(160) NOT NULL DEFAULT 'The Alder House',
                property_ids    JSONB NOT NULL DEFAULT '["*"]'::jsonb,
                status          VARCHAR(32) NOT NULL DEFAULT 'Active',
                last_active     VARCHAR(64) NOT NULL DEFAULT 'Just now',
                is_active       BOOLEAN NOT NULL DEFAULT TRUE,
                created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS iam.refresh_sessions (
                id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                user_id         UUID NOT NULL REFERENCES iam.users(id) ON DELETE CASCADE,
                family_id       UUID NOT NULL,
                token_hash      VARCHAR(64) NOT NULL UNIQUE,
                expires_at      TIMESTAMPTZ NOT NULL,
                revoked_at      TIMESTAMPTZ,
                created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS iam.audit_logs (
                id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                organization_id UUID NOT NULL,
                actor_id        UUID,
                actor_email     VARCHAR(255) NOT NULL DEFAULT '',
                actor_role      VARCHAR(40) NOT NULL DEFAULT '',
                property_id     UUID,
                action          VARCHAR(128) NOT NULL,
                entity_ref      VARCHAR(128) NOT NULL,
                metadata        JSONB NOT NULL DEFAULT '{}'::jsonb,
                reason          TEXT NOT NULL DEFAULT '',
                ip_address      VARCHAR(64) NOT NULL DEFAULT '',
                correlation_id  VARCHAR(128) NOT NULL DEFAULT '',
                created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """,
            """
            ALTER TABLE iam.audit_logs
                ADD COLUMN IF NOT EXISTS actor_email VARCHAR(255) NOT NULL DEFAULT '',
                ADD COLUMN IF NOT EXISTS actor_role VARCHAR(40) NOT NULL DEFAULT '',
                ADD COLUMN IF NOT EXISTS property_id UUID,
                ADD COLUMN IF NOT EXISTS reason TEXT NOT NULL DEFAULT '',
                ADD COLUMN IF NOT EXISTS ip_address VARCHAR(64) NOT NULL DEFAULT '',
                ADD COLUMN IF NOT EXISTS correlation_id VARCHAR(128) NOT NULL DEFAULT ''
            """,
            """
            CREATE TABLE IF NOT EXISTS iam.staff_invitations (
                id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                organization_id UUID NOT NULL,
                user_id         UUID NOT NULL REFERENCES iam.users(id) ON DELETE CASCADE,
                email           VARCHAR(255) NOT NULL,
                role            VARCHAR(40) NOT NULL,
                token_hash      VARCHAR(64) NOT NULL UNIQUE,
                expires_at      TIMESTAMPTZ NOT NULL,
                accepted_at     TIMESTAMPTZ,
                created_by      UUID,
                created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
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
                ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            """,
        ]:
            await session.execute(text(ddl))

        existing = await session.execute(text("SELECT COUNT(*) FROM iam.users"))
        if (existing.scalar() or 0) == 0:
            demo_pw = hash_password(os.getenv("VORVIK_DEMO_PASSWORD", "Vorvik2026!"))
            seed_users = [
                ("ST-01", "Henrik Vorvik", "henrik@vorvik.ch", "Owner", "All Properties (3)", '["*"]', "Just now"),
                ("ST-02", "Elena Rostova", "elena.r@alderhouse.ch", "Manager", "The Alder House", f'["{ALDER_PROP_ID}"]', "2m ago"),
                ("ST-03", "Sofia Lind", "sofia.l@alderhouse.ch", "Receptionist", "The Alder House", f'["{ALDER_PROP_ID}"]', "12m ago"),
                ("ST-04", "Marco Totti", "marco.t@alderhouse.ch", "Housekeeping", "The Alder House", f'["{ALDER_PROP_ID}"]', "28m ago"),
                ("ST-05", "Daniel Chen", "d.chen@vorvik.ch", "Accountant", "All Properties (3)", '["*"]', "1h ago"),
            ]
            for code, full_name, email, role, props_label, prop_ids, last_active in seed_users:
                await session.execute(
                    text(
                        """
                        INSERT INTO iam.users (
                            organization_id, code, full_name, email, password_hash,
                            role, properties_label, property_ids, last_active
                        )
                        VALUES (
                            :org_id, :code, :full_name, :email, :password_hash,
                            :role, :props_label, CAST(:prop_ids AS jsonb), :last_active
                        )
                        """
                    ),
                    {
                        "org_id": DEFAULT_ORG_ID,
                        "code": code,
                        "full_name": full_name,
                        "email": email,
                        "password_hash": demo_pw,
                        "role": role,
                        "props_label": props_label,
                        "prop_ids": prop_ids,
                        "last_active": last_active,
                    },
                )
        await ensure_phase6_schema(session)
        # Bootstrap VORWIK Platform Superadmin idempotently
        sa_email = os.getenv("SUPERADMIN_EMAIL", "superadmin@vorwik.com").strip().lower()
        sa_exists = (
            await session.execute(text("SELECT id FROM iam.users WHERE email = :em"), {"em": sa_email})
        ).first()
        if not sa_exists:
            sa_pw = hash_password(os.getenv("SUPERADMIN_PASSWORD", "VorvikAdmin2026!"))
            await session.execute(
                text(
                    """
                    INSERT INTO iam.users (
                        organization_id, code, full_name, email, password_hash,
                        role, properties_label, property_ids, last_active, status, is_active
                    )
                    VALUES (
                        :org, 'SA-01', 'VORWIK Platform Superadmin', :em, :pw,
                        'Superadmin', 'All Platform Tenants', '["*"]'::jsonb, 'Active', 'Active', TRUE
                    )
                    ON CONFLICT (email) DO NOTHING
                    """
                ),
                {"org": DEFAULT_PLATFORM_ORG_ID, "em": sa_email, "pw": sa_pw},
            )
        await session.commit()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    try:
        await init_iam_schema()
    except Exception:
        pass
    yield


app = FastAPI(title="VORWIK Identity & Access Service", version="2.0.0", lifespan=lifespan)
setup_observability(app, "identity-service")

_iam_schema_ready = False


@app.middleware("http")
async def _ensure_iam_schema_once(request: Request, call_next):
    global _iam_schema_ready
    if not _iam_schema_ready and request.url.path != "/health":
        try:
            await init_iam_schema()
            _iam_schema_ready = True
        except Exception:
            pass
    return await call_next(request)


class LoginRequest(BaseModel):
    email: EmailStr
    password: str = Field(min_length=6)


class RegisterRequest(BaseModel):
    full_name: str = Field(min_length=2, max_length=160)
    email: EmailStr
    password: str = Field(min_length=8)
    organization_name: str = Field(default="Independent Hotel")


class SignupHotelRequest(BaseModel):
    full_name: str = Field(min_length=2, max_length=160)
    email: EmailStr
    password: str = Field(min_length=8, max_length=128)
    hotel_name: str = Field(min_length=2, max_length=160)
    legal_name: str = Field(default="", max_length=200)
    city: str = Field(min_length=2, max_length=120)
    country: str = Field(default="", max_length=80)
    address: str = Field(default="", max_length=300)
    tax_id: str = Field(default="", max_length=64)
    currency_code: str = Field(default="USD", min_length=3, max_length=8)
    tax_mode: str = Field(default="exclusive")
    tax_rate_pct: Decimal = Field(default=Decimal("10.00"), ge=Decimal("0"), le=Decimal("50"))
    service_charge_pct: Decimal = Field(default=Decimal("0.00"), ge=Decimal("0"), le=Decimal("30"))
    check_in_time: str = Field(default="15:00", max_length=10)
    check_out_time: str = Field(default="11:00", max_length=10)
    timezone: str = Field(default="UTC", max_length=64)


class InviteStaffRequest(BaseModel):
    name: str = Field(min_length=2, max_length=160)
    email: EmailStr
    role: str
    properties: str = "All Properties"
    property_ids: list[str] | None = None


class AcceptInviteRequest(BaseModel):
    token: str = Field(min_length=16, max_length=256)
    password: str = Field(min_length=8, max_length=128)
    full_name: str | None = Field(default=None, min_length=2, max_length=160)


class UpdateRoleRequest(BaseModel):
    role: str
    properties: str = "All Properties"
    property_ids: list[str] | None = None


def _set_refresh_cookie(response: Response, raw_token: str) -> None:
    settings = get_settings()
    response.set_cookie(
        key=REFRESH_COOKIE_NAME,
        value=raw_token,
        httponly=True,
        secure=settings.cookie_secure,
        samesite=settings.cookie_samesite,
        domain=settings.cookie_domain or None,
        max_age=settings.refresh_token_expire_days * 86400,
        path="/api/v1/auth",
    )


def _clear_refresh_cookie(response: Response) -> None:
    settings = get_settings()
    response.delete_cookie(
        REFRESH_COOKIE_NAME,
        path="/api/v1/auth",
        domain=settings.cookie_domain or None,
    )


def _user_payload(
    *,
    user_id: str,
    email: str,
    full_name: str,
    role: str,
    organization_id: str,
    property_ids: list[str],
) -> dict:
    return {
        "id": user_id,
        "email": email,
        "full_name": full_name,
        "role": role,
        "organization_id": organization_id,
        "property_ids": property_ids,
        "permissions": _permissions_for_role(role),
        "is_demo_sandbox": str(organization_id) == DEFAULT_ORG_ID,
    }


@app.get("/health")
async def health():
    return {"service": "identity-service", "status": "ok"}


@app.post("/api/v1/auth/signup-hotel", status_code=status.HTTP_201_CREATED)
async def signup_hotel(
    body: SignupHotelRequest,
    request: Request,
    response: Response,
    session: AsyncSession = Depends(get_db_session),
):
    """Commercial self-serve hotel onboarding: creates Organization, Owner user, and initial Property atomically."""
    client_ip = _client_ip(request)
    rl = await check_rate_limit(f"ratelimit:signup:{client_ip}", limit=10, window_seconds=300)
    if not rl.allowed:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Too many signup attempts. Please retry later.",
        )

    email = body.email.lower().strip()
    exists = await session.execute(text("SELECT id FROM iam.users WHERE email = :email"), {"email": email})
    if exists.first():
        raise HTTPException(status_code=409, detail="Email is already registered")

    tax_mode = body.tax_mode.lower()
    if tax_mode not in ("exclusive", "inclusive"):
        raise HTTPException(status_code=422, detail="tax_mode must be 'exclusive' or 'inclusive'")

    org_id = str(uuid4())
    user_id = str(uuid4())
    prop_id = str(uuid4())
    base_slug = _slugify(body.hotel_name)
    slug = base_slug
    slug_exists = await session.execute(text("SELECT 1 FROM prop.properties WHERE slug = :slug"), {"slug": slug})
    if slug_exists.first():
        slug = f"{base_slug}-{secrets.token_hex(2)}"

    currency_code = body.currency_code.upper().strip()
    currency_symbols = {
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
    currency_label = currency_symbols.get(currency_code, currency_code)

    pw_hash = hash_password(body.password)

    # Create Owner account
    await session.execute(
        text(
            """
            INSERT INTO iam.users (
                id, organization_id, code, full_name, email, password_hash,
                role, properties_label, property_ids, status, last_active, is_active
            )
            VALUES (
                :id, :org_id, 'ST-01', :full_name, :email, :pw_hash,
                'Owner', :prop_label, '["*"]'::jsonb, 'Active', 'Just now', TRUE
            )
            """
        ),
        {
            "id": user_id,
            "org_id": org_id,
            "full_name": body.full_name.strip(),
            "email": email,
            "pw_hash": pw_hash,
            "prop_label": body.hotel_name.strip(),
        },
    )

    # Create initial commercial Property row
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
                :id, :org_id, :slug, :name, :legal_name, :tax_id, :address,
                0, :city, :country, :tz, :ci, :co,
                :currency_label, :currency_code, :tax_mode, :vat_rate, :tax_rate_pct,
                :svc_pct, '0.00', FALSE, TRUE,
                TRUE, FALSE
            )
            """
        ),
        {
            "id": prop_id,
            "org_id": org_id,
            "slug": slug,
            "name": body.hotel_name.strip(),
            "legal_name": (body.legal_name or body.hotel_name).strip(),
            "tax_id": body.tax_id.strip(),
            "address": body.address.strip(),
            "city": body.city.strip(),
            "country": body.country.strip(),
            "tz": body.timezone.strip() or "UTC",
            "ci": body.check_in_time.strip(),
            "co": body.check_out_time.strip(),
            "currency_label": currency_label,
            "currency_code": currency_code,
            "tax_mode": tax_mode,
            "vat_rate": str(body.tax_rate_pct),
            "tax_rate_pct": body.tax_rate_pct,
            "svc_pct": body.service_charge_pct,
        },
    )

    raw_refresh, refresh_hash = generate_refresh_token()
    settings = get_settings()
    await session.execute(
        text(
            """
            INSERT INTO iam.refresh_sessions (user_id, family_id, token_hash, expires_at)
            VALUES (:user_id, :family_id, :token_hash, :expires_at)
            """
        ),
        {
            "user_id": user_id,
            "family_id": str(uuid4()),
            "token_hash": refresh_hash,
            "expires_at": datetime.now(timezone.utc)
            + timedelta(days=settings.refresh_token_expire_days),
        },
    )

    await record_audit_log(
        session,
        organization_id=org_id,
        actor_id=user_id,
        actor_email=email,
        actor_role="Owner",
        property_id=prop_id,
        action="hotel.signed_up",
        entity_ref=slug,
        metadata={"hotel_name": body.hotel_name.strip(), "currency": currency_code, "city": body.city.strip()},
        ip_address=client_ip,
    )

    # Auto-provision 14-day Pro Trial subscription (Phase 6)
    await session.execute(
        text(
            """
            INSERT INTO iam.org_subscriptions (
                organization_id, package_code, status, trial_ends_at, billing_notes, updated_by
            )
            VALUES (
                :org, 'pro', 'Trial', NOW() + INTERVAL '14 days',
                '14-day Pro trial started at hotel signup', 'system'
            )
            ON CONFLICT (organization_id) DO NOTHING
            """
        ),
        {"org": org_id},
    )
    await session.execute(
        text(
            """
            INSERT INTO iam.web_analytics_events (event_type, path, device_type, metadata)
            VALUES ('signup', '/signup', 'desktop', CAST(:meta AS jsonb))
            """
        ),
        {"meta": __import__("json").dumps({"hotel": body.hotel_name.strip(), "currency": currency_code})},
    )

    await session.commit()
    entitlements = await get_org_entitlements(session, org_id)

    access_token = create_access_token(
        user_id=user_id,
        email=email,
        full_name=body.full_name.strip(),
        organization_id=org_id,
        role="Owner",
        property_ids=["*"],
    )
    _set_refresh_cookie(response, raw_refresh)
    return {
        "access_token": access_token,
        "token_type": "bearer",
        "user": _user_payload(
            user_id=user_id,
            email=email,
            full_name=body.full_name.strip(),
            role="Owner",
            organization_id=org_id,
            property_ids=["*"],
        ),
        "entitlements": entitlements,
        "property": {
            "id": prop_id,
            "slug": slug,
            "name": body.hotel_name.strip(),
            "city": body.city.strip(),
            "country": body.country.strip(),
            "currencyCode": currency_code,
            "taxMode": tax_mode,
            "taxRatePct": float(body.tax_rate_pct),
            "onboardingCompleted": False,
        },
    }


@app.post("/api/v1/auth/register", status_code=status.HTTP_201_CREATED)
async def register(
    body: RegisterRequest,
    response: Response,
    session: AsyncSession = Depends(get_db_session),
):
    exists = await session.execute(
        text("SELECT id FROM iam.users WHERE email = :email"), {"email": body.email.lower()}
    )
    if exists.first():
        raise HTTPException(status_code=409, detail="Email already registered")

    org_id = str(uuid4())
    user_id = str(uuid4())
    pw_hash = hash_password(body.password)

    await session.execute(
        text(
            """
            INSERT INTO iam.users (
                id, organization_id, code, full_name, email, password_hash,
                role, properties_label, property_ids
            )
            VALUES (
                :id, :org_id, 'ST-01', :full_name, :email, :pw_hash,
                'Owner', :org_name, '["*"]'::jsonb
            )
            """
        ),
        {
            "id": user_id,
            "org_id": org_id,
            "full_name": body.full_name.strip(),
            "email": body.email.lower(),
            "pw_hash": pw_hash,
            "org_name": body.organization_name,
        },
    )

    raw_refresh, refresh_hash = generate_refresh_token()
    settings = get_settings()
    await session.execute(
        text(
            """
            INSERT INTO iam.refresh_sessions (user_id, family_id, token_hash, expires_at)
            VALUES (:user_id, :family_id, :token_hash, :expires_at)
            """
        ),
        {
            "user_id": user_id,
            "family_id": str(uuid4()),
            "token_hash": refresh_hash,
            "expires_at": datetime.now(timezone.utc)
            + timedelta(days=settings.refresh_token_expire_days),
        },
    )
    await session.commit()

    access_token = create_access_token(
        user_id=user_id,
        email=body.email.lower(),
        full_name=body.full_name.strip(),
        organization_id=org_id,
        role="Owner",
        property_ids=["*"],
    )
    _set_refresh_cookie(response, raw_refresh)
    return {
        "access_token": access_token,
        "token_type": "bearer",
        "user": _user_payload(
            user_id=user_id,
            email=body.email.lower(),
            full_name=body.full_name.strip(),
            role="Owner",
            organization_id=org_id,
            property_ids=["*"],
        ),
    }


@app.post("/api/v1/auth/login")
async def login(
    body: LoginRequest,
    request: Request,
    response: Response,
    session: AsyncSession = Depends(get_db_session),
):
    client_ip = _client_ip(request)
    rl_key = f"ratelimit:login:{client_ip}:{body.email.lower()}"
    rl = await check_rate_limit(rl_key, limit=10, window_seconds=60)
    response.headers["X-RateLimit-Limit"] = str(rl.limit)
    response.headers["X-RateLimit-Remaining"] = str(rl.remaining)
    if not rl.allowed:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Too many login attempts. Please retry later.",
            headers={
                "Retry-After": str(rl.retry_after),
                "X-RateLimit-Limit": str(rl.limit),
                "X-RateLimit-Remaining": "0",
            },
        )

    row = (
        await session.execute(
            text(
                """
                SELECT id, organization_id, full_name, email, password_hash, role, property_ids, is_active
                FROM iam.users WHERE email = :email
                """
            ),
            {"email": body.email.lower()},
        )
    ).mappings().first()

    if not row or not verify_password(body.password, row["password_hash"]):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid credentials")

    if not row["is_active"]:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Account is deactivated")

    raw_refresh, refresh_hash = generate_refresh_token()
    settings = get_settings()
    await session.execute(
        text(
            """
            INSERT INTO iam.refresh_sessions (user_id, family_id, token_hash, expires_at)
            VALUES (:user_id, :family_id, :token_hash, :expires_at)
            """
        ),
        {
            "user_id": str(row["id"]),
            "family_id": str(uuid4()),
            "token_hash": refresh_hash,
            "expires_at": datetime.now(timezone.utc)
            + timedelta(days=settings.refresh_token_expire_days),
        },
    )
    await session.execute(
        text("UPDATE iam.users SET last_active = 'Just now' WHERE id = :id"),
        {"id": str(row["id"])},
    )
    await session.commit()

    prop_ids = list(row["property_ids"] or ["*"])
    access_token = create_access_token(
        user_id=str(row["id"]),
        email=row["email"],
        full_name=row["full_name"],
        organization_id=str(row["organization_id"]),
        role=row["role"],
        property_ids=prop_ids,
    )
    _set_refresh_cookie(response, raw_refresh)
    return {
        "access_token": access_token,
        "token_type": "bearer",
        "user": _user_payload(
            user_id=str(row["id"]),
            email=row["email"],
            full_name=row["full_name"],
            role=row["role"],
            organization_id=str(row["organization_id"]),
            property_ids=prop_ids,
        ),
    }


@app.post("/api/v1/auth/accept-invite")
async def accept_invite(
    body: AcceptInviteRequest,
    request: Request,
    response: Response,
    session: AsyncSession = Depends(get_db_session),
):
    """Consume a one-time staff invitation link, set Argon2id password, activate user, and sign in."""
    token_hash = hashlib.sha256(body.token.strip().encode("utf-8")).hexdigest()
    rec = (
        await session.execute(
            text(
                """
                SELECT inv.id AS inv_id, inv.organization_id, inv.user_id, inv.expires_at, inv.accepted_at,
                       u.email, u.full_name, u.role, u.property_ids, u.code
                FROM iam.staff_invitations inv
                JOIN iam.users u ON u.id = inv.user_id
                WHERE inv.token_hash = :th
                """
            ),
            {"th": token_hash},
        )
    ).mappings().first()

    if not rec:
        raise HTTPException(status_code=404, detail="Invitation link is invalid")
    if rec["accepted_at"] is not None:
        raise HTTPException(status_code=409, detail="Invitation has already been accepted")
    if rec["expires_at"] < datetime.now(timezone.utc):
        raise HTTPException(status_code=410, detail="Invitation link has expired")

    final_name = (body.full_name or rec["full_name"]).strip()
    pw_hash = hash_password(body.password)

    await session.execute(
        text(
            """
            UPDATE iam.users
            SET password_hash = :pw, full_name = :name, status = 'Active', is_active = TRUE, last_active = 'Just now'
            WHERE id = :uid
            """
        ),
        {"pw": pw_hash, "name": final_name, "uid": str(rec["user_id"])},
    )
    await session.execute(
        text("UPDATE iam.staff_invitations SET accepted_at = NOW() WHERE id = :id"),
        {"id": str(rec["inv_id"])},
    )

    raw_refresh, refresh_hash = generate_refresh_token()
    settings = get_settings()
    await session.execute(
        text(
            """
            INSERT INTO iam.refresh_sessions (user_id, family_id, token_hash, expires_at)
            VALUES (:user_id, :family_id, :token_hash, :expires_at)
            """
        ),
        {
            "user_id": str(rec["user_id"]),
            "family_id": str(uuid4()),
            "token_hash": refresh_hash,
            "expires_at": datetime.now(timezone.utc)
            + timedelta(days=settings.refresh_token_expire_days),
        },
    )

    await record_audit_log(
        session,
        organization_id=rec["organization_id"],
        actor_id=rec["user_id"],
        actor_email=rec["email"],
        actor_role=rec["role"],
        action="staff.invite_accepted",
        entity_ref=rec["code"],
        metadata={"email": rec["email"], "role": rec["role"]},
        ip_address=_client_ip(request),
    )
    await session.commit()

    prop_ids = list(rec["property_ids"] or ["*"])
    access_token = create_access_token(
        user_id=str(rec["user_id"]),
        email=rec["email"],
        full_name=final_name,
        organization_id=str(rec["organization_id"]),
        role=rec["role"],
        property_ids=prop_ids,
    )
    _set_refresh_cookie(response, raw_refresh)
    return {
        "access_token": access_token,
        "token_type": "bearer",
        "user": _user_payload(
            user_id=str(rec["user_id"]),
            email=rec["email"],
            full_name=final_name,
            role=rec["role"],
            organization_id=str(rec["organization_id"]),
            property_ids=prop_ids,
        ),
    }


@app.post("/api/v1/auth/refresh")
async def refresh_session(
    response: Response,
    vorvik_refresh_token: str | None = Cookie(default=None),
    session: AsyncSession = Depends(get_db_session),
):
    if not vorvik_refresh_token:
        raise HTTPException(status_code=401, detail="Missing refresh cookie")

    token_hash = hash_refresh_token(vorvik_refresh_token)
    rec = (
        await session.execute(
            text(
                """
                SELECT rs.id, rs.user_id, rs.family_id, rs.expires_at, rs.revoked_at,
                       u.organization_id, u.full_name, u.email, u.role, u.property_ids, u.is_active
                FROM iam.refresh_sessions rs
                JOIN iam.users u ON u.id = rs.user_id
                WHERE rs.token_hash = :token_hash
                """
            ),
            {"token_hash": token_hash},
        )
    ).mappings().first()

    if not rec:
        raise HTTPException(status_code=401, detail="Invalid refresh session")

    if rec["revoked_at"] is not None:
        await session.execute(
            text("UPDATE iam.refresh_sessions SET revoked_at = NOW() WHERE family_id = :fid"),
            {"fid": str(rec["family_id"])},
        )
        await session.commit()
        _clear_refresh_cookie(response)
        raise HTTPException(status_code=401, detail="Refresh token reuse detected; session revoked")

    if rec["expires_at"] < datetime.now(timezone.utc) or not rec["is_active"]:
        raise HTTPException(status_code=401, detail="Refresh session expired or inactive")

    new_raw, new_hash = generate_refresh_token()
    settings = get_settings()
    await session.execute(
        text("UPDATE iam.refresh_sessions SET revoked_at = NOW() WHERE id = :id"),
        {"id": str(rec["id"])},
    )
    await session.execute(
        text(
            """
            INSERT INTO iam.refresh_sessions (user_id, family_id, token_hash, expires_at)
            VALUES (:user_id, :family_id, :token_hash, :expires_at)
            """
        ),
        {
            "user_id": str(rec["user_id"]),
            "family_id": str(rec["family_id"]),
            "token_hash": new_hash,
            "expires_at": datetime.now(timezone.utc)
            + timedelta(days=settings.refresh_token_expire_days),
        },
    )
    await session.commit()

    prop_ids = list(rec["property_ids"] or ["*"])
    access_token = create_access_token(
        user_id=str(rec["user_id"]),
        email=rec["email"],
        full_name=rec["full_name"],
        organization_id=str(rec["organization_id"]),
        role=rec["role"],
        property_ids=prop_ids,
    )
    _set_refresh_cookie(response, new_raw)
    return {
        "access_token": access_token,
        "token_type": "bearer",
        "user": _user_payload(
            user_id=str(rec["user_id"]),
            email=rec["email"],
            full_name=rec["full_name"],
            role=rec["role"],
            organization_id=str(rec["organization_id"]),
            property_ids=prop_ids,
        ),
    }


@app.post("/api/v1/auth/logout")
async def logout(
    response: Response,
    vorvik_refresh_token: str | None = Cookie(default=None),
    session: AsyncSession = Depends(get_db_session),
):
    if vorvik_refresh_token:
        token_hash = hash_refresh_token(vorvik_refresh_token)
        await session.execute(
            text("UPDATE iam.refresh_sessions SET revoked_at = NOW() WHERE token_hash = :th"),
            {"th": token_hash},
        )
        await session.commit()
    _clear_refresh_cookie(response)
    return {"status": "logged_out"}


@app.get("/api/v1/auth/me")
async def me(
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    entitlements = await get_org_entitlements(session, ctx.organization_id)
    return {
        "user_id": ctx.user_id,
        "email": ctx.email,
        "full_name": ctx.full_name,
        "organization_id": ctx.organization_id,
        "role": ctx.role,
        "property_ids": ctx.property_ids,
        "permissions": _permissions_for_role(ctx.role),
        "is_demo_sandbox": str(ctx.organization_id) == DEFAULT_ORG_ID,
        "is_superadmin": ctx.role == "Superadmin",
        "entitlements": entitlements,
    }


@app.get("/api/v1/staff")
async def list_staff(
    ctx: TenantContext = Depends(require_permission("staff:read")),
    session: AsyncSession = Depends(get_db_session),
):
    rows = (
        await session.execute(
            text(
                """
                SELECT code, full_name, email, role, properties_label, property_ids, last_active, status, is_active
                FROM iam.users
                WHERE organization_id = :org_id
                ORDER BY code ASC
                """
            ),
            {"org_id": ctx.organization_id},
        )
    ).mappings().all()
    return [
        {
            "id": r["code"],
            "name": r["full_name"],
            "email": r["email"],
            "role": r["role"],
            "properties": r["properties_label"],
            "propertyIds": list(r["property_ids"] or ["*"]),
            "lastActive": r["last_active"],
            "status": r["status"],
            "isActive": bool(r["is_active"]),
        }
        for r in rows
    ]


@app.post("/api/v1/staff/invite", status_code=201)
async def invite_staff(
    body: InviteStaffRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("staff:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    if body.role not in ROLE_PERMISSIONS:
        raise HTTPException(status_code=422, detail=f"Unsupported role: {body.role}")
    if body.role == "Owner" and ctx.role != "Owner":
        raise HTTPException(status_code=403, detail="Only Owners can invite another Owner")

    email = body.email.lower().strip()
    dup = await session.execute(text("SELECT id FROM iam.users WHERE email = :email"), {"email": email})
    if dup.first():
        raise HTTPException(status_code=409, detail="A user with this email already exists")

    count_res = await session.execute(
        text("SELECT COUNT(*) FROM iam.users WHERE organization_id = :org_id"),
        {"org_id": ctx.organization_id},
    )
    total_staff = int(count_res.scalar() or 0)
    active_staff_res = await session.execute(
        text("SELECT COUNT(*) FROM iam.users WHERE organization_id = :org_id AND is_active = TRUE"),
        {"org_id": ctx.organization_id},
    )
    active_staff = int(active_staff_res.scalar() or 0)
    await require_quota(session, ctx.organization_id, quota_key="maxStaff", current_count=active_staff, increment=1)

    code = f"ST-{total_staff + 1:02d}"
    user_id = str(uuid4())
    temp_hash = hash_password(secrets.token_urlsafe(32))
    prop_ids = body.property_ids if body.property_ids else ["*"]

    await session.execute(
        text(
            """
            INSERT INTO iam.users (
                id, organization_id, code, full_name, email, password_hash,
                role, properties_label, property_ids, last_active, status, is_active
            )
            VALUES (
                :id, :org_id, :code, :name, :email, :pw_hash,
                :role, :props, CAST(:prop_ids AS jsonb), 'Invited', 'Invited', TRUE
            )
            """
        ),
        {
            "id": user_id,
            "org_id": ctx.organization_id,
            "code": code,
            "name": body.name.strip(),
            "email": email,
            "pw_hash": temp_hash,
            "role": body.role,
            "props": body.properties,
            "prop_ids": __import__("json").dumps(prop_ids),
        },
    )

    raw_token = secrets.token_urlsafe(32)
    token_hash = hashlib.sha256(raw_token.encode("utf-8")).hexdigest()
    expires_at = datetime.now(timezone.utc) + timedelta(days=7)

    await session.execute(
        text(
            """
            INSERT INTO iam.staff_invitations (
                organization_id, user_id, email, role, token_hash, expires_at, created_by
            )
            VALUES (:org_id, :uid, :email, :role, :th, :exp, :by)
            """
        ),
        {
            "org_id": ctx.organization_id,
            "uid": user_id,
            "email": email,
            "role": body.role,
            "th": token_hash,
            "exp": expires_at,
            "by": ctx.user_id,
        },
    )

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        action="staff.invited",
        entity_ref=code,
        metadata={"role": body.role, "email": email, "properties": body.properties},
        ip_address=_client_ip(request),
    )
    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=None,
        aggregate_type="staff",
        aggregate_id=UUID(user_id),
        event_type="staff.invited",
        payload={"code": code, "role": body.role, "email": email},
    )
    await session.commit()

    org_name = "VORWIK Hotel Workspace"
    try:
        prop_row = (
            await session.execute(
                text("SELECT name FROM prop.properties WHERE organization_id = :org ORDER BY created_at ASC LIMIT 1"),
                {"org": ctx.organization_id},
            )
        ).first()
        if prop_row and prop_row[0]:
            org_name = str(prop_row[0])
    except Exception:
        pass

    invite_url = f"{PUBLIC_SITE_URL}/accept-invite?token={raw_token}"
    email_delivery = await send_staff_invitation_email(
        to_email=email,
        full_name=body.name.strip(),
        role=body.role,
        organization_name=org_name,
        invited_by_email=ctx.email,
        invite_url=invite_url,
    )
    return {
        "id": code,
        "name": body.name.strip(),
        "email": email,
        "role": body.role,
        "properties": body.properties,
        "propertyIds": prop_ids,
        "lastActive": "Invited",
        "status": "Invited",
        "isActive": True,
        "inviteToken": raw_token,
        "inviteUrl": invite_url,
        "expiresAt": expires_at.isoformat(),
        "emailDelivery": email_delivery,
    }


@app.patch("/api/v1/staff/{code}/role")
async def update_staff_role(
    code: str,
    body: UpdateRoleRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("staff:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    if body.role not in ROLE_PERMISSIONS:
        raise HTTPException(status_code=422, detail=f"Unsupported role: {body.role}")
    if body.role == "Owner" and ctx.role != "Owner":
        raise HTTPException(status_code=403, detail="Only Owners can promote to Owner")

    row = (
        await session.execute(
            text(
                """
                UPDATE iam.users
                SET role = :role,
                    properties_label = :props,
                    property_ids = COALESCE(CAST(:prop_ids AS jsonb), property_ids)
                WHERE organization_id = :org_id AND code = :code
                RETURNING id, code, full_name, email, role, properties_label, property_ids, last_active, status, is_active
                """
            ),
            {
                "role": body.role,
                "props": body.properties,
                "prop_ids": __import__("json").dumps(body.property_ids) if body.property_ids else None,
                "org_id": ctx.organization_id,
                "code": code,
            },
        )
    ).mappings().first()

    if not row:
        raise HTTPException(status_code=404, detail="Staff member not found")

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        action="staff.role_changed",
        entity_ref=code,
        metadata={"new_role": body.role, "properties": body.properties},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {
        "id": row["code"],
        "name": row["full_name"],
        "email": row["email"],
        "role": row["role"],
        "properties": row["properties_label"],
        "propertyIds": list(row["property_ids"] or ["*"]),
        "lastActive": row["last_active"],
        "status": row["status"],
        "isActive": bool(row["is_active"]),
    }


@app.post("/api/v1/staff/{code}/deactivate")
async def deactivate_staff(
    code: str,
    request: Request,
    ctx: TenantContext = Depends(require_permission("staff:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    row = (
        await session.execute(
            text(
                """
                UPDATE iam.users
                SET is_active = FALSE, status = 'Deactivated'
                WHERE organization_id = :org_id AND code = :code AND id <> :actor_id
                RETURNING id, code, email, role
                """
            ),
            {"org_id": ctx.organization_id, "code": code, "actor_id": ctx.user_id},
        )
    ).mappings().first()

    if not row:
        raise HTTPException(status_code=404, detail="Staff member not found (or cannot deactivate yourself)")

    await session.execute(
        text("UPDATE iam.refresh_sessions SET revoked_at = NOW() WHERE user_id = :uid AND revoked_at IS NULL"),
        {"uid": str(row["id"])},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        action="staff.deactivated",
        entity_ref=code,
        metadata={"email": row["email"], "role": row["role"]},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"id": code, "status": "Deactivated", "isActive": False}


# ---------------------------------------------------------------------------
# Phase 12C: Weekly Staff Shift Roster (/api/v1/staff/roster)
# ---------------------------------------------------------------------------
class ShiftRosterEntryInput(BaseModel):
    staffName: str = Field(min_length=2, max_length=160)
    department: str = Field(default="Front Desk", max_length=64)
    shiftDate: date
    shiftSlot: str = Field(default="Morning", pattern="^(Morning|Evening|Night|Off)$")
    notes: str = Field(default="", max_length=200)


class ShiftRosterBulkRequest(BaseModel):
    propertyId: str | None = None
    entries: list[ShiftRosterEntryInput] = Field(min_length=1, max_length=100)


async def _resolve_roster_prop_id(session: AsyncSession, ctx: TenantContext, requested: str | None) -> str:
    cand = requested or ctx.active_property_id
    if cand:
        row = (
            await session.execute(
                text(
                    "SELECT id FROM prop.properties WHERE organization_id = :org AND (CAST(id AS text) = :cand OR slug = :cand)"
                ),
                {"org": str(ctx.organization_id), "cand": cand},
            )
        ).first()
        if row:
            return str(row[0])
    row = (
        await session.execute(
            text("SELECT id FROM prop.properties WHERE organization_id = :org ORDER BY created_at ASC LIMIT 1"),
            {"org": str(ctx.organization_id)},
        )
    ).first()
    if not row:
        raise HTTPException(status_code=404, detail="No property found")
    return str(row[0])


@app.get("/api/v1/staff/roster")
async def get_staff_roster(
    start: date | None = Query(default=None),
    days: int = Query(default=7, ge=1, le=14),
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("staff:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12c_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_roster_prop_id(session, ctx, property_id)
    start_d = start or date.today()
    end_d = start_d + timedelta(days=days - 1)
    dates = [(start_d + timedelta(days=i)).isoformat() for i in range(days)]

    shift_rows = (
        await session.execute(
            text(
                """
                SELECT id, staff_name, department, shift_date, shift_slot, notes
                FROM ops.staff_shifts_roster
                WHERE organization_id = :org AND property_id = :pid
                  AND shift_date >= :sd AND shift_date <= :ed
                ORDER BY department ASC, staff_name ASC, shift_date ASC
                """
            ),
            {"org": str(ctx.organization_id), "pid": prop_id, "sd": start_d, "ed": end_d},
        )
    ).mappings().all()

    user_rows = (
        await session.execute(
            text("SELECT full_name, role FROM iam.users WHERE organization_id = :org AND is_active = TRUE ORDER BY full_name ASC"),
            {"org": str(ctx.organization_id)},
        )
    ).mappings().all()
    staff_directory = [{"name": u["full_name"], "department": u["role"]} for u in user_rows]
    try:
        pr_rows = (
            await session.execute(
                text(
                    "SELECT full_name, department FROM bil.staff_payroll_profiles "
                    "WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE ORDER BY full_name ASC"
                ),
                {"org": str(ctx.organization_id), "pid": prop_id},
            )
        ).mappings().all()
        seen_names = {s["name"].lower() for s in staff_directory}
        for pr in pr_rows:
            if pr["full_name"].lower() not in seen_names:
                staff_directory.append({"name": pr["full_name"], "department": pr["department"] or "Operations"})
                seen_names.add(pr["full_name"].lower())
    except Exception:
        pass

    return {
        "propertyId": prop_id,
        "startDate": start_d.isoformat(),
        "endDate": end_d.isoformat(),
        "dates": dates,
        "staffDirectory": staff_directory,
        "shifts": [
            {
                "id": str(r["id"]),
                "staffName": r["staff_name"],
                "department": r["department"],
                "shiftDate": r["shift_date"].isoformat(),
                "shiftSlot": r["shift_slot"],
                "notes": r["notes"] or "",
            }
            for r in shift_rows
        ],
    }


@app.post("/api/v1/staff/roster")
async def upsert_staff_roster(
    body: ShiftRosterBulkRequest,
    ctx: TenantContext = Depends(require_permission("staff:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12c_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop_id = await _resolve_roster_prop_id(session, ctx, body.propertyId)

    saved = 0
    for ent in body.entries:
        await session.execute(
            text(
                """
                INSERT INTO ops.staff_shifts_roster (
                    organization_id, property_id, staff_name, department,
                    shift_date, shift_slot, notes, updated_by, updated_at
                )
                VALUES (:org, :pid, :sn, :dept, :sd, :slot, :notes, :uby, NOW())
                ON CONFLICT (property_id, staff_name, shift_date) DO UPDATE SET
                    department = EXCLUDED.department,
                    shift_slot = EXCLUDED.shift_slot,
                    notes = EXCLUDED.notes,
                    updated_by = EXCLUDED.updated_by,
                    updated_at = NOW()
                """
            ),
            {
                "org": str(ctx.organization_id),
                "pid": prop_id,
                "sn": ent.staffName.strip(),
                "dept": ent.department.strip() or "Front Desk",
                "sd": ent.shiftDate,
                "slot": ent.shiftSlot,
                "notes": ent.notes.strip(),
                "uby": ctx.email,
            },
        )
        saved += 1
    await session.commit()
    return {"saved": saved, "propertyId": prop_id}


@app.delete("/api/v1/staff/roster/{shift_id}")
async def delete_staff_roster_entry(
    shift_id: str,
    ctx: TenantContext = Depends(require_permission("staff:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12c_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    res = await session.execute(
        text("DELETE FROM ops.staff_shifts_roster WHERE organization_id = :org AND id = :sid"),
        {"org": str(ctx.organization_id), "sid": shift_id},
    )
    if (res.rowcount or 0) == 0:
        raise HTTPException(status_code=404, detail="Roster shift entry not found")
    await session.commit()
    return {"status": "deleted", "id": shift_id}


@app.get("/api/v1/audit-logs")
async def list_audit_logs(
    limit: int = Query(default=50, ge=1, le=200),
    action: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("audit:read")),
    session: AsyncSession = Depends(get_db_session),
):
    if ctx.role != "Superadmin":
        await require_feature(session, ctx.organization_id, "audit_log")
    where = "WHERE organization_id = :org_id"
    params: dict = {"org_id": ctx.organization_id, "limit": limit}
    if action:
        where += " AND action = :action"
        params["action"] = action

    rows = (
        await session.execute(
            text(
                f"""
                SELECT id, actor_id, actor_email, actor_role, property_id,
                       action, entity_ref, metadata, reason, ip_address, created_at
                FROM iam.audit_logs
                {where}
                ORDER BY created_at DESC
                LIMIT :limit
                """
            ),
            params,
        )
    ).mappings().all()

    return [
        {
            "id": str(r["id"]),
            "actorId": str(r["actor_id"]) if r["actor_id"] else None,
            "actorEmail": r["actor_email"],
            "actorRole": r["actor_role"],
            "propertyId": str(r["property_id"]) if r["property_id"] else None,
            "action": r["action"],
            "entityRef": r["entity_ref"],
            "metadata": r["metadata"] or {},
            "reason": r["reason"],
            "ipAddress": r["ip_address"],
            "createdAt": r["created_at"].isoformat() if r["created_at"] else None,
        }
        for r in rows
    ]


# ---------------------------------------------------------------------------
# Phase 6: Public Packages, Sales Inquiries (Contact-Before-Billing),
# Website Analytics Telemetry & Platform Superadmin Console APIs
# ---------------------------------------------------------------------------
class SalesInquiryRequest(BaseModel):
    fullName: str = Field(min_length=2, max_length=160)
    email: EmailStr
    phone: str = Field(default="", max_length=64)
    hotelName: str = Field(default="", max_length=200)
    country: str = Field(default="", max_length=80)
    roomsCount: int = Field(default=15, ge=1, le=50000)
    requestedPackage: str = Field(default="pro", max_length=32)
    message: str = Field(default="", max_length=2000)
    organizationId: str | None = None
    sourcePage: str = Field(default="/pricing", max_length=120)


class TelemetryEventRequest(BaseModel):
    eventType: str = Field(default="pageview", max_length=32)
    path: str = Field(min_length=1, max_length=240)
    referrer: str = Field(default="", max_length=255)
    sessionId: str = Field(default="", max_length=80)
    deviceType: str = Field(default="desktop", max_length=24)
    metadata: dict = Field(default_factory=dict)


class UpdatePackageRequest(BaseModel):
    name: str = Field(min_length=2, max_length=80)
    tagline: str = Field(default="", max_length=240)
    monthlyPriceUsd: Decimal = Field(ge=Decimal("0"), le=Decimal("99999"))
    maxProperties: int = Field(ge=1, le=10000)
    maxRooms: int = Field(ge=1, le=100000)
    maxStaff: int = Field(ge=1, le=10000)
    features: dict[str, bool] = Field(default_factory=dict)
    isPublic: bool = True


class UpdateTenantSubscriptionRequest(BaseModel):
    packageCode: str = Field(min_length=2, max_length=32)
    status: str = Field(default="Active")  # Trial | Active | Past Due | Suspended
    customMonthlyPrice: Decimal | None = Field(default=None, ge=Decimal("0"))
    customMaxProperties: int | None = Field(default=None, ge=1)
    customMaxRooms: int | None = Field(default=None, ge=1)
    customMaxStaff: int | None = Field(default=None, ge=1)
    trialDaysExtend: int | None = Field(default=None, ge=0, le=365)
    billingNotes: str = Field(default="", max_length=1000)


class UpdateInquiryRequest(BaseModel):
    status: str = Field(default="Contacted")  # New | Contacted | Won | Archived
    internalNotes: str = Field(default="", max_length=2000)


@app.get("/api/v1/public/packages")
async def list_public_packages(session: AsyncSession = Depends(get_db_session)):
    rows = (
        await session.execute(
            text(
                """
                SELECT code, name, tagline, monthly_price_usd, max_properties, max_rooms,
                       max_staff, features, sort_order
                FROM iam.billing_packages
                WHERE is_public = TRUE
                ORDER BY sort_order ASC, monthly_price_usd ASC
                """
            )
        )
    ).mappings().all()
    return {
        "featureCatalog": FEATURE_LABELS,
        "packages": [
            {
                "code": r["code"],
                "name": r["name"],
                "tagline": r["tagline"],
                "monthlyPriceUsd": float(r["monthly_price_usd"]),
                "maxProperties": int(r["max_properties"]),
                "maxRooms": int(r["max_rooms"]),
                "maxStaff": int(r["max_staff"]),
                "features": {
                    k: bool((r["features"] or {}).get(k, r["code"] in ("pro", "enterprise")))
                    for k in FEATURE_LABELS
                },
            }
            for r in rows
        ],
    }


@app.post("/api/v1/public/inquiries", status_code=201)
async def submit_sales_inquiry(
    body: SalesInquiryRequest,
    request: Request,
    session: AsyncSession = Depends(get_db_session),
):
    rl = await check_rate_limit(f"pub:inq:{_client_ip(request)}", limit=10, window_seconds=60)
    if not rl.allowed:
        raise HTTPException(status_code=429, detail="Too many requests. Please wait a minute before submitting again.")

    inq_id = str(uuid4())
    org_uuid = None
    if body.organizationId:
        try:
            org_uuid = str(UUID(body.organizationId))
        except ValueError:
            org_uuid = None

    await session.execute(
        text(
            """
            INSERT INTO iam.sales_inquiries (
                id, full_name, email, phone, hotel_name, country, rooms_count,
                requested_package, message, organization_id, source_page, status
            )
            VALUES (
                :id, :fn, :em, :ph, :hn, :cty, :rc,
                :pkg, :msg, :org, :src, 'New'
            )
            """
        ),
        {
            "id": inq_id,
            "fn": body.fullName.strip(),
            "em": str(body.email).strip().lower(),
            "ph": body.phone.strip(),
            "hn": body.hotelName.strip(),
            "cty": body.country.strip(),
            "rc": body.roomsCount,
            "pkg": body.requestedPackage.strip().lower(),
            "msg": body.message.strip(),
            "org": org_uuid,
            "src": body.sourcePage.strip()[:120],
        },
    )
    await session.execute(
        text(
            """
            INSERT INTO iam.web_analytics_events (event_type, path, device_type, country, metadata)
            VALUES ('inquiry', :path, 'desktop', :cty, CAST(:meta AS jsonb))
            """
        ),
        {
            "path": body.sourcePage.strip()[:240] or "/pricing",
            "cty": body.country.strip()[:64],
            "meta": __import__("json").dumps(
                {"package": body.requestedPackage, "rooms": body.roomsCount, "country": body.country.strip()}
            ),
        },
    )
    await session.commit()

    email_alert = await send_sales_inquiry_notification_email(
        full_name=body.fullName.strip(),
        lead_email=str(body.email).strip().lower(),
        phone=body.phone.strip(),
        hotel_name=body.hotelName.strip(),
        country=body.country.strip(),
        rooms_count=body.roomsCount,
        requested_package=body.requestedPackage.strip().lower(),
        message=body.message.strip(),
        source_page=body.sourcePage.strip()[:120],
    )
    return {
        "id": inq_id,
        "status": "New",
        "country": body.country.strip(),
        "emailNotification": email_alert,
        "message": "Thank you! Our VORWIK hospitality specialists will contact you shortly to tailor your plan.",
    }


@app.post("/api/v1/public/telemetry", status_code=202)
async def track_web_telemetry(
    body: TelemetryEventRequest,
    request: Request,
    session: AsyncSession = Depends(get_db_session),
):
    rl = await check_rate_limit(f"pub:tel:{_client_ip(request)}", limit=120, window_seconds=60)
    if not rl.allowed:
        return {"accepted": False}

    ev_type = body.eventType.strip().lower()
    if ev_type not in ("pageview", "cta_click", "signup", "inquiry", "demo_click"):
        ev_type = "pageview"
    dev = body.deviceType.strip().lower()
    if dev not in ("desktop", "mobile", "tablet"):
        dev = "desktop"
    country = (request.headers.get("x-vercel-ip-country") or "").strip()[:64]

    await session.execute(
        text(
            """
            INSERT INTO iam.web_analytics_events (
                event_type, path, referrer, session_id, device_type, country, metadata
            )
            VALUES (:et, :path, :ref, :sid, :dev, :cty, CAST(:meta AS jsonb))
            """
        ),
        {
            "et": ev_type,
            "path": body.path.strip()[:240],
            "ref": body.referrer.strip()[:255],
            "sid": body.sessionId.strip()[:80],
            "dev": dev,
            "cty": country,
            "meta": __import__("json").dumps(body.metadata or {}),
        },
    )
    await session.commit()
    return {"accepted": True}


@app.get("/api/v1/billing-plan/me")
async def get_my_billing_plan(
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    ent = await get_org_entitlements(session, ctx.organization_id)
    props_used = int(
        (
            await session.execute(
                text("SELECT COUNT(*) FROM prop.properties WHERE organization_id = :org"),
                {"org": ctx.organization_id},
            )
        ).scalar()
        or 0
    )
    rooms_used = int(
        (
            await session.execute(
                text("SELECT COUNT(*) FROM prop.rooms WHERE organization_id = :org AND is_active = TRUE"),
                {"org": ctx.organization_id},
            )
        ).scalar()
        or 0
    )
    staff_used = int(
        (
            await session.execute(
                text("SELECT COUNT(*) FROM iam.users WHERE organization_id = :org AND is_active = TRUE"),
                {"org": ctx.organization_id},
            )
        ).scalar()
        or 0
    )
    return {
        "entitlements": ent,
        "featureCatalog": FEATURE_LABELS,
        "usage": {
            "propertiesUsed": props_used,
            "roomsUsed": rooms_used,
            "staffUsed": staff_used,
        },
    }


@app.get("/api/v1/superadmin/overview")
async def superadmin_overview(
    days: int = Query(default=30, ge=1, le=365),
    _ctx: TenantContext = Depends(require_superadmin),
    session: AsyncSession = Depends(get_db_session),
):
    """Platform-wide SaaS metrics + first-party website traffic & conversion analytics."""
    total_orgs = int(
        (
            await session.execute(
                text("SELECT COUNT(DISTINCT organization_id) FROM prop.properties WHERE organization_id <> :porg"),
                {"porg": DEFAULT_PLATFORM_ORG_ID},
            )
        ).scalar()
        or 0
    )
    total_props = int((await session.execute(text("SELECT COUNT(*) FROM prop.properties"))).scalar() or 0)
    total_rooms = int((await session.execute(text("SELECT COUNT(*) FROM prop.rooms WHERE is_active = TRUE"))).scalar() or 0)
    res_agg = (
        await session.execute(
            text(
                """
                SELECT COUNT(*) AS cnt,
                       COALESCE(SUM(COALESCE(NULLIF(total_amount, 0), nightly_rate * nights + tax_amount)) FILTER (WHERE booking_status <> 'Cancelled'), 0) AS gbv
                FROM res.reservations
                """
            )
        )
    ).mappings().first()

    sub_rows = (
        await session.execute(
            text(
                """
                SELECT s.status, COALESCE(s.custom_monthly_price, p.monthly_price_usd, 0) AS price
                FROM iam.org_subscriptions s
                LEFT JOIN iam.billing_packages p ON p.code = s.package_code
                WHERE s.organization_id <> :demo
                """
            ),
            {"demo": DEFAULT_ORG_ID},
        )
    ).mappings().all()

    active_paid = sum(1 for r in sub_rows if r["status"] == "Active")
    trial_orgs = sum(1 for r in sub_rows if r["status"] == "Trial")
    suspended_orgs = sum(1 for r in sub_rows if r["status"] == "Suspended")
    est_mrr = sum(float(r["price"] or 0) for r in sub_rows if r["status"] == "Active")

    open_inquiries = int(
        (
            await session.execute(
                text("SELECT COUNT(*) FROM iam.sales_inquiries WHERE status IN ('New', 'Contacted')")
            )
        ).scalar()
        or 0
    )

    since = datetime.now(timezone.utc) - timedelta(days=days)
    web_agg = (
        await session.execute(
            text(
                """
                SELECT
                    COUNT(*) FILTER (WHERE event_type = 'pageview') AS pageviews,
                    COUNT(DISTINCT NULLIF(session_id, '')) FILTER (WHERE event_type = 'pageview') AS sessions,
                    COUNT(*) FILTER (WHERE event_type = 'signup') AS signups,
                    COUNT(*) FILTER (WHERE event_type = 'inquiry') AS inquiries,
                    COUNT(*) FILTER (WHERE event_type = 'demo_click') AS demo_clicks
                FROM iam.web_analytics_events
                WHERE created_at >= :since
                """
            ),
            {"since": since},
        )
    ).mappings().first()

    top_pages = (
        await session.execute(
            text(
                """
                SELECT path, COUNT(*) AS views
                FROM iam.web_analytics_events
                WHERE event_type = 'pageview' AND created_at >= :since
                GROUP BY path
                ORDER BY views DESC
                LIMIT 10
                """
            ),
            {"since": since},
        )
    ).mappings().all()

    top_refs = (
        await session.execute(
            text(
                """
                SELECT COALESCE(NULLIF(referrer, ''), 'Direct / Organic') AS source, COUNT(*) AS views
                FROM iam.web_analytics_events
                WHERE event_type = 'pageview' AND created_at >= :since
                GROUP BY source
                ORDER BY views DESC
                LIMIT 8
                """
            ),
            {"since": since},
        )
    ).mappings().all()

    devices = (
        await session.execute(
            text(
                """
                SELECT device_type, COUNT(*) AS views
                FROM iam.web_analytics_events
                WHERE event_type = 'pageview' AND created_at >= :since
                GROUP BY device_type
                ORDER BY views DESC
                """
            ),
            {"since": since},
        )
    ).mappings().all()

    daily_rows = (
        await session.execute(
            text(
                """
                SELECT DATE(created_at AT TIME ZONE 'UTC') AS day,
                       COUNT(*) FILTER (WHERE event_type = 'pageview') AS pageviews,
                       COUNT(*) FILTER (WHERE event_type = 'signup') AS signups,
                       COUNT(*) FILTER (WHERE event_type = 'inquiry') AS inquiries
                FROM iam.web_analytics_events
                WHERE created_at >= :since
                GROUP BY day
                ORDER BY day ASC
                LIMIT 31
                """
            ),
            {"since": since},
        )
    ).mappings().all()

    pv = int(web_agg["pageviews"] or 0) if web_agg else 0
    sg = int(web_agg["signups"] or 0) if web_agg else 0
    iq = int(web_agg["inquiries"] or 0) if web_agg else 0

    return {
        "platform": {
            "totalOrganizations": total_orgs,
            "totalProperties": total_props,
            "totalRooms": total_rooms,
            "totalReservations": int(res_agg["cnt"] or 0) if res_agg else 0,
            "grossBookingVolume": float(res_agg["gbv"] or 0) if res_agg else 0.0,
            "activePaidOrgs": active_paid,
            "trialOrgs": trial_orgs,
            "suspendedOrgs": suspended_orgs,
            "estimatedMrrUsd": round(est_mrr, 2),
            "openInquiries": open_inquiries,
        },
        "website": {
            "windowDays": days,
            "pageviews": pv,
            "uniqueSessions": int(web_agg["sessions"] or 0) if web_agg else 0,
            "signups": sg,
            "inquiries": iq,
            "demoClicks": int(web_agg["demo_clicks"] or 0) if web_agg else 0,
            "leadConversionPct": round(((sg + iq) / pv) * 100, 2) if pv > 0 else 0.0,
            "topPages": [{"path": r["path"], "views": int(r["views"])} for r in top_pages],
            "topReferrers": [{"source": r["source"], "views": int(r["views"])} for r in top_refs],
            "devices": [{"device": r["device_type"], "views": int(r["views"])} for r in devices],
            "dailyTrend": [
                {
                    "date": r["day"].isoformat(),
                    "pageviews": int(r["pageviews"]),
                    "signups": int(r["signups"]),
                    "inquiries": int(r["inquiries"]),
                }
                for r in daily_rows
            ],
        },
    }


@app.get("/api/v1/superadmin/packages")
async def superadmin_list_packages(
    _ctx: TenantContext = Depends(require_superadmin),
    session: AsyncSession = Depends(get_db_session),
):
    rows = (
        await session.execute(
            text(
                """
                SELECT id, code, name, tagline, monthly_price_usd, max_properties, max_rooms,
                       max_staff, features, is_public, sort_order, updated_at
                FROM iam.billing_packages
                ORDER BY sort_order ASC, code ASC
                """
            )
        )
    ).mappings().all()
    return {
        "featureCatalog": FEATURE_LABELS,
        "packages": [
            {
                "id": str(r["id"]),
                "code": r["code"],
                "name": r["name"],
                "tagline": r["tagline"],
                "monthlyPriceUsd": float(r["monthly_price_usd"]),
                "maxProperties": int(r["max_properties"]),
                "maxRooms": int(r["max_rooms"]),
                "maxStaff": int(r["max_staff"]),
                "features": {
                    k: bool((r["features"] or {}).get(k, r["code"] in ("pro", "enterprise")))
                    for k in FEATURE_LABELS
                },
                "isPublic": bool(r["is_public"]),
                "sortOrder": int(r["sort_order"]),
                "updatedAt": r["updated_at"].isoformat() if r["updated_at"] else None,
            }
            for r in rows
        ],
    }


@app.put("/api/v1/superadmin/packages/{code}")
async def superadmin_update_package(
    code: str,
    body: UpdatePackageRequest,
    ctx: TenantContext = Depends(require_superadmin),
    session: AsyncSession = Depends(get_db_session),
):
    clean_features = {k: bool(body.features.get(k, False)) for k in FEATURE_LABELS}
    row = (
        await session.execute(
            text(
                """
                UPDATE iam.billing_packages
                SET name = :name,
                    tagline = :tag,
                    monthly_price_usd = :price,
                    max_properties = :mp,
                    max_rooms = :mr,
                    max_staff = :ms,
                    features = CAST(:feats AS jsonb),
                    is_public = :pub,
                    updated_at = NOW()
                WHERE code = :code
                RETURNING code
                """
            ),
            {
                "name": body.name.strip(),
                "tag": body.tagline.strip(),
                "price": body.monthlyPriceUsd,
                "mp": body.maxProperties,
                "mr": body.maxRooms,
                "ms": body.maxStaff,
                "feats": __import__("json").dumps(clean_features),
                "pub": body.isPublic,
                "code": code.strip().lower(),
            },
        )
    ).first()
    if not row:
        raise HTTPException(status_code=404, detail=f"Billing package '{code}' not found")
    await session.commit()
    await invalidate_all_entitlements()
    return {"updated": True, "code": code.strip().lower(), "features": clean_features}


@app.get("/api/v1/superadmin/tenants")
async def superadmin_list_tenants(
    _ctx: TenantContext = Depends(require_superadmin),
    session: AsyncSession = Depends(get_db_session),
):
    """List all tenant hotel organizations, live usage, and billing subscription state."""
    rows = (
        await session.execute(
            text(
                """
                SELECT
                    p.organization_id,
                    MIN(p.name) AS primary_hotel,
                    MIN(p.slug) AS primary_slug,
                    MIN(p.city) AS city,
                    MIN(p.country) AS country,
                    MIN(p.currency_code) AS currency_code,
                    COUNT(DISTINCT p.id) AS properties_count,
                    MIN(p.created_at) AS joined_at,
                    (SELECT u.email FROM iam.users u WHERE u.organization_id = p.organization_id ORDER BY CASE u.role WHEN 'Owner' THEN 0 ELSE 1 END, u.created_at ASC LIMIT 1) AS owner_email,
                    (SELECT COUNT(*) FROM prop.rooms rm WHERE rm.organization_id = p.organization_id AND rm.is_active = TRUE) AS rooms_used,
                    (SELECT COUNT(*) FROM iam.users u2 WHERE u2.organization_id = p.organization_id AND u2.is_active = TRUE) AS staff_used,
                    (SELECT COUNT(*) FROM res.reservations r WHERE r.organization_id = p.organization_id) AS bookings_count,
                    s.package_code,
                    s.status AS sub_status,
                    s.custom_monthly_price,
                    s.custom_max_properties,
                    s.custom_max_rooms,
                    s.custom_max_staff,
                    s.trial_ends_at,
                    s.current_period_end,
                    s.billing_notes,
                    bp.name AS package_name,
                    bp.monthly_price_usd AS pkg_price,
                    bp.max_rooms AS pkg_max_rooms
                FROM prop.properties p
                LEFT JOIN iam.org_subscriptions s ON s.organization_id = p.organization_id
                LEFT JOIN iam.billing_packages bp ON bp.code = COALESCE(s.package_code, 'pro')
                WHERE p.organization_id <> :porg
                GROUP BY p.organization_id, s.package_code, s.status, s.custom_monthly_price,
                         s.custom_max_properties, s.custom_max_rooms, s.custom_max_staff,
                         s.trial_ends_at, s.current_period_end, s.billing_notes,
                         bp.name, bp.monthly_price_usd, bp.max_rooms
                ORDER BY MIN(p.created_at) DESC
                """
            ),
            {"porg": DEFAULT_PLATFORM_ORG_ID},
        )
    ).mappings().all()

    return [
        {
            "organizationId": str(r["organization_id"]),
            "hotelName": r["primary_hotel"],
            "slug": r["primary_slug"],
            "location": ", ".join(x for x in [r["city"], r["country"]] if x),
            "currencyCode": r["currency_code"] or "USD",
            "ownerEmail": r["owner_email"] or "",
            "isDemoSandbox": str(r["organization_id"]) == DEFAULT_ORG_ID,
            "propertiesCount": int(r["properties_count"] or 0),
            "roomsUsed": int(r["rooms_used"] or 0),
            "staffUsed": int(r["staff_used"] or 0),
            "bookingsCount": int(r["bookings_count"] or 0),
            "packageCode": r["package_code"] or "pro",
            "packageName": r["package_name"] or "Pro",
            "status": r["sub_status"] or "Active",
            "monthlyPriceUsd": float(
                r["custom_monthly_price"] if r["custom_monthly_price"] is not None else (r["pkg_price"] or 0)
            ),
            "customMonthlyPrice": float(r["custom_monthly_price"]) if r["custom_monthly_price"] is not None else None,
            "customMaxProperties": r["custom_max_properties"],
            "customMaxRooms": r["custom_max_rooms"],
            "customMaxStaff": r["custom_max_staff"],
            "effectiveMaxRooms": int(r["custom_max_rooms"] or r["pkg_max_rooms"] or 50),
            "trialEndsAt": r["trial_ends_at"].isoformat() if r["trial_ends_at"] else None,
            "currentPeriodEnd": r["current_period_end"].isoformat() if r["current_period_end"] else None,
            "billingNotes": r["billing_notes"] or "",
            "joinedAt": r["joined_at"].isoformat() if r["joined_at"] else None,
        }
        for r in rows
    ]


@app.put("/api/v1/superadmin/tenants/{org_id}/subscription")
async def superadmin_update_tenant_subscription(
    org_id: str,
    body: UpdateTenantSubscriptionRequest,
    ctx: TenantContext = Depends(require_superadmin),
    session: AsyncSession = Depends(get_db_session),
):
    if body.status not in ("Trial", "Active", "Past Due", "Suspended"):
        raise HTTPException(status_code=422, detail="status must be Trial, Active, Past Due, or Suspended")
    pkg_exists = (
        await session.execute(
            text("SELECT code FROM iam.billing_packages WHERE code = :c"),
            {"c": body.packageCode.strip().lower()},
        )
    ).first()
    if not pkg_exists:
        raise HTTPException(status_code=404, detail=f"Package '{body.packageCode}' not found")

    trial_end = (
        datetime.now(timezone.utc) + timedelta(days=body.trialDaysExtend)
        if body.trialDaysExtend is not None
        else None
    )
    period_end = (
        datetime.now(timezone.utc) + timedelta(days=30)
        if body.status == "Active"
        else None
    )

    await session.execute(
        text(
            """
            INSERT INTO iam.org_subscriptions (
                organization_id, package_code, status, custom_monthly_price,
                custom_max_properties, custom_max_rooms, custom_max_staff,
                trial_ends_at, current_period_end, billing_notes, updated_by, updated_at
            )
            VALUES (
                :org, :pkg, :st, :cprice, :cp, :cr, :cs, :te, :pe, :notes, :by, NOW()
            )
            ON CONFLICT (organization_id) DO UPDATE SET
                package_code = EXCLUDED.package_code,
                status = EXCLUDED.status,
                custom_monthly_price = EXCLUDED.custom_monthly_price,
                custom_max_properties = EXCLUDED.custom_max_properties,
                custom_max_rooms = EXCLUDED.custom_max_rooms,
                custom_max_staff = EXCLUDED.custom_max_staff,
                trial_ends_at = COALESCE(EXCLUDED.trial_ends_at, iam.org_subscriptions.trial_ends_at),
                current_period_end = COALESCE(EXCLUDED.current_period_end, iam.org_subscriptions.current_period_end),
                billing_notes = EXCLUDED.billing_notes,
                updated_by = EXCLUDED.updated_by,
                updated_at = NOW()
            """
        ),
        {
            "org": org_id,
            "pkg": body.packageCode.strip().lower(),
            "st": body.status,
            "cprice": body.customMonthlyPrice,
            "cp": body.customMaxProperties,
            "cr": body.customMaxRooms,
            "cs": body.customMaxStaff,
            "te": trial_end,
            "pe": period_end,
            "notes": body.billingNotes.strip(),
            "by": ctx.email,
        },
    )
    await session.commit()
    await invalidate_org_entitlements(org_id)
    ent = await get_org_entitlements(session, org_id)
    return {"updated": True, "entitlements": ent}


@app.get("/api/v1/superadmin/inquiries")
async def superadmin_list_inquiries(
    _ctx: TenantContext = Depends(require_superadmin),
    session: AsyncSession = Depends(get_db_session),
):
    rows = (
        await session.execute(
            text(
                """
                SELECT id, full_name, email, phone, hotel_name, country, rooms_count,
                       requested_package, message, organization_id, source_page,
                       status, internal_notes, created_at
                FROM iam.sales_inquiries
                ORDER BY created_at DESC
                LIMIT 200
                """
            )
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "fullName": r["full_name"],
            "email": r["email"],
            "phone": r["phone"] or "",
            "hotelName": r["hotel_name"] or "",
            "country": r["country"] or "",
            "roomsCount": int(r["rooms_count"] or 0),
            "requestedPackage": r["requested_package"],
            "message": r["message"] or "",
            "organizationId": str(r["organization_id"]) if r["organization_id"] else None,
            "sourcePage": r["source_page"] or "",
            "status": r["status"],
            "internalNotes": r["internal_notes"] or "",
            "createdAt": r["created_at"].isoformat() if r["created_at"] else None,
        }
        for r in rows
    ]


@app.patch("/api/v1/superadmin/inquiries/{inquiry_id}")
async def superadmin_update_inquiry(
    inquiry_id: str,
    body: UpdateInquiryRequest,
    _ctx: TenantContext = Depends(require_superadmin),
    session: AsyncSession = Depends(get_db_session),
):
    if body.status not in ("New", "Contacted", "Won", "Archived"):
        raise HTTPException(status_code=422, detail="Invalid inquiry status")
    row = (
        await session.execute(
            text(
                """
                UPDATE iam.sales_inquiries
                SET status = :st, internal_notes = :notes, updated_at = NOW()
                WHERE CAST(id AS text) = :id
                RETURNING id, status
                """
            ),
            {"st": body.status, "notes": body.internalNotes.strip(), "id": inquiry_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Inquiry not found")
    await session.commit()
    return {"id": str(row["id"]), "status": row["status"]}


@app.post("/api/v1/superadmin/impersonate/{org_id}")
async def superadmin_impersonate_tenant(
    org_id: str,
    request: Request,
    ctx: TenantContext = Depends(require_superadmin),
    session: AsyncSession = Depends(get_db_session),
):
    """Issue a short-lived support Owner token scoped to a tenant org with full audit trail."""
    owner = (
        await session.execute(
            text(
                """
                SELECT u.id, u.email, u.full_name, u.organization_id, p.name AS hotel_name, p.id AS prop_id
                FROM iam.users u
                LEFT JOIN prop.properties p ON p.organization_id = u.organization_id
                WHERE CAST(u.organization_id AS text) = :org
                ORDER BY CASE u.role WHEN 'Owner' THEN 0 ELSE 1 END, u.created_at ASC
                LIMIT 1
                """
            ),
            {"org": org_id},
        )
    ).mappings().first()
    if not owner:
        raise HTTPException(status_code=404, detail="Tenant organization user not found")

    entitlements = await get_org_entitlements(session, str(owner["organization_id"]))
    token = create_access_token(
        user_id=str(owner["id"]),
        email=owner["email"],
        full_name=f"{owner['full_name']} (Support View)",
        organization_id=str(owner["organization_id"]),
        role="Owner",
        property_ids=["*"],
    )
    await record_audit_log(
        session,
        organization_id=owner["organization_id"],
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role="Superadmin",
        property_id=owner["prop_id"],
        action="superadmin.impersonated_tenant",
        entity_ref=org_id,
        metadata={"impersonatedEmail": owner["email"], "hotelName": owner["hotel_name"]},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {
        "access_token": token,
        "token_type": "bearer",
        "organizationId": str(owner["organization_id"]),
        "hotelName": owner["hotel_name"] or "Tenant Hotel",
        "impersonatedBy": ctx.email,
        "user": _user_payload(
            user_id=str(owner["id"]),
            email=owner["email"],
            full_name=f"{owner['full_name']} (Support View)",
            role="Owner",
            organization_id=str(owner["organization_id"]),
            property_ids=["*"],
        ),
        "entitlements": entitlements,
    }
