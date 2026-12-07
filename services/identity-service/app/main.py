from __future__ import annotations

import hashlib
import os
import re
import secrets
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from uuid import UUID, uuid4

from fastapi import Cookie, Depends, FastAPI, HTTPException, Query, Request, Response, status
from pydantic import BaseModel, EmailStr, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.cache import check_rate_limit
from vorvik_shared.config import get_settings
from vorvik_shared.database import AsyncSessionLocal, get_db_session
from vorvik_shared.domain import write_outbox_event
from vorvik_shared.email import send_staff_invitation_email
from vorvik_shared.observability import setup_observability
from vorvik_shared.security import (
    ROLE_PERMISSIONS,
    TenantContext,
    create_access_token,
    generate_refresh_token,
    hash_password,
    hash_refresh_token,
    require_auth,
    require_permission,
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

    await session.commit()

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
async def me(ctx: TenantContext = Depends(require_auth)):
    return {
        "user_id": ctx.user_id,
        "email": ctx.email,
        "full_name": ctx.full_name,
        "organization_id": ctx.organization_id,
        "role": ctx.role,
        "property_ids": ctx.property_ids,
        "permissions": _permissions_for_role(ctx.role),
        "is_demo_sandbox": str(ctx.organization_id) == DEFAULT_ORG_ID,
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
    code = f"ST-{(count_res.scalar() or 0) + 1:02d}"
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


@app.get("/api/v1/audit-logs")
async def list_audit_logs(
    limit: int = Query(default=50, ge=1, le=200),
    action: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("audit:read")),
    session: AsyncSession = Depends(get_db_session),
):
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
