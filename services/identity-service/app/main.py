from __future__ import annotations

import hashlib
import importlib.util
import os
import re
import secrets
import sys
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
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
from vorvik_shared.email import send_auth_pin_email, send_sales_inquiry_notification_email, send_staff_invitation_email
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
from vorvik_shared.phase32_security_controls_schema import ensure_phase32_security_schema
from vorvik_shared.security import ADMIN_2FA_ELIGIBLE_ROLES, create_mfa_challenge_token
from vorvik_shared.phase6_schema import ensure_phase6_schema
from vorvik_shared.phase13_auth_sales_schema import ensure_phase13_schema
from vorvik_shared.phase12c_schema import ensure_phase12c_schema
from vorvik_shared.phase15_iam_models import ensure_org_staff_policy, ensure_phase15_schema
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
    resolve_privilege_permissions,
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

        await ensure_phase32_security_schema(session)

        existing = await session.execute(text("SELECT COUNT(*) FROM iam.users"))
        if (existing.scalar() or 0) == 0:
            import secrets as _secrets

            demo_raw = os.getenv("VORVIK_DEMO_PASSWORD", "").strip()
            if not demo_raw and not get_settings().is_production:
                demo_raw = _secrets.token_urlsafe(18)
            if demo_raw:
                demo_pw = hash_password(demo_raw)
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
        await ensure_phase13_schema(session)
        # Rotate & lock out legacy sandbox demo accounts in production so previously documented
        # demo passwords can never be reused.
        if get_settings().is_production:
            import secrets as _rot_secrets

            rot_hash = hash_password(_rot_secrets.token_urlsafe(32))
            await session.execute(
                text(
                    """
                    UPDATE iam.users
                    SET password_hash = :pw, is_active = FALSE, status = 'Disabled'
                    WHERE organization_id = CAST(:org AS uuid)
                      AND role <> 'Superadmin'
                      AND is_active = TRUE
                    """
                ),
                {"pw": rot_hash, "org": DEFAULT_ORG_ID},
            )
            await session.execute(
                text(
                    """
                    UPDATE iam.refresh_sessions
                    SET revoked_at = NOW()
                    WHERE revoked_at IS NULL
                      AND user_id IN (
                          SELECT id FROM iam.users
                          WHERE organization_id = CAST(:org AS uuid) AND role <> 'Superadmin'
                      )
                    """
                ),
                {"org": DEFAULT_ORG_ID},
            )
        # Bootstrap VORWIK Platform Superadmin only if no Superadmin exists yet & env password is set
        sa_email = os.getenv("SUPERADMIN_EMAIL", "superadmin@vorwik.com").strip().lower()
        sa_raw_pw = os.getenv("SUPERADMIN_PASSWORD", "").strip()
        if sa_raw_pw:
            sa_exists = (
                await session.execute(text("SELECT id FROM iam.users WHERE role = 'Superadmin' LIMIT 1"))
            ).first()
            if not sa_exists:
                sa_pw = hash_password(sa_raw_pw)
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

_ext_spec = importlib.util.spec_from_file_location(
    "vorvik_identity_auth_sales_ext", Path(__file__).resolve().parent / "auth_sales_ext.py"
)
assert _ext_spec is not None and _ext_spec.loader is not None
_ext_mod = importlib.util.module_from_spec(_ext_spec)
sys.modules["vorvik_identity_auth_sales_ext"] = _ext_mod
_ext_spec.loader.exec_module(_ext_mod)
app.include_router(_ext_mod.router)

_iam_ext_spec = importlib.util.spec_from_file_location(
    "vorvik_identity_iam_models_ext", Path(__file__).resolve().parent / "iam_models_ext.py"
)
assert _iam_ext_spec is not None and _iam_ext_spec.loader is not None
_iam_ext_mod = importlib.util.module_from_spec(_iam_ext_spec)
sys.modules["vorvik_identity_iam_models_ext"] = _iam_ext_mod
_iam_ext_spec.loader.exec_module(_iam_ext_mod)
app.include_router(_iam_ext_mod.router)

_sec_ext_spec = importlib.util.spec_from_file_location(
    "vorvik_identity_security_controls_ext", Path(__file__).resolve().parent / "security_controls_ext.py"
)
assert _sec_ext_spec is not None and _sec_ext_spec.loader is not None
_sec_ext_mod = importlib.util.module_from_spec(_sec_ext_spec)
sys.modules["vorvik_identity_security_controls_ext"] = _sec_ext_mod
_sec_ext_spec.loader.exec_module(_sec_ext_mod)
app.include_router(_sec_ext_mod.router)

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
    setup_token: str | None = Field(default=None, max_length=256)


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
    email: str = ""
    role: str
    properties: str = "All Properties"
    property_ids: list[str] | None = None
    authMode: str = Field(default="email", pattern="^(email|kiosk_pin)$")
    kioskPin: str = Field(default="", max_length=6)
    privilegeKeys: list[str] = Field(default_factory=list)


class AcceptInviteRequest(BaseModel):
    token: str = Field(min_length=16, max_length=256)
    password: str | None = Field(default=None, min_length=8, max_length=128)
    full_name: str | None = Field(default=None, min_length=2, max_length=160)


class UpdateRoleRequest(BaseModel):
    role: str
    properties: str = "All Properties"
    property_ids: list[str] | None = None
    privilegeKeys: list[str] | None = None


def _set_refresh_cookie(response: Response, raw_token: str) -> None:
    settings = get_settings()
    response.set_cookie(
        key=REFRESH_COOKIE_NAME,
        value=raw_token,
        httponly=True,
        secure=settings.effective_cookie_secure,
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
    extra_permissions: list[str] | tuple[str, ...] | None = None,
    privilege_keys: list[str] | None = None,
    staff_code: str | None = None,
) -> dict:
    return {
        "id": user_id,
        "email": email,
        "full_name": full_name,
        "role": role,
        "organization_id": organization_id,
        "property_ids": property_ids,
        "permissions": _iam_ext_mod.permissions_for_membership(role, extra_permissions),
        "privilegeKeys": list(privilege_keys or []),
        "staff_code": staff_code,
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
    """Blocked direct hotel signup: users must create & verify a personal account first, then call /auth/setup-hotel."""
    raise HTTPException(
        status_code=status.HTTP_403_FORBIDDEN,
        detail="Create a personal account and verify your 6-digit email PIN first before setting up a hotel.",
    )


@app.post("/api/v1/auth/register", status_code=status.HTTP_201_CREATED)
async def register(
    body: RegisterRequest,
    response: Response,
    session: AsyncSession = Depends(get_db_session),
):
    raise HTTPException(
        status_code=status.HTTP_403_FORBIDDEN,
        detail="Direct unverified registration is disabled. Use /signup to create & verify your personal account first.",
    )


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

    await ensure_phase13_schema(session)
    await ensure_phase15_schema(session)

    raw_setup_token = (body.setup_token or "").strip()
    setup_token_hash: str | None = None
    if raw_setup_token:
        setup_token_hash = hashlib.sha256(raw_setup_token.encode("utf-8")).hexdigest()
        tok = (
            await session.execute(
                text(
                    """
                    SELECT id, user_id, email, expires_at, used_at
                    FROM iam.hotel_setup_tokens
                    WHERE token_hash = :th
                    """
                ),
                {"th": setup_token_hash},
            )
        ).mappings().first()
        if not tok:
            raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="This first sign-in link is invalid.")
        if tok["used_at"] is not None:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="This first sign-in link has already been used. Sign in normally or ask VORWIK Admin for a new link.",
            )
        if tok["expires_at"] < datetime.now(timezone.utc):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="This first sign-in link has expired. Ask VORWIK Admin to send a fresh sign-in link.",
            )
        if tok["email"].lower().strip() != body.email.lower().strip():
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="This sign-in link works exclusively for its assigned hotel email address.",
            )

    await ensure_phase32_security_schema(session)
    row = (
        await session.execute(
            text(
                """
                SELECT id, organization_id, code, full_name, email, password_hash, role, property_ids,
                       is_active, COALESCE(email_verified, TRUE) AS email_verified,
                       COALESCE(is_kiosk, FALSE) AS is_kiosk,
                       COALESCE(first_login_completed, TRUE) AS first_login_completed,
                       COALESCE(failed_login_attempts, 0) AS failed_login_attempts,
                       locked_until,
                       COALESCE(totp_enabled, FALSE) AS totp_enabled
                FROM iam.users WHERE LOWER(email) = LOWER(:email)
                """
            ),
            {"email": body.email.lower()},
        )
    ).mappings().first()

    if not row:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid credentials")

    if bool(row["is_kiosk"]):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="This is a Staff Kiosk PIN profile. Switch to Staff Kiosk PIN login.",
        )

    now_utc = datetime.now(timezone.utc)
    if row["locked_until"] and row["locked_until"] > now_utc:
        mins_left = max(1, int((row["locked_until"] - now_utc).total_seconds() // 60) + 1)
        await record_audit_log(
            session,
            organization_id=row["organization_id"],
            actor_id=row["id"],
            actor_email=row["email"],
            actor_role=row["role"],
            action="auth.login_blocked_locked",
            entity_ref=row["email"],
            reason=f"Account locked ({mins_left}m remaining)",
            ip_address=_client_ip(request),
        )
        await session.commit()
        raise HTTPException(
            status_code=status.HTTP_423_LOCKED,
            detail=f"Account is temporarily locked due to repeated failed logins. Try again in {mins_left} minute(s) or contact your administrator.",
        )

    if not bool(row["first_login_completed"]) and not setup_token_hash:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="First sign-in requires the unique Sign-In Link sent to your registered hotel.",
        )

    if not verify_password(body.password, row["password_hash"]):
        sec_pol = await _sec_ext_mod.get_org_security_policy(session, str(row["organization_id"]))
        new_attempts = int(row["failed_login_attempts"] or 0) + 1
        max_att = int(sec_pol["maxFailedLoginAttempts"])
        lock_mins = int(sec_pol["lockoutMinutes"])
        lock_until = now_utc + timedelta(minutes=lock_mins) if new_attempts >= max_att else None
        await session.execute(
            text(
                "UPDATE iam.users SET failed_login_attempts = :att, locked_until = :lu, last_failed_login_at = NOW() WHERE id = :id"
            ),
            {"att": new_attempts, "lu": lock_until, "id": str(row["id"])},
        )
        await record_audit_log(
            session,
            organization_id=row["organization_id"],
            actor_id=row["id"],
            actor_email=row["email"],
            actor_role=row["role"],
            action="auth.account_locked" if lock_until else "auth.login_failed",
            entity_ref=row["email"],
            old_values={"failedLoginAttempts": int(row["failed_login_attempts"] or 0)},
            new_values={"failedLoginAttempts": new_attempts, "lockedUntil": lock_until.isoformat() if lock_until else None},
            reason=f"Invalid password ({new_attempts}/{max_att})",
            ip_address=_client_ip(request),
        )
        await session.commit()
        if lock_until:
            raise HTTPException(
                status_code=status.HTTP_423_LOCKED,
                detail=f"Account locked for {lock_mins} minutes after {new_attempts} failed login attempts.",
            )
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid credentials")

    if int(row["failed_login_attempts"] or 0) > 0 or row["locked_until"] is not None:
        await session.execute(
            text("UPDATE iam.users SET failed_login_attempts = 0, locked_until = NULL WHERE id = :id"),
            {"id": str(row["id"])},
        )

    if not row["is_active"]:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Account is deactivated")

    if not bool(row["email_verified"]):
        pin = await _ext_mod.issue_auth_pin(
            session, user_id=str(row["id"]), email=row["email"], purpose="verify_email"
        )
        await session.commit()
        await send_auth_pin_email(
            to_email=row["email"],
            full_name=row["full_name"],
            pin_code=pin,
            purpose="verify_email",
        )
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="EMAIL_NOT_VERIFIED",
        )

    membership = await _iam_ext_mod.resolve_active_membership(session, str(row["id"]))
    active_org_id = str(membership["organization_id"]) if membership else str(row["organization_id"])
    active_role = str(membership["role"]) if membership else str(row["role"])
    if active_org_id == DEFAULT_ORG_ID and active_role != "Superadmin":
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Public sandbox demo access has been disabled so The Alder House cannot be used as a free live workspace. Request registration or contact VORWIK Sales.",
        )
    prop_ids = list((membership["property_ids"] if membership else row["property_ids"]) or ["*"])
    extra_perms = list(membership["extra_permissions"] or []) if membership else []
    priv_keys = list(membership["privilege_keys"] or []) if membership else []
    staff_code = str(membership["staff_code"]) if membership else str(row["code"])

    if bool(row["totp_enabled"]):
        await session.commit()
        return {
            "mfaRequired": True,
            "mfaChallengeToken": create_mfa_challenge_token(user_id=str(row["id"]), email=row["email"]),
            "email": row["email"],
            "role": active_role,
        }

    eff_role_perms = await _sec_ext_mod.resolve_role_permissions_db(session, active_org_id, active_role, extra_perms)
    sec_pol = await _sec_ext_mod.get_org_security_policy(session, active_org_id)

    prop_count = int(
        (
            await session.execute(
                text("SELECT COUNT(*) FROM prop.properties WHERE organization_id = :org"),
                {"org": active_org_id},
            )
        ).scalar()
        or 0
    )

    raw_refresh, refresh_hash = generate_refresh_token()
    settings = get_settings()
    await session.execute(
        text(
            """
            INSERT INTO iam.refresh_sessions (user_id, family_id, token_hash, expires_at, active_org_id)
            VALUES (:user_id, :family_id, :token_hash, :expires_at, :active_org)
            """
        ),
        {
            "user_id": str(row["id"]),
            "family_id": str(uuid4()),
            "token_hash": refresh_hash,
            "expires_at": datetime.now(timezone.utc)
            + timedelta(days=settings.refresh_token_expire_days),
            "active_org": active_org_id,
        },
    )
    await session.execute(
        text("UPDATE iam.users SET last_active = 'Just now', first_login_completed = TRUE WHERE id = :id"),
        {"id": str(row["id"])},
    )
    if setup_token_hash:
        await session.execute(
            text("UPDATE iam.hotel_setup_tokens SET used_at = NOW() WHERE token_hash = :th"),
            {"th": setup_token_hash},
        )
    await session.execute(
        text(
            "UPDATE iam.org_memberships SET last_active = 'Just now' WHERE user_id = :id AND organization_id = :org"
        ),
        {"id": str(row["id"]), "org": active_org_id},
    )
    await record_audit_log(
        session,
        organization_id=active_org_id,
        actor_id=row["id"],
        actor_email=row["email"],
        actor_role=active_role,
        action="auth.login_succeeded",
        entity_ref=row["email"],
        ip_address=_client_ip(request),
    )
    memberships = await _iam_ext_mod.list_user_memberships(session, str(row["id"]))
    await session.commit()

    access_token = create_access_token(
        user_id=str(row["id"]),
        email=row["email"],
        full_name=row["full_name"],
        organization_id=active_org_id,
        role=active_role,
        property_ids=prop_ids,
        extra_permissions=extra_perms,
        role_permissions=eff_role_perms,
    )
    _set_refresh_cookie(response, raw_refresh)
    user_pl = _user_payload(
        user_id=str(row["id"]),
        email=row["email"],
        full_name=row["full_name"],
        role=active_role,
        organization_id=active_org_id,
        property_ids=prop_ids,
        extra_permissions=extra_perms,
        privilege_keys=priv_keys,
        staff_code=staff_code,
    )
    user_pl["permissions"] = eff_role_perms
    user_pl["totpEnabled"] = bool(row["totp_enabled"])
    user_pl["idleLogoutMinutes"] = int(sec_pol["idleLogoutMinutes"])
    user_pl["mfaSetupRecommended"] = bool(sec_pol["requireAdmin2fa"]) and active_role in ADMIN_2FA_ELIGIBLE_ROLES and not bool(row["totp_enabled"])
    return {
        "access_token": access_token,
        "token_type": "bearer",
        "hasProperty": prop_count > 0 or active_role == "Superadmin",
        "needsHotelSetup": prop_count == 0 and active_role != "Superadmin",
        "memberships": memberships,
        "user": user_pl,
    }


@app.post("/api/v1/auth/accept-invite")
async def accept_invite(
    body: AcceptInviteRequest,
    request: Request,
    response: Response,
    session: AsyncSession = Depends(get_db_session),
):
    """Consume a staff invitation link. Brand-new users set a password; existing VORWIK users join the hotel directly."""
    await ensure_phase15_schema(session)
    token_hash = hashlib.sha256(body.token.strip().encode("utf-8")).hexdigest()
    rec = (
        await session.execute(
            text(
                """
                SELECT inv.id AS inv_id, inv.organization_id, inv.user_id, inv.role AS inv_role,
                       inv.expires_at, inv.accepted_at,
                       u.email, u.full_name, u.role AS user_role, u.property_ids, u.code,
                       u.status AS user_status, COALESCE(u.email_verified, TRUE) AS email_verified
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

    already_registered = rec["user_status"] == "Active" and bool(rec["email_verified"])
    final_name = (body.full_name or rec["full_name"]).strip()

    if not already_registered:
        if not body.password or len(body.password) < 8:
            raise HTTPException(
                status_code=422,
                detail="Please choose a password (at least 8 characters) to activate your account.",
            )
        await _sec_ext_mod.enforce_org_password_policy(session, str(rec["organization_id"]), body.password)
        pw_hash = hash_password(body.password)
        await session.execute(
            text(
                """
                UPDATE iam.users
                SET password_hash = :pw, full_name = :name, status = 'Active',
                    is_active = TRUE, email_verified = TRUE, last_active = 'Just now'
                WHERE id = :uid
                """
            ),
            {"pw": pw_hash, "name": final_name, "uid": str(rec["user_id"])},
        )
    elif body.full_name and body.full_name.strip():
        await session.execute(
            text("UPDATE iam.users SET full_name = :name, last_active = 'Just now' WHERE id = :uid"),
            {"name": final_name, "uid": str(rec["user_id"])},
        )

    mem_row = (
        await session.execute(
            text(
                """
                UPDATE iam.org_memberships
                SET status = 'Active', is_active = TRUE, last_active = 'Just now'
                WHERE organization_id = :org AND user_id = :uid
                RETURNING staff_code, role, privilege_keys, extra_permissions, property_ids
                """
            ),
            {"org": str(rec["organization_id"]), "uid": str(rec["user_id"])},
        )
    ).mappings().first()

    if not mem_row:
        mem_row = (
            await session.execute(
                text(
                    """
                    INSERT INTO iam.org_memberships (
                        organization_id, user_id, staff_code, role, properties_label,
                        property_ids, auth_mode, status, last_active, is_active
                    )
                    VALUES (:org, :uid, :code, :role, 'All Properties', CAST(:prop_ids AS jsonb), 'email', 'Active', 'Just now', TRUE)
                    ON CONFLICT (organization_id, user_id) DO UPDATE
                    SET status = 'Active', is_active = TRUE, last_active = 'Just now'
                    RETURNING staff_code, role, privilege_keys, extra_permissions, property_ids
                    """
                ),
                {
                    "org": str(rec["organization_id"]),
                    "uid": str(rec["user_id"]),
                    "code": rec["code"],
                    "role": rec["inv_role"],
                    "prop_ids": __import__("json").dumps(list(rec["property_ids"] or ["*"])),
                },
            )
        ).mappings().first()

    await session.execute(
        text("UPDATE iam.staff_invitations SET accepted_at = NOW() WHERE id = :id"),
        {"id": str(rec["inv_id"])},
    )

    active_org_id = str(rec["organization_id"])
    active_role = str(mem_row["role"]) if mem_row else str(rec["inv_role"])
    prop_ids = list((mem_row["property_ids"] if mem_row else rec["property_ids"]) or ["*"])
    extra_perms = list(mem_row["extra_permissions"] or []) if mem_row else []
    priv_keys = list(mem_row["privilege_keys"] or []) if mem_row else []
    staff_code = str(mem_row["staff_code"]) if mem_row else str(rec["code"])

    prop_count = int(
        (
            await session.execute(
                text("SELECT COUNT(*) FROM prop.properties WHERE organization_id = :org"),
                {"org": active_org_id},
            )
        ).scalar()
        or 0
    )

    raw_refresh, refresh_hash = generate_refresh_token()
    settings = get_settings()
    await session.execute(
        text(
            """
            INSERT INTO iam.refresh_sessions (user_id, family_id, token_hash, expires_at, active_org_id)
            VALUES (:user_id, :family_id, :token_hash, :expires_at, :active_org)
            """
        ),
        {
            "user_id": str(rec["user_id"]),
            "family_id": str(uuid4()),
            "token_hash": refresh_hash,
            "expires_at": datetime.now(timezone.utc)
            + timedelta(days=settings.refresh_token_expire_days),
            "active_org": active_org_id,
        },
    )

    await record_audit_log(
        session,
        organization_id=rec["organization_id"],
        actor_id=rec["user_id"],
        actor_email=rec["email"],
        actor_role=active_role,
        action="staff.invite_accepted",
        entity_ref=staff_code,
        metadata={"email": rec["email"], "role": active_role, "alreadyRegistered": already_registered},
        ip_address=_client_ip(request),
    )
    memberships = await _iam_ext_mod.list_user_memberships(session, str(rec["user_id"]))
    await session.commit()

    access_token = create_access_token(
        user_id=str(rec["user_id"]),
        email=rec["email"],
        full_name=final_name,
        organization_id=active_org_id,
        role=active_role,
        property_ids=prop_ids,
        extra_permissions=extra_perms,
    )
    _set_refresh_cookie(response, raw_refresh)
    return {
        "access_token": access_token,
        "token_type": "bearer",
        "hasProperty": prop_count > 0 or active_role == "Superadmin",
        "needsHotelSetup": prop_count == 0 and active_role != "Superadmin",
        "alreadyRegistered": already_registered,
        "memberships": memberships,
        "user": _user_payload(
            user_id=str(rec["user_id"]),
            email=rec["email"],
            full_name=final_name,
            role=active_role,
            organization_id=active_org_id,
            property_ids=prop_ids,
            extra_permissions=extra_perms,
            privilege_keys=priv_keys,
            staff_code=staff_code,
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

    await ensure_phase15_schema(session)
    token_hash = hash_refresh_token(vorvik_refresh_token)
    rec = (
        await session.execute(
            text(
                """
                SELECT rs.id, rs.user_id, rs.family_id, rs.expires_at, rs.revoked_at, rs.active_org_id,
                       u.organization_id, u.code, u.full_name, u.email, u.role, u.property_ids, u.is_active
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

    preferred_org = str(rec["active_org_id"]) if rec.get("active_org_id") else None
    membership = await _iam_ext_mod.resolve_active_membership(session, str(rec["user_id"]), preferred_org_id=preferred_org)
    active_org_id = str(membership["organization_id"]) if membership else str(rec["organization_id"])
    active_role = str(membership["role"]) if membership else str(rec["role"])
    if active_org_id == DEFAULT_ORG_ID and active_role != "Superadmin":
        await session.execute(
            text("UPDATE iam.refresh_sessions SET revoked_at = NOW() WHERE user_id = :uid"),
            {"uid": str(rec["user_id"])},
        )
        await session.commit()
        _clear_refresh_cookie(response)
        raise HTTPException(status_code=401, detail="Sandbox demo session expired; public demo is disabled.")
    prop_ids = list((membership["property_ids"] if membership else rec["property_ids"]) or ["*"])
    extra_perms = list(membership["extra_permissions"] or []) if membership else []
    priv_keys = list(membership["privilege_keys"] or []) if membership else []
    staff_code = str(membership["staff_code"]) if membership else str(rec["code"])

    new_raw, new_hash = generate_refresh_token()
    settings = get_settings()
    await session.execute(
        text("UPDATE iam.refresh_sessions SET revoked_at = NOW() WHERE id = :id"),
        {"id": str(rec["id"])},
    )
    await session.execute(
        text(
            """
            INSERT INTO iam.refresh_sessions (user_id, family_id, token_hash, expires_at, active_org_id)
            VALUES (:user_id, :family_id, :token_hash, :expires_at, :active_org)
            """
        ),
        {
            "user_id": str(rec["user_id"]),
            "family_id": str(rec["family_id"]),
            "token_hash": new_hash,
            "expires_at": datetime.now(timezone.utc)
            + timedelta(days=settings.refresh_token_expire_days),
            "active_org": active_org_id,
        },
    )
    eff_role_perms = await _sec_ext_mod.resolve_role_permissions_db(session, active_org_id, active_role, extra_perms)
    sec_pol = await _sec_ext_mod.get_org_security_policy(session, active_org_id)
    memberships = await _iam_ext_mod.list_user_memberships(session, str(rec["user_id"]))
    await session.commit()

    access_token = create_access_token(
        user_id=str(rec["user_id"]),
        email=rec["email"],
        full_name=rec["full_name"],
        organization_id=active_org_id,
        role=active_role,
        property_ids=prop_ids,
        extra_permissions=extra_perms,
        role_permissions=eff_role_perms,
    )
    _set_refresh_cookie(response, new_raw)
    u_pl = _user_payload(
        user_id=str(rec["user_id"]),
        email=rec["email"],
        full_name=rec["full_name"],
        role=active_role,
        organization_id=active_org_id,
        property_ids=prop_ids,
        extra_permissions=extra_perms,
        privilege_keys=priv_keys,
        staff_code=staff_code,
    )
    u_pl["permissions"] = eff_role_perms
    u_pl["idleLogoutMinutes"] = int(sec_pol["idleLogoutMinutes"])
    return {
        "access_token": access_token,
        "token_type": "bearer",
        "memberships": memberships,
        "user": u_pl,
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
    await ensure_phase15_schema(session)
    await ensure_phase32_security_schema(session)
    entitlements = await get_org_entitlements(session, ctx.organization_id)
    memberships = await _iam_ext_mod.list_user_memberships(session, str(ctx.user_id))
    active_mem = next((m for m in memberships if m["organizationId"] == str(ctx.organization_id)), None)
    eff_perms = await _sec_ext_mod.resolve_role_permissions_db(session, str(ctx.organization_id), ctx.role, ctx.extra_permissions)
    sec_pol = await _sec_ext_mod.get_org_security_policy(session, str(ctx.organization_id))
    u_sec = (
        await session.execute(
            text("SELECT COALESCE(totp_enabled, FALSE) AS totp_enabled FROM iam.users WHERE id = CAST(:uid AS uuid)"),
            {"uid": str(ctx.user_id)},
        )
    ).mappings().first()
    totp_on = bool(u_sec["totp_enabled"]) if u_sec else False
    return {
        "user_id": ctx.user_id,
        "email": ctx.email,
        "full_name": ctx.full_name,
        "organization_id": ctx.organization_id,
        "role": ctx.role,
        "property_ids": ctx.property_ids,
        "permissions": eff_perms,
        "privilegeKeys": active_mem["privilegeKeys"] if active_mem else [],
        "staff_code": active_mem["staffCode"] if active_mem else None,
        "totpEnabled": totp_on,
        "idleLogoutMinutes": int(sec_pol["idleLogoutMinutes"]),
        "mfaSetupRecommended": bool(sec_pol["requireAdmin2fa"]) and ctx.role in ADMIN_2FA_ELIGIBLE_ROLES and not totp_on,
        "memberships": memberships,
        "is_demo_sandbox": str(ctx.organization_id) == DEFAULT_ORG_ID,
        "is_superadmin": ctx.role == "Superadmin",
        "entitlements": entitlements,
    }


@app.get("/api/v1/staff")
async def list_staff(
    ctx: TenantContext = Depends(require_permission("staff:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase15_schema(session)
    await ensure_phase32_security_schema(session)
    rows = (
        await session.execute(
            text(
                """
                SELECT m.staff_code, u.full_name, u.email, COALESCE(u.is_kiosk, FALSE) AS is_kiosk,
                       m.role, m.properties_label, m.property_ids, m.auth_mode,
                       m.privilege_keys, m.last_active, m.status, m.is_active,
                       COALESCE(u.failed_login_attempts, 0) AS failed_login_attempts,
                       u.locked_until,
                       COALESCE(m.failed_pin_attempts, 0) AS failed_pin_attempts,
                       m.pin_locked_until,
                       COALESCE(u.totp_enabled, FALSE) AS totp_enabled
                FROM iam.org_memberships m
                JOIN iam.users u ON u.id = m.user_id
                WHERE m.organization_id = :org_id
                ORDER BY m.staff_code ASC
                """
            ),
            {"org_id": ctx.organization_id},
        )
    ).mappings().all()
    now_utc = datetime.now(timezone.utc)
    return [
        {
            "id": r["staff_code"],
            "staffCode": r["staff_code"],
            "name": r["full_name"],
            "email": "" if bool(r["is_kiosk"]) else r["email"],
            "isKiosk": bool(r["is_kiosk"]),
            "authMode": r["auth_mode"] or "email",
            "role": r["role"],
            "privilegeKeys": list(r["privilege_keys"] or []),
            "properties": r["properties_label"],
            "propertyIds": list(r["property_ids"] or ["*"]),
            "lastActive": r["last_active"],
            "status": r["status"],
            "isActive": bool(r["is_active"]),
            "totpEnabled": bool(r["totp_enabled"]),
            "isLocked": bool(
                (r["locked_until"] and r["locked_until"] > now_utc)
                or (r["pin_locked_until"] and r["pin_locked_until"] > now_utc)
            ),
            "failedAttempts": int(r["failed_login_attempts"] or 0) + int(r["failed_pin_attempts"] or 0),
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
    await ensure_phase15_schema(session)
    if not await _sec_ext_mod.role_exists_in_org(session, str(ctx.organization_id), body.role) or body.role == "Superadmin":
        raise HTTPException(status_code=422, detail=f"Unsupported role: {body.role}")
    if body.role in {"Owner", "Administrator"} and ctx.role != "Owner":
        raise HTTPException(status_code=403, detail="Only Owners can assign Owner or Administrator roles")
    if body.privilegeKeys and ctx.role != "Owner":
        raise HTTPException(status_code=403, detail="Only the hotel Owner can grant Executive/Admin privileges")

    pol = await ensure_org_staff_policy(session, str(ctx.organization_id))

    active_staff_res = await session.execute(
        text("SELECT COUNT(*) FROM iam.org_memberships WHERE organization_id = :org_id AND is_active = TRUE"),
        {"org_id": ctx.organization_id},
    )
    active_staff = int(active_staff_res.scalar() or 0)
    await require_quota(session, ctx.organization_id, quota_key="maxStaff", current_count=active_staff, increment=1)

    total_staff_res = await session.execute(
        text("SELECT COUNT(*) FROM iam.org_memberships WHERE organization_id = :org_id"),
        {"org_id": ctx.organization_id},
    )
    next_num = int(total_staff_res.scalar() or 0) + 1
    prop_ids = body.property_ids if body.property_ids else ["*"]
    extra_perms = sorted(resolve_privilege_permissions(body.privilegeKeys))

    # --- Model 2: No-Email Frontline Staff Kiosk PIN ---
    if body.authMode == "kiosk_pin":
        if not bool(pol["allow_kiosk_pin"]):
            raise HTTPException(
                status_code=403,
                detail="Staff Kiosk PIN onboarding is disabled by the Owner in Staff Policies.",
            )
        raw_pin = body.kioskPin.strip()
        if raw_pin:
            if not re.fullmatch(r"\d{4,6}", raw_pin):
                raise HTTPException(status_code=422, detail="Kiosk PIN must be 4 to 6 digits.")
            kiosk_pin = raw_pin
        else:
            kiosk_pin = f"{secrets.randbelow(9000) + 1000}"

        code = f"KP-{next_num:02d}"
        user_id = str(uuid4())
        internal_email = f"kiosk.{str(ctx.organization_id)[:8]}.{code.lower()}.{secrets.token_hex(3)}@kiosk.vorwik.internal"
        pin_hash = hash_password(kiosk_pin)

        await session.execute(
            text(
                """
                INSERT INTO iam.users (
                    id, organization_id, code, full_name, email, password_hash,
                    role, properties_label, property_ids, last_active, status, is_active,
                    email_verified, is_kiosk
                )
                VALUES (
                    :id, :org_id, :code, :name, :email, :pw_hash,
                    :role, :props, CAST(:prop_ids AS jsonb), 'Kiosk Ready', 'Active', TRUE,
                    TRUE, TRUE
                )
                """
            ),
            {
                "id": user_id,
                "org_id": ctx.organization_id,
                "code": code,
                "name": body.name.strip(),
                "email": internal_email,
                "pw_hash": pin_hash,
                "role": body.role,
                "props": body.properties,
                "prop_ids": __import__("json").dumps(prop_ids),
            },
        )
        await session.execute(
            text(
                """
                INSERT INTO iam.org_memberships (
                    organization_id, user_id, staff_code, role, privilege_keys, extra_permissions,
                    properties_label, property_ids, auth_mode, kiosk_pin_hash, status, last_active, is_active, invited_by
                )
                VALUES (
                    :org_id, :uid, :code, :role, CAST(:priv AS jsonb), CAST(:extra AS jsonb),
                    :props, CAST(:prop_ids AS jsonb), 'kiosk_pin', :pin_hash, 'Active', 'Kiosk Ready', TRUE, :by
                )
                """
            ),
            {
                "org_id": ctx.organization_id,
                "uid": user_id,
                "code": code,
                "role": body.role,
                "priv": __import__("json").dumps(body.privilegeKeys),
                "extra": __import__("json").dumps(extra_perms),
                "props": body.properties,
                "prop_ids": __import__("json").dumps(prop_ids),
                "pin_hash": pin_hash,
                "by": ctx.user_id,
            },
        )

        await record_audit_log(
            session,
            organization_id=ctx.organization_id,
            actor_id=ctx.user_id,
            actor_email=ctx.email,
            actor_role=ctx.role,
            action="staff.kiosk_created",
            entity_ref=code,
            metadata={"role": body.role, "name": body.name.strip(), "privilegeKeys": body.privilegeKeys},
            ip_address=_client_ip(request),
        )
        await write_outbox_event(
            session,
            organization_id=ctx.organization_id,
            property_id=None,
            aggregate_type="staff",
            aggregate_id=UUID(user_id),
            event_type="staff.kiosk_created",
            payload={"code": code, "role": body.role},
        )
        await session.commit()
        return {
            "id": code,
            "staffCode": code,
            "name": body.name.strip(),
            "email": "",
            "isKiosk": True,
            "authMode": "kiosk_pin",
            "kioskPin": kiosk_pin,
            "hotelAccessCode": pol["hotel_access_code"],
            "role": body.role,
            "privilegeKeys": body.privilegeKeys,
            "properties": body.properties,
            "propertyIds": prop_ids,
            "lastActive": "Kiosk Ready",
            "status": "Active",
            "isActive": True,
        }

    # --- Model 1: Global Person Account + Multi-Hotel Membership ---
    if not bool(pol["allow_email_invites"]):
        raise HTTPException(
            status_code=403,
            detail="Email invite onboarding is disabled by the Owner in Staff Policies.",
        )
    email = body.email.lower().strip()
    if "@" not in email or "." not in email.split("@")[-1]:
        raise HTTPException(status_code=422, detail="A valid email address is required for Email Invite mode.")

    existing = (
        await session.execute(
            text(
                "SELECT id, full_name, status, COALESCE(is_kiosk, FALSE) AS is_kiosk FROM iam.users WHERE LOWER(email) = LOWER(:email)"
            ),
            {"email": email},
        )
    ).mappings().first()

    code = f"ST-{next_num:02d}"
    already_registered = False

    if existing:
        if bool(existing["is_kiosk"]):
            raise HTTPException(status_code=409, detail="This identifier belongs to a Kiosk-only staff profile.")
        user_id = str(existing["id"])
        dup_mem = await session.execute(
            text(
                """
                SELECT id FROM iam.org_memberships
                WHERE organization_id = :org AND user_id = :uid AND status <> 'Deactivated'
                """
            ),
            {"org": ctx.organization_id, "uid": user_id},
        )
        if dup_mem.first():
            raise HTTPException(status_code=409, detail="This person is already a member of this hotel workspace.")
        already_registered = existing["status"] == "Active"
        display_name = body.name.strip() or existing["full_name"]
    else:
        user_id = str(uuid4())
        temp_hash = hash_password(secrets.token_urlsafe(32))
        display_name = body.name.strip()
        await session.execute(
            text(
                """
                INSERT INTO iam.users (
                    id, organization_id, code, full_name, email, password_hash,
                    role, properties_label, property_ids, last_active, status, is_active,
                    email_verified, is_kiosk
                )
                VALUES (
                    :id, :org_id, :code, :name, :email, :pw_hash,
                    :role, :props, CAST(:prop_ids AS jsonb), 'Invited', 'Invited', TRUE,
                    FALSE, FALSE
                )
                """
            ),
            {
                "id": user_id,
                "org_id": ctx.organization_id,
                "code": code,
                "name": display_name,
                "email": email,
                "pw_hash": temp_hash,
                "role": body.role,
                "props": body.properties,
                "prop_ids": __import__("json").dumps(prop_ids),
            },
        )

    await session.execute(
        text(
            """
            INSERT INTO iam.org_memberships (
                organization_id, user_id, staff_code, role, privilege_keys, extra_permissions,
                properties_label, property_ids, auth_mode, status, last_active, is_active, invited_by
            )
            VALUES (
                :org_id, :uid, :code, :role, CAST(:priv AS jsonb), CAST(:extra AS jsonb),
                :props, CAST(:prop_ids AS jsonb), 'email', 'Invited', 'Invited', TRUE, :by
            )
            ON CONFLICT (organization_id, user_id) DO UPDATE
            SET staff_code = EXCLUDED.staff_code,
                role = EXCLUDED.role,
                privilege_keys = EXCLUDED.privilege_keys,
                extra_permissions = EXCLUDED.extra_permissions,
                properties_label = EXCLUDED.properties_label,
                property_ids = EXCLUDED.property_ids,
                status = 'Invited',
                last_active = 'Invited',
                is_active = TRUE
            """
        ),
        {
            "org_id": ctx.organization_id,
            "uid": user_id,
            "code": code,
            "role": body.role,
            "priv": __import__("json").dumps(body.privilegeKeys),
            "extra": __import__("json").dumps(extra_perms),
            "props": body.properties,
            "prop_ids": __import__("json").dumps(prop_ids),
            "by": ctx.user_id,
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
        metadata={
            "role": body.role,
            "email": email,
            "properties": body.properties,
            "alreadyRegistered": already_registered,
            "privilegeKeys": body.privilegeKeys,
        },
        ip_address=_client_ip(request),
    )
    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=None,
        aggregate_type="staff",
        aggregate_id=UUID(user_id),
        event_type="staff.invited",
        payload={"code": code, "role": body.role, "email": email, "alreadyRegistered": already_registered},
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
        full_name=display_name,
        role=body.role,
        organization_name=org_name,
        invited_by_email=ctx.email,
        invite_url=invite_url,
    )
    return {
        "id": code,
        "staffCode": code,
        "name": display_name,
        "email": email,
        "isKiosk": False,
        "authMode": "email",
        "alreadyRegistered": already_registered,
        "role": body.role,
        "privilegeKeys": body.privilegeKeys,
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
    await ensure_phase15_schema(session)
    if not await _sec_ext_mod.role_exists_in_org(session, str(ctx.organization_id), body.role) or body.role == "Superadmin":
        raise HTTPException(status_code=422, detail=f"Unsupported role: {body.role}")
    if body.role in {"Owner", "Administrator"} and ctx.role != "Owner":
        raise HTTPException(status_code=403, detail="Only Owners can promote to Owner or Administrator")
    if body.privilegeKeys is not None and ctx.role != "Owner":
        raise HTTPException(status_code=403, detail="Only the hotel Owner can change Executive/Admin privileges")

    prev_mem = (
        await session.execute(
            text("SELECT role, properties_label, privilege_keys FROM iam.org_memberships WHERE organization_id = :org_id AND staff_code = :code"),
            {"org_id": ctx.organization_id, "code": code},
        )
    ).mappings().first()

    extra_json = None
    priv_json = None
    if body.privilegeKeys is not None:
        priv_json = __import__("json").dumps(body.privilegeKeys)
        extra_json = __import__("json").dumps(sorted(resolve_privilege_permissions(body.privilegeKeys)))

    row = (
        await session.execute(
            text(
                """
                UPDATE iam.org_memberships m
                SET role = :role,
                    properties_label = :props,
                    property_ids = COALESCE(CAST(:prop_ids AS jsonb), m.property_ids),
                    privilege_keys = COALESCE(CAST(:priv AS jsonb), m.privilege_keys),
                    extra_permissions = COALESCE(CAST(:extra AS jsonb), m.extra_permissions)
                FROM iam.users u
                WHERE m.user_id = u.id AND m.organization_id = :org_id AND m.staff_code = :code
                RETURNING m.user_id, m.staff_code, u.full_name, u.email, COALESCE(u.is_kiosk, FALSE) AS is_kiosk,
                          m.role, m.properties_label, m.property_ids, m.auth_mode, m.privilege_keys,
                          m.last_active, m.status, m.is_active
                """
            ),
            {
                "role": body.role,
                "props": body.properties,
                "prop_ids": __import__("json").dumps(body.property_ids) if body.property_ids else None,
                "priv": priv_json,
                "extra": extra_json,
                "org_id": ctx.organization_id,
                "code": code,
            },
        )
    ).mappings().first()

    if not row:
        raise HTTPException(status_code=404, detail="Staff member not found")

    await session.execute(
        text(
            """
            UPDATE iam.users
            SET role = :role, properties_label = :props
            WHERE id = :uid AND organization_id = :org_id
            """
        ),
        {"role": body.role, "props": body.properties, "uid": str(row["user_id"]), "org_id": ctx.organization_id},
    )

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        action="staff.role_changed",
        entity_ref=code,
        old_values={
            "role": prev_mem["role"] if prev_mem else None,
            "properties": prev_mem["properties_label"] if prev_mem else None,
            "privilegeKeys": list(prev_mem["privilege_keys"] or []) if prev_mem else [],
        },
        new_values={
            "role": body.role,
            "properties": body.properties,
            "privilegeKeys": list(row["privilege_keys"] or []),
        },
        metadata={
            "new_role": body.role,
            "properties": body.properties,
            "privilegeKeys": list(row["privilege_keys"] or []),
        },
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {
        "id": row["staff_code"],
        "staffCode": row["staff_code"],
        "name": row["full_name"],
        "email": "" if bool(row["is_kiosk"]) else row["email"],
        "isKiosk": bool(row["is_kiosk"]),
        "authMode": row["auth_mode"] or "email",
        "role": row["role"],
        "privilegeKeys": list(row["privilege_keys"] or []),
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
    await ensure_phase15_schema(session)
    row = (
        await session.execute(
            text(
                """
                UPDATE iam.org_memberships m
                SET is_active = FALSE, status = 'Deactivated'
                FROM iam.users u
                WHERE m.user_id = u.id
                  AND m.organization_id = :org_id
                  AND m.staff_code = :code
                  AND m.user_id <> :actor_id
                RETURNING m.user_id, m.staff_code, u.email, COALESCE(u.is_kiosk, FALSE) AS is_kiosk, m.role
                """
            ),
            {"org_id": ctx.organization_id, "code": code, "actor_id": ctx.user_id},
        )
    ).mappings().first()

    if not row:
        raise HTTPException(status_code=404, detail="Staff member not found (or cannot deactivate yourself)")

    remaining_active = int(
        (
            await session.execute(
                text(
                    "SELECT COUNT(*) FROM iam.org_memberships WHERE user_id = :uid AND is_active = TRUE"
                ),
                {"uid": str(row["user_id"])},
            )
        ).scalar()
        or 0
    )
    if remaining_active == 0 or bool(row["is_kiosk"]):
        await session.execute(
            text("UPDATE iam.users SET is_active = FALSE, status = 'Deactivated' WHERE id = :uid"),
            {"uid": str(row["user_id"])},
        )

    await session.execute(
        text(
            """
            UPDATE iam.refresh_sessions
            SET revoked_at = NOW()
            WHERE user_id = :uid AND revoked_at IS NULL AND (active_org_id = :org_id OR active_org_id IS NULL)
            """
        ),
        {"uid": str(row["user_id"]), "org_id": ctx.organization_id},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        action="staff.deactivated",
        entity_ref=code,
        metadata={"email": "" if bool(row["is_kiosk"]) else row["email"], "role": row["role"]},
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
    limit: int = Query(default=100, ge=1, le=500),
    action: str | None = Query(default=None),
    action_prefix: str | None = Query(default=None),
    entity_ref: str | None = Query(default=None),
    actor: str | None = Query(default=None),
    search: str | None = Query(default=None),
    property_id: str | None = Query(default=None),
    date_from: str | None = Query(default=None),
    date_to: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("audit:read")),
    session: AsyncSession = Depends(get_db_session),
):
    if ctx.role != "Superadmin":
        await require_feature(session, ctx.organization_id, "audit_log")
    where = "WHERE organization_id = :org_id"
    params: dict = {"org_id": ctx.organization_id, "limit": limit}
    if action:
        where += " AND action = :action"
        params["action"] = action.strip()
    if action_prefix:
        where += " AND LOWER(action) LIKE :action_prefix"
        params["action_prefix"] = f"{action_prefix.strip().lower()}%"
    if entity_ref:
        where += " AND LOWER(entity_ref) = LOWER(:entity_ref)"
        params["entity_ref"] = entity_ref.strip()
    if actor:
        where += " AND LOWER(actor_email) LIKE :actor"
        params["actor"] = f"%{actor.strip().lower()}%"
    if property_id:
        where += " AND CAST(property_id AS text) = :prop_id"
        params["prop_id"] = property_id.strip()
    if date_from:
        where += " AND created_at >= CAST(:date_from AS timestamptz)"
        params["date_from"] = date_from.strip()
    if date_to:
        where += " AND created_at <= CAST(:date_to AS timestamptz) + INTERVAL '1 day'"
        params["date_to"] = date_to.strip()
    if search and search.strip():
        where += (
            " AND (LOWER(action) LIKE :q OR LOWER(entity_ref) LIKE :q "
            "OR LOWER(actor_email) LIKE :q OR LOWER(COALESCE(reason, '')) LIKE :q "
            "OR LOWER(CAST(metadata AS text)) LIKE :q)"
        )
        params["q"] = f"%{search.strip().lower()}%"

    rows = (
        await session.execute(
            text(
                f"""
                SELECT id, actor_id, actor_email, actor_role, property_id,
                       action, entity_ref, metadata, reason, ip_address, correlation_id, created_at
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
            "oldValues": (r["metadata"] or {}).get("oldValues") if isinstance(r["metadata"], dict) else None,
            "newValues": (r["metadata"] or {}).get("newValues") if isinstance(r["metadata"], dict) else None,
            "reason": r["reason"],
            "ipAddress": r["ip_address"],
            "correlationId": r.get("correlation_id") or "",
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
                WHERE s.organization_id NOT IN (:demo, :porg)
                """
            ),
            {"demo": DEFAULT_ORG_ID, "porg": DEFAULT_PLATFORM_ORG_ID},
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
    """List all tenant hotel organizations (including pending first-login workspaces), live usage & billing state."""
    rows = (
        await session.execute(
            text(
                """
                WITH org_ids AS (
                    SELECT organization_id FROM prop.properties
                    UNION
                    SELECT organization_id FROM iam.org_subscriptions
                )
                SELECT
                    o.organization_id,
                    COALESCE(
                        NULLIF(MIN(p.name), ''),
                        NULLIF(MIN(u.properties_label), ''),
                        'Pending First-Login Setup'
                    ) AS primary_hotel,
                    COALESCE(MIN(p.slug), '') AS primary_slug,
                    MIN(p.city) AS city,
                    MIN(p.country) AS country,
                    COALESCE(MIN(p.currency_code), 'USD') AS currency_code,
                    COUNT(DISTINCT p.id) AS properties_count,
                    COALESCE(MIN(p.created_at), MIN(u.created_at), MIN(s.updated_at)) AS joined_at,
                    (SELECT u1.email FROM iam.users u1 WHERE u1.organization_id = o.organization_id ORDER BY CASE u1.role WHEN 'Owner' THEN 0 ELSE 1 END, u1.created_at ASC LIMIT 1) AS owner_email,
                    (SELECT u1.full_name FROM iam.users u1 WHERE u1.organization_id = o.organization_id ORDER BY CASE u1.role WHEN 'Owner' THEN 0 ELSE 1 END, u1.created_at ASC LIMIT 1) AS owner_name,
                    (SELECT COUNT(*) FROM prop.rooms rm WHERE rm.organization_id = o.organization_id AND rm.is_active = TRUE) AS rooms_used,
                    (SELECT COUNT(*) FROM iam.users u2 WHERE u2.organization_id = o.organization_id AND u2.is_active = TRUE) AS staff_used,
                    (SELECT COUNT(*) FROM res.reservations r WHERE r.organization_id = o.organization_id) AS bookings_count,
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
                FROM org_ids o
                LEFT JOIN prop.properties p ON p.organization_id = o.organization_id
                LEFT JOIN iam.users u ON u.organization_id = o.organization_id AND u.role = 'Owner'
                LEFT JOIN iam.org_subscriptions s ON s.organization_id = o.organization_id
                LEFT JOIN iam.billing_packages bp ON bp.code = COALESCE(s.package_code, 'pro')
                WHERE o.organization_id NOT IN (:porg, :demo)
                GROUP BY o.organization_id, s.package_code, s.status, s.custom_monthly_price,
                         s.custom_max_properties, s.custom_max_rooms, s.custom_max_staff,
                         s.trial_ends_at, s.current_period_end, s.billing_notes,
                         bp.name, bp.monthly_price_usd, bp.max_rooms
                ORDER BY COALESCE(MIN(p.created_at), MIN(s.updated_at)) DESC
                """
            ),
            {"porg": DEFAULT_PLATFORM_ORG_ID, "demo": DEFAULT_ORG_ID},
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
            "ownerName": r["owner_name"] or "",
            "setupCompleted": int(r["properties_count"] or 0) > 0,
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


@app.delete("/api/v1/superadmin/tenants/{org_id}")
async def superadmin_delete_tenant(
    org_id: str,
    request: Request,
    ctx: TenantContext = Depends(require_superadmin),
    session: AsyncSession = Depends(get_db_session),
):
    """Permanently purge a mock/test/cancelled tenant organization and all its isolated data."""
    try:
        target_uuid = str(UUID(org_id))
    except ValueError:
        raise HTTPException(status_code=422, detail="Invalid organization UUID")
    if target_uuid in (DEFAULT_PLATFORM_ORG_ID, str(ctx.organization_id)):
        raise HTTPException(status_code=400, detail="Platform Superadmin organization cannot be deleted")

    await set_tenant_rls_context(session, target_uuid)
    await session.execute(
        text("UPDATE iam.sales_inquiries SET organization_id = NULL WHERE CAST(organization_id AS text) = :org"),
        {"org": target_uuid},
    )
    for extra_sql in (
        "DELETE FROM iam.refresh_sessions WHERE user_id IN (SELECT id FROM iam.users WHERE CAST(organization_id AS text) = :org)",
        "DELETE FROM iam.refresh_tokens WHERE user_id IN (SELECT id FROM iam.users WHERE CAST(organization_id AS text) = :org)",
        "DELETE FROM iam.onboarding_setup_tokens WHERE CAST(organization_id AS text) = :org",
        "DELETE FROM ops.laundry_batch_items WHERE batch_id IN (SELECT id FROM ops.laundry_batches WHERE property_id IN (SELECT id FROM prop.properties WHERE CAST(organization_id AS text) = :org))",
        "DELETE FROM bil.pos_order_items WHERE order_id IN (SELECT id FROM bil.pos_orders WHERE property_id IN (SELECT id FROM prop.properties WHERE CAST(organization_id AS text) = :org))",
        "DELETE FROM bil.folio_items WHERE folio_id IN (SELECT id FROM bil.folios WHERE property_id IN (SELECT id FROM prop.properties WHERE CAST(organization_id AS text) = :org))",
        "DELETE FROM bil.payments WHERE folio_id IN (SELECT id FROM bil.folios WHERE property_id IN (SELECT id FROM prop.properties WHERE CAST(organization_id AS text) = :org))",
        "DELETE FROM bil.folio_payments WHERE folio_id IN (SELECT id FROM bil.folios WHERE property_id IN (SELECT id FROM prop.properties WHERE CAST(organization_id AS text) = :org))",
    ):
        try:
            async with session.begin_nested():
                await session.execute(text(extra_sql), {"org": target_uuid})
        except Exception:
            pass

    tbl_rows = (
        await session.execute(
            text(
                """
                SELECT c.table_schema, c.table_name
                FROM information_schema.columns c
                JOIN information_schema.tables t
                  ON t.table_schema = c.table_schema AND t.table_name = c.table_name
                WHERE c.column_name = 'organization_id'
                  AND t.table_type = 'BASE TABLE'
                  AND c.table_schema IN ('ops', 'bil', 'gst', 'res', 'prop', 'ana', 'iam', 'public')
                  AND NOT (c.table_schema = 'iam' AND c.table_name = 'audit_logs')
                ORDER BY CASE c.table_schema
                    WHEN 'ops' THEN 1
                    WHEN 'bil' THEN 2
                    WHEN 'ana' THEN 3
                    WHEN 'res' THEN 4
                    WHEN 'gst' THEN 5
                    WHEN 'prop' THEN 6
                    WHEN 'iam' THEN 7
                    ELSE 8
                END,
                CASE WHEN c.table_name = 'properties' THEN 1 ELSE 0 END ASC
                """
            )
        )
    ).all()

    import re as _re
    from sqlalchemy import String as _SAString, cast as _sa_cast, column as _sa_column, delete as _sa_delete, table as _sa_table

    allowed_schemas = {"ops", "bil", "gst", "res", "prop", "ana", "iam", "public"}
    tables = [
        (r[0], r[1])
        for r in tbl_rows
        if r[0] in allowed_schemas and _re.fullmatch(r"[a-z_][a-z0-9_]*", str(r[1] or ""))
    ]
    last_errors: dict[str, str] = {}
    for _ in range(5):
        remaining: list[tuple[str, str]] = []
        for sch, tbl in tables:
            try:
                async with session.begin_nested():
                    tbl_expr = _sa_table(tbl, _sa_column("organization_id"), schema=sch)
                    await session.execute(
                        _sa_delete(tbl_expr).where(_sa_cast(tbl_expr.c.organization_id, _SAString) == target_uuid)
                    )
                last_errors.pop(f"{sch}.{tbl}", None)
            except Exception as exc:
                last_errors[f"{sch}.{tbl}"] = str(exc)[:180]
                remaining.append((sch, tbl))
        if not remaining or len(remaining) == len(tables):
            break
        tables = remaining

    try:
        async with session.begin_nested():
            await session.execute(
                text("DELETE FROM iam.audit_logs WHERE CAST(organization_id AS text) = :org"),
                {"org": target_uuid},
            )
    except Exception:
        pass

    await invalidate_org_entitlements(target_uuid)
    await session.commit()
    return {"deleted": True, "organizationId": target_uuid, "remaining": list(last_errors.items())}


@app.delete("/api/v1/superadmin/inquiries/{inquiry_id}")
async def superadmin_delete_inquiry(
    inquiry_id: str,
    _ctx: TenantContext = Depends(require_superadmin),
    session: AsyncSession = Depends(get_db_session),
):
    """Permanently delete a test or spam sales inquiry."""
    row = (
        await session.execute(
            text("DELETE FROM iam.sales_inquiries WHERE CAST(id AS text) = :id RETURNING id"),
            {"id": inquiry_id},
        )
    ).first()
    if not row:
        raise HTTPException(status_code=404, detail="Inquiry not found")
    await session.commit()
    return {"deleted": True, "id": inquiry_id}


@app.post("/api/v1/superadmin/telemetry/reset")
async def superadmin_reset_telemetry(
    _ctx: TenantContext = Depends(require_superadmin),
    session: AsyncSession = Depends(get_db_session),
):
    """Clear accumulated test website analytics events before live commercial launch."""
    res = await session.execute(text("DELETE FROM iam.web_analytics_events"))
    await session.commit()
    return {"reset": True, "deletedEvents": int(res.rowcount or 0)}
