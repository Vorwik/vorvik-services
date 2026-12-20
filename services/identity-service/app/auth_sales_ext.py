"""Phase 13 Router (hosted in identity-service): Personal Signup -> Email PIN Verify -> Hotel Setup, Password Reset, PIN Sign-In & Sales WhatsApp Config."""

from __future__ import annotations

import hashlib
import hmac
import json
import re
import secrets
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from urllib.parse import quote
from uuid import UUID, uuid4

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response, status
from pydantic import BaseModel, EmailStr, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.cache import check_rate_limit
from vorvik_shared.config import get_settings
from vorvik_shared.database import get_db_session
from vorvik_shared.email import send_auth_pin_email, send_hotel_signin_link_email
from vorvik_shared.entitlements import get_org_entitlements, invalidate_org_entitlements
from vorvik_shared.phase13_auth_sales_schema import ensure_phase13_schema
from vorvik_shared.phase15_iam_models import ensure_org_staff_policy, ensure_phase15_schema
from vorvik_shared.security import (
    ROLE_PERMISSIONS,
    TenantContext,
    create_access_token,
    generate_refresh_token,
    hash_password,
    hash_refresh_token,
    require_auth,
    require_superadmin,
    verify_password,
)

router = APIRouter(tags=["auth-pin-sales"])

DEFAULT_ORG_ID = "11111111-1111-1111-1111-111111111111"
REFRESH_COOKIE_NAME = "vorwik_refresh_token"

CURRENCY_SYMBOLS = {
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


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    return forwarded or (request.client.host if request.client else "unknown")


def _slugify(value: str) -> str:
    cleaned = re.sub(r"[^a-z0-9]+", "-", value.lower()).strip("-")
    return cleaned[:48] or f"hotel-{secrets.token_hex(3)}"


def _pin_digest(email: str, purpose: str, pin_code: str) -> str:
    settings = get_settings()
    key = (settings.jwt_secret_key or "").encode("utf-8")
    msg = f"{email.strip().lower()}:{purpose}:{pin_code.strip()}".encode("utf-8")
    return hmac.new(key, msg, hashlib.sha256).hexdigest()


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


def _user_payload(
    *,
    user_id: str,
    email: str,
    full_name: str,
    role: str,
    organization_id: str,
    property_ids: list[str],
    email_verified: bool = True,
) -> dict:
    perms = ["*"] if role in ("Owner", "Administrator", "Superadmin") else ROLE_PERMISSIONS.get(role, [])
    return {
        "id": user_id,
        "email": email,
        "full_name": full_name,
        "role": role,
        "organization_id": organization_id,
        "property_ids": property_ids,
        "permissions": perms,
        "is_demo_sandbox": str(organization_id) == DEFAULT_ORG_ID,
        "email_verified": email_verified,
    }


async def issue_auth_pin(session: AsyncSession, *, user_id: str, email: str, purpose: str) -> str:
    clean_email = email.strip().lower()
    await session.execute(
        text(
            "UPDATE iam.auth_pins SET consumed_at = NOW() "
            "WHERE email = :em AND purpose = :purp AND consumed_at IS NULL"
        ),
        {"em": clean_email, "purp": purpose},
    )
    pin_code = f"{secrets.randbelow(900000) + 100000}"
    digest = _pin_digest(clean_email, purpose, pin_code)
    expires_at = datetime.now(timezone.utc) + timedelta(minutes=15)
    await session.execute(
        text(
            """
            INSERT INTO iam.auth_pins (user_id, email, purpose, pin_hash, expires_at)
            VALUES (:uid, :em, :purp, :ph, :exp)
            """
        ),
        {"uid": user_id, "em": clean_email, "purp": purpose, "ph": digest, "exp": expires_at},
    )
    return pin_code


async def verify_auth_pin(session: AsyncSession, *, email: str, purpose: str, pin_code: str) -> str:
    clean_email = email.strip().lower()
    clean_pin = pin_code.strip()
    if not clean_pin.isdigit() or len(clean_pin) != 6:
        raise HTTPException(status_code=400, detail="Enter the valid 6-digit PIN from your email.")

    row = (
        await session.execute(
            text(
                """
                SELECT id, user_id, pin_hash, attempts, expires_at
                FROM iam.auth_pins
                WHERE email = :em AND purpose = :purp AND consumed_at IS NULL
                ORDER BY created_at DESC
                LIMIT 1
                FOR UPDATE
                """
            ),
            {"em": clean_email, "purp": purpose},
        )
    ).mappings().first()

    if not row:
        raise HTTPException(status_code=400, detail="PIN expired or already used. Please request a new 6-digit PIN.")
    if int(row["attempts"] or 0) >= 5:
        raise HTTPException(status_code=429, detail="Too many wrong PIN attempts. Request a fresh 6-digit PIN.")
    if row["expires_at"] and row["expires_at"] < datetime.now(timezone.utc):
        raise HTTPException(status_code=400, detail="This 6-digit PIN has expired. Request a fresh one.")

    expected = _pin_digest(clean_email, purpose, clean_pin)
    if not hmac.compare_digest(expected, row["pin_hash"]):
        await session.execute(
            text("UPDATE iam.auth_pins SET attempts = attempts + 1 WHERE id = :id"),
            {"id": str(row["id"])},
        )
        await session.commit()
        raise HTTPException(status_code=400, detail="Incorrect 6-digit PIN. Please check your email and try again.")

    await session.execute(
        text("UPDATE iam.auth_pins SET consumed_at = NOW() WHERE id = :id"),
        {"id": str(row["id"])},
    )
    return str(row["user_id"])


# ---------------------------------------------------------------------------
# 1. Sales WhatsApp & Prompt Settings (Public Read + Superadmin Update)
# ---------------------------------------------------------------------------
class SalesConfigUpdateRequest(BaseModel):
    whatsappNumber: str = Field(min_length=6, max_length=32)
    defaultPrompt: str = Field(min_length=4, max_length=800)


@router.get("/api/v1/public/sales-config")
async def get_public_sales_config(session: AsyncSession = Depends(get_db_session)):
    await ensure_phase13_schema(session)
    await session.commit()
    row = (
        await session.execute(
            text("SELECT value_json, updated_at FROM iam.platform_settings WHERE setting_key = 'sales_whatsapp'")
        )
    ).mappings().first()
    cfg = dict(row["value_json"] or {}) if row else {}
    return {
        "whatsappNumber": cfg.get("whatsappNumber", "+94743679332"),
        "defaultPrompt": cfg.get(
            "defaultPrompt",
            "Hi VORWIK team! I would like to talk to sales about VORWIK PMS ({package}) for {hotel} ({rooms} rooms).",
        ),
        "updatedAt": row["updated_at"].isoformat() if (row and row["updated_at"]) else None,
    }


@router.put("/api/v1/superadmin/sales-config")
async def update_superadmin_sales_config(
    body: SalesConfigUpdateRequest,
    request: Request,
    ctx: TenantContext = Depends(require_superadmin),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase13_schema(session)
    num = body.whatsappNumber.strip()
    digits = "".join(ch for ch in num if ch.isdigit())
    if len(digits) < 7:
        raise HTTPException(status_code=422, detail="Enter a valid WhatsApp number with country code (e.g. +94771234567).")

    payload = {
        "whatsappNumber": num,
        "defaultPrompt": body.defaultPrompt.strip(),
    }
    await session.execute(
        text(
            """
            INSERT INTO iam.platform_settings (setting_key, value_json, updated_by, updated_at)
            VALUES ('sales_whatsapp', CAST(:val AS jsonb), :uby, NOW())
            ON CONFLICT (setting_key) DO UPDATE SET
                value_json = EXCLUDED.value_json,
                updated_by = EXCLUDED.updated_by,
                updated_at = NOW()
            """
        ),
        {"val": json.dumps(payload), "uby": ctx.email},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role="Superadmin",
        action="superadmin.sales_config_updated",
        entity_ref="sales_whatsapp",
        metadata=payload,
        ip_address=_client_ip(request),
    )
    await session.commit()
    return payload


# ---------------------------------------------------------------------------
# 2. Person-First Signup -> 6-Digit Email PIN Verify -> Authenticated Hotel Setup
# ---------------------------------------------------------------------------
class PersonSignupRequest(BaseModel):
    full_name: str = Field(min_length=2, max_length=160)
    email: EmailStr
    password: str = Field(min_length=8, max_length=128)


class EmailOnlyRequest(BaseModel):
    email: EmailStr


class VerifyPinRequest(BaseModel):
    email: EmailStr
    pin: str = Field(min_length=6, max_length=6)


class ResetPasswordRequest(BaseModel):
    email: EmailStr
    pin: str = Field(min_length=6, max_length=6)
    new_password: str = Field(min_length=8, max_length=128)


class SetupHotelRequest(BaseModel):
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


@router.post("/api/v1/auth/signup-person", status_code=status.HTTP_201_CREATED)
async def signup_person(
    _body: PersonSignupRequest,
):
    """Blocked free self-signup: hotels register via sales inquiry and receive an Admin-provisioned login."""
    raise HTTPException(
        status_code=status.HTTP_403_FORBIDDEN,
        detail="Public self-registration is disabled. Submit a hotel registration request or talk to VORWIK Sales to receive your provisioned login & setup link.",
    )


@router.post("/api/v1/auth/resend-verification-pin")
async def resend_verification_pin(_body: EmailOnlyRequest):
    raise HTTPException(
        status_code=status.HTTP_403_FORBIDDEN,
        detail="Public self-registration is disabled. Contact VORWIK Sales for hotel account provisioning.",
    )


@router.post("/api/v1/auth/verify-email-pin")
async def verify_email_pin(_body: VerifyPinRequest):
    raise HTTPException(
        status_code=status.HTTP_403_FORBIDDEN,
        detail="Public self-registration is disabled. Sign in with the email and password provided by your VORWIK administrator.",
    )


@router.post("/api/v1/auth/setup-hotel", status_code=status.HTTP_201_CREATED)
async def setup_hotel_workspace(
    body: SetupHotelRequest,
    request: Request,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """First-Login Step: Create initial hotel workspace strictly for Superadmin-provisioned organizations."""
    await ensure_phase13_schema(session)
    org_id = str(ctx.organization_id)
    if org_id == DEFAULT_ORG_ID:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Demo sandbox workspace cannot be overwritten.",
        )

    sub = (
        await session.execute(
            text("SELECT organization_id, status FROM iam.org_subscriptions WHERE organization_id = :org"),
            {"org": org_id},
        )
    ).mappings().first()
    if not sub:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Your organization must be provisioned by VORWIK Admin before setting up a hotel.",
        )

    existing_props = int(
        (await session.execute(text("SELECT COUNT(*) FROM prop.properties WHERE organization_id = :org"), {"org": org_id})).scalar()
        or 0
    )
    if existing_props > 0:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Initial hotel setup is already complete. Edit your details in Settings or manage rooms in Rooms.",
        )

    user = (
        await session.execute(
            text("SELECT id, email_verified, organization_id FROM iam.users WHERE id = :uid"),
            {"uid": str(ctx.user_id)},
        )
    ).mappings().first()
    if not user or not bool(user["email_verified"]):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Your account must be active and verified by VORWIK Admin before setting up a hotel.",
        )

    tax_mode = body.tax_mode.lower()
    if tax_mode not in ("exclusive", "inclusive"):
        raise HTTPException(status_code=422, detail="tax_mode must be 'exclusive' or 'inclusive'")

    prop_id = str(uuid4())
    base_slug = _slugify(body.hotel_name)
    slug = base_slug
    if (await session.execute(text("SELECT 1 FROM prop.properties WHERE slug = :s"), {"s": slug})).first():
        slug = f"{base_slug}-{secrets.token_hex(2)}"

    currency_code = body.currency_code.upper().strip()
    currency_label = CURRENCY_SYMBOLS.get(currency_code, currency_code)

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
    await ensure_phase15_schema(session)
    await session.execute(
        text("UPDATE iam.users SET properties_label = :pl WHERE id = :uid"),
        {"pl": body.hotel_name.strip(), "uid": str(ctx.user_id)},
    )
    await session.execute(
        text(
            """
            INSERT INTO iam.org_memberships (
                organization_id, user_id, staff_code, role, properties_label, property_ids,
                auth_mode, status, last_active, is_active
            )
            VALUES (
                :org, :uid, 'ST-01', 'Owner', :pl, '["*"]'::jsonb,
                'email', 'Active', 'Just now', TRUE
            )
            ON CONFLICT (organization_id, user_id) DO UPDATE
            SET properties_label = EXCLUDED.properties_label
            """
        ),
        {"org": org_id, "uid": str(ctx.user_id), "pl": body.hotel_name.strip()},
    )
    await ensure_org_staff_policy(session, org_id)
    await session.execute(
        text(
            """
            INSERT INTO iam.org_subscriptions (
                organization_id, package_code, status, billing_notes, updated_by
            )
            VALUES (
                :org, 'starter', 'Active',
                'Starter plan initialized after verified personal account & hotel setup', 'system'
            )
            ON CONFLICT (organization_id) DO NOTHING
            """
        ),
        {"org": org_id},
    )
    await record_audit_log(
        session,
        organization_id=org_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="hotel.setup_completed",
        entity_ref=slug,
        metadata={"hotelName": body.hotel_name.strip(), "currency": currency_code, "city": body.city.strip()},
        ip_address=_client_ip(request),
    )
    await session.commit()
    entitlements = await get_org_entitlements(session, org_id)
    return {
        "status": "created",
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


# ---------------------------------------------------------------------------
# 3. Passwordless Sign-In PIN Disabled (Email PIN reserved for Verification & Password Reset)
# ---------------------------------------------------------------------------
@router.post("/api/v1/auth/signin-pin/request")
async def request_signin_pin(_body: EmailOnlyRequest):
    raise HTTPException(
        status_code=status.HTTP_410_GONE,
        detail="Separate Email PIN login is disabled. Sign in with your password, or use Forgot Password to reset via 6-digit email PIN.",
    )


@router.post("/api/v1/auth/signin-pin/verify")
async def verify_signin_pin(_body: VerifyPinRequest):
    raise HTTPException(
        status_code=status.HTTP_410_GONE,
        detail="Separate Email PIN login is disabled. Sign in with your password, or use Forgot Password to reset via 6-digit email PIN.",
    )


# ---------------------------------------------------------------------------
# 4. Password Reset Flow (Forgot Password -> 6-Digit Email PIN -> Set New Password)
# ---------------------------------------------------------------------------
@router.post("/api/v1/auth/forgot-password")
async def forgot_password(
    body: EmailOnlyRequest,
    request: Request,
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase13_schema(session)
    email = body.email.lower().strip()
    rl = await check_rate_limit(f"ratelimit:forgot-pw:{_client_ip(request)}:{email}", limit=6, window_seconds=120)
    if not rl.allowed:
        raise HTTPException(status_code=429, detail="Too many password reset requests. Please wait a minute.")

    user = (
        await session.execute(
            text("SELECT id, full_name FROM iam.users WHERE email = :em AND is_active = TRUE"),
            {"em": email},
        )
    ).mappings().first()
    if user:
        pin = await issue_auth_pin(session, user_id=str(user["id"]), email=email, purpose="password_reset")
        await session.commit()
        await send_auth_pin_email(
            to_email=email,
            full_name=user["full_name"],
            pin_code=pin,
            purpose="password_reset",
        )
    return {
        "status": "sent",
        "message": "If an account exists for this email, a 6-digit password reset PIN has been sent.",
    }


@router.post("/api/v1/auth/reset-password")
async def reset_password_with_pin(
    body: ResetPasswordRequest,
    request: Request,
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase13_schema(session)
    email = body.email.lower().strip()
    rl = await check_rate_limit(f"ratelimit:reset-pw:{_client_ip(request)}:{email}", limit=10, window_seconds=120)
    if not rl.allowed:
        raise HTTPException(status_code=429, detail="Too many reset attempts. Request a new PIN.")

    user_id = await verify_auth_pin(session, email=email, purpose="password_reset", pin_code=body.pin)
    import sys as _sys
    _sec_mod = _sys.modules.get("vorvik_identity_security_controls_ext")
    if _sec_mod:
        await _sec_mod.enforce_org_password_policy(session, None, body.new_password)
    pw_hash = hash_password(body.new_password)

    row = (
        await session.execute(
            text(
                """
                UPDATE iam.users
                SET password_hash = :pw,
                    email_verified = TRUE,
                    email_verified_at = COALESCE(email_verified_at, NOW())
                WHERE id = :uid
                RETURNING organization_id, role
                """
            ),
            {"pw": pw_hash, "uid": user_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="User not found")

    await session.execute(
        text("UPDATE iam.refresh_sessions SET revoked_at = NOW() WHERE user_id = :uid AND revoked_at IS NULL"),
        {"uid": user_id},
    )
    await record_audit_log(
        session,
        organization_id=str(row["organization_id"]),
        actor_id=user_id,
        actor_email=email,
        actor_role=row["role"],
        action="auth.password_reset",
        entity_ref=email,
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"status": "password_reset", "message": "Password updated successfully. You can now sign in."}


# ---------------------------------------------------------------------------
# 5. Superadmin Provisioning: Register Hotel Account, Send Sign-In Link & Issue/Reset Password
# ---------------------------------------------------------------------------
class ProvisionHotelTenantRequest(BaseModel):
    ownerFullName: str = Field(min_length=2, max_length=160)
    ownerEmail: EmailStr
    hotelLabel: str = Field(default="Pending First-Login Setup", max_length=160)
    packageCode: str = Field(default="pro", max_length=32)
    status: str = Field(default="Active", max_length=32)
    customMonthlyPrice: Decimal | None = Field(default=None, ge=Decimal("0"))
    customMaxProperties: int | None = Field(default=None, ge=1, le=500)
    customMaxRooms: int | None = Field(default=None, ge=1, le=10000)
    customMaxStaff: int | None = Field(default=None, ge=1, le=5000)
    billingNotes: str = Field(default="", max_length=500)
    temporaryPassword: str | None = Field(default=None, min_length=8, max_length=128)
    sendSignInLinkEmail: bool = True
    includePasswordInEmail: bool = False
    inquiryId: str | None = None


class SendSignInLinkRequest(BaseModel):
    includePassword: bool = False
    temporaryPassword: str | None = Field(default=None, min_length=8, max_length=128)


class SuperadminResetPasswordRequest(BaseModel):
    newPassword: str | None = Field(default=None, min_length=8, max_length=128)


@router.post("/api/v1/superadmin/tenants/provision", status_code=status.HTTP_201_CREATED)
async def superadmin_provision_hotel_tenant(
    body: ProvisionHotelTenantRequest,
    request: Request,
    ctx: TenantContext = Depends(require_superadmin),
    session: AsyncSession = Depends(get_db_session),
):
    """Superadmin registers an approved hotel workspace, sets plan/room limits, and issues sign-in link + password."""
    await ensure_phase13_schema(session)
    await ensure_phase15_schema(session)

    pkg_code = body.packageCode.strip().lower()
    pkg = (
        await session.execute(
            text("SELECT code, name, max_rooms FROM iam.billing_packages WHERE code = :c"),
            {"c": pkg_code},
        )
    ).mappings().first()
    if not pkg:
        raise HTTPException(status_code=404, detail=f"Billing package '{pkg_code}' not found")
    if body.status not in ("Active", "Trial", "Past Due", "Suspended"):
        raise HTTPException(status_code=422, detail="status must be Active, Trial, Past Due, or Suspended")

    email = body.ownerEmail.lower().strip()
    dup = (
        await session.execute(text("SELECT id FROM iam.users WHERE LOWER(email) = LOWER(:em)"), {"em": email})
    ).first()
    if dup:
        raise HTTPException(
            status_code=409,
            detail=f"An account for {email} already exists. Use a different owner email for this hotel workspace.",
        )

    org_id = str(uuid4())
    user_id = str(uuid4())
    hotel_label = body.hotelLabel.strip() or "Pending First-Login Setup"
    temp_pw = (body.temporaryPassword or "").strip() or f"VWK-{secrets.token_hex(3).upper()}!8"
    pw_hash = hash_password(temp_pw)

    await session.execute(
        text(
            """
            INSERT INTO iam.users (
                id, organization_id, code, full_name, email, password_hash,
                role, properties_label, property_ids, status, last_active, is_active,
                email_verified, email_verified_at, is_kiosk, first_login_completed
            )
            VALUES (
                :id, :org_id, 'ST-01', :fn, :em, :pw,
                'Owner', :pl, '["*"]'::jsonb, 'Active', 'Provisioned', TRUE,
                TRUE, NOW(), FALSE, FALSE
            )
            """
        ),
        {
            "id": user_id,
            "org_id": org_id,
            "fn": body.ownerFullName.strip(),
            "em": email,
            "pw": pw_hash,
            "pl": hotel_label,
        },
    )
    await session.execute(
        text(
            """
            INSERT INTO iam.org_memberships (
                organization_id, user_id, staff_code, role, properties_label, property_ids,
                auth_mode, status, last_active, is_active
            )
            VALUES (
                :org, :uid, 'ST-01', 'Owner', :pl, '["*"]'::jsonb,
                'email', 'Active', 'Provisioned', TRUE
            )
            """
        ),
        {"org": org_id, "uid": user_id, "pl": hotel_label},
    )
    await ensure_org_staff_policy(session, org_id)

    await session.execute(
        text(
            """
            INSERT INTO iam.org_subscriptions (
                organization_id, package_code, status, custom_monthly_price,
                custom_max_properties, custom_max_rooms, custom_max_staff,
                billing_notes, updated_by, updated_at
            )
            VALUES (
                :org, :pkg, :st, :cprice, :cp, :cr, :cs, :notes, :by, NOW()
            )
            """
        ),
        {
            "org": org_id,
            "pkg": pkg_code,
            "st": body.status,
            "cprice": body.customMonthlyPrice,
            "cp": body.customMaxProperties,
            "cr": body.customMaxRooms,
            "cs": body.customMaxStaff,
            "notes": body.billingNotes.strip() or f"Provisioned by {ctx.email}",
            "by": ctx.email,
        },
    )

    if body.inquiryId:
        await session.execute(
            text(
                """
                UPDATE iam.sales_inquiries
                SET status = 'Won', organization_id = :org, updated_at = NOW()
                WHERE CAST(id AS text) = :iid
                """
            ),
            {"org": org_id, "iid": body.inquiryId.strip()},
        )

    raw_setup_token = secrets.token_urlsafe(32)
    setup_token_hash = hashlib.sha256(raw_setup_token.encode("utf-8")).hexdigest()
    await session.execute(
        text(
            """
            INSERT INTO iam.hotel_setup_tokens (
                organization_id, user_id, email, hotel_label, token_hash, expires_at, created_by
            )
            VALUES (:org, :uid, :em, :hl, :th, :exp, :by)
            """
        ),
        {
            "org": org_id,
            "uid": user_id,
            "em": email,
            "hl": hotel_label,
            "th": setup_token_hash,
            "exp": datetime.now(timezone.utc) + timedelta(days=14),
            "by": ctx.email,
        },
    )

    await record_audit_log(
        session,
        organization_id=org_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role="Superadmin",
        action="superadmin.tenant_provisioned",
        entity_ref=email,
        metadata={
            "package": pkg_code,
            "status": body.status,
            "customMaxRooms": body.customMaxRooms,
            "hotelLabel": hotel_label,
        },
        ip_address=_client_ip(request),
    )
    await session.commit()
    await invalidate_org_entitlements(org_id)
    ent = await get_org_entitlements(session, org_id)

    settings = get_settings()
    signin_link = f"{settings.public_app_url.rstrip('/')}/login?setup_token={quote(raw_setup_token)}"
    email_delivery = {"sent": False, "mode": "not_requested"}
    if body.sendSignInLinkEmail:
        email_delivery = await send_hotel_signin_link_email(
            to_email=email,
            full_name=body.ownerFullName.strip(),
            hotel_label=hotel_label,
            package_name=ent.get("packageName", pkg["name"]),
            max_rooms=int(ent.get("maxRooms") or pkg["max_rooms"]),
            signin_url=signin_link,
            include_password=body.includePasswordInEmail,
            temporary_password=temp_pw if body.includePasswordInEmail else "",
        )

    return {
        "organizationId": org_id,
        "ownerEmail": email,
        "ownerFullName": body.ownerFullName.strip(),
        "hotelLabel": hotel_label,
        "temporaryPassword": temp_pw,
        "signInLink": signin_link,
        "entitlements": ent,
        "emailDelivery": email_delivery,
    }


@router.post("/api/v1/superadmin/tenants/{org_id}/send-signin-link")
async def superadmin_send_signin_link(
    org_id: str,
    body: SendSignInLinkRequest,
    request: Request,
    ctx: TenantContext = Depends(require_superadmin),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase13_schema(session)
    await ensure_phase15_schema(session)
    owner = (
        await session.execute(
            text(
                """
                SELECT u.id, u.email, u.full_name, u.properties_label,
                       (SELECT p.name FROM prop.properties p WHERE p.organization_id = u.organization_id ORDER BY p.created_at ASC LIMIT 1) AS prop_name,
                       (SELECT COUNT(*) FROM prop.properties p2 WHERE p2.organization_id = u.organization_id) AS prop_count
                FROM iam.users u
                WHERE CAST(u.organization_id AS text) = :org
                ORDER BY CASE u.role WHEN 'Owner' THEN 0 ELSE 1 END, u.created_at ASC
                LIMIT 1
                """
            ),
            {"org": org_id},
        )
    ).mappings().first()
    if not owner:
        raise HTTPException(status_code=404, detail="Hotel owner account not found for this organization")

    temp_pw = ""
    if body.includePassword and body.temporaryPassword:
        temp_pw = body.temporaryPassword.strip()
        await session.execute(
            text("UPDATE iam.users SET password_hash = :pw, email_verified = TRUE WHERE id = :uid"),
            {"pw": hash_password(temp_pw), "uid": str(owner["id"])},
        )
        await session.commit()

    ent = await get_org_entitlements(session, org_id)
    settings = get_settings()
    needs_setup = int(owner["prop_count"] or 0) == 0
    hotel_label = owner["prop_name"] or owner["properties_label"] or "Your Hotel"

    if needs_setup:
        await session.execute(
            text("UPDATE iam.hotel_setup_tokens SET used_at = NOW() WHERE organization_id = :org AND used_at IS NULL"),
            {"org": org_id},
        )
        await session.execute(
            text("UPDATE iam.users SET first_login_completed = FALSE WHERE id = :uid"),
            {"uid": str(owner["id"])},
        )
        raw_setup_token = secrets.token_urlsafe(32)
        setup_token_hash = hashlib.sha256(raw_setup_token.encode("utf-8")).hexdigest()
        await session.execute(
            text(
                """
                INSERT INTO iam.hotel_setup_tokens (
                    organization_id, user_id, email, hotel_label, token_hash, expires_at, created_by
                )
                VALUES (:org, :uid, :em, :hl, :th, :exp, :by)
                """
            ),
            {
                "org": org_id,
                "uid": str(owner["id"]),
                "em": owner["email"],
                "hl": hotel_label,
                "th": setup_token_hash,
                "exp": datetime.now(timezone.utc) + timedelta(days=14),
                "by": ctx.email,
            },
        )
        signin_link = f"{settings.public_app_url.rstrip('/')}/login?setup_token={quote(raw_setup_token)}"
    else:
        signin_link = f"{settings.public_app_url.rstrip('/')}/login?email={quote(owner['email'])}"

    delivery = await send_hotel_signin_link_email(
        to_email=owner["email"],
        full_name=owner["full_name"],
        hotel_label=hotel_label,
        package_name=ent.get("packageName", "VORWIK"),
        max_rooms=int(ent.get("maxRooms") or 30),
        signin_url=signin_link,
        include_password=Boolean_include(body.includePassword, temp_pw),
        temporary_password=temp_pw,
    )
    await record_audit_log(
        session,
        organization_id=org_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role="Superadmin",
        action="superadmin.signin_link_sent",
        entity_ref=owner["email"],
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"sentTo": owner["email"], "signInLink": signin_link, "emailDelivery": delivery}


def Boolean_include(flag: bool, pw: str) -> bool:
    return bool(flag and pw)


@router.post("/api/v1/superadmin/tenants/{org_id}/reset-password")
async def superadmin_reset_tenant_password(
    org_id: str,
    body: SuperadminResetPasswordRequest,
    request: Request,
    ctx: TenantContext = Depends(require_superadmin),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase13_schema(session)
    await ensure_phase15_schema(session)
    owner = (
        await session.execute(
            text(
                """
                SELECT id, email, full_name
                FROM iam.users
                WHERE CAST(organization_id AS text) = :org
                ORDER BY CASE role WHEN 'Owner' THEN 0 ELSE 1 END, created_at ASC
                LIMIT 1
                """
            ),
            {"org": org_id},
        )
    ).mappings().first()
    if not owner:
        raise HTTPException(status_code=404, detail="Hotel owner account not found")

    new_pw = (body.newPassword or "").strip() or f"VWK-{secrets.token_hex(3).upper()}!8"
    await session.execute(
        text(
            """
            UPDATE iam.users
            SET password_hash = :pw, email_verified = TRUE, email_verified_at = COALESCE(email_verified_at, NOW()), is_active = TRUE
            WHERE id = :uid
            """
        ),
        {"pw": hash_password(new_pw), "uid": str(owner["id"])},
    )
    await session.execute(
        text("UPDATE iam.refresh_sessions SET revoked_at = NOW() WHERE user_id = :uid AND revoked_at IS NULL"),
        {"uid": str(owner["id"])},
    )
    await record_audit_log(
        session,
        organization_id=org_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role="Superadmin",
        action="superadmin.tenant_password_issued",
        entity_ref=owner["email"],
        ip_address=_client_ip(request),
    )
    await session.commit()
    settings = get_settings()
    return {
        "ownerEmail": owner["email"],
        "temporaryPassword": new_pw,
        "signInLink": f"{settings.public_app_url.rstrip('/')}/login?email={quote(owner['email'])}",
    }


@router.get("/api/v1/auth/setup-token-info")
async def get_hotel_setup_token_info(
    token: str = Query(min_length=12, max_length=256),
    session: AsyncSession = Depends(get_db_session),
):
    """Look up hotel & bound email for a unique per-hotel first-sign-in link."""
    await ensure_phase15_schema(session)
    token_hash = hashlib.sha256(token.strip().encode("utf-8")).hexdigest()
    rec = (
        await session.execute(
            text(
                """
                SELECT t.email, t.hotel_label, t.expires_at, t.used_at,
                       COALESCE(bp.name, 'VORWIK Plan') AS package_name
                FROM iam.hotel_setup_tokens t
                LEFT JOIN iam.org_subscriptions s ON s.organization_id = t.organization_id
                LEFT JOIN iam.billing_packages bp ON bp.code = COALESCE(s.package_code, 'starter')
                WHERE t.token_hash = :th
                """
            ),
            {"th": token_hash},
        )
    ).mappings().first()
    if not rec:
        raise HTTPException(status_code=404, detail="Invalid first sign-in link")

    return {
        "email": rec["email"],
        "hotelLabel": rec["hotel_label"] or "Your Hotel",
        "packageName": rec["package_name"],
        "used": rec["used_at"] is not None,
        "expired": rec["expires_at"] < datetime.now(timezone.utc),
    }


class SuperadminCredentialsUpdateRequest(BaseModel):
    current_password: str = Field(min_length=1, max_length=128)
    new_email: EmailStr | None = None
    new_password: str | None = Field(default=None, min_length=10, max_length=128)


@router.put("/api/v1/superadmin/credentials")
async def update_superadmin_credentials(
    body: SuperadminCredentialsUpdateRequest,
    request: Request,
    ctx: TenantContext = Depends(require_superadmin),
    session: AsyncSession = Depends(get_db_session),
):
    """Verify current Superadmin password and rotate Superadmin email and/or password cleanly without storing secrets in code."""
    rl = await check_rate_limit(f"ratelimit:sa-creds:{ctx.user_id}", limit=10, window_seconds=300)
    if not rl.allowed:
        raise HTTPException(status_code=429, detail="Too many credential update attempts. Please wait a few minutes.")

    user = (
        await session.execute(
            text(
                """
                SELECT id, email, password_hash
                FROM iam.users
                WHERE id = :uid AND role = 'Superadmin' AND is_active = TRUE
                """
            ),
            {"uid": ctx.user_id},
        )
    ).mappings().first()
    if not user:
        raise HTTPException(status_code=404, detail="Superadmin account not found")

    if not verify_password(body.current_password, user["password_hash"]):
        raise HTTPException(status_code=401, detail="Current password is incorrect")

    current_email = str(user["email"]).strip().lower()
    target_email = str(body.new_email).strip().lower() if body.new_email else current_email
    new_pw_raw = (body.new_password or "").strip() if body.new_password is not None else ""

    if target_email == current_email and not new_pw_raw:
        raise HTTPException(status_code=422, detail="Provide a new admin email or a new password to update.")

    if target_email != current_email:
        conflict = (
            await session.execute(
                text("SELECT id FROM iam.users WHERE LOWER(email) = :em AND id <> :uid LIMIT 1"),
                {"em": target_email, "uid": ctx.user_id},
            )
        ).first()
        if conflict:
            raise HTTPException(status_code=409, detail="That email address is already attached to another account.")

    if new_pw_raw:
        if len(new_pw_raw) < 10:
            raise HTTPException(status_code=422, detail="New password must be at least 10 characters.")
        if new_pw_raw == body.current_password:
            raise HTTPException(status_code=422, detail="New password must differ from your current password.")
        pw_hash = hash_password(new_pw_raw)
    else:
        pw_hash = user["password_hash"]

    await session.execute(
        text(
            """
            UPDATE iam.users
            SET email = :em,
                password_hash = :pw,
                email_verified = TRUE,
                email_verified_at = COALESCE(email_verified_at, NOW())
            WHERE id = :uid AND role = 'Superadmin'
            """
        ),
        {"em": target_email, "pw": pw_hash, "uid": ctx.user_id},
    )
    await session.execute(
        text("UPDATE iam.refresh_sessions SET revoked_at = NOW() WHERE user_id = :uid AND revoked_at IS NULL"),
        {"uid": ctx.user_id},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=target_email,
        actor_role="Superadmin",
        action="superadmin.credentials_updated",
        entity_ref=str(ctx.user_id),
        metadata={
            "emailChanged": target_email != current_email,
            "previousEmail": current_email,
            "newEmail": target_email,
            "passwordChanged": bool(new_pw_raw),
        },
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {
        "status": "updated",
        "email": target_email,
        "emailChanged": target_email != current_email,
        "passwordChanged": bool(new_pw_raw),
    }
