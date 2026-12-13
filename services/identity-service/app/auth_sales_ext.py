"""Phase 13 Router (hosted in identity-service): Personal Signup -> Email PIN Verify -> Hotel Setup, Password Reset, PIN Sign-In & Sales WhatsApp Config."""

from __future__ import annotations

import hashlib
import hmac
import json
import re
import secrets
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from uuid import UUID, uuid4

from fastapi import APIRouter, Depends, HTTPException, Request, Response, status
from pydantic import BaseModel, EmailStr, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.cache import check_rate_limit
from vorvik_shared.config import get_settings
from vorvik_shared.database import get_db_session
from vorvik_shared.email import send_auth_pin_email
from vorvik_shared.entitlements import get_org_entitlements
from vorvik_shared.phase13_auth_sales_schema import ensure_phase13_schema
from vorvik_shared.security import (
    ROLE_PERMISSIONS,
    TenantContext,
    create_access_token,
    generate_refresh_token,
    hash_password,
    hash_refresh_token,
    require_auth,
    require_superadmin,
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
    raw = f"{email.strip().lower()}:{purpose}:{pin_code.strip()}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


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
        "whatsappNumber": cfg.get("whatsappNumber", "+94770000000"),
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
    body: PersonSignupRequest,
    request: Request,
    session: AsyncSession = Depends(get_db_session),
):
    """Step 1: Register an individual account first and send a 6-digit email verification PIN."""
    await ensure_phase13_schema(session)
    client_ip = _client_ip(request)
    rl = await check_rate_limit(f"ratelimit:signup-person:{client_ip}", limit=15, window_seconds=300)
    if not rl.allowed:
        raise HTTPException(status_code=429, detail="Too many signup attempts. Please wait a few minutes.")

    email = body.email.lower().strip()
    existing = (
        await session.execute(
            text("SELECT id, email_verified, full_name FROM iam.users WHERE email = :em"),
            {"em": email},
        )
    ).mappings().first()

    pw_hash = hash_password(body.password)
    if existing:
        if bool(existing["email_verified"]):
            raise HTTPException(status_code=409, detail="Email is already registered. Please sign in instead.")
        user_id = str(existing["id"])
        await session.execute(
            text("UPDATE iam.users SET full_name = :fn, password_hash = :pw WHERE id = :id"),
            {"fn": body.full_name.strip(), "pw": pw_hash, "id": user_id},
        )
    else:
        user_id = str(uuid4())
        org_id = str(uuid4())
        await session.execute(
            text(
                """
                INSERT INTO iam.users (
                    id, organization_id, code, full_name, email, password_hash,
                    role, properties_label, property_ids, status, last_active, is_active, email_verified
                )
                VALUES (
                    :id, :org_id, 'ST-01', :fn, :em, :pw,
                    'Owner', 'Pending Hotel Setup', '["*"]'::jsonb, 'Active', 'Just now', TRUE, FALSE
                )
                """
            ),
            {"id": user_id, "org_id": org_id, "fn": body.full_name.strip(), "em": email, "pw": pw_hash},
        )

    pin = await issue_auth_pin(session, user_id=user_id, email=email, purpose="verify_email")
    await session.commit()

    delivery = await send_auth_pin_email(
        to_email=email,
        full_name=body.full_name.strip(),
        pin_code=pin,
        purpose="verify_email",
    )
    return {
        "status": "verification_required",
        "email": email,
        "requiresEmailVerification": True,
        "emailDelivery": {"sent": delivery.get("sent", False), "mode": delivery.get("mode")},
        "message": f"We sent a 6-digit verification PIN to {email}. Enter it below to verify your account.",
    }


@router.post("/api/v1/auth/resend-verification-pin")
async def resend_verification_pin(
    body: EmailOnlyRequest,
    request: Request,
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase13_schema(session)
    email = body.email.lower().strip()
    rl = await check_rate_limit(f"ratelimit:resend-pin:{_client_ip(request)}:{email}", limit=5, window_seconds=120)
    if not rl.allowed:
        raise HTTPException(status_code=429, detail="Please wait a minute before requesting another PIN.")

    user = (
        await session.execute(
            text("SELECT id, full_name, email_verified FROM iam.users WHERE email = :em AND is_active = TRUE"),
            {"em": email},
        )
    ).mappings().first()
    if user and not bool(user["email_verified"]):
        pin = await issue_auth_pin(session, user_id=str(user["id"]), email=email, purpose="verify_email")
        await session.commit()
        await send_auth_pin_email(
            to_email=email,
            full_name=user["full_name"],
            pin_code=pin,
            purpose="verify_email",
        )
    return {"status": "sent", "message": f"If {email} requires verification, a new 6-digit PIN has been sent."}


@router.post("/api/v1/auth/verify-email-pin")
async def verify_email_pin(
    body: VerifyPinRequest,
    request: Request,
    response: Response,
    session: AsyncSession = Depends(get_db_session),
):
    """Step 2: Verify 6-digit Email PIN -> activates session and checks whether hotel setup is still needed."""
    await ensure_phase13_schema(session)
    email = body.email.lower().strip()
    rl = await check_rate_limit(f"ratelimit:verify-pin:{_client_ip(request)}:{email}", limit=12, window_seconds=120)
    if not rl.allowed:
        raise HTTPException(status_code=429, detail="Too many verification attempts. Please retry shortly.")

    user_id = await verify_auth_pin(session, email=email, purpose="verify_email", pin_code=body.pin)
    row = (
        await session.execute(
            text(
                """
                UPDATE iam.users
                SET email_verified = TRUE, email_verified_at = NOW(), last_active = 'Just now'
                WHERE id = :uid
                RETURNING id, organization_id, full_name, email, role, property_ids
                """
            ),
            {"uid": user_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="User not found")

    org_id = str(row["organization_id"])
    prop_count = int(
        (await session.execute(text("SELECT COUNT(*) FROM prop.properties WHERE organization_id = :org"), {"org": org_id})).scalar()
        or 0
    )

    raw_refresh, refresh_hash = generate_refresh_token()
    settings = get_settings()
    await session.execute(
        text(
            "INSERT INTO iam.refresh_sessions (user_id, family_id, token_hash, expires_at) "
            "VALUES (:uid, :fid, :th, :exp)"
        ),
        {
            "uid": user_id,
            "fid": str(uuid4()),
            "th": refresh_hash,
            "exp": datetime.now(timezone.utc) + timedelta(days=settings.refresh_token_expire_days),
        },
    )
    await session.commit()

    prop_ids = list(row["property_ids"] or ["*"])
    access_token = create_access_token(
        user_id=user_id,
        email=row["email"],
        full_name=row["full_name"],
        organization_id=org_id,
        role=row["role"],
        property_ids=prop_ids,
    )
    _set_refresh_cookie(response, raw_refresh)
    entitlements = await get_org_entitlements(session, org_id)
    return {
        "access_token": access_token,
        "token_type": "bearer",
        "needsHotelSetup": prop_count == 0,
        "user": _user_payload(
            user_id=user_id,
            email=row["email"],
            full_name=row["full_name"],
            role=row["role"],
            organization_id=org_id,
            property_ids=prop_ids,
            email_verified=True,
        ),
        "entitlements": entitlements,
    }


@router.post("/api/v1/auth/setup-hotel", status_code=status.HTTP_201_CREATED)
async def setup_hotel_workspace(
    body: SetupHotelRequest,
    request: Request,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Step 3: Create the hotel workspace ONLY after a verified personal account exists."""
    await ensure_phase13_schema(session)
    user = (
        await session.execute(
            text("SELECT id, email_verified, organization_id FROM iam.users WHERE id = :uid"),
            {"uid": str(ctx.user_id)},
        )
    ).mappings().first()
    if not user or not bool(user["email_verified"]):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Verify your personal email with your 6-digit PIN before setting up a hotel.",
        )

    tax_mode = body.tax_mode.lower()
    if tax_mode not in ("exclusive", "inclusive"):
        raise HTTPException(status_code=422, detail="tax_mode must be 'exclusive' or 'inclusive'")

    org_id = str(user["organization_id"])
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
    await session.execute(
        text("UPDATE iam.users SET properties_label = :pl WHERE id = :uid"),
        {"pl": body.hotel_name.strip(), "uid": str(ctx.user_id)},
    )
    await session.execute(
        text(
            """
            INSERT INTO iam.org_subscriptions (
                organization_id, package_code, status, trial_ends_at, billing_notes, updated_by
            )
            VALUES (
                :org, 'pro', 'Trial', NOW() + INTERVAL '14 days',
                '14-day Pro trial started after personal signup & verification', 'system'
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
# 3. Passwordless 6-Digit Email PIN Sign-In Workflow
# ---------------------------------------------------------------------------
@router.post("/api/v1/auth/signin-pin/request")
async def request_signin_pin(
    body: EmailOnlyRequest,
    request: Request,
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase13_schema(session)
    email = body.email.lower().strip()
    rl = await check_rate_limit(f"ratelimit:signin-pin:{_client_ip(request)}:{email}", limit=6, window_seconds=120)
    if not rl.allowed:
        raise HTTPException(status_code=429, detail="Too many PIN requests. Please wait a minute.")

    user = (
        await session.execute(
            text("SELECT id, full_name FROM iam.users WHERE email = :em AND is_active = TRUE"),
            {"em": email},
        )
    ).mappings().first()
    if user:
        pin = await issue_auth_pin(session, user_id=str(user["id"]), email=email, purpose="signin_pin")
        await session.commit()
        await send_auth_pin_email(
            to_email=email,
            full_name=user["full_name"],
            pin_code=pin,
            purpose="signin_pin",
        )
    return {"status": "sent", "message": "If an account exists for this email, a 6-digit sign-in PIN has been sent."}


@router.post("/api/v1/auth/signin-pin/verify")
async def verify_signin_pin(
    body: VerifyPinRequest,
    request: Request,
    response: Response,
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase13_schema(session)
    email = body.email.lower().strip()
    rl = await check_rate_limit(f"ratelimit:signin-pin-ver:{_client_ip(request)}:{email}", limit=10, window_seconds=120)
    if not rl.allowed:
        raise HTTPException(status_code=429, detail="Too many attempts. Request a new PIN.")

    user_id = await verify_auth_pin(session, email=email, purpose="signin_pin", pin_code=body.pin)
    row = (
        await session.execute(
            text(
                """
                UPDATE iam.users
                SET email_verified = TRUE,
                    email_verified_at = COALESCE(email_verified_at, NOW()),
                    last_active = 'Just now'
                WHERE id = :uid AND is_active = TRUE
                RETURNING id, organization_id, full_name, email, role, property_ids
                """
            ),
            {"uid": user_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=403, detail="Account is deactivated")

    org_id = str(row["organization_id"])
    prop_count = int(
        (await session.execute(text("SELECT COUNT(*) FROM prop.properties WHERE organization_id = :org"), {"org": org_id})).scalar()
        or 0
    )
    raw_refresh, refresh_hash = generate_refresh_token()
    settings = get_settings()
    await session.execute(
        text(
            "INSERT INTO iam.refresh_sessions (user_id, family_id, token_hash, expires_at) "
            "VALUES (:uid, :fid, :th, :exp)"
        ),
        {
            "uid": user_id,
            "fid": str(uuid4()),
            "th": refresh_hash,
            "exp": datetime.now(timezone.utc) + timedelta(days=settings.refresh_token_expire_days),
        },
    )
    await session.commit()

    prop_ids = list(row["property_ids"] or ["*"])
    access_token = create_access_token(
        user_id=user_id,
        email=row["email"],
        full_name=row["full_name"],
        organization_id=org_id,
        role=row["role"],
        property_ids=prop_ids,
    )
    _set_refresh_cookie(response, raw_refresh)
    entitlements = await get_org_entitlements(session, org_id)
    return {
        "access_token": access_token,
        "token_type": "bearer",
        "needsHotelSetup": prop_count == 0 and row["role"] != "Superadmin",
        "user": _user_payload(
            user_id=user_id,
            email=row["email"],
            full_name=row["full_name"],
            role=row["role"],
            organization_id=org_id,
            property_ids=prop_ids,
            email_verified=True,
        ),
        "entitlements": entitlements,
    }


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
