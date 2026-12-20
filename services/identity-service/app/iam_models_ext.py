"""Phase 15 Router & Helpers: Model 1 (Multi-Org Memberships) + Model 2 (Staff Kiosk PIN) + Executive Privileges."""

from __future__ import annotations

import hashlib
import json
import os
import secrets
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, Cookie, Depends, HTTPException, Query, Request, Response, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.cache import check_rate_limit
from vorvik_shared.config import get_settings
from vorvik_shared.database import get_db_session
from vorvik_shared.entitlements import get_org_entitlements
from vorvik_shared.phase15_iam_models import ensure_org_staff_policy, ensure_phase15_schema
from vorvik_shared.phase32_security_controls_schema import ensure_phase32_security_schema
from vorvik_shared.security import (
    EXECUTIVE_PRIVILEGE_MAP,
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

router = APIRouter(tags=["iam-models"])

DEFAULT_ORG_ID = "11111111-1111-1111-1111-111111111111"
REFRESH_COOKIE_NAME = "vorvik_refresh_token"

PRIVILEGE_CATALOG = [
    {
        "key": "manage_staff",
        "label": "Invite & Manage Employees",
        "description": "Allow executive staff to invite operational staff, manage shift rosters, and reset Kiosk PINs.",
    },
    {
        "key": "manage_property_rates",
        "label": "Manage Hotel Settings, Rooms & Rates",
        "description": "Edit property configuration, room types, seasonal pricing plans, and promo codes.",
    },
    {
        "key": "finance_refund_audit",
        "label": "Billing Refunds, P&L & Audit Trail",
        "description": "Issue folio refunds, view payroll/utility P&L expenses, and inspect audit logs.",
    },
    {
        "key": "frontdesk_override",
        "label": "Front Desk Dirty-Room Override",
        "description": "Allow check-in overrides when rooms are pending final housekeeping inspection.",
    },
]


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    return forwarded or (request.client.host if request.client else "unknown")


def permissions_for_membership(role: str, extra_permissions: list[str] | tuple[str, ...] | None = None) -> list[str]:
    base = set(ROLE_PERMISSIONS.get(role, set()))
    for p in extra_permissions or ():
        if p:
            base.add(str(p))
    return sorted(base)


async def list_user_memberships(session: AsyncSession, user_id: str) -> list[dict[str, Any]]:
    await ensure_phase15_schema(session)
    rows = (
        await session.execute(
            text(
                """
                SELECT m.organization_id, m.staff_code, m.role, m.privilege_keys, m.extra_permissions,
                       m.properties_label, m.property_ids, m.auth_mode,
                       COALESCE(p.name, m.properties_label, 'VORWIK Workspace') AS org_name,
                       COALESCE(p.slug, '') AS hotel_slug
                FROM iam.org_memberships m
                LEFT JOIN LATERAL (
                    SELECT name, slug
                    FROM prop.properties
                    WHERE organization_id = m.organization_id
                    ORDER BY created_at ASC
                    LIMIT 1
                ) p ON TRUE
                WHERE m.user_id = :uid AND m.is_active = TRUE AND m.status = 'Active'
                ORDER BY m.created_at ASC
                """
            ),
            {"uid": user_id},
        )
    ).mappings().all()
    return [
        {
            "organizationId": str(r["organization_id"]),
            "organizationName": str(r["org_name"]),
            "hotelSlug": str(r["hotel_slug"] or ""),
            "staffCode": str(r["staff_code"]),
            "role": str(r["role"]),
            "privilegeKeys": list(r["privilege_keys"] or []),
            "extraPermissions": list(r["extra_permissions"] or []),
            "propertyIds": list(r["property_ids"] or ["*"]),
        }
        for r in rows
    ]


async def resolve_active_membership(
    session: AsyncSession,
    user_id: str,
    preferred_org_id: str | None = None,
) -> dict[str, Any] | None:
    await ensure_phase15_schema(session)
    if preferred_org_id:
        row = (
            await session.execute(
                text(
                    """
                    SELECT * FROM iam.org_memberships
                    WHERE user_id = :uid AND organization_id = :org AND is_active = TRUE AND status = 'Active'
                    LIMIT 1
                    """
                ),
                {"uid": user_id, "org": str(preferred_org_id)},
            )
        ).mappings().first()
        if row:
            return dict(row)
    row = (
        await session.execute(
            text(
                """
                SELECT * FROM iam.org_memberships
                WHERE user_id = :uid AND is_active = TRUE AND status = 'Active'
                ORDER BY created_at ASC
                LIMIT 1
                """
            ),
            {"uid": user_id},
        )
    ).mappings().first()
    return dict(row) if row else None


class StaffPoliciesUpdateRequest(BaseModel):
    allowEmailInvites: bool = True
    allowKioskPin: bool = True
    hotelAccessCode: str | None = Field(default=None, min_length=3, max_length=24)


class KioskLoginRequest(BaseModel):
    hotelCode: str = Field(min_length=2, max_length=64)
    staffCode: str = Field(min_length=2, max_length=32)
    pin: str = Field(min_length=4, max_length=6)


class SwitchOrgRequest(BaseModel):
    organizationId: str


class ResetKioskPinRequest(BaseModel):
    pin: str | None = Field(default=None, min_length=4, max_length=6)


@router.get("/api/v1/staff/policies")
async def get_staff_policies(
    ctx: TenantContext = Depends(require_permission("staff:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase15_schema(session)
    pol = await ensure_org_staff_policy(session, str(ctx.organization_id))
    await session.commit()
    return {
        "hotelAccessCode": pol["hotel_access_code"],
        "allowEmailInvites": bool(pol["allow_email_invites"]),
        "allowKioskPin": bool(pol["allow_kiosk_pin"]),
        "canTogglePolicies": ctx.role == "Owner" or ctx.has_permission("org:manage"),
        "canGrantAdminPrivileges": ctx.role == "Owner",
        "privilegeCatalog": PRIVILEGE_CATALOG,
    }


@router.put("/api/v1/staff/policies")
async def update_staff_policies(
    body: StaffPoliciesUpdateRequest,
    request: Request,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    if ctx.role != "Owner" and not ctx.has_permission("org:manage"):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Only the Hotel Owner or Administrator can toggle staff access models.",
        )
    if not body.allowEmailInvites and not body.allowKioskPin:
        raise HTTPException(
            status_code=422,
            detail="Keep at least one staff onboarding model enabled (Email Invites or Kiosk PIN).",
        )

    await ensure_phase15_schema(session)
    cur = await ensure_org_staff_policy(session, str(ctx.organization_id))
    new_code = cur["hotel_access_code"]
    if body.hotelAccessCode is not None and body.hotelAccessCode.strip():
        cleaned = "".join(ch for ch in body.hotelAccessCode.upper().strip() if ch.isalnum() or ch == "-")[:20]
        if len(cleaned) < 3:
            raise HTTPException(status_code=422, detail="Hotel Access Code must be at least 3 characters.")
        dup = (
            await session.execute(
                text(
                    "SELECT 1 FROM iam.org_staff_policies WHERE UPPER(hotel_access_code) = :c AND organization_id <> :org"
                ),
                {"c": cleaned, "org": str(ctx.organization_id)},
            )
        ).first()
        if dup:
            raise HTTPException(status_code=409, detail="That Hotel Access Code is already used by another hotel.")
        new_code = cleaned

    await session.execute(
        text(
            """
            UPDATE iam.org_staff_policies
            SET allow_email_invites = :aei,
                allow_kiosk_pin = :akp,
                hotel_access_code = :hc,
                updated_by = :uby,
                updated_at = NOW()
            WHERE organization_id = :org
            """
        ),
        {
            "aei": body.allowEmailInvites,
            "akp": body.allowKioskPin,
            "hc": new_code,
            "uby": ctx.email,
            "org": str(ctx.organization_id),
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        action="staff.policies_updated",
        entity_ref=new_code,
        metadata={
            "allowEmailInvites": body.allowEmailInvites,
            "allowKioskPin": body.allowKioskPin,
            "hotelAccessCode": new_code,
        },
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {
        "hotelAccessCode": new_code,
        "allowEmailInvites": body.allowEmailInvites,
        "allowKioskPin": body.allowKioskPin,
    }


@router.post("/api/v1/staff/{code}/reset-kiosk-pin")
async def reset_kiosk_pin(
    code: str,
    body: ResetKioskPinRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("staff:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase15_schema(session)
    mem = (
        await session.execute(
            text("SELECT * FROM iam.org_memberships WHERE organization_id = :org AND staff_code = :sc"),
            {"org": str(ctx.organization_id), "sc": code},
        )
    ).mappings().first()
    if not mem:
        raise HTTPException(status_code=404, detail="Staff member not found")
    if mem["auth_mode"] != "kiosk_pin":
        raise HTTPException(status_code=400, detail="This employee uses email login rather than a Kiosk PIN.")
    if mem["role"] in ("Owner", "Administrator") and ctx.role != "Owner":
        raise HTTPException(status_code=403, detail="Only Owners can reset Owner/Administrator credentials.")

    raw_pin = (body.pin or "").strip() if body.pin else f"{secrets.randbelow(9000) + 1000}"
    if not raw_pin.isdigit() or not (4 <= len(raw_pin) <= 6):
        raise HTTPException(status_code=422, detail="Kiosk PIN must be 4 to 6 digits.")

    await session.execute(
        text("UPDATE iam.org_memberships SET kiosk_pin_hash = :ph WHERE id = :mid"),
        {"ph": hash_password(raw_pin), "mid": str(mem["id"])},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        action="staff.kiosk_pin_reset",
        entity_ref=code,
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"id": code, "kioskPin": raw_pin}


@router.get("/api/v1/auth/invite-info")
async def get_invite_info(
    token: str = Query(min_length=8, max_length=256),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase15_schema(session)
    token_hash = hashlib.sha256(token.strip().encode("utf-8")).hexdigest()
    rec = (
        await session.execute(
            text(
                """
                SELECT inv.organization_id, inv.user_id, inv.email, inv.role, inv.expires_at, inv.accepted_at,
                       u.full_name, u.status AS user_status, COALESCE(u.email_verified, FALSE) AS email_verified,
                       COALESCE(p.name, 'VORWIK Hotel Workspace') AS hotel_name
                FROM iam.staff_invitations inv
                JOIN iam.users u ON u.id = inv.user_id
                LEFT JOIN LATERAL (
                    SELECT name FROM prop.properties WHERE organization_id = inv.organization_id ORDER BY created_at ASC LIMIT 1
                ) p ON TRUE
                WHERE inv.token_hash = :th
                """
            ),
            {"th": token_hash},
        )
    ).mappings().first()
    if not rec:
        raise HTTPException(status_code=404, detail="Invitation link is invalid")

    existing_active = rec["user_status"] == "Active" and bool(rec["email_verified"])
    return {
        "email": rec["email"],
        "fullName": rec["full_name"],
        "role": rec["role"],
        "hotelName": rec["hotel_name"],
        "alreadyHasAccount": existing_active,
        "expired": rec["expires_at"] < datetime.now(timezone.utc),
        "accepted": rec["accepted_at"] is not None,
    }


@router.post("/api/v1/auth/kiosk-login")
async def kiosk_login(
    body: KioskLoginRequest,
    request: Request,
    response: Response,
    session: AsyncSession = Depends(get_db_session),
):
    """Model 2: No-email frontline login via Hotel Access Code + Staff Code + 4-6 digit Kiosk PIN."""
    await ensure_phase15_schema(session)
    hc = body.hotelCode.strip()
    sc = body.staffCode.strip().upper()
    pin = body.pin.strip()

    rl = await check_rate_limit(f"ratelimit:kiosk:{_client_ip(request)}:{hc.lower()}:{sc}", limit=10, window_seconds=120)
    if not rl.allowed:
        raise HTTPException(status_code=429, detail="Too many Kiosk PIN attempts. Please wait a minute.")

    pol = (
        await session.execute(
            text(
                """
                SELECT p.organization_id, p.hotel_access_code, p.allow_kiosk_pin
                FROM iam.org_staff_policies p
                LEFT JOIN prop.properties pr ON pr.organization_id = p.organization_id
                WHERE UPPER(p.hotel_access_code) = UPPER(:hc) OR LOWER(pr.slug) = LOWER(:hc)
                LIMIT 1
                """
            ),
            {"hc": hc},
        )
    ).mappings().first()

    if not pol:
        raise HTTPException(status_code=401, detail="Invalid Hotel Access Code or Staff credentials")
    if not bool(pol["allow_kiosk_pin"]):
        raise HTTPException(status_code=403, detail="Staff Kiosk PIN login is disabled by the hotel owner.")

    org_id = str(pol["organization_id"])
    if org_id == DEFAULT_ORG_ID:
        raise HTTPException(
            status_code=403,
            detail="Public sandbox demo access is disabled. Please register your hotel with VORWIK Sales.",
        )
    mem = (
        await session.execute(
            text(
                """
                SELECT m.*, u.email, u.full_name
                FROM iam.org_memberships m
                JOIN iam.users u ON u.id = m.user_id
                WHERE m.organization_id = :org AND UPPER(m.staff_code) = :sc
                LIMIT 1
                """
            ),
            {"org": org_id, "sc": sc},
        )
    ).mappings().first()

    if not mem or mem["auth_mode"] != "kiosk_pin" or not mem["kiosk_pin_hash"]:
        raise HTTPException(status_code=401, detail="Invalid Staff ID or Kiosk PIN")

    await ensure_phase32_security_schema(session)
    now_utc = datetime.now(timezone.utc)
    if mem.get("pin_locked_until") and mem["pin_locked_until"] > now_utc:
        raise HTTPException(
            status_code=status.HTTP_423_LOCKED,
            detail="Staff Kiosk PIN is temporarily locked due to repeated failed attempts. Ask a manager to unlock it.",
        )

    import sys as _sys
    _sec_mod = _sys.modules.get("vorvik_identity_security_controls_ext")
    if not verify_password(pin, mem["kiosk_pin_hash"]):
        max_att = 5
        lock_mins = 15
        if _sec_mod:
            sp = await _sec_mod.get_org_security_policy(session, org_id)
            max_att = int(sp["maxFailedLoginAttempts"])
            lock_mins = int(sp["lockoutMinutes"])
        cur_att = int(mem.get("failed_pin_attempts") or 0) + 1
        lock_until = now_utc + timedelta(minutes=lock_mins) if cur_att >= max_att else None
        await session.execute(
            text("UPDATE iam.org_memberships SET failed_pin_attempts = :att, pin_locked_until = :lu WHERE id = :mid"),
            {"att": cur_att, "lu": lock_until, "mid": str(mem["id"])},
        )
        await record_audit_log(
            session,
            organization_id=org_id,
            actor_id=mem["user_id"],
            actor_email=mem["email"],
            actor_role=mem["role"],
            action="auth.kiosk_pin_locked" if lock_until else "auth.kiosk_login_failed",
            entity_ref=mem["staff_code"],
            old_values={"failedPinAttempts": int(mem.get("failed_pin_attempts") or 0)},
            new_values={"failedPinAttempts": cur_att, "pinLockedUntil": lock_until.isoformat() if lock_until else None},
            reason=f"Invalid Kiosk PIN ({cur_att}/{max_att})",
            ip_address=_client_ip(request),
        )
        await session.commit()
        if lock_until:
            raise HTTPException(
                status_code=status.HTTP_423_LOCKED,
                detail=f"Staff PIN locked for {lock_mins} minutes after {cur_att} failed attempts.",
            )
        raise HTTPException(status_code=401, detail="Invalid Staff ID or Kiosk PIN")

    if not bool(mem["is_active"]) or mem["status"] == "Deactivated":
        raise HTTPException(status_code=403, detail="Staff account is deactivated")

    await session.execute(
        text("UPDATE iam.org_memberships SET last_active = 'Just now', failed_pin_attempts = 0, pin_locked_until = NULL WHERE id = :mid"),
        {"mid": str(mem["id"])},
    )

    user_id = str(mem["user_id"])
    raw_refresh, refresh_hash = generate_refresh_token()
    settings = get_settings()
    await session.execute(
        text(
            "INSERT INTO iam.refresh_sessions (user_id, family_id, token_hash, active_org_id, expires_at) "
            "VALUES (:uid, :fid, :th, :aorg, :exp)"
        ),
        {
            "uid": user_id,
            "fid": str(uuid4()),
            "th": refresh_hash,
            "aorg": org_id,
            "exp": datetime.now(timezone.utc) + timedelta(days=settings.refresh_token_expire_days),
        },
    )
    await record_audit_log(
        session,
        organization_id=org_id,
        actor_id=user_id,
        actor_email=mem["email"],
        actor_role=mem["role"],
        action="auth.kiosk_login_succeeded",
        entity_ref=mem["staff_code"],
        ip_address=_client_ip(request),
    )

    prop_ids = list(mem["property_ids"] or ["*"])
    extra_perms = list(mem["extra_permissions"] or [])
    eff_perms = (
        await _sec_mod.resolve_role_permissions_db(session, org_id, mem["role"], extra_perms)
        if _sec_mod
        else permissions_for_membership(mem["role"], extra_perms)
    )
    idle_mins = int((await _sec_mod.get_org_security_policy(session, org_id))["idleLogoutMinutes"]) if _sec_mod else 30
    await session.commit()

    access_token = create_access_token(
        user_id=user_id,
        email=mem["email"],
        full_name=mem["full_name"],
        organization_id=org_id,
        role=mem["role"],
        property_ids=prop_ids,
        extra_permissions=extra_perms,
        role_permissions=eff_perms,
    )
    response.set_cookie(
        key=REFRESH_COOKIE_NAME,
        value=raw_refresh,
        httponly=True,
        secure=settings.effective_cookie_secure,
        samesite=settings.cookie_samesite,
        domain=settings.cookie_domain or None,
        max_age=settings.refresh_token_expire_days * 86400,
        path="/api/v1/auth",
    )

    entitlements = await get_org_entitlements(session, org_id)
    memberships = await list_user_memberships(session, user_id)
    return {
        "access_token": access_token,
        "token_type": "bearer",
        "hasProperty": True,
        "needsHotelSetup": False,
        "memberships": memberships,
        "user": {
            "id": user_id,
            "email": mem["email"],
            "full_name": mem["full_name"],
            "role": mem["role"],
            "organization_id": org_id,
            "property_ids": prop_ids,
            "permissions": eff_perms,
            "idleLogoutMinutes": idle_mins,
            "is_demo_sandbox": org_id == DEFAULT_ORG_ID,
            "is_kiosk": True,
            "staff_code": mem["staff_code"],
        },
        "entitlements": entitlements,
    }


@router.post("/api/v1/auth/switch-org")
async def switch_organization(
    body: SwitchOrgRequest,
    vorvik_refresh_token: str | None = Cookie(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Switch active hotel organization cleanly for multi-org Model 1 accounts."""
    await ensure_phase15_schema(session)
    target_org = body.organizationId.strip()
    if target_org == DEFAULT_ORG_ID and ctx.role != "Superadmin":
        raise HTTPException(status_code=403, detail="Sandbox workspace access is restricted.")
    mem = (
        await session.execute(
            text(
                """
                SELECT * FROM iam.org_memberships
                WHERE user_id = :uid AND organization_id = :org AND is_active = TRUE AND status = 'Active'
                LIMIT 1
                """
            ),
            {"uid": str(ctx.user_id), "org": target_org},
        )
    ).mappings().first()
    if not mem:
        raise HTTPException(status_code=403, detail="You do not have active access to that hotel workspace.")

    if vorvik_refresh_token:
        th = hash_refresh_token(vorvik_refresh_token)
        await session.execute(
            text("UPDATE iam.refresh_sessions SET active_org_id = :aorg WHERE token_hash = :th"),
            {"aorg": target_org, "th": th},
        )
    await session.execute(
        text("UPDATE iam.org_memberships SET last_active = 'Just now' WHERE id = :mid"),
        {"mid": str(mem["id"])},
    )
    await session.commit()

    prop_ids = list(mem["property_ids"] or ["*"])
    extra_perms = list(mem["extra_permissions"] or [])
    access_token = create_access_token(
        user_id=str(ctx.user_id),
        email=ctx.email,
        full_name=ctx.full_name,
        organization_id=target_org,
        role=mem["role"],
        property_ids=prop_ids,
        extra_permissions=extra_perms,
    )
    entitlements = await get_org_entitlements(session, target_org)
    memberships = await list_user_memberships(session, str(ctx.user_id))
    return {
        "access_token": access_token,
        "token_type": "bearer",
        "memberships": memberships,
        "user": {
            "id": str(ctx.user_id),
            "email": ctx.email,
            "full_name": ctx.full_name,
            "role": mem["role"],
            "organization_id": target_org,
            "property_ids": prop_ids,
            "permissions": permissions_for_membership(mem["role"], extra_perms),
            "is_demo_sandbox": target_org == DEFAULT_ORG_ID,
            "privilegeKeys": list(mem["privilege_keys"] or []),
            "staff_code": mem["staff_code"],
        },
        "entitlements": entitlements,
    }
