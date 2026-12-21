"""Phase 32 Router & Helpers — Requirement 4.8 Users, Custom Roles, Security Policies, Change Password, TOTP 2FA & Account Unlock."""

from __future__ import annotations

import json
import re
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, Depends, HTTPException, Request, Response, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.cache import check_rate_limit
from vorvik_shared.config import get_settings
from vorvik_shared.database import get_db_session
from vorvik_shared.entitlements import get_org_entitlements
from vorvik_shared.phase15_iam_models import ensure_phase15_schema
from vorvik_shared.phase32_security_controls_schema import ensure_phase32_security_schema
from vorvik_shared.security import (
    ADMIN_2FA_ELIGIBLE_ROLES,
    PERMISSION_CATALOG,
    ROLE_PERMISSIONS,
    TenantContext,
    build_totp_uri,
    create_access_token,
    decode_mfa_challenge_token,
    generate_backup_codes,
    generate_refresh_token,
    generate_totp_secret,
    hash_backup_code,
    hash_password,
    require_auth,
    require_permission,
    validate_password_strength,
    verify_password,
    verify_totp_code,
)

router = APIRouter(tags=["security-controls-4-8"])

DEFAULT_ORG_ID = "11111111-1111-1111-1111-111111111111"
REFRESH_COOKIE_NAME = "vorvik_refresh_token"
ALL_VALID_PERMISSION_KEYS = {p["key"] for p in PERMISSION_CATALOG}
SYSTEM_TENANT_ROLES = [r for r in ROLE_PERMISSIONS.keys() if r != "Superadmin"]


def _client_ip(request: Request) -> str:
    fwd = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    return fwd or (request.client.host if request.client else "unknown")


def _slugify_role_key(raw: str) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9]+", "_", raw.strip()).strip("_").lower()
    return cleaned[:64] or f"role_{uuid4().hex[:6]}"


async def get_org_security_policy(session: AsyncSession, org_id: str) -> dict[str, Any]:
    await ensure_phase32_security_schema(session)
    row = (
        await session.execute(
            text("SELECT * FROM iam.org_security_policies WHERE organization_id = CAST(:org AS uuid)"),
            {"org": str(org_id)},
        )
    ).mappings().first()
    if row:
        return {
            "organizationId": str(row["organization_id"]),
            "minPasswordLength": int(row["min_password_length"] or 8),
            "requireUppercase": bool(row["require_uppercase"]),
            "requireLowercase": bool(row["require_lowercase"]),
            "requireDigit": bool(row["require_digit"]),
            "requireSymbol": bool(row["require_symbol"]),
            "maxFailedLoginAttempts": int(row["max_failed_login_attempts"] or 5),
            "lockoutMinutes": int(row["lockout_minutes"] or 15),
            "idleLogoutMinutes": int(row["idle_logout_minutes"] or 30),
            "requireAdmin2fa": bool(row["require_admin_2fa"]),
            "allowKioskPin": bool(row["allow_kiosk_pin"]),
            "updatedBy": row["updated_by"] or "",
            "updatedAt": row["updated_at"].isoformat() if row["updated_at"] else None,
        }
    return {
        "organizationId": str(org_id),
        "minPasswordLength": 8,
        "requireUppercase": True,
        "requireLowercase": True,
        "requireDigit": True,
        "requireSymbol": True,
        "maxFailedLoginAttempts": 5,
        "lockoutMinutes": 15,
        "idleLogoutMinutes": 30,
        "requireAdmin2fa": False,
        "allowKioskPin": True,
        "updatedBy": "",
        "updatedAt": None,
    }


async def enforce_org_password_policy(session: AsyncSession, org_id: str | None, password: str) -> None:
    pol = (
        await get_org_security_policy(session, str(org_id))
        if org_id
        else {
            "minPasswordLength": 8,
            "requireUppercase": True,
            "requireLowercase": True,
            "requireDigit": True,
            "requireSymbol": True,
        }
    )
    ok, missing = validate_password_strength(
        password,
        min_length=pol["minPasswordLength"],
        require_uppercase=pol["requireUppercase"],
        require_lowercase=pol["requireLowercase"],
        require_digit=pol["requireDigit"],
        require_symbol=pol["requireSymbol"],
    )
    if not ok:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"Password must include: {', '.join(missing)}.",
        )


async def resolve_role_permissions_db(
    session: AsyncSession,
    org_id: str,
    role_name: str,
    extra_permissions: list[str] | tuple[str, ...] | None = None,
) -> list[str]:
    """Resolve effective permissions for a built-in role (with optional org override) or custom role."""
    await ensure_phase32_security_schema(session)
    if role_name == "Superadmin":
        return sorted(ROLE_PERMISSIONS["Superadmin"])
    if role_name == "Owner":
        return ["*"]

    r_key = _slugify_role_key(role_name)
    row = (
        await session.execute(
            text(
                """
                SELECT permissions FROM iam.custom_roles
                WHERE organization_id = CAST(:org AS uuid)
                  AND is_active = TRUE
                  AND (LOWER(display_name) = LOWER(:rn) OR LOWER(role_key) = LOWER(:rk))
                LIMIT 1
                """
            ),
            {"org": str(org_id), "rn": role_name.strip(), "rk": r_key},
        )
    ).mappings().first()

    if row is not None:
        base = {str(p) for p in (row["permissions"] or []) if p}
    else:
        base = set(ROLE_PERMISSIONS.get(role_name, set()))

    for ep in extra_permissions or ():
        if ep:
            base.add(str(ep))
    return sorted(base)


async def role_exists_in_org(session: AsyncSession, org_id: str, role_name: str) -> bool:
    if role_name in ROLE_PERMISSIONS and role_name != "Superadmin":
        return True
    await ensure_phase32_security_schema(session)
    r_key = _slugify_role_key(role_name)
    row = (
        await session.execute(
            text(
                """
                SELECT 1 FROM iam.custom_roles
                WHERE organization_id = CAST(:org AS uuid)
                  AND is_active = TRUE
                  AND (LOWER(display_name) = LOWER(:rn) OR LOWER(role_key) = LOWER(:rk))
                LIMIT 1
                """
            ),
            {"org": str(org_id), "rn": role_name.strip(), "rk": r_key},
        )
    ).first()
    return row is not None


# ---------------------------------------------------------------------------
# Request Models
# ---------------------------------------------------------------------------
class RoleUpsertRequest(BaseModel):
    displayName: str = Field(min_length=2, max_length=100)
    description: str = Field(default="", max_length=300)
    baseRole: str = Field(default="")
    permissions: list[str] = Field(default_factory=list)


class RolePatchRequest(BaseModel):
    displayName: str | None = Field(default=None, min_length=2, max_length=100)
    description: str | None = Field(default=None, max_length=300)
    permissions: list[str] | None = None
    isActive: bool | None = None


class SecurityPolicyUpdateRequest(BaseModel):
    minPasswordLength: int = Field(default=8, ge=8, le=32)
    requireUppercase: bool = True
    requireLowercase: bool = True
    requireDigit: bool = True
    requireSymbol: bool = True
    maxFailedLoginAttempts: int = Field(default=5, ge=3, le=15)
    lockoutMinutes: int = Field(default=15, ge=5, le=120)
    idleLogoutMinutes: int = Field(default=30, ge=5, le=240)
    requireAdmin2fa: bool = False
    allowKioskPin: bool = True


class ChangePasswordRequest(BaseModel):
    currentPassword: str = Field(min_length=1, max_length=128)
    newPassword: str = Field(min_length=8, max_length=128)


class TotpVerifyCodeRequest(BaseModel):
    code: str = Field(min_length=6, max_length=16)


class TotpDisableRequest(BaseModel):
    password: str = Field(min_length=1, max_length=128)
    code: str = Field(min_length=6, max_length=16)


class MfaLoginVerifyRequest(BaseModel):
    mfaChallengeToken: str = Field(min_length=16)
    code: str = Field(min_length=6, max_length=16)


# ---------------------------------------------------------------------------
# Permissions Catalog & Custom Roles CRUD
# ---------------------------------------------------------------------------
@router.get("/api/v1/security/permissions-catalog")
async def get_permissions_catalog(
    _ctx: TenantContext = Depends(require_permission("staff:read")),
):
    return {
        "permissions": PERMISSION_CATALOG,
        "admin2faEligibleRoles": sorted(ADMIN_2FA_ELIGIBLE_ROLES),
    }


@router.get("/api/v1/roles")
async def list_roles(
    ctx: TenantContext = Depends(require_permission("staff:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase32_security_schema(session)
    custom_rows = (
        await session.execute(
            text(
                """
                SELECT id, role_key, display_name, description, base_role, permissions, is_system, is_active, updated_by, updated_at
                FROM iam.custom_roles
                WHERE organization_id = CAST(:org AS uuid)
                ORDER BY display_name ASC
                """
            ),
            {"org": str(ctx.organization_id)},
        )
    ).mappings().all()

    overrides_by_name = {str(r["display_name"]).lower(): dict(r) for r in custom_rows}
    roles_out: list[dict[str, Any]] = []

    for r_name in SYSTEM_TENANT_ROLES:
        ov = overrides_by_name.pop(r_name.lower(), None)
        if ov:
            roles_out.append(
                {
                    "id": str(ov["id"]),
                    "roleKey": ov["role_key"],
                    "displayName": ov["display_name"],
                    "description": ov["description"] or f"Customised built-in {r_name} role",
                    "permissions": list(ov["permissions"] or []),
                    "isBuiltIn": True,
                    "isCustomized": True,
                    "isActive": bool(ov["is_active"]),
                }
            )
        else:
            roles_out.append(
                {
                    "id": f"builtin:{_slugify_role_key(r_name)}",
                    "roleKey": _slugify_role_key(r_name),
                    "displayName": r_name,
                    "description": f"Built-in {r_name} hospitality role",
                    "permissions": sorted(ROLE_PERMISSIONS[r_name]),
                    "isBuiltIn": True,
                    "isCustomized": False,
                    "isActive": True,
                }
            )

    for ov in overrides_by_name.values():
        roles_out.append(
            {
                "id": str(ov["id"]),
                "roleKey": ov["role_key"],
                "displayName": ov["display_name"],
                "description": ov["description"] or "Custom resort role",
                "permissions": list(ov["permissions"] or []),
                "isBuiltIn": False,
                "isCustomized": True,
                "isActive": bool(ov["is_active"]),
            }
        )

    return roles_out


@router.post("/api/v1/roles", status_code=status.HTTP_201_CREATED)
async def create_custom_role(
    body: RoleUpsertRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("staff:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    if ctx.role not in {"Owner", "Administrator", "Superadmin"}:
        raise HTTPException(status_code=403, detail="Only Owners or Administrators can create or edit roles")
    await ensure_phase32_security_schema(session)
    disp = body.displayName.strip()
    if disp.lower() in {"superadmin", "owner"}:
        raise HTTPException(status_code=422, detail="Cannot override Superadmin or Owner roles")

    invalid = [p for p in body.permissions if p not in ALL_VALID_PERMISSION_KEYS]
    if invalid:
        raise HTTPException(status_code=422, detail=f"Unknown permission keys: {', '.join(invalid)}")

    r_key = _slugify_role_key(disp)
    perms_sorted = sorted(set(body.permissions))
    rid = str(uuid4())
    existing = (
        await session.execute(
            text("SELECT id, permissions FROM iam.custom_roles WHERE organization_id = CAST(:org AS uuid) AND role_key = :rk"),
            {"org": str(ctx.organization_id), "rk": r_key},
        )
    ).mappings().first()
    if existing:
        raise HTTPException(status_code=409, detail=f"Role '{disp}' already exists. Edit it instead.")

    await session.execute(
        text(
            """
            INSERT INTO iam.custom_roles (
                id, organization_id, role_key, display_name, description, base_role,
                permissions, is_system, is_active, created_by, updated_by
            )
            VALUES (
                CAST(:id AS uuid), CAST(:org AS uuid), :rk, :dn, :desc, :br,
                CAST(:perms AS jsonb), :is_sys, TRUE, :by, :by
            )
            """
        ),
        {
            "id": rid,
            "org": str(ctx.organization_id),
            "rk": r_key,
            "dn": disp,
            "desc": body.description.strip(),
            "br": body.baseRole.strip(),
            "perms": json.dumps(perms_sorted),
            "is_sys": disp in SYSTEM_TENANT_ROLES,
            "by": ctx.email,
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        action="role.created",
        entity_ref=disp,
        old_values={},
        new_values={"displayName": disp, "permissions": perms_sorted},
        reason=body.description.strip() or f"Created role {disp}",
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {
        "id": rid,
        "roleKey": r_key,
        "displayName": disp,
        "description": body.description.strip(),
        "permissions": perms_sorted,
        "isBuiltIn": disp in SYSTEM_TENANT_ROLES,
        "isCustomized": True,
        "isActive": True,
    }


@router.patch("/api/v1/roles/{role_id}")
async def update_custom_role(
    role_id: str,
    body: RolePatchRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("staff:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    if ctx.role not in {"Owner", "Administrator", "Superadmin"}:
        raise HTTPException(status_code=403, detail="Only Owners or Administrators can edit roles and permissions")
    await ensure_phase32_security_schema(session)

    if body.permissions is not None:
        invalid = [p for p in body.permissions if p not in ALL_VALID_PERMISSION_KEYS]
        if invalid:
            raise HTTPException(status_code=422, detail=f"Unknown permission keys: {', '.join(invalid)}")

    # Support customizing a built-in role directly via `builtin:<key>`
    if role_id.startswith("builtin:"):
        target_key = role_id.split(":", 1)[1]
        matched_name = next((n for n in SYSTEM_TENANT_ROLES if _slugify_role_key(n) == target_key), None)
        if not matched_name or matched_name == "Owner":
            raise HTTPException(status_code=404, detail="Built-in role not found or cannot be restricted")
        old_perms = sorted(ROLE_PERMISSIONS[matched_name])
        new_perms = sorted(set(body.permissions if body.permissions is not None else old_perms))
        new_id = str(uuid4())
        await session.execute(
            text(
                """
                INSERT INTO iam.custom_roles (
                    id, organization_id, role_key, display_name, description, base_role,
                    permissions, is_system, is_active, created_by, updated_by
                )
                VALUES (
                    CAST(:id AS uuid), CAST(:org AS uuid), :rk, :dn, :desc, :dn,
                    CAST(:perms AS jsonb), TRUE, TRUE, :by, :by
                )
                ON CONFLICT (organization_id, role_key) DO UPDATE SET
                    permissions = EXCLUDED.permissions,
                    description = EXCLUDED.description,
                    updated_by = EXCLUDED.updated_by,
                    updated_at = NOW()
                """
            ),
            {
                "id": new_id,
                "org": str(ctx.organization_id),
                "rk": _slugify_role_key(matched_name),
                "dn": matched_name,
                "desc": (body.description or f"Customised {matched_name} permissions").strip(),
                "perms": json.dumps(new_perms),
                "by": ctx.email,
            },
        )
        await record_audit_log(
            session,
            organization_id=ctx.organization_id,
            actor_id=ctx.user_id,
            actor_email=ctx.email,
            actor_role=ctx.role,
            action="role.permissions_updated",
            entity_ref=matched_name,
            old_values={"permissions": old_perms},
            new_values={"permissions": new_perms},
            reason=f"Updated permissions for {matched_name}",
            ip_address=_client_ip(request),
        )
        await session.commit()
        return {"id": new_id, "displayName": matched_name, "permissions": new_perms, "isCustomized": True, "isBuiltIn": True, "isActive": True}

    row = (
        await session.execute(
            text("SELECT * FROM iam.custom_roles WHERE organization_id = CAST(:org AS uuid) AND CAST(id AS text) = :rid"),
            {"org": str(ctx.organization_id), "rid": role_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Role not found")

    old_vals = {"displayName": row["display_name"], "permissions": list(row["permissions"] or []), "isActive": bool(row["is_active"])}
    new_perms = sorted(set(body.permissions)) if body.permissions is not None else old_vals["permissions"]
    new_name = body.displayName.strip() if body.displayName else row["display_name"]
    new_active = body.isActive if body.isActive is not None else bool(row["is_active"])
    new_desc = body.description.strip() if body.description is not None else row["description"]

    await session.execute(
        text(
            """
            UPDATE iam.custom_roles
            SET display_name = :dn, description = :desc, permissions = CAST(:perms AS jsonb),
                is_active = :act, updated_by = :by, updated_at = NOW()
            WHERE id = CAST(:id AS uuid) AND organization_id = CAST(:org AS uuid)
            """
        ),
        {"id": str(row["id"]), "org": str(ctx.organization_id), "dn": new_name, "desc": new_desc, "perms": json.dumps(new_perms), "act": new_active, "by": ctx.email},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        action="role.permissions_updated",
        entity_ref=new_name,
        old_values=old_vals,
        new_values={"displayName": new_name, "permissions": new_perms, "isActive": new_active},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"id": str(row["id"]), "displayName": new_name, "description": new_desc, "permissions": new_perms, "isActive": new_active, "isCustomized": True}


@router.delete("/api/v1/roles/{role_id}")
async def deactivate_custom_role(
    role_id: str,
    request: Request,
    ctx: TenantContext = Depends(require_permission("staff:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    if ctx.role not in {"Owner", "Administrator", "Superadmin"}:
        raise HTTPException(status_code=403, detail="Only Owners or Administrators can delete custom roles")
    await ensure_phase32_security_schema(session)
    row = (
        await session.execute(
            text("SELECT * FROM iam.custom_roles WHERE organization_id = CAST(:org AS uuid) AND CAST(id AS text) = :rid"),
            {"org": str(ctx.organization_id), "rid": role_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Custom role not found")
    await session.execute(
        text("UPDATE iam.custom_roles SET is_active = FALSE, updated_by = :by, updated_at = NOW() WHERE id = CAST(:id AS uuid)"),
        {"id": str(row["id"]), "by": ctx.email},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        action="role.deactivated",
        entity_ref=row["display_name"],
        old_values={"isActive": True},
        new_values={"isActive": False},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"id": str(row["id"]), "isActive": False, "status": "deactivated"}


# ---------------------------------------------------------------------------
# Security Policy, Account Unlock, Self-Service Change Password & TOTP 2FA
# ---------------------------------------------------------------------------
@router.get("/api/v1/security/policy")
async def api_get_security_policy(
    ctx: TenantContext = Depends(require_permission("staff:read")),
    session: AsyncSession = Depends(get_db_session),
):
    return await get_org_security_policy(session, str(ctx.organization_id))


@router.put("/api/v1/security/policy")
async def api_update_security_policy(
    body: SecurityPolicyUpdateRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("property:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    if ctx.role not in {"Owner", "Administrator", "Superadmin"}:
        raise HTTPException(status_code=403, detail="Only Owners or Administrators can update security policies")
    old_pol = await get_org_security_policy(session, str(ctx.organization_id))
    await session.execute(
        text(
            """
            INSERT INTO iam.org_security_policies (
                organization_id, min_password_length, require_uppercase, require_lowercase,
                require_digit, require_symbol, max_failed_login_attempts, lockout_minutes,
                idle_logout_minutes, require_admin_2fa, allow_kiosk_pin, updated_by, updated_at
            )
            VALUES (
                CAST(:org AS uuid), :mpl, :ru, :rl, :rd, :rs, :mfl, :lm, :ilm, :r2fa, :akp, :by, NOW()
            )
            ON CONFLICT (organization_id) DO UPDATE SET
                min_password_length = EXCLUDED.min_password_length,
                require_uppercase = EXCLUDED.require_uppercase,
                require_lowercase = EXCLUDED.require_lowercase,
                require_digit = EXCLUDED.require_digit,
                require_symbol = EXCLUDED.require_symbol,
                max_failed_login_attempts = EXCLUDED.max_failed_login_attempts,
                lockout_minutes = EXCLUDED.lockout_minutes,
                idle_logout_minutes = EXCLUDED.idle_logout_minutes,
                require_admin_2fa = EXCLUDED.require_admin_2fa,
                allow_kiosk_pin = EXCLUDED.allow_kiosk_pin,
                updated_by = EXCLUDED.updated_by,
                updated_at = NOW()
            """
        ),
        {
            "org": str(ctx.organization_id),
            "mpl": body.minPasswordLength,
            "ru": body.requireUppercase,
            "rl": body.requireLowercase,
            "rd": body.requireDigit,
            "rs": body.requireSymbol,
            "mfl": body.maxFailedLoginAttempts,
            "lm": body.lockoutMinutes,
            "ilm": body.idleLogoutMinutes,
            "r2fa": body.requireAdmin2fa,
            "akp": body.allowKioskPin,
            "by": ctx.email,
        },
    )
    new_pol = body.model_dump()
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        action="security.policy_updated",
        entity_ref=str(ctx.organization_id),
        old_values={k: old_pol.get(k) for k in new_pol.keys()},
        new_values=new_pol,
        ip_address=_client_ip(request),
    )
    await session.commit()
    return await get_org_security_policy(session, str(ctx.organization_id))


@router.post("/api/v1/staff/{code}/unlock")
async def unlock_staff_account(
    code: str,
    request: Request,
    ctx: TenantContext = Depends(require_permission("staff:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase32_security_schema(session)
    row = (
        await session.execute(
            text(
                """
                SELECT m.id AS mem_id, m.user_id, m.staff_code, m.failed_pin_attempts, m.pin_locked_until,
                       u.failed_login_attempts, u.locked_until, u.email
                FROM iam.org_memberships m
                JOIN iam.users u ON u.id = m.user_id
                WHERE m.organization_id = CAST(:org AS uuid) AND UPPER(m.staff_code) = UPPER(:sc)
                LIMIT 1
                """
            ),
            {"org": str(ctx.organization_id), "sc": code.strip()},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Staff member not found")

    await session.execute(
        text("UPDATE iam.users SET failed_login_attempts = 0, locked_until = NULL WHERE id = CAST(:uid AS uuid)"),
        {"uid": str(row["user_id"])},
    )
    await session.execute(
        text("UPDATE iam.org_memberships SET failed_pin_attempts = 0, pin_locked_until = NULL WHERE id = CAST(:mid AS uuid)"),
        {"mid": str(row["mem_id"])},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        action="staff.account_unlocked",
        entity_ref=row["staff_code"],
        old_values={"failedLoginAttempts": int(row["failed_login_attempts"] or 0), "failedPinAttempts": int(row["failed_pin_attempts"] or 0)},
        new_values={"failedLoginAttempts": 0, "failedPinAttempts": 0, "lockedUntil": None},
        reason="Unlocked by administrator",
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"unlocked": True, "staffCode": row["staff_code"]}


@router.post("/api/v1/auth/change-password")
async def change_own_password(
    body: ChangePasswordRequest,
    request: Request,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase32_security_schema(session)
    row = (
        await session.execute(
            text("SELECT id, password_hash, COALESCE(is_kiosk, FALSE) AS is_kiosk FROM iam.users WHERE id = CAST(:uid AS uuid)"),
            {"uid": str(ctx.user_id)},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="User account not found")
    if bool(row["is_kiosk"]):
        raise HTTPException(status_code=403, detail="Kiosk PIN accounts change PINs via staff manager")
    if not verify_password(body.currentPassword, row["password_hash"]):
        raise HTTPException(status_code=401, detail="Current password is incorrect")
    await enforce_org_password_policy(session, str(ctx.organization_id), body.newPassword)
    if body.currentPassword == body.newPassword:
        raise HTTPException(status_code=422, detail="New password must differ from current password")

    await session.execute(
        text(
            "UPDATE iam.users SET password_hash = :pw, password_changed_at = NOW(), failed_login_attempts = 0, locked_until = NULL WHERE id = CAST(:uid AS uuid)"
        ),
        {"pw": hash_password(body.newPassword), "uid": str(ctx.user_id)},
    )
    await session.execute(
        text("UPDATE iam.refresh_sessions SET revoked_at = NOW() WHERE user_id = CAST(:uid AS uuid) AND revoked_at IS NULL"),
        {"uid": str(ctx.user_id)},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        action="auth.password_changed",
        entity_ref=ctx.email,
        reason="Self-service password rotation",
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"status": "password_changed"}


@router.post("/api/v1/auth/2fa/setup")
async def setup_2fa(
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase32_security_schema(session)
    secret = generate_totp_secret()
    uri = build_totp_uri(secret=secret, email=ctx.email, issuer="VORWIK PMS")
    await session.execute(
        text("UPDATE iam.users SET totp_secret = :sec, totp_enabled = FALSE WHERE id = CAST(:uid AS uuid)"),
        {"sec": secret, "uid": str(ctx.user_id)},
    )
    await session.commit()
    return {"secret": secret, "otpauthUri": uri, "issuer": "VORWIK PMS", "email": ctx.email}


@router.post("/api/v1/auth/2fa/enable")
async def enable_2fa(
    body: TotpVerifyCodeRequest,
    request: Request,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase32_security_schema(session)
    row = (
        await session.execute(
            text("SELECT totp_secret FROM iam.users WHERE id = CAST(:uid AS uuid)"),
            {"uid": str(ctx.user_id)},
        )
    ).mappings().first()
    if not row or not row["totp_secret"]:
        raise HTTPException(status_code=400, detail="Call /auth/2fa/setup first to generate a TOTP secret.")
    if not verify_totp_code(row["totp_secret"], body.code):
        raise HTTPException(status_code=401, detail="Invalid 6-digit authenticator code.")

    backup_plain = generate_backup_codes(6)
    backup_hashes = [hash_backup_code(c) for c in backup_plain]
    await session.execute(
        text(
            "UPDATE iam.users SET totp_enabled = TRUE, totp_verified_at = NOW(), backup_codes_hash = CAST(:bc AS jsonb) WHERE id = CAST(:uid AS uuid)"
        ),
        {"bc": json.dumps(backup_hashes), "uid": str(ctx.user_id)},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        action="auth.2fa_enabled",
        entity_ref=ctx.email,
        old_values={"totpEnabled": False},
        new_values={"totpEnabled": True},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"totpEnabled": True, "backupCodes": backup_plain}


@router.post("/api/v1/auth/2fa/disable")
async def disable_2fa(
    body: TotpDisableRequest,
    request: Request,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase32_security_schema(session)
    row = (
        await session.execute(
            text("SELECT password_hash, totp_secret, totp_enabled FROM iam.users WHERE id = CAST(:uid AS uuid)"),
            {"uid": str(ctx.user_id)},
        )
    ).mappings().first()
    if not row or not bool(row["totp_enabled"]):
        raise HTTPException(status_code=400, detail="Two-factor authentication is not enabled.")
    if not verify_password(body.password, row["password_hash"]):
        raise HTTPException(status_code=401, detail="Password is incorrect.")
    if not verify_totp_code(row["totp_secret"] or "", body.code):
        raise HTTPException(status_code=401, detail="Invalid 6-digit authenticator code.")

    await session.execute(
        text("UPDATE iam.users SET totp_enabled = FALSE, totp_secret = NULL, backup_codes_hash = jsonb_build_array() WHERE id = CAST(:uid AS uuid)"),
        {"uid": str(ctx.user_id)},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        action="auth.2fa_disabled",
        entity_ref=ctx.email,
        old_values={"totpEnabled": True},
        new_values={"totpEnabled": False},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"totpEnabled": False}


@router.post("/api/v1/auth/2fa/verify-login")
async def verify_2fa_login(
    body: MfaLoginVerifyRequest,
    request: Request,
    response: Response,
    session: AsyncSession = Depends(get_db_session),
):
    """Complete login for users with TOTP 2FA enabled using either 6-digit code or single-use backup code."""
    await ensure_phase15_schema(session)
    await ensure_phase32_security_schema(session)
    claims = decode_mfa_challenge_token(body.mfaChallengeToken)
    uid = claims["user_id"]

    rl = await check_rate_limit(f"ratelimit:mfa:{_client_ip(request)}:{uid}", limit=10, window_seconds=120)
    if not rl.allowed:
        raise HTTPException(status_code=429, detail="Too many 2FA attempts. Please wait a minute.")

    row = (
        await session.execute(
            text(
                """
                SELECT id, organization_id, code, full_name, email, role, property_ids, is_active,
                       totp_secret, totp_enabled, backup_codes_hash
                FROM iam.users WHERE id = CAST(:uid AS uuid)
                """
            ),
            {"uid": uid},
        )
    ).mappings().first()
    if not row or not bool(row["is_active"]) or not bool(row["totp_enabled"]):
        raise HTTPException(status_code=401, detail="Invalid 2FA state")

    code_ok = verify_totp_code(row["totp_secret"] or "", body.code)
    used_backup = False
    remaining_backups = list(row["backup_codes_hash"] or [])
    if not code_ok:
        cand_h = hash_backup_code(body.code)
        if cand_h in remaining_backups:
            remaining_backups.remove(cand_h)
            code_ok = True
            used_backup = True
    if not code_ok:
        raise HTTPException(status_code=401, detail="Invalid 2FA code or recovery code.")

    if used_backup:
        await session.execute(
            text("UPDATE iam.users SET backup_codes_hash = CAST(:bc AS jsonb) WHERE id = CAST(:uid AS uuid)"),
            {"bc": json.dumps(remaining_backups), "uid": uid},
        )

    mem = (
        await session.execute(
            text(
                "SELECT * FROM iam.org_memberships WHERE user_id = CAST(:uid AS uuid) AND is_active = TRUE AND status = 'Active' ORDER BY created_at ASC LIMIT 1"
            ),
            {"uid": uid},
        )
    ).mappings().first()
    active_org_id = str(mem["organization_id"]) if mem else str(row["organization_id"])
    active_role = str(mem["role"]) if mem else str(row["role"])
    if active_org_id == DEFAULT_ORG_ID and active_role != "Superadmin":
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Public sandbox demo access has been disabled. Request a controlled demo or create a trial account.",
        )
    prop_ids = list((mem["property_ids"] if mem else row["property_ids"]) or ["*"])
    extra_perms = list(mem["extra_permissions"] or []) if mem else []
    priv_keys = list(mem["privilege_keys"] or []) if mem else []
    staff_code = str(mem["staff_code"]) if mem else str(row["code"])

    eff_perms = await resolve_role_permissions_db(session, active_org_id, active_role, extra_perms)
    sec_pol = await get_org_security_policy(session, active_org_id)

    raw_refresh, refresh_hash = generate_refresh_token()
    settings = get_settings()
    await session.execute(
        text(
            "INSERT INTO iam.refresh_sessions (user_id, family_id, token_hash, expires_at, active_org_id) "
            "VALUES (CAST(:uid AS uuid), CAST(:fid AS uuid), :th, :exp, CAST(:aorg AS uuid))"
        ),
        {
            "uid": uid,
            "fid": str(uuid4()),
            "th": refresh_hash,
            "exp": datetime.now(timezone.utc) + timedelta(days=settings.refresh_token_expire_days),
            "aorg": active_org_id,
        },
    )
    await record_audit_log(
        session,
        organization_id=active_org_id,
        actor_id=uid,
        actor_email=row["email"],
        actor_role=active_role,
        action="auth.2fa_login_succeeded",
        entity_ref=row["email"],
        metadata={"usedBackupCode": used_backup},
        ip_address=_client_ip(request),
    )
    await session.commit()

    access_token = create_access_token(
        user_id=uid,
        email=row["email"],
        full_name=row["full_name"],
        organization_id=active_org_id,
        role=active_role,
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
    entitlements = await get_org_entitlements(session, active_org_id)
    return {
        "access_token": access_token,
        "token_type": "bearer",
        "hasProperty": True,
        "needsHotelSetup": False,
        "user": {
            "id": uid,
            "email": row["email"],
            "full_name": row["full_name"],
            "role": active_role,
            "organization_id": active_org_id,
            "property_ids": prop_ids,
            "permissions": eff_perms,
            "privilegeKeys": priv_keys,
            "staff_code": staff_code,
            "totpEnabled": True,
            "idleLogoutMinutes": sec_pol["idleLogoutMinutes"],
            "is_demo_sandbox": active_org_id == DEFAULT_ORG_ID,
        },
        "entitlements": entitlements,
    }
