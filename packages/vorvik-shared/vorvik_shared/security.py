from __future__ import annotations

import base64
import hashlib
import hmac
import re
import secrets
import struct
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable
from uuid import UUID

import jwt
from argon2 import PasswordHasher
from argon2.exceptions import VerifyMismatchError
from fastapi import Depends, Header, HTTPException, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from vorvik_shared.config import get_settings

_password_hasher = PasswordHasher(
    time_cost=3,
    memory_cost=65536,
    parallelism=4,
    hash_len=32,
    salt_len=16,
)

_bearer = HTTPBearer(auto_error=False)

# Role -> Permission matrix derived from SRS Section 3
ROLE_PERMISSIONS: dict[str, set[str]] = {
    "Superadmin": {"*", "platform:superadmin"},
    "Owner": {"*"},
    "Administrator": {
        "org:manage",
        "property:manage",
        "staff:read",
        "staff:manage",
        "rooms:manage",
        "rooms:read",
        "reservations:read",
        "reservations:write",
        "guests:read",
        "guests:write",
        "billing:read",
        "billing:write",
        "billing:refund",
        "billing:tax:manage",
        "billing:discount:approve",
        "billing:refund:approve",
        "billing:credit_note:issue",
        "billing:night_audit:close",
        "billing:night_audit:reopen",
        "billing:corporate:manage",
        "operations:manage",
        "operations:front_desk",
        "operations:housekeeping",
        "frontdesk:override_dirty",
        "analytics:read",
        "audit:read",
        "reports:read",
        "reports:occupancy:read",
        "reports:sales:read",
        "reports:finance:read",
        "reports:staff:read",
        "reports:export",
        "reports:schedule:manage",
        "fnb:read",
        "fnb:outlets:manage",
        "fnb:menu:manage",
        "fnb:orders:write",
        "fnb:kot:manage",
        "fnb:bot:manage",
        "fnb:tables:manage",
        "fnb:inventory:manage",
        "fnb:billing:settle",
        "fnb:discounts:approve",
        "fnb:cash_shifts:manage",
        "fnb:reports:read",
        "finance:read",
        "finance:expenses:submit",
        "finance:expenses:approve",
        "finance:expenses:pay",
        "finance:budgets:manage",
        "finance:cash:manage",
        "finance:cash:reconcile",
        "finance:procurement:manage",
        "finance:procurement:approve",
        "finance:procurement:receive",
        "finance:reports:read",
        "finance:exports:run",
        "finance:settings:manage",
    },
    "Executive Staff": {
        "rooms:read",
        "reservations:read",
        "reservations:write",
        "guests:read",
        "guests:write",
        "operations:manage",
        "operations:front_desk",
        "operations:housekeeping",
        "billing:read",
        "analytics:read",
        "fnb:read",
        "fnb:orders:write",
        "fnb:reports:read",
        "finance:read",
        "finance:expenses:submit",
        "finance:reports:read",
        "finance:exports:run",
        "reports:read",
        "reports:occupancy:read",
        "reports:sales:read",
        "reports:export",
    },
    "General Manager": {
        "property:manage",
        "staff:read",
        "staff:manage",
        "rooms:manage",
        "rooms:read",
        "reservations:read",
        "reservations:write",
        "guests:read",
        "guests:write",
        "billing:read",
        "billing:write",
        "billing:refund",
        "billing:tax:manage",
        "billing:discount:approve",
        "billing:refund:approve",
        "billing:credit_note:issue",
        "billing:night_audit:close",
        "billing:night_audit:reopen",
        "billing:corporate:manage",
        "operations:manage",
        "operations:front_desk",
        "operations:housekeeping",
        "frontdesk:override_dirty",
        "analytics:read",
        "audit:read",
        "reports:read",
        "reports:occupancy:read",
        "reports:sales:read",
        "reports:finance:read",
        "reports:staff:read",
        "reports:export",
        "reports:schedule:manage",
        "fnb:read",
        "fnb:outlets:manage",
        "fnb:menu:manage",
        "fnb:orders:write",
        "fnb:kot:manage",
        "fnb:bot:manage",
        "fnb:tables:manage",
        "fnb:inventory:manage",
        "fnb:billing:settle",
        "fnb:discounts:approve",
        "fnb:cash_shifts:manage",
        "fnb:reports:read",
        "finance:read",
        "finance:expenses:submit",
        "finance:expenses:approve",
        "finance:expenses:pay",
        "finance:budgets:manage",
        "finance:cash:manage",
        "finance:cash:reconcile",
        "finance:procurement:manage",
        "finance:procurement:approve",
        "finance:procurement:receive",
        "finance:reports:read",
        "finance:exports:run",
        "reports:read",
        "reports:occupancy:read",
        "reports:sales:read",
        "reports:finance:read",
        "reports:staff:read",
        "reports:export",
        "reports:schedule:manage",
    },
    "Manager": {
        "property:manage",
        "staff:read",
        "staff:manage",
        "rooms:manage",
        "rooms:read",
        "reservations:read",
        "reservations:write",
        "guests:read",
        "guests:write",
        "billing:read",
        "billing:write",
        "billing:refund",
        "billing:tax:manage",
        "billing:discount:approve",
        "billing:refund:approve",
        "billing:credit_note:issue",
        "billing:night_audit:close",
        "billing:corporate:manage",
        "operations:manage",
        "operations:front_desk",
        "operations:housekeeping",
        "frontdesk:override_dirty",
        "analytics:read",
        "audit:read",
        "reports:read",
        "reports:occupancy:read",
        "reports:sales:read",
        "reports:finance:read",
        "reports:staff:read",
        "reports:export",
        "reports:schedule:manage",
        "fnb:read",
        "fnb:outlets:manage",
        "fnb:menu:manage",
        "fnb:orders:write",
        "fnb:kot:manage",
        "fnb:bot:manage",
        "fnb:tables:manage",
        "fnb:inventory:manage",
        "fnb:billing:settle",
        "fnb:discounts:approve",
        "fnb:cash_shifts:manage",
        "fnb:reports:read",
        "finance:read",
        "finance:expenses:submit",
        "finance:expenses:approve",
        "finance:expenses:pay",
        "finance:budgets:manage",
        "finance:cash:manage",
        "finance:cash:reconcile",
        "finance:procurement:manage",
        "finance:procurement:approve",
        "finance:procurement:receive",
        "finance:reports:read",
        "finance:exports:run",
        "reports:read",
        "reports:occupancy:read",
        "reports:sales:read",
        "reports:finance:read",
        "reports:staff:read",
        "reports:export",
        "reports:schedule:manage",
    },
    "Finance Manager": {
        "reservations:read",
        "guests:read",
        "billing:read",
        "billing:write",
        "billing:refund",
        "billing:tax:manage",
        "billing:discount:approve",
        "billing:refund:approve",
        "billing:credit_note:issue",
        "billing:night_audit:close",
        "billing:night_audit:reopen",
        "billing:corporate:manage",
        "analytics:read",
        "audit:read",
        "fnb:read",
        "fnb:reports:read",
        "finance:read",
        "finance:expenses:submit",
        "finance:expenses:approve",
        "finance:expenses:pay",
        "finance:budgets:manage",
        "finance:cash:manage",
        "finance:cash:reconcile",
        "finance:procurement:manage",
        "finance:procurement:approve",
        "finance:reports:read",
        "finance:exports:run",
        "finance:settings:manage",
        "reports:read",
        "reports:occupancy:read",
        "reports:sales:read",
        "reports:finance:read",
        "reports:staff:read",
        "reports:export",
    },
    "Department Manager": {
        "rooms:read",
        "reservations:read",
        "operations:manage",
        "fnb:read",
        "finance:read",
        "finance:expenses:submit",
        "finance:expenses:approve",
        "finance:procurement:manage",
    },
    "F&B Manager": {
        "reservations:read",
        "guests:read",
        "billing:read",
        "billing:write",
        "operations:manage",
        "analytics:read",
        "audit:read",
        "reports:read",
        "reports:sales:read",
        "reports:staff:read",
        "reports:export",
        "fnb:read",
        "fnb:outlets:manage",
        "fnb:menu:manage",
        "fnb:orders:write",
        "fnb:kot:manage",
        "fnb:bot:manage",
        "fnb:tables:manage",
        "fnb:inventory:manage",
        "fnb:billing:settle",
        "fnb:discounts:approve",
        "fnb:cash_shifts:manage",
        "fnb:reports:read",
        "finance:read",
        "finance:expenses:submit",
        "finance:expenses:approve",
        "finance:cash:manage",
        "finance:procurement:manage",
        "finance:procurement:approve",
        "finance:procurement:receive",
        "finance:reports:read",
        "reports:read",
        "reports:sales:read",
        "reports:staff:read",
        "reports:export",
    },
    "Receptionist": {
        "rooms:read",
        "reservations:read",
        "reservations:write",
        "guests:read",
        "guests:write",
        "billing:read",
        "billing:write",
        "operations:front_desk",
        "fnb:read",
        "fnb:orders:write",
        "fnb:billing:settle",
        "finance:expenses:submit",
        "finance:cash:manage",
        "reports:occupancy:read",
    },
    "Waiter": {
        "guests:read",
        "billing:read",
        "fnb:read",
        "fnb:orders:write",
        "fnb:tables:manage",
        "finance:expenses:submit",
    },
    "Housekeeping": {
        "rooms:read",
        "operations:housekeeping",
        "finance:expenses:submit",
    },
    "Kitchen / Chef": {
        "billing:read",
        "operations:manage",
        "fnb:read",
        "fnb:kot:manage",
        "finance:expenses:submit",
        "finance:procurement:receive",
    },
    "Bartender": {
        "fnb:read",
        "fnb:bot:manage",
        "fnb:orders:write",
        "finance:expenses:submit",
    },
    "Cashier": {
        "guests:read",
        "billing:read",
        "billing:write",
        "fnb:read",
        "fnb:billing:settle",
        "fnb:cash_shifts:manage",
        "finance:read",
        "finance:expenses:submit",
        "finance:cash:manage",
        "reports:staff:read",
    },
    "Procurement / Inventory Manager": {
        "billing:read",
        "fnb:read",
        "fnb:menu:manage",
        "fnb:inventory:manage",
        "fnb:reports:read",
        "finance:read",
        "finance:expenses:submit",
        "finance:procurement:manage",
        "finance:procurement:receive",
    },
    "Inventory Manager": {
        "billing:read",
        "fnb:read",
        "fnb:menu:manage",
        "fnb:inventory:manage",
        "fnb:reports:read",
        "finance:read",
        "finance:expenses:submit",
        "finance:procurement:manage",
        "finance:procurement:receive",
    },
    "Maintenance": {
        "rooms:read",
        "operations:housekeeping",
        "finance:expenses:submit",
    },
    "Regular Staff": {
        "finance:expenses:submit",
    },
    "Accountant": {
        "reservations:read",
        "billing:read",
        "billing:write",
        "billing:refund",
        "billing:tax:manage",
        "billing:discount:approve",
        "billing:refund:approve",
        "billing:credit_note:issue",
        "billing:night_audit:close",
        "billing:corporate:manage",
        "analytics:read",
        "audit:read",
        "fnb:read",
        "fnb:reports:read",
        "finance:read",
        "finance:expenses:submit",
        "finance:expenses:pay",
        "finance:budgets:manage",
        "finance:cash:reconcile",
        "finance:reports:read",
        "finance:exports:run",
        "reports:read",
        "reports:occupancy:read",
        "reports:sales:read",
        "reports:finance:read",
        "reports:staff:read",
        "reports:export",
    },
}

# Granular admin privileges that Owners can delegate to Executive Staff (or any role)
EXECUTIVE_PRIVILEGE_MAP: dict[str, list[str]] = {
    "manage_staff": ["staff:read", "staff:manage"],
    "manage_property_rates": ["property:manage", "rooms:manage"],
    "finance_refund_audit": ["billing:write", "billing:refund", "audit:read", "analytics:read"],
    "frontdesk_override": ["frontdesk:override_dirty"],
}


def resolve_privilege_permissions(privilege_keys: list[str] | tuple[str, ...] | None) -> list[str]:
    perms: set[str] = set()
    for key in privilege_keys or ():
        for p in EXECUTIVE_PRIVILEGE_MAP.get(str(key), ()):
            perms.add(p)
    return sorted(perms)


ADMIN_2FA_ELIGIBLE_ROLES = {
    "Superadmin",
    "Owner",
    "Administrator",
    "General Manager",
    "Manager",
    "Finance Manager",
}

PERMISSION_CATALOG: list[dict[str, str]] = [
    {"key": "reservations:read", "group": "Reservations", "label": "View bookings & tape chart"},
    {"key": "reservations:write", "group": "Reservations", "label": "Create, modify & cancel bookings"},
    {"key": "guests:read", "group": "Guests", "label": "View guest profiles & stay history"},
    {"key": "guests:write", "group": "Guests", "label": "Create/edit guests & blacklist flags"},
    {"key": "rooms:read", "group": "Rooms & Rates", "label": "View rooms, dormitories & villas"},
    {"key": "rooms:manage", "group": "Rooms & Rates", "label": "Manage rooms, rate plans & prices"},
    {"key": "operations:front_desk", "group": "Operations", "label": "Check-in, checkout & front desk"},
    {"key": "operations:housekeeping", "group": "Operations", "label": "Housekeeping & room readiness"},
    {"key": "operations:manage", "group": "Operations", "label": "Supervisor overrides & night audit"},
    {"key": "frontdesk:override_dirty", "group": "Operations", "label": "Check-in to dirty room override"},
    {"key": "billing:read", "group": "Billing & Folios", "label": "View guest folios & invoices"},
    {"key": "billing:write", "group": "Billing & Folios", "label": "Post charges & collect payments"},
    {"key": "billing:refund", "group": "Billing & Folios", "label": "Void charges, issue refunds & verify"},
    {"key": "billing:discount:approve", "group": "Billing & Folios", "label": "Approve restricted discounts"},
    {"key": "billing:refund:approve", "group": "Billing & Folios", "label": "Approve refund requests"},
    {"key": "billing:credit_note:issue", "group": "Billing & Folios", "label": "Issue credit notes"},
    {"key": "billing:tax:manage", "group": "Billing & Folios", "label": "Configure taxes & service charges"},
    {"key": "billing:night_audit:close", "group": "Billing & Folios", "label": "Run & close business day"},
    {"key": "billing:corporate:manage", "group": "Billing & Folios", "label": "Manage corporate AR invoices"},
    {"key": "fnb:read", "group": "F&B & Kitchen/Bar", "label": "Access F&B dashboard & menus"},
    {"key": "fnb:orders:write", "group": "F&B & Kitchen/Bar", "label": "Take POS / room-service orders"},
    {"key": "fnb:kot:manage", "group": "F&B & Kitchen/Bar", "label": "Operate Kitchen KOT display"},
    {"key": "fnb:bot:manage", "group": "F&B & Kitchen/Bar", "label": "Operate Bar BOT display"},
    {"key": "fnb:tables:manage", "group": "F&B & Kitchen/Bar", "label": "Manage floor plan & tables"},
    {"key": "fnb:billing:settle", "group": "F&B & Kitchen/Bar", "label": "Settle F&B checks & folio transfer"},
    {"key": "fnb:discounts:approve", "group": "F&B & Kitchen/Bar", "label": "Approve F&B voids & discounts"},
    {"key": "fnb:cash_shifts:manage", "group": "F&B & Kitchen/Bar", "label": "Open & close cashier shifts"},
    {"key": "fnb:menu:manage", "group": "F&B & Kitchen/Bar", "label": "Edit outlets, menus & prices"},
    {"key": "fnb:inventory:manage", "group": "F&B & Kitchen/Bar", "label": "Manage ingredients & recipes"},
    {"key": "fnb:reports:read", "group": "F&B & Kitchen/Bar", "label": "View F&B analytics"},
    {"key": "finance:read", "group": "Finance & Expenses", "label": "View finance overview"},
    {"key": "finance:expenses:submit", "group": "Finance & Expenses", "label": "Submit operational expenses"},
    {"key": "finance:expenses:approve", "group": "Finance & Expenses", "label": "Approve/reject expenses"},
    {"key": "finance:expenses:pay", "group": "Finance & Expenses", "label": "Pay approved expenses"},
    {"key": "finance:budgets:manage", "group": "Finance & Expenses", "label": "Manage monthly category budgets"},
    {"key": "finance:cash:manage", "group": "Finance & Expenses", "label": "Record cash register movements"},
    {"key": "finance:cash:reconcile", "group": "Finance & Expenses", "label": "Reconcile cashier shifts"},
    {"key": "finance:procurement:manage", "group": "Finance & Expenses", "label": "Manage suppliers & purchase orders"},
    {"key": "finance:procurement:receive", "group": "Finance & Expenses", "label": "Record Goods Received Notes"},
    {"key": "finance:reports:read", "group": "Finance & Expenses", "label": "View financial reports"},
    {"key": "finance:exports:run", "group": "Finance & Expenses", "label": "Run finance exports"},
    {"key": "reports:read", "group": "Reports & BI", "label": "View Owner Dashboard & sources"},
    {"key": "reports:occupancy:read", "group": "Reports & BI", "label": "View occupancy, ADR & RevPAR"},
    {"key": "reports:sales:read", "group": "Reports & BI", "label": "View department & item sales"},
    {"key": "reports:finance:read", "group": "Reports & BI", "label": "View expense & receivables reports"},
    {"key": "reports:staff:read", "group": "Reports & BI", "label": "View staff attribution & voids audit"},
    {"key": "reports:export", "group": "Reports & BI", "label": "Export PDF & Excel BI reports"},
    {"key": "reports:schedule:manage", "group": "Reports & BI", "label": "Manage scheduled daily summaries"},
    {"key": "analytics:read", "group": "Reports & BI", "label": "Access legacy analytics & CSVs"},
    {"key": "audit:read", "group": "Users, Roles & Audit", "label": "View immutable audit logs"},
    {"key": "staff:read", "group": "Users, Roles & Audit", "label": "View staff directory"},
    {"key": "staff:manage", "group": "Users, Roles & Audit", "label": "Invite staff, edit roles & unlock PINs"},
    {"key": "property:manage", "group": "Settings", "label": "Edit property & security policies"},
]

_COMMON_WEAK_PASSWORDS = {
    "password", "password1", "password123", "12345678", "123456789", "qwerty123", "admin123", "welcome1", "vorvik123",
}


def validate_password_strength(
    password: str,
    *,
    min_length: int = 8,
    require_uppercase: bool = True,
    require_lowercase: bool = True,
    require_digit: bool = True,
    require_symbol: bool = True,
) -> tuple[bool, list[str]]:
    """Enforce strong password complexity rules per organization policy."""
    errors: list[str] = []
    pw = password or ""
    if len(pw) < min_length:
        errors.append(f"at least {min_length} characters")
    if require_uppercase and not re.search(r"[A-Z]", pw):
        errors.append("an uppercase letter (A-Z)")
    if require_lowercase and not re.search(r"[a-z]", pw):
        errors.append("a lowercase letter (a-z)")
    if require_digit and not re.search(r"\d", pw):
        errors.append("a numeric digit (0-9)")
    if require_symbol and not re.search(r"[^A-Za-z0-9\s]", pw):
        errors.append("a special symbol (!@#$...)")
    if pw.strip().lower() in _COMMON_WEAK_PASSWORDS:
        errors.append("not a commonly guessed password")
    return len(errors) == 0, errors


def generate_totp_secret() -> str:
    """Generate a 160-bit Base32 secret compatible with Google Authenticator / Authy."""
    return base64.b32encode(secrets.token_bytes(20)).decode("ascii").rstrip("=")


def _totp_hotp(secret: str, counter: int, digits: int = 6) -> str:
    padded = secret.strip().upper().replace(" ", "")
    padded += "=" * ((8 - len(padded) % 8) % 8)
    key = base64.b32decode(padded, casefold=True)
    msg = struct.pack(">Q", counter)
    digest = hmac.new(key, msg, hashlib.sha1).digest()
    offset = digest[-1] & 0x0F
    code_int = struct.unpack(">I", digest[offset : offset + 4])[0] & 0x7FFFFFFF
    return str(code_int % (10**digits)).zfill(digits)


def build_totp_uri(*, secret: str, email: str, issuer: str = "VORWIK PMS") -> str:
    from urllib.parse import quote

    label = quote(f"{issuer}:{email}")
    return f"otpauth://totp/{label}?secret={secret}&issuer={quote(issuer)}&digits=6&period=30"


def verify_totp_code(secret: str, code: str, *, window: int = 1, now_ts: int | None = None) -> bool:
    """Verify 6-digit RFC 6238 TOTP token with +/- window steps tolerance."""
    clean = re.sub(r"\s+", "", code or "")
    if not re.fullmatch(r"\d{6}", clean) or not secret:
        return False
    step = int((now_ts if now_ts is not None else time.time()) // 30)
    for delta in range(-window, window + 1):
        if hmac.compare_digest(_totp_hotp(secret, step + delta), clean):
            return True
    return False


def generate_backup_codes(count: int = 6) -> list[str]:
    return [f"{secrets.token_hex(2).upper()}-{secrets.token_hex(2).upper()}" for _ in range(count)]


def hash_backup_code(code: str) -> str:
    clean = re.sub(r"[^A-Za-z0-9]", "", (code or "").upper())
    return hashlib.sha256(clean.encode("utf-8")).hexdigest()


def create_mfa_challenge_token(*, user_id: str, email: str, ttl_minutes: int = 5) -> str:
    settings = get_settings()
    now = datetime.now(timezone.utc)
    payload = {
        "sub": user_id,
        "email": email,
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(minutes=ttl_minutes)).timestamp()),
        "type": "mfa_challenge",
    }
    return jwt.encode(payload, _jwt_secret(settings), algorithm=settings.jwt_algorithm)


def decode_mfa_challenge_token(token: str) -> dict[str, str]:
    settings = get_settings()
    try:
        data = jwt.decode(token, _jwt_secret(settings), algorithms=[settings.jwt_algorithm])
    except jwt.InvalidTokenError as exc:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="2FA challenge expired or invalid") from exc
    if data.get("type") != "mfa_challenge":
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid 2FA challenge token")
    return {"user_id": str(data["sub"]), "email": str(data["email"])}


def hash_password(plain_password: str) -> str:
    """Hash password with Argon2id (SEC-02)."""
    return _password_hasher.hash(plain_password)


def verify_password(plain_password: str, password_hash: str) -> bool:
    """Verify plaintext password against stored Argon2id hash."""
    try:
        return _password_hasher.verify(password_hash, plain_password)
    except VerifyMismatchError:
        return False


def generate_refresh_token() -> tuple[str, str]:
    """Return (raw_cookie_token, sha256_hash_for_db)."""
    raw = secrets.token_urlsafe(48)
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    return raw, digest


def hash_refresh_token(raw_token: str) -> str:
    return hashlib.sha256(raw_token.encode("utf-8")).hexdigest()


def _jwt_secret(settings) -> str:
    secret = (settings.jwt_secret_key or "").strip()
    if settings.is_production and (not secret or secret.startswith("change-me-")):
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="JWT signing key is not configured for production",
        )
    return secret


def create_access_token(
    *,
    user_id: str,
    email: str,
    full_name: str,
    organization_id: str,
    role: str,
    property_ids: list[str],
    extra_permissions: list[str] | tuple[str, ...] | None = None,
    role_permissions: list[str] | tuple[str, ...] | None = None,
) -> str:
    settings = get_settings()
    now = datetime.now(timezone.utc)
    payload = {
        "sub": user_id,
        "email": email,
        "name": full_name,
        "org_id": organization_id,
        "role": role,
        "property_ids": property_ids,
        "extra_permissions": sorted({str(p) for p in (extra_permissions or ()) if p}),
        "role_permissions": sorted({str(p) for p in role_permissions if p}) if role_permissions is not None else None,
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(minutes=settings.access_token_expire_minutes)).timestamp()),
        "type": "access",
    }
    return jwt.encode(payload, _jwt_secret(settings), algorithm=settings.jwt_algorithm)


@dataclass(frozen=True)
class TenantContext:
    user_id: str
    email: str
    full_name: str
    organization_id: str
    role: str
    property_ids: list[str]
    active_property_id: str | None = None
    extra_permissions: tuple[str, ...] = ()
    role_permissions: tuple[str, ...] | None = None

    def has_permission(self, permission: str) -> bool:
        if permission == "platform:superadmin":
            return self.role == "Superadmin"
        perms = set(self.role_permissions) if self.role_permissions is not None else ROLE_PERMISSIONS.get(self.role, set())
        return "*" in perms or permission in perms or permission in self.extra_permissions

    def assert_tenant_scope(self, target_org_id: str, target_property_id: str | None = None) -> None:
        """Enforce tenant and property isolation independently of frontend (IAM-04, IAM-06)."""
        if str(target_org_id) != str(self.organization_id):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Cross-tenant access denied",
            )
        if target_property_id and "*" not in self.property_ids:
            if str(target_property_id) not in {str(p) for p in self.property_ids}:
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail="Property access denied",
                )


def decode_access_token(token: str) -> TenantContext:
    settings = get_settings()
    try:
        data = jwt.decode(token, _jwt_secret(settings), algorithms=[settings.jwt_algorithm])
    except jwt.ExpiredSignatureError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Access token expired",
        ) from exc
    except jwt.InvalidTokenError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid access token",
        ) from exc

    if data.get("type") != "access":
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid token type",
        )

    raw_rp = data.get("role_permissions")
    return TenantContext(
        user_id=str(data["sub"]),
        email=str(data["email"]),
        full_name=str(data.get("name", "")),
        organization_id=str(data["org_id"]),
        role=str(data["role"]),
        property_ids=list(data.get("property_ids", [])),
        extra_permissions=tuple(str(p) for p in (data.get("extra_permissions") or ())),
        role_permissions=tuple(str(p) for p in raw_rp) if isinstance(raw_rp, (list, tuple)) else None,
    )


async def require_auth(
    credentials: HTTPAuthorizationCredentials | None = Depends(_bearer),
    x_organization_id: str | None = Header(default=None, alias="X-Organization-ID"),
    x_property_id: str | None = Header(default=None, alias="X-Property-ID"),
) -> TenantContext:
    """FastAPI dependency validating JWT and rejecting cross-tenant header spoofing."""
    if not credentials or not credentials.credentials:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing bearer access token",
        )

    ctx = decode_access_token(credentials.credentials)

    if x_organization_id and x_organization_id != ctx.organization_id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="X-Organization-ID does not match authenticated tenant",
        )

    if x_property_id:
        ctx.assert_tenant_scope(ctx.organization_id, x_property_id)

    return TenantContext(
        user_id=ctx.user_id,
        email=ctx.email,
        full_name=ctx.full_name,
        organization_id=ctx.organization_id,
        role=ctx.role,
        property_ids=ctx.property_ids,
        active_property_id=x_property_id,
        extra_permissions=ctx.extra_permissions,
        role_permissions=ctx.role_permissions,
    )


def require_permission(permission: str) -> Callable:
    async def _checker(ctx: TenantContext = Depends(require_auth)) -> TenantContext:
        if not ctx.has_permission(permission):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Missing required permission: {permission}",
            )
        return ctx

    return _checker


def require_superadmin(ctx: TenantContext = Depends(require_auth)) -> TenantContext:
    if ctx.role != "Superadmin":
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Platform Superadmin access required",
        )
    return ctx


def validate_uuid(raw: str) -> UUID:
    try:
        return UUID(raw)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=f"Invalid UUID: {raw}") from exc


def resolve_webhook_secret(env_var: str, dev_fallback: str) -> bytes:
    """Resolve webhook HMAC secret; fail closed in production if unconfigured."""
    import os

    settings = get_settings()
    val = os.getenv(env_var, "").strip()
    if val:
        if settings.is_production and val == dev_fallback:
            raise HTTPException(
                status_code=503,
                detail=f"{env_var} cannot use development default in production",
            )
        return val.encode("utf-8")
    if settings.is_production:
        raise HTTPException(
            status_code=503,
            detail=f"Webhook signature secret {env_var} is not configured",
        )
    return dev_fallback.encode("utf-8")


def sanitize_csv_cell(val: object) -> object:
    """Prevent CSV formula injection (CWE-1236) while keeping signed numbers intact."""
    if val is None or isinstance(val, (int, float)):
        return val
    s = str(val)
    if not s:
        return s
    first = s[0]
    if first in ("=", "+", "@", "\t", "\r"):
        return "'" + s
    if first == "-":
        # Allow genuine negative numeric literals such as -120.50; escape formulas like -cmd|... or -A1
        stripped = s[1:].replace(".", "", 1)
        if not stripped.isdigit():
            return "'" + s
    return s


async def resolve_org_property_scoped(
    session: Any,
    ctx: TenantContext,
    requested_property_id: str | None = None,
    *,
    columns: str = "id, name",
) -> dict[str, Any]:
    """Resolve property within caller's organization and strictly enforce property_ids scope."""
    from sqlalchemy import text

    cand = (requested_property_id or ctx.active_property_id or "").strip() or None
    if cand:
        row = (
            await session.execute(
                text(
                    f"SELECT {columns} FROM prop.properties "
                    "WHERE organization_id = :org AND (CAST(id AS text) = :pid OR slug = :pid) LIMIT 1"
                ),
                {"org": str(ctx.organization_id), "pid": cand},
            )
        ).mappings().first()
        if not row:
            raise HTTPException(status_code=404, detail="Property not found.")
        ctx.assert_tenant_scope(ctx.organization_id, str(row["id"]))
        return dict(row)

    # Default to first allowed property within caller's scope
    rows = (
        await session.execute(
            text(f"SELECT {columns} FROM prop.properties WHERE organization_id = :org ORDER BY created_at ASC"),
            {"org": str(ctx.organization_id)},
        )
    ).mappings().all()
    if not rows:
        raise HTTPException(status_code=404, detail="Property not found.")
    if "*" in ctx.property_ids:
        return dict(rows[0])
    allowed = {str(p) for p in ctx.property_ids}
    for r in rows:
        if str(r["id"]) in allowed:
            return dict(r)
    raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Property access denied")
