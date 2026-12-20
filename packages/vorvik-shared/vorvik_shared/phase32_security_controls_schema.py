"""Phase 32 — Requirement 4.8 Users, Custom Roles, Account Lockout, TOTP 2FA, Audit Diffs & Financial Soft-Cancel Guards."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE32_SECURITY_DDL: list[str] = [
    # 1. Custom & Org-Overridden Roles and Granular Permission Sets
    """
    CREATE TABLE IF NOT EXISTS iam.custom_roles (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        role_key        VARCHAR(64) NOT NULL,
        display_name    VARCHAR(100) NOT NULL,
        description     TEXT NOT NULL DEFAULT '',
        base_role       VARCHAR(40) NOT NULL DEFAULT '',
        permissions     JSONB NOT NULL DEFAULT jsonb_build_array(),
        is_system       BOOLEAN NOT NULL DEFAULT FALSE,
        is_active       BOOLEAN NOT NULL DEFAULT TRUE,
        created_by      VARCHAR(160) NOT NULL DEFAULT '',
        updated_by      VARCHAR(160) NOT NULL DEFAULT '',
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (organization_id, role_key)
    )
    """,
    # 2. Organization Security Policy (Password complexity, lockout, idle timeout, 2FA, kiosk PIN)
    """
    CREATE TABLE IF NOT EXISTS iam.org_security_policies (
        organization_id           UUID PRIMARY KEY,
        min_password_length       INT NOT NULL DEFAULT 8,
        require_uppercase         BOOLEAN NOT NULL DEFAULT TRUE,
        require_lowercase         BOOLEAN NOT NULL DEFAULT TRUE,
        require_digit             BOOLEAN NOT NULL DEFAULT TRUE,
        require_symbol            BOOLEAN NOT NULL DEFAULT TRUE,
        max_failed_login_attempts INT NOT NULL DEFAULT 5,
        lockout_minutes           INT NOT NULL DEFAULT 15,
        idle_logout_minutes       INT NOT NULL DEFAULT 30,
        require_admin_2fa         BOOLEAN NOT NULL DEFAULT FALSE,
        allow_kiosk_pin           BOOLEAN NOT NULL DEFAULT TRUE,
        updated_by                VARCHAR(160) NOT NULL DEFAULT '',
        updated_at                TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    # 3. User Lockout + TOTP 2FA Columns
    """
    ALTER TABLE iam.users
        ADD COLUMN IF NOT EXISTS failed_login_attempts INT NOT NULL DEFAULT 0,
        ADD COLUMN IF NOT EXISTS locked_until TIMESTAMPTZ,
        ADD COLUMN IF NOT EXISTS last_failed_login_at TIMESTAMPTZ,
        ADD COLUMN IF NOT EXISTS totp_secret VARCHAR(64),
        ADD COLUMN IF NOT EXISTS totp_enabled BOOLEAN NOT NULL DEFAULT FALSE,
        ADD COLUMN IF NOT EXISTS totp_verified_at TIMESTAMPTZ,
        ADD COLUMN IF NOT EXISTS backup_codes_hash JSONB NOT NULL DEFAULT jsonb_build_array(),
        ADD COLUMN IF NOT EXISTS password_changed_at TIMESTAMPTZ
    """,
    # 4. Per-Membership Kiosk PIN Lockout Columns
    """
    ALTER TABLE iam.org_memberships
        ADD COLUMN IF NOT EXISTS failed_pin_attempts INT NOT NULL DEFAULT 0,
        ADD COLUMN IF NOT EXISTS pin_locked_until TIMESTAMPTZ
    """,
    # 5. Structured Old/New Value Diff Columns on Audit Log
    """
    ALTER TABLE iam.audit_logs
        ADD COLUMN IF NOT EXISTS old_values JSONB,
        ADD COLUMN IF NOT EXISTS new_values JSONB
    """,
    # 6. Soft-Cancel / No-Hard-Delete Support Columns on Financial Tables
    """
    ALTER TABLE bil.expenses
        ADD COLUMN IF NOT EXISTS cancellation_reason TEXT NOT NULL DEFAULT ''
    """,
    """
    ALTER TABLE bil.payroll_runs
        ADD COLUMN IF NOT EXISTS cancellation_reason TEXT NOT NULL DEFAULT ''
    """,
    "CREATE INDEX IF NOT EXISTS ix_iam_custom_roles_org ON iam.custom_roles (organization_id, is_active)",
]

_SEC_RLS_TABLES = (
    "iam.custom_roles",
    "iam.org_security_policies",
)

for _tbl in _SEC_RLS_TABLES:
    PHASE32_SECURITY_DDL.append(f"ALTER TABLE {_tbl} ENABLE ROW LEVEL SECURITY")
    PHASE32_SECURITY_DDL.append(f"DROP POLICY IF EXISTS tenant_isolation ON {_tbl}")
    PHASE32_SECURITY_DDL.append(
        f"CREATE POLICY tenant_isolation ON {_tbl} USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)"
    )


async def _is_phase32_ready(session: AsyncSession) -> bool:
    return bool(
        (
            await session.execute(
                text(
                    """
                    SELECT (
                        to_regclass('iam.custom_roles') IS NOT NULL
                        AND to_regclass('iam.org_security_policies') IS NOT NULL
                    )
                    """
                )
            )
        ).scalar()
    )


async def ensure_phase32_security_schema(session: AsyncSession) -> None:
    """Idempotently ensure Phase 32 security tables, columns, and RLS policies exist safely."""
    if await _is_phase32_ready(session):
        return
    await session.execute(text("SELECT pg_advisory_xact_lock(323201)"))
    if await _is_phase32_ready(session):
        return
    for ddl in PHASE32_SECURITY_DDL:
        await session.execute(text(ddl))
