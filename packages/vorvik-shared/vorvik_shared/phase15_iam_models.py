"""Phase 15 Schema: Model 1 (Multi-Org Memberships) + Model 2 (Staff Kiosk PIN) + Executive Delegation Policies."""

from __future__ import annotations

import secrets
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE15_DDL = (
    """
    ALTER TABLE iam.users
        ADD COLUMN IF NOT EXISTS is_kiosk BOOLEAN NOT NULL DEFAULT FALSE
    """,
    """
    ALTER TABLE iam.refresh_sessions
        ADD COLUMN IF NOT EXISTS active_org_id UUID
    """,
    """
    CREATE TABLE IF NOT EXISTS iam.org_memberships (
        id               UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id  UUID NOT NULL,
        user_id          UUID NOT NULL REFERENCES iam.users(id) ON DELETE CASCADE,
        staff_code       VARCHAR(32) NOT NULL,
        role             VARCHAR(40) NOT NULL,
        privilege_keys   JSONB NOT NULL DEFAULT '[]'::jsonb,
        extra_permissions JSONB NOT NULL DEFAULT '[]'::jsonb,
        properties_label VARCHAR(160) NOT NULL DEFAULT 'All Properties',
        property_ids     JSONB NOT NULL DEFAULT '["*"]'::jsonb,
        auth_mode        VARCHAR(24) NOT NULL DEFAULT 'email',
        kiosk_pin_hash   TEXT,
        status           VARCHAR(32) NOT NULL DEFAULT 'Active',
        last_active      VARCHAR(64) NOT NULL DEFAULT 'Just now',
        is_active        BOOLEAN NOT NULL DEFAULT TRUE,
        invited_by       UUID,
        created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (organization_id, user_id),
        UNIQUE (organization_id, staff_code)
    )
    """,
    """
    ALTER TABLE iam.org_memberships
        ADD COLUMN IF NOT EXISTS invited_by UUID
    """,
    "CREATE INDEX IF NOT EXISTS idx_org_memberships_user ON iam.org_memberships (user_id, is_active)",
    "CREATE INDEX IF NOT EXISTS idx_org_memberships_org ON iam.org_memberships (organization_id, is_active)",
    """
    ALTER TABLE iam.users
        ADD COLUMN IF NOT EXISTS first_login_completed BOOLEAN NOT NULL DEFAULT TRUE
    """,
    """
    CREATE TABLE IF NOT EXISTS iam.hotel_setup_tokens (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        user_id         UUID NOT NULL REFERENCES iam.users(id) ON DELETE CASCADE,
        email           VARCHAR(255) NOT NULL,
        hotel_label     VARCHAR(160) NOT NULL DEFAULT '',
        token_hash      VARCHAR(64) NOT NULL UNIQUE,
        expires_at      TIMESTAMPTZ NOT NULL,
        used_at         TIMESTAMPTZ,
        created_by      VARCHAR(255) NOT NULL DEFAULT 'superadmin',
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_hotel_setup_tokens_org ON iam.hotel_setup_tokens (organization_id, used_at)",
    """
    CREATE TABLE IF NOT EXISTS iam.org_staff_policies (
        organization_id     UUID PRIMARY KEY,
        hotel_access_code   VARCHAR(24) NOT NULL UNIQUE,
        allow_email_invites BOOLEAN NOT NULL DEFAULT TRUE,
        allow_kiosk_pin     BOOLEAN NOT NULL DEFAULT TRUE,
        updated_by          VARCHAR(255) NOT NULL DEFAULT 'system',
        updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    # Backfill existing iam.users into iam.org_memberships idempotently
    """
    INSERT INTO iam.org_memberships (
        organization_id, user_id, staff_code, role, properties_label, property_ids,
        auth_mode, status, last_active, is_active
    )
    SELECT
        u.organization_id,
        u.id,
        u.code,
        u.role,
        u.properties_label,
        u.property_ids,
        CASE WHEN COALESCE(u.is_kiosk, FALSE) THEN 'kiosk_pin' ELSE 'email' END,
        u.status,
        u.last_active,
        u.is_active
    FROM iam.users u
    ON CONFLICT (organization_id, user_id) DO NOTHING
    """,
)


async def ensure_org_staff_policy(session: AsyncSession, organization_id: str) -> dict:
    """Fetch or create org_staff_policies row with a short hotel access code (e.g., VWK-4821)."""
    row = (
        await session.execute(
            text("SELECT * FROM iam.org_staff_policies WHERE organization_id = :org"),
            {"org": organization_id},
        )
    ).mappings().first()
    if row:
        return dict(row)

    # Generate deterministic-friendly unique code from slug or random digits
    prefix = "VWK"
    try:
        p_row = (
            await session.execute(
                text("SELECT slug FROM prop.properties WHERE organization_id = :org ORDER BY created_at ASC LIMIT 1"),
                {"org": organization_id},
            )
        ).first()
        if p_row and p_row[0]:
            cleaned = "".join(ch for ch in str(p_row[0]).upper() if ch.isalnum())
            if len(cleaned) >= 3:
                prefix = cleaned[:4]
    except Exception:
        pass

    code = f"{prefix}-{secrets.token_hex(2).upper()}"
    for _ in range(5):
        exists = (
            await session.execute(
                text("SELECT 1 FROM iam.org_staff_policies WHERE hotel_access_code = :c"),
                {"c": code},
            )
        ).first()
        if not exists:
            break
        code = f"{prefix}-{secrets.token_hex(2).upper()}"

    await session.execute(
        text(
            """
            INSERT INTO iam.org_staff_policies (organization_id, hotel_access_code, allow_email_invites, allow_kiosk_pin)
            VALUES (:org, :code, TRUE, TRUE)
            ON CONFLICT (organization_id) DO NOTHING
            """
        ),
        {"org": organization_id, "code": code},
    )
    row = (
        await session.execute(
            text("SELECT * FROM iam.org_staff_policies WHERE organization_id = :org"),
            {"org": organization_id},
        )
    ).mappings().first()
    return dict(row) if row else {
        "organization_id": organization_id,
        "hotel_access_code": code,
        "allow_email_invites": True,
        "allow_kiosk_pin": True,
    }


async def ensure_phase15_schema(session: AsyncSession) -> None:
    """Idempotently ensure Phase 15 Multi-Org Membership + Staff Kiosk PIN tables exist."""
    ready = (
        await session.execute(
            text(
                """
                SELECT (
                    to_regclass('iam.org_memberships') IS NOT NULL
                    AND to_regclass('iam.org_staff_policies') IS NOT NULL
                    AND EXISTS (
                        SELECT 1 FROM information_schema.columns
                        WHERE table_schema = 'iam' AND table_name = 'users' AND column_name = 'is_kiosk'
                    )
                    AND EXISTS (
                        SELECT 1 FROM information_schema.columns
                        WHERE table_schema = 'iam' AND table_name = 'org_memberships' AND column_name = 'invited_by'
                    )
                    AND EXISTS (
                        SELECT 1 FROM information_schema.columns
                        WHERE table_schema = 'iam' AND table_name = 'users' AND column_name = 'first_login_completed'
                    )
                    AND to_regclass('iam.hotel_setup_tokens') IS NOT NULL
                )
                """
            )
        )
    ).scalar()
    if ready:
        return
    for ddl in PHASE15_DDL:
        await session.execute(text(ddl))
