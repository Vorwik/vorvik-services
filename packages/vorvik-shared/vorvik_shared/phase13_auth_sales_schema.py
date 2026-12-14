"""Idempotent Phase 13 schema guard: Email Verification PINs, Password Reset PINs, Sign-In PINs & Platform Sales WhatsApp Config."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE13_DDL: tuple[str, ...] = (
    # Existing accounts stay email_verified = TRUE; new personal signups insert email_verified = FALSE explicitly.
    """
    ALTER TABLE iam.users
        ADD COLUMN IF NOT EXISTS email_verified BOOLEAN NOT NULL DEFAULT TRUE,
        ADD COLUMN IF NOT EXISTS email_verified_at TIMESTAMPTZ
    """,
    """
    CREATE TABLE IF NOT EXISTS iam.auth_pins (
        id          UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        user_id     UUID NOT NULL REFERENCES iam.users(id) ON DELETE CASCADE,
        email       VARCHAR(255) NOT NULL,
        purpose     VARCHAR(32) NOT NULL CHECK (purpose IN ('verify_email', 'password_reset', 'signin_pin')),
        pin_hash    VARCHAR(128) NOT NULL,
        attempts    INT NOT NULL DEFAULT 0,
        expires_at  TIMESTAMPTZ NOT NULL,
        consumed_at TIMESTAMPTZ,
        created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_iam_auth_pins_lookup
        ON iam.auth_pins (email, purpose, created_at DESC)
    """,
    """
    CREATE TABLE IF NOT EXISTS iam.platform_settings (
        setting_key VARCHAR(64) PRIMARY KEY,
        value_json  JSONB NOT NULL DEFAULT '{}'::jsonb,
        updated_by  VARCHAR(255) NOT NULL DEFAULT 'system',
        updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    INSERT INTO iam.platform_settings (setting_key, value_json, updated_by)
    VALUES (
        'sales_whatsapp',
        '{
            "whatsappNumber": "+94743679332",
            "defaultPrompt": "Hi VORWIK team! I would like to talk to sales about VORWIK PMS ({package}) for {hotel} ({rooms} rooms)."
        }'::jsonb,
        'system'
    )
    ON CONFLICT (setting_key) DO NOTHING
    """,
)


async def ensure_phase13_schema(session: AsyncSession) -> None:
    """Idempotently create Phase 13 auth PIN & platform sales config tables."""
    ready = (
        await session.execute(
            text(
                """
                SELECT (
                    to_regclass('iam.auth_pins') IS NOT NULL
                    AND to_regclass('iam.platform_settings') IS NOT NULL
                    AND EXISTS (
                        SELECT 1 FROM information_schema.columns
                        WHERE table_schema = 'iam' AND table_name = 'users' AND column_name = 'email_verified'
                    )
                )
                """
            )
        )
    ).scalar()
    if ready:
        return
    for ddl in PHASE13_DDL:
        await session.execute(text(ddl))
