"""Idempotent Phase 6 schema guard: SaaS Billing Packages, Org Subscriptions, Sales Inquiries & Website Telemetry."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE6_DDL: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS iam.billing_packages (
        id                UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        code              VARCHAR(32) NOT NULL UNIQUE,
        name              VARCHAR(80) NOT NULL,
        tagline           VARCHAR(240) NOT NULL DEFAULT '',
        monthly_price_usd NUMERIC(10, 2) NOT NULL DEFAULT 0.00,
        max_properties    INT NOT NULL DEFAULT 1,
        max_rooms         INT NOT NULL DEFAULT 10,
        max_staff         INT NOT NULL DEFAULT 3,
        features          JSONB NOT NULL DEFAULT '{}'::jsonb,
        is_public         BOOLEAN NOT NULL DEFAULT TRUE,
        sort_order        INT NOT NULL DEFAULT 10,
        updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS iam.org_subscriptions (
        organization_id         UUID PRIMARY KEY,
        package_code            VARCHAR(32) NOT NULL DEFAULT 'pro',
        status                  VARCHAR(24) NOT NULL DEFAULT 'Trial',
        custom_monthly_price    NUMERIC(10, 2),
        custom_max_properties   INT,
        custom_max_rooms        INT,
        custom_max_staff        INT,
        trial_ends_at           TIMESTAMPTZ,
        current_period_end      TIMESTAMPTZ,
        billing_notes           TEXT NOT NULL DEFAULT '',
        updated_by              VARCHAR(255) NOT NULL DEFAULT '',
        updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS iam.sales_inquiries (
        id                UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        full_name         VARCHAR(160) NOT NULL,
        email             VARCHAR(255) NOT NULL,
        phone             VARCHAR(64) NOT NULL DEFAULT '',
        hotel_name        VARCHAR(200) NOT NULL DEFAULT '',
        country           VARCHAR(80) NOT NULL DEFAULT '',
        rooms_count       INT NOT NULL DEFAULT 10,
        requested_package VARCHAR(32) NOT NULL DEFAULT 'pro',
        message           TEXT NOT NULL DEFAULT '',
        organization_id   UUID,
        source_page       VARCHAR(120) NOT NULL DEFAULT '/pricing',
        status            VARCHAR(24) NOT NULL DEFAULT 'New',
        internal_notes    TEXT NOT NULL DEFAULT '',
        created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    "ALTER TABLE iam.sales_inquiries ADD COLUMN IF NOT EXISTS country VARCHAR(80) NOT NULL DEFAULT ''",
    "CREATE INDEX IF NOT EXISTS idx_sales_inquiries_created ON iam.sales_inquiries (created_at DESC)",
    """
    CREATE TABLE IF NOT EXISTS iam.web_analytics_events (
        id          UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        event_type  VARCHAR(32) NOT NULL DEFAULT 'pageview',
        path        VARCHAR(240) NOT NULL,
        referrer    VARCHAR(255) NOT NULL DEFAULT '',
        session_id  VARCHAR(80) NOT NULL DEFAULT '',
        device_type VARCHAR(24) NOT NULL DEFAULT 'desktop',
        country     VARCHAR(64) NOT NULL DEFAULT '',
        metadata    JSONB NOT NULL DEFAULT '{}'::jsonb,
        created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_web_analytics_created ON iam.web_analytics_events (created_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_web_analytics_path ON iam.web_analytics_events (path, created_at DESC)",
    # Seed default 3 editable SaaS packages (Starter, Pro, Enterprise)
    """
    INSERT INTO iam.billing_packages (
        code, name, tagline, monthly_price_usd, max_properties, max_rooms, max_staff, features, is_public, sort_order
    )
    VALUES
    (
        'starter',
        'Starter',
        'Essential cloud PMS for small guesthouses & boutique villas up to 10 rooms.',
        0.00,
        1,
        10,
        3,
        '{
            "direct_booking": false,
            "ota_ical_sync": false,
            "night_audit": false,
            "split_folios": false,
            "advanced_analytics": false,
            "maintenance_ooo": false,
            "rate_plans_promos": false,
            "audit_log": false
        }'::jsonb,
        TRUE,
        1
    ),
    (
        'pro',
        'Pro',
        'Full commercial PMS with 0% Direct Booking Engine, Two-Way OTA iCal Sync, Night Audit & Split Folios.',
        79.00,
        2,
        50,
        15,
        '{
            "direct_booking": true,
            "ota_ical_sync": true,
            "night_audit": true,
            "split_folios": true,
            "advanced_analytics": false,
            "maintenance_ooo": true,
            "rate_plans_promos": true,
            "audit_log": false
        }'::jsonb,
        TRUE,
        2
    ),
    (
        'enterprise',
        'Enterprise',
        'Unlimited multi-property groups with Accountant CSV Exports, Anti-Fraud Audit Trail & dedicated onboarding.',
        199.00,
        999,
        9999,
        999,
        '{
            "direct_booking": true,
            "ota_ical_sync": true,
            "night_audit": true,
            "split_folios": true,
            "advanced_analytics": true,
            "maintenance_ooo": true,
            "rate_plans_promos": true,
            "audit_log": true
        }'::jsonb,
        TRUE,
        3
    )
    ON CONFLICT (code) DO NOTHING
    """,
    # Seed Alder House interactive demo org on Enterprise Active
    """
    INSERT INTO iam.org_subscriptions (organization_id, package_code, status, billing_notes)
    VALUES (
        '11111111-1111-1111-1111-111111111111',
        'enterprise',
        'Active',
        'Official VORWIK Interactive Sandbox Demo'
    )
    ON CONFLICT (organization_id) DO NOTHING
    """,
)


async def ensure_phase6_schema(session: AsyncSession) -> None:
    for sql in PHASE6_DDL:
        await session.execute(text(sql))
