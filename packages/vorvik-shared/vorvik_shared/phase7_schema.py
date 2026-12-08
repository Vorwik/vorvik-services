"""Idempotent Phase 7 (Commercial Wow Features) schema guard shared across VORWIK microservices."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE7_DDL: tuple[str, ...] = (
    """
    ALTER TABLE prop.properties
        ADD COLUMN IF NOT EXISTS ota_commission_pct NUMERIC(5,2) NOT NULL DEFAULT 18.00,
        ADD COLUMN IF NOT EXISTS owner_phone VARCHAR(40) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS google_review_url TEXT NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS map_url TEXT NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS returning_promo_code VARCHAR(40) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS website_tagline VARCHAR(200) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS website_about TEXT NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS website_theme VARCHAR(24) NOT NULL DEFAULT 'emerald',
        ADD COLUMN IF NOT EXISTS website_amenities JSONB NOT NULL DEFAULT '[]'::jsonb,
        ADD COLUMN IF NOT EXISTS website_instagram VARCHAR(255) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS website_email VARCHAR(160) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS website_hero_image TEXT NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS website_gallery JSONB NOT NULL DEFAULT '[]'::jsonb,
        ADD COLUMN IF NOT EXISTS website_reviews JSONB NOT NULL DEFAULT '[]'::jsonb
    """,
    """
    ALTER TABLE prop.room_types
        ADD COLUMN IF NOT EXISTS image_url TEXT NOT NULL DEFAULT ''
    """,
    """
    ALTER TABLE res.reservations
        ADD COLUMN IF NOT EXISTS checkin_token VARCHAR(64),
        ADD COLUMN IF NOT EXISTS pre_checkin_completed BOOLEAN NOT NULL DEFAULT FALSE,
        ADD COLUMN IF NOT EXISTS pre_checkin_at TIMESTAMPTZ,
        ADD COLUMN IF NOT EXISTS guest_eta VARCHAR(32) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS guest_signature VARCHAR(160) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS vehicle_plate VARCHAR(40) NOT NULL DEFAULT ''
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS idx_res_checkin_token_unique
        ON res.reservations (checkin_token)
        WHERE checkin_token IS NOT NULL
    """,
    """
    CREATE TABLE IF NOT EXISTS ops.concierge_items (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        name            VARCHAR(140) NOT NULL,
        description     TEXT NOT NULL DEFAULT '',
        category        VARCHAR(32) NOT NULL DEFAULT 'upsell',
        price           NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        is_active       BOOLEAN NOT NULL DEFAULT TRUE,
        sort_order      INT NOT NULL DEFAULT 10,
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS ops.concierge_requests (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        reservation_id  UUID,
        reservation_code VARCHAR(40) NOT NULL DEFAULT '',
        room_number     VARCHAR(32) NOT NULL,
        guest_name      VARCHAR(160) NOT NULL,
        item_id         UUID REFERENCES ops.concierge_items(id) ON DELETE SET NULL,
        item_name       VARCHAR(160) NOT NULL,
        category        VARCHAR(32) NOT NULL DEFAULT 'upsell',
        quantity        INT NOT NULL DEFAULT 1,
        unit_price      NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        total_price     NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        notes           TEXT NOT NULL DEFAULT '',
        status          VARCHAR(24) NOT NULL DEFAULT 'Pending',
        posted_to_folio BOOLEAN NOT NULL DEFAULT FALSE,
        handled_by      VARCHAR(160) NOT NULL DEFAULT '',
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_concierge_items_org_prop
        ON ops.concierge_items (organization_id, property_id, is_active)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_concierge_requests_org_prop
        ON ops.concierge_requests (organization_id, property_id, status, created_at DESC)
    """,
    """
    CREATE TABLE IF NOT EXISTS bil.expenses (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL,
        code            VARCHAR(32) NOT NULL,
        category        VARCHAR(48) NOT NULL,
        vendor          VARCHAR(160) NOT NULL DEFAULT '',
        description     TEXT NOT NULL DEFAULT '',
        bill_month      VARCHAR(7) NOT NULL,
        bill_date       DATE NOT NULL DEFAULT CURRENT_DATE,
        due_date        DATE,
        amount          NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        currency        VARCHAR(8) NOT NULL DEFAULT 'USD',
        meter_units     NUMERIC(12,2),
        unit_label      VARCHAR(16) NOT NULL DEFAULT '',
        status          VARCHAR(16) NOT NULL DEFAULT 'Unpaid',
        payment_method  VARCHAR(48) NOT NULL DEFAULT '',
        reference_no    VARCHAR(120) NOT NULL DEFAULT '',
        paid_at         TIMESTAMPTZ,
        recorded_by     VARCHAR(160) NOT NULL DEFAULT '',
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_bil_expenses_org_prop_month
        ON bil.expenses (organization_id, property_id, bill_month DESC, created_at DESC)
    """,
    """
    CREATE TABLE IF NOT EXISTS bil.staff_payroll_profiles (
        id                UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id   UUID NOT NULL,
        property_id       UUID NOT NULL,
        staff_user_id     UUID,
        employee_name     VARCHAR(160) NOT NULL,
        role_title        VARCHAR(80) NOT NULL DEFAULT 'Staff',
        department        VARCHAR(64) NOT NULL DEFAULT 'Operations',
        base_salary       NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        default_allowance NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        bank_details      VARCHAR(200) NOT NULL DEFAULT '',
        is_active         BOOLEAN NOT NULL DEFAULT TRUE,
        created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS bil.payroll_runs (
        id                   UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id      UUID NOT NULL,
        property_id          UUID NOT NULL,
        code                 VARCHAR(32) NOT NULL,
        profile_id           UUID REFERENCES bil.staff_payroll_profiles(id) ON DELETE SET NULL,
        employee_name        VARCHAR(160) NOT NULL,
        role_title           VARCHAR(80) NOT NULL DEFAULT 'Staff',
        department           VARCHAR(64) NOT NULL DEFAULT 'Operations',
        pay_month            VARCHAR(7) NOT NULL,
        base_salary          NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        overtime_bonus       NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        service_charge_share NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        deductions           NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        net_pay              NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        currency             VARCHAR(8) NOT NULL DEFAULT 'USD',
        status               VARCHAR(16) NOT NULL DEFAULT 'Pending',
        payment_method       VARCHAR(48) NOT NULL DEFAULT '',
        reference_no         VARCHAR(120) NOT NULL DEFAULT '',
        notes                TEXT NOT NULL DEFAULT '',
        paid_at              TIMESTAMPTZ,
        processed_by         VARCHAR(160) NOT NULL DEFAULT '',
        created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_bil_payroll_runs_org_prop_month
        ON bil.payroll_runs (organization_id, property_id, pay_month DESC, created_at DESC)
    """,
)

_PHASE7_READY = False


async def ensure_phase7_schema(session: AsyncSession) -> None:
    """Ensure Phase 7 tables & columns exist (runs once per serverless container; concurrency-safe)."""
    global _PHASE7_READY
    if _PHASE7_READY:
        return
    try:
        for sql in PHASE7_DDL:
            async with session.begin_nested():
                await session.execute(text(sql))
        await session.commit()
    except Exception:
        await session.rollback()
    _PHASE7_READY = True
