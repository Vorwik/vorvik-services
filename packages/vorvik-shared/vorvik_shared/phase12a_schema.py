"""Idempotent Phase 12A (Rate Calendar & Restrictions, Meal Plans, Corporate Contracts, Guardrails, No-Show & AR) schema guard."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE12A_DDL: tuple[str, ...] = (
    # Guardrails on prop.room_types
    """
    ALTER TABLE prop.room_types
        ADD COLUMN IF NOT EXISTS min_rate_floor NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        ADD COLUMN IF NOT EXISTS max_rate_ceiling NUMERIC(12,2) NOT NULL DEFAULT 100000.00
    """,
    # Meal Plan, Corporate Contract & No-Show tracking columns on res.reservations
    """
    ALTER TABLE res.reservations
        ADD COLUMN IF NOT EXISTS meal_plan_code VARCHAR(16) NOT NULL DEFAULT 'RO',
        ADD COLUMN IF NOT EXISTS corporate_account_id UUID,
        ADD COLUMN IF NOT EXISTS corporate_code VARCHAR(32) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS no_show_fee NUMERIC(12,2) NOT NULL DEFAULT 0.00
    """,
    # Bulk Rate Calendar & Restrictions (per room_type_id per stay_date)
    """
    CREATE TABLE IF NOT EXISTS prop.rate_restrictions (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        room_type_id    UUID NOT NULL REFERENCES prop.room_types(id) ON DELETE CASCADE,
        stay_date       DATE NOT NULL,
        override_rate   NUMERIC(12,2),
        min_stay        INT NOT NULL DEFAULT 1 CHECK (min_stay >= 1 AND min_stay <= 30),
        is_cta          BOOLEAN NOT NULL DEFAULT FALSE,
        is_stop_sell    BOOLEAN NOT NULL DEFAULT FALSE,
        notes           VARCHAR(200) NOT NULL DEFAULT '',
        updated_by      VARCHAR(160) NOT NULL DEFAULT '',
        updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (property_id, room_type_id, stay_date)
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_prop_rate_restrictions_lookup
        ON prop.rate_restrictions (organization_id, property_id, stay_date)
    """,
    # Meal Plans (RO, BB, HB, FB, AI)
    """
    CREATE TABLE IF NOT EXISTS prop.meal_plans (
        id               UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id  UUID NOT NULL,
        property_id      UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        code             VARCHAR(16) NOT NULL,
        name             VARCHAR(120) NOT NULL,
        description      VARCHAR(240) NOT NULL DEFAULT '',
        adult_supplement NUMERIC(10,2) NOT NULL DEFAULT 0.00,
        child_supplement NUMERIC(10,2) NOT NULL DEFAULT 0.00,
        is_active        BOOLEAN NOT NULL DEFAULT TRUE,
        created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (property_id, code)
    )
    """,
    # Corporate Accounts & Negotiated Contract Rates
    """
    CREATE TABLE IF NOT EXISTS prop.corporate_accounts (
        id                 UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id    UUID NOT NULL,
        property_id        UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        company_name       VARCHAR(180) NOT NULL,
        contract_code      VARCHAR(32) NOT NULL,
        discount_pct       NUMERIC(5,2) NOT NULL DEFAULT 0.00,
        fixed_rate_override NUMERIC(12,2),
        credit_limit       NUMERIC(12,2) NOT NULL DEFAULT 5000.00,
        payment_terms_days INT NOT NULL DEFAULT 30,
        billing_email      VARCHAR(255) NOT NULL DEFAULT '',
        contact_phone      VARCHAR(64) NOT NULL DEFAULT '',
        is_active          BOOLEAN NOT NULL DEFAULT TRUE,
        created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (property_id, contract_code)
    )
    """,
    # Update double-booking exclusion constraint so 'No-Show' releases dates cleanly
    """
    DO $$
    BEGIN
        IF EXISTS (
            SELECT 1 FROM pg_constraint WHERE conname = 'excl_res_no_double_booking'
        ) THEN
            ALTER TABLE res.reservations DROP CONSTRAINT excl_res_no_double_booking;
        END IF;
        ALTER TABLE res.reservations
            ADD CONSTRAINT excl_res_no_double_booking
            EXCLUDE USING gist (
                property_id WITH =,
                room_number WITH =,
                stay_range WITH &&
            ) WHERE (booking_status NOT IN ('Cancelled', 'Checked Out', 'No-Show'));
    EXCEPTION WHEN duplicate_object THEN NULL;
    END$$
    """,
    # Strict PostgreSQL RLS on Phase 12A tables
    "ALTER TABLE prop.rate_restrictions ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_prop_rate_restrictions ON prop.rate_restrictions",
    """
    CREATE POLICY tenant_rls_prop_rate_restrictions ON prop.rate_restrictions
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    "ALTER TABLE prop.meal_plans ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_prop_meal_plans ON prop.meal_plans",
    """
    CREATE POLICY tenant_rls_prop_meal_plans ON prop.meal_plans
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    "ALTER TABLE prop.corporate_accounts ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_prop_corporate_accounts ON prop.corporate_accounts",
    """
    CREATE POLICY tenant_rls_prop_corporate_accounts ON prop.corporate_accounts
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
)


async def ensure_phase12a_schema(session: AsyncSession) -> None:
    """Idempotently create Phase 12A tables/columns with fast-path check."""
    ready = (
        await session.execute(
            text(
                """
                SELECT (
                    to_regclass('prop.rate_restrictions') IS NOT NULL
                    AND to_regclass('prop.meal_plans') IS NOT NULL
                    AND to_regclass('prop.corporate_accounts') IS NOT NULL
                    AND EXISTS (
                        SELECT 1 FROM information_schema.columns
                        WHERE table_schema = 'prop' AND table_name = 'room_types' AND column_name = 'min_rate_floor'
                    )
                    AND EXISTS (
                        SELECT 1 FROM information_schema.columns
                        WHERE table_schema = 'res' AND table_name = 'reservations' AND column_name = 'meal_plan_code'
                    )
                )
                """
            )
        )
    ).scalar()
    if ready:
        return
    for ddl in PHASE12A_DDL:
        await session.execute(text(ddl))
