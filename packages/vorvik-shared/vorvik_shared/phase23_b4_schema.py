"""Phase 23 (RFQ B4): Per-Person Occupancy Pricing, Seasons/Holidays/Special Offers Stackable Rules, Packages & Promo Rules."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE23_B4_DDL: tuple[str, ...] = (
    # 1. Per-person occupancy surcharges on prop.room_types
    """
    ALTER TABLE prop.room_types
        ADD COLUMN IF NOT EXISTS base_occupancy   INT NOT NULL DEFAULT 2,
        ADD COLUMN IF NOT EXISTS extra_adult_rate NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        ADD COLUMN IF NOT EXISTS extra_child_rate NUMERIC(12,2) NOT NULL DEFAULT 0.00
    """,
    # 2. Enriched rule classification & special offer lead-time / LOS windows on prop.rate_plans
    """
    ALTER TABLE prop.rate_plans
        ADD COLUMN IF NOT EXISTS rule_type        VARCHAR(24) NOT NULL DEFAULT 'season',
        ADD COLUMN IF NOT EXISTS advance_min_days INT,
        ADD COLUMN IF NOT EXISTS advance_max_days INT,
        ADD COLUMN IF NOT EXISTS max_nights       INT,
        ADD COLUMN IF NOT EXISTS is_stackable     BOOLEAN NOT NULL DEFAULT FALSE
    """,
    # 3. Minimum stay & spend guardrails on prop.promo_codes
    """
    ALTER TABLE prop.promo_codes
        ADD COLUMN IF NOT EXISTS min_nights   INT NOT NULL DEFAULT 1,
        ADD COLUMN IF NOT EXISTS min_subtotal NUMERIC(12,2) NOT NULL DEFAULT 0.00
    """,
    # 4. Packages (Room + Meals / Experiences / Transfers)
    """
    CREATE TABLE IF NOT EXISTS prop.packages (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        code            VARCHAR(32) NOT NULL,
        name            VARCHAR(140) NOT NULL,
        description     VARCHAR(400) NOT NULL DEFAULT '',
        meal_plan_code  VARCHAR(16),
        included_items  JSONB NOT NULL DEFAULT '[]'::jsonb,
        pricing_mode    VARCHAR(24) NOT NULL DEFAULT 'per_person_per_night'
                        CHECK (pricing_mode IN ('per_person_per_night', 'per_room_per_night', 'flat_per_stay')),
        adult_price     NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        child_price     NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        flat_price      NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        discount_pct    NUMERIC(5,2) NOT NULL DEFAULT 0.00,
        min_nights      INT NOT NULL DEFAULT 1 CHECK (min_nights >= 1),
        valid_from      DATE,
        valid_to        DATE,
        room_type_id    UUID REFERENCES prop.room_types(id) ON DELETE SET NULL,
        is_active       BOOLEAN NOT NULL DEFAULT TRUE,
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (property_id, code)
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_prop_packages_lookup
        ON prop.packages (organization_id, property_id, is_active)
    """,
    # 5. Track occupancy counts, package selection & surcharges on res.reservations
    """
    ALTER TABLE res.reservations
        ADD COLUMN IF NOT EXISTS adults                     INT NOT NULL DEFAULT 2,
        ADD COLUMN IF NOT EXISTS children                   INT NOT NULL DEFAULT 0,
        ADD COLUMN IF NOT EXISTS package_code               VARCHAR(32) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS package_amount             NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        ADD COLUMN IF NOT EXISTS occupancy_surcharge_amount NUMERIC(12,2) NOT NULL DEFAULT 0.00
    """,
    # 6. Strict tenant RLS policy on prop.packages
    "ALTER TABLE prop.packages ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_prop_packages ON prop.packages",
    """
    CREATE POLICY tenant_rls_prop_packages ON prop.packages
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
)


async def ensure_phase23_b4_schema(session: AsyncSession) -> None:
    """Idempotently ensure Phase 23 B4 rate management columns, packages table & RLS exist."""
    for stmt in PHASE23_B4_DDL:
        await session.execute(text(stmt))
