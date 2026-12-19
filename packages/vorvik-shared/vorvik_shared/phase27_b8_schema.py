"""Phase 27 (RFQ B8): Property Cancellation Policies (Days-Before-Arrival Tiers) & Reservation Refund/Fee Tracking."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE27_B8_DDL: tuple[str, ...] = (
    # 1. Configurable Property Cancellation Policies
    """
    CREATE TABLE IF NOT EXISTS prop.cancellation_policies (
        id                UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id   UUID NOT NULL,
        property_id       UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        code              VARCHAR(32) NOT NULL DEFAULT '',
        name              VARCHAR(140) NOT NULL,
        description       VARCHAR(400) NOT NULL DEFAULT '',
        channel           VARCHAR(32) NOT NULL DEFAULT 'All',
        room_type_id      UUID REFERENCES prop.room_types(id) ON DELETE SET NULL,
        is_default        BOOLEAN NOT NULL DEFAULT FALSE,
        is_active         BOOLEAN NOT NULL DEFAULT TRUE,
        tiers             JSONB NOT NULL DEFAULT '[]'::jsonb,
        no_show_fee_type  VARCHAR(24) NOT NULL DEFAULT 'first_night',
        no_show_fee_value NUMERIC(12,2) NOT NULL DEFAULT 1.00,
        created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_prop_cancel_policies_lookup
        ON prop.cancellation_policies (organization_id, property_id, is_active, is_default DESC)
    """,
    # 2. Reservation policy snapshot + auto-calculated cancellation penalty & refund amounts
    """
    ALTER TABLE res.reservations
        ADD COLUMN IF NOT EXISTS cancellation_policy_id   UUID,
        ADD COLUMN IF NOT EXISTS cancellation_policy_name VARCHAR(140) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS cancellation_fee_amount  NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        ADD COLUMN IF NOT EXISTS refund_amount            NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        ADD COLUMN IF NOT EXISTS cancelled_at             TIMESTAMPTZ
    """,
    # 3. Strict tenant RLS policy on prop.cancellation_policies
    "ALTER TABLE prop.cancellation_policies ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_prop_cancellation_policies ON prop.cancellation_policies",
    """
    CREATE POLICY tenant_rls_prop_cancellation_policies ON prop.cancellation_policies
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
)


async def ensure_phase27_b8_schema(session: AsyncSession) -> None:
    """Idempotently ensure Phase 27 B8 cancellation policies table, reservation columns & RLS exist."""
    ready = (
        await session.execute(
            text(
                """
                SELECT (
                    to_regclass('prop.cancellation_policies') IS NOT NULL
                    AND EXISTS (
                        SELECT 1 FROM information_schema.columns
                        WHERE table_schema = 'res'
                          AND table_name = 'reservations'
                          AND column_name = 'cancellation_fee_amount'
                    )
                )
                """
            )
        )
    ).scalar()
    if ready:
        return

    for stmt in PHASE27_B8_DDL:
        await session.execute(text(stmt))
