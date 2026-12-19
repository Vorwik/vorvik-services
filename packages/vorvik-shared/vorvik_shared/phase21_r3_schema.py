"""Phase 21 (RFQ R3) Schema: Stay Lifecycle Policies, Early Check-In / Late Check-Out Fees & Stay Event Trail."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE21_R3_DDL: tuple[str, ...] = (
    """
    ALTER TABLE prop.properties
        ADD COLUMN IF NOT EXISTS early_checkin_fee_type VARCHAR(24) NOT NULL DEFAULT 'percent_nightly',
        ADD COLUMN IF NOT EXISTS early_checkin_fee_value NUMERIC(12,2) NOT NULL DEFAULT 50.00,
        ADD COLUMN IF NOT EXISTS late_checkout_fee_type VARCHAR(24) NOT NULL DEFAULT 'percent_nightly',
        ADD COLUMN IF NOT EXISTS late_checkout_fee_value NUMERIC(12,2) NOT NULL DEFAULT 50.00,
        ADD COLUMN IF NOT EXISTS late_checkout_cutoff_time VARCHAR(10) NOT NULL DEFAULT '14:00';
    """,
    """
    ALTER TABLE res.reservations
        ADD COLUMN IF NOT EXISTS early_checkin_approved BOOLEAN NOT NULL DEFAULT FALSE,
        ADD COLUMN IF NOT EXISTS early_checkin_time VARCHAR(10) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS early_checkin_fee NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        ADD COLUMN IF NOT EXISTS late_checkout_approved BOOLEAN NOT NULL DEFAULT FALSE,
        ADD COLUMN IF NOT EXISTS late_checkout_time VARCHAR(10) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS late_checkout_fee NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        ADD COLUMN IF NOT EXISTS room_move_count INT NOT NULL DEFAULT 0;
    """,
    """
    ALTER TABLE ops.front_desk_items
        ADD COLUMN IF NOT EXISTS early_checkin_approved BOOLEAN NOT NULL DEFAULT FALSE,
        ADD COLUMN IF NOT EXISTS early_checkin_time VARCHAR(10) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS early_checkin_fee NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        ADD COLUMN IF NOT EXISTS late_checkout_approved BOOLEAN NOT NULL DEFAULT FALSE,
        ADD COLUMN IF NOT EXISTS late_checkout_time VARCHAR(10) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS late_checkout_fee NUMERIC(12,2) NOT NULL DEFAULT 0.00;
    """,
    """
    CREATE TABLE IF NOT EXISTS ops.stay_events (
        id               UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id  UUID NOT NULL,
        property_id      UUID NOT NULL,
        reservation_code VARCHAR(32) NOT NULL,
        event_type       VARCHAR(48) NOT NULL,
        room_number      VARCHAR(32) NOT NULL DEFAULT '',
        previous_room    VARCHAR(32) NOT NULL DEFAULT '',
        previous_co_date DATE,
        new_co_date      DATE,
        fee_amount       NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        rate_delta       NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        actor_id         UUID,
        actor_email      VARCHAR(160) NOT NULL DEFAULT '',
        actor_name       VARCHAR(160) NOT NULL DEFAULT '',
        actor_role       VARCHAR(64) NOT NULL DEFAULT '',
        notes            TEXT NOT NULL DEFAULT '',
        metadata         JSONB NOT NULL DEFAULT '{}'::jsonb,
        created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ops_stay_events_res
        ON ops.stay_events (organization_id, reservation_code, created_at DESC);
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ops_stay_events_prop_created
        ON ops.stay_events (organization_id, property_id, created_at DESC);
    """,
    """
    ALTER TABLE ops.stay_events ENABLE ROW LEVEL SECURITY;
    """,
    """
    DO $$
    BEGIN
        IF NOT EXISTS (
            SELECT 1 FROM pg_policies
            WHERE schemaname = 'ops'
              AND tablename = 'stay_events'
              AND policyname = 'tenant_rls_ops_stay_events'
        ) THEN
            CREATE POLICY tenant_rls_ops_stay_events ON ops.stay_events
                USING (organization_id::text = NULLIF(current_setting('app.current_org_id', true), ''))
                WITH CHECK (organization_id::text = NULLIF(current_setting('app.current_org_id', true), ''));
        END IF;
    END $$;
    """,
)


async def ensure_phase21_r3_schema(session: AsyncSession) -> None:
    """Idempotently ensure R3 property fee policy columns, stay flags, stay_events table, indexes, and RLS exist."""
    ready = (
        await session.execute(
            text(
                """
                SELECT (to_regclass('ops.stay_events') IS NOT NULL)
                   AND EXISTS (
                       SELECT 1 FROM information_schema.columns
                       WHERE table_schema = 'prop'
                         AND table_name = 'properties'
                         AND column_name = 'late_checkout_cutoff_time'
                   )
                   AND EXISTS (
                       SELECT 1 FROM information_schema.columns
                       WHERE table_schema = 'res'
                         AND table_name = 'reservations'
                         AND column_name = 'room_move_count'
                   )
                   AND EXISTS (
                       SELECT 1 FROM information_schema.columns
                       WHERE table_schema = 'ops'
                         AND table_name = 'front_desk_items'
                         AND column_name = 'late_checkout_approved'
                   )
                """
            )
        )
    ).scalar()
    if ready:
        return
    for stmt in PHASE21_R3_DDL:
        await session.execute(text(stmt))
