"""Phase 20 (RFQ R7) Schema: Enterprise Lost-and-Found Register, Chain-of-Custody Timeline & Vault Tracking."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE20_R7_DDL: tuple[str, ...] = (
    """
    DO $$
    DECLARE r record;
    BEGIN
        FOR r IN
            SELECT conname
            FROM pg_constraint
            WHERE conrelid = 'ops.lost_and_found'::regclass
              AND contype = 'c'
              AND pg_get_constraintdef(oid) ILIKE '%status%'
        LOOP
            EXECUTE format('ALTER TABLE ops.lost_and_found DROP CONSTRAINT %I', r.conname);
        END LOOP;
    END $$;
    """,
    """
    ALTER TABLE ops.lost_and_found
        ADD CONSTRAINT chk_lost_and_found_status
        CHECK (status IN ('stored', 'contacted', 'claimed', 'shipped', 'donated', 'disposed'));
    """,
    """
    ALTER TABLE ops.lost_and_found
        ADD COLUMN IF NOT EXISTS category VARCHAR(64) NOT NULL DEFAULT 'Other',
        ADD COLUMN IF NOT EXISTS is_valuable BOOLEAN NOT NULL DEFAULT FALSE,
        ADD COLUMN IF NOT EXISTS storage_location VARCHAR(120) NOT NULL DEFAULT 'Front Desk Lost & Found Cabinet',
        ADD COLUMN IF NOT EXISTS retention_until DATE,
        ADD COLUMN IF NOT EXISTS reservation_code VARCHAR(40) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS guest_email VARCHAR(160) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS guest_phone VARCHAR(48) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS found_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        ADD COLUMN IF NOT EXISTS contacted_at TIMESTAMPTZ,
        ADD COLUMN IF NOT EXISTS contacted_by VARCHAR(160) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS claimant_id_type VARCHAR(32) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS claimant_id_number VARCHAR(80) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS handover_method VARCHAR(32) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS tracking_number VARCHAR(120) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS shipping_address TEXT NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS handover_by VARCHAR(160) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS disposed_by VARCHAR(160) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS disposed_at TIMESTAMPTZ,
        ADD COLUMN IF NOT EXISTS disposal_reason TEXT NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS photo_url TEXT NOT NULL DEFAULT '';
    """,
    """
    CREATE TABLE IF NOT EXISTS ops.lost_and_found_events (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL,
        item_id         UUID NOT NULL REFERENCES ops.lost_and_found(id) ON DELETE CASCADE,
        item_code       VARCHAR(32) NOT NULL,
        event_type      VARCHAR(32) NOT NULL,
        from_status     VARCHAR(24) NOT NULL DEFAULT '',
        to_status       VARCHAR(24) NOT NULL DEFAULT '',
        actor_id        UUID,
        actor_email     VARCHAR(160) NOT NULL DEFAULT '',
        actor_name      VARCHAR(160) NOT NULL DEFAULT '',
        actor_role      VARCHAR(64) NOT NULL DEFAULT '',
        notes           TEXT NOT NULL DEFAULT '',
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ops_lost_found_org_prop_status
        ON ops.lost_and_found (organization_id, property_id, status, created_at DESC);
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ops_lost_found_events_item
        ON ops.lost_and_found_events (organization_id, item_id, created_at DESC);
    """,
    """
    ALTER TABLE ops.lost_and_found_events ENABLE ROW LEVEL SECURITY;
    """,
    """
    DO $$
    BEGIN
        IF NOT EXISTS (
            SELECT 1 FROM pg_policies
            WHERE schemaname = 'ops'
              AND tablename = 'lost_and_found_events'
              AND policyname = 'tenant_rls_ops_lost_found_events'
        ) THEN
            CREATE POLICY tenant_rls_ops_lost_found_events ON ops.lost_and_found_events
                USING (organization_id::text = NULLIF(current_setting('app.current_org_id', true), ''))
                WITH CHECK (organization_id::text = NULLIF(current_setting('app.current_org_id', true), ''));
        END IF;
    END $$;
    """,
)


async def ensure_phase20_r7_schema(session: AsyncSession) -> None:
    """Idempotently ensure R7 Lost & Found register columns, custody timeline table, indexes, and RLS exist."""
    ready = (
        await session.execute(
            text(
                """
                SELECT (to_regclass('ops.lost_and_found_events') IS NOT NULL)
                   AND EXISTS (
                       SELECT 1 FROM information_schema.columns
                       WHERE table_schema = 'ops'
                         AND table_name = 'lost_and_found'
                         AND column_name = 'storage_location'
                   )
                   AND EXISTS (
                       SELECT 1 FROM pg_constraint
                       WHERE conrelid = 'ops.lost_and_found'::regclass
                         AND conname = 'chk_lost_and_found_status'
                   )
                """
            )
        )
    ).scalar()
    if ready:
        return
    for stmt in PHASE20_R7_DDL:
        await session.execute(text(stmt))
