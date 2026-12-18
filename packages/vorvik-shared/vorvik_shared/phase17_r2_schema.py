"""Phase 17 (RFQ R2) Schema: Enhanced Room Status Audit History, Canonical Statuses & RLS."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE17_R2_DDL: tuple[str, ...] = (
    """
    ALTER TABLE prop.room_status_history
        ADD COLUMN IF NOT EXISTS property_id UUID REFERENCES prop.properties(id) ON DELETE CASCADE,
        ADD COLUMN IF NOT EXISTS actor_email VARCHAR(160) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS actor_name VARCHAR(160) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS actor_role VARCHAR(64) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS reason TEXT NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS source VARCHAR(48) NOT NULL DEFAULT 'manual';
    """,
    """
    UPDATE prop.room_status_history h
    SET property_id = r.property_id
    FROM prop.rooms r
    WHERE h.room_id = r.id
      AND h.property_id IS NULL;
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_prop_room_status_history_room_time
        ON prop.room_status_history (organization_id, room_id, changed_at DESC);
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_prop_room_status_history_prop_time
        ON prop.room_status_history (organization_id, property_id, changed_at DESC);
    """,
    # Normalize any legacy Out of Order flags cleanly into canonical R2 Blocked status without dropping data
    """
    UPDATE prop.rooms
    SET operational_status = 'Blocked'
    WHERE operational_status = 'Out of Order';
    """,
    """
    UPDATE prop.rooms
    SET occupancy = 'Blocked'
    WHERE occupancy = 'Out of Order';
    """,
    """
    ALTER TABLE prop.room_status_history ENABLE ROW LEVEL SECURITY;
    """,
    """
    DO $$
    BEGIN
        IF NOT EXISTS (
            SELECT 1 FROM pg_policies
            WHERE schemaname = 'prop'
              AND tablename = 'room_status_history'
              AND policyname = 'tenant_rls_room_status_history'
        ) THEN
            CREATE POLICY tenant_rls_room_status_history ON prop.room_status_history
                USING (organization_id::text = NULLIF(current_setting('app.current_org_id', true), ''))
                WITH CHECK (organization_id::text = NULLIF(current_setting('app.current_org_id', true), ''));
        END IF;
    END $$;
    """,
)


async def ensure_phase17_r2_schema(session: AsyncSession) -> None:
    """Idempotently ensure R2 status history audit columns, indexes, and RLS policy exist."""
    ready = (
        await session.execute(
            text(
                """
                SELECT EXISTS (
                    SELECT 1 FROM information_schema.columns
                    WHERE table_schema = 'prop'
                      AND table_name = 'room_status_history'
                      AND column_name = 'reason'
                ) AND EXISTS (
                    SELECT 1 FROM information_schema.columns
                    WHERE table_schema = 'prop'
                      AND table_name = 'room_status_history'
                      AND column_name = 'actor_email'
                )
                """
            )
        )
    ).scalar()
    if ready:
        return
    for stmt in PHASE17_R2_DDL:
        await session.execute(text(stmt))
