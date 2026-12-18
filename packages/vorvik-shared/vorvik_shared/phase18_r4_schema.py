"""Phase 18 (RFQ R4) Schema: Room Blocking Audit Columns, Indexes & RLS for Maintenance / Owner Use."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE18_R4_DDL: tuple[str, ...] = (
    """
    ALTER TABLE prop.room_blocks
        ADD COLUMN IF NOT EXISTS created_by_email VARCHAR(160) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS created_by_name VARCHAR(160) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ,
        ADD COLUMN IF NOT EXISTS released_at TIMESTAMPTZ,
        ADD COLUMN IF NOT EXISTS released_by UUID,
        ADD COLUMN IF NOT EXISTS released_by_email VARCHAR(160) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS release_reason TEXT NOT NULL DEFAULT '';
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_prop_room_blocks_active_lookup
        ON prop.room_blocks (organization_id, property_id, is_active, start_date, end_date);
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_prop_room_blocks_room_dates
        ON prop.room_blocks (property_id, room_number, is_active, start_date, end_date);
    """,
    """
    ALTER TABLE prop.room_blocks ENABLE ROW LEVEL SECURITY;
    """,
    """
    DO $$
    BEGIN
        IF NOT EXISTS (
            SELECT 1 FROM pg_policies
            WHERE schemaname = 'prop'
              AND tablename = 'room_blocks'
              AND policyname = 'tenant_rls_room_blocks'
        ) THEN
            CREATE POLICY tenant_rls_room_blocks ON prop.room_blocks
                USING (organization_id::text = NULLIF(current_setting('app.current_org_id', true), ''))
                WITH CHECK (organization_id::text = NULLIF(current_setting('app.current_org_id', true), ''));
        END IF;
    END $$;
    """,
)


async def ensure_phase18_r4_schema(session: AsyncSession) -> None:
    """Idempotently ensure R4 room_blocks audit columns, indexes, and RLS policy exist."""
    ready = (
        await session.execute(
            text(
                """
                SELECT EXISTS (
                    SELECT 1 FROM information_schema.columns
                    WHERE table_schema = 'prop'
                      AND table_name = 'room_blocks'
                      AND column_name = 'release_reason'
                ) AND EXISTS (
                    SELECT 1 FROM information_schema.columns
                    WHERE table_schema = 'prop'
                      AND table_name = 'room_blocks'
                      AND column_name = 'created_by_email'
                )
                """
            )
        )
    ).scalar()
    if ready:
        return
    for stmt in PHASE18_R4_DDL:
        await session.execute(text(stmt))
