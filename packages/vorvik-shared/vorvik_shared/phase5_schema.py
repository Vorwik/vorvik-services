"""Idempotent Phase 5 schema guard for Two-Way OTA iCal Sync & Channex-ready channel connections."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE5_DDL: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS res.channel_connections (
        id               UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id  UUID NOT NULL,
        property_id      UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        room_number      VARCHAR(32) NOT NULL,
        channel_name     VARCHAR(40) NOT NULL DEFAULT 'booking_com',
        provider_type    VARCHAR(24) NOT NULL DEFAULT 'ical',
        label            VARCHAR(120) NOT NULL DEFAULT '',
        export_token     VARCHAR(64) NOT NULL UNIQUE,
        import_url       TEXT NOT NULL DEFAULT '',
        last_synced_at   TIMESTAMPTZ,
        last_sync_status VARCHAR(24) NOT NULL DEFAULT 'Never',
        last_sync_events INT NOT NULL DEFAULT 0,
        collision_count  INT NOT NULL DEFAULT 0,
        last_error       TEXT NOT NULL DEFAULT '',
        is_active        BOOLEAN NOT NULL DEFAULT TRUE,
        created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_channel_conn_org_prop ON res.channel_connections (organization_id, property_id, room_number)",
    "CREATE INDEX IF NOT EXISTS idx_channel_conn_token ON res.channel_connections (export_token)",
    """
    ALTER TABLE prop.room_blocks
        ADD COLUMN IF NOT EXISTS channel_connection_id UUID,
        ADD COLUMN IF NOT EXISTS external_uid VARCHAR(255) NOT NULL DEFAULT ''
    """,
    "CREATE INDEX IF NOT EXISTS idx_room_blocks_channel ON prop.room_blocks (channel_connection_id) WHERE channel_connection_id IS NOT NULL",
    """
    DO $$
    BEGIN
        ALTER TABLE prop.room_blocks DROP CONSTRAINT IF EXISTS excl_room_blocks_no_overlap;
        ALTER TABLE prop.room_blocks
            ADD CONSTRAINT excl_room_blocks_no_overlap
            EXCLUDE USING gist (
                property_id WITH =,
                room_number WITH =,
                block_range WITH &&
            ) WHERE (is_active = TRUE AND block_type = 'OOO');
    EXCEPTION WHEN duplicate_object THEN NULL;
    END$$
    """,
)


_PHASE5_READY = False


async def ensure_phase5_schema(session: AsyncSession) -> None:
    """Idempotently ensure Phase 5 OTA iCal schema without taking DDL locks when ready."""
    global _PHASE5_READY
    if _PHASE5_READY:
        return
    ready = (
        await session.execute(
            text(
                """
                SELECT (
                    to_regclass('res.channel_connections') IS NOT NULL
                    AND EXISTS (
                        SELECT 1 FROM information_schema.columns
                        WHERE table_schema = 'prop' AND table_name = 'room_blocks' AND column_name = 'channel_connection_id'
                    )
                    AND EXISTS (
                        SELECT 1 FROM pg_constraint
                        WHERE conname = 'excl_room_blocks_no_overlap'
                          AND pg_get_constraintdef(oid) ILIKE '%block_type%'
                    )
                )
                """
            )
        )
    ).scalar()
    if ready:
        _PHASE5_READY = True
        return
    for sql in PHASE5_DDL:
        await session.execute(text(sql))
    _PHASE5_READY = True
