"""Phase 25 (RFQ B6): Enterprise Guest 360 Profile Database, Identity Indexing, Preferences, Blacklist & Notes Timeline."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE25_B6_DDL: tuple[str, ...] = (
    # 1. Extended demographic, corporate, identity & blacklist audit columns on gst.guests
    """
    ALTER TABLE gst.guests
        ADD COLUMN IF NOT EXISTS date_of_birth      DATE,
        ADD COLUMN IF NOT EXISTS gender             VARCHAR(24) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS company_name       VARCHAR(160) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS emergency_contact  VARCHAR(160) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS vehicle_plate      VARCHAR(32) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS marketing_opt_in   BOOLEAN NOT NULL DEFAULT FALSE,
        ADD COLUMN IF NOT EXISTS blacklisted_at     TIMESTAMPTZ,
        ADD COLUMN IF NOT EXISTS blacklisted_by     VARCHAR(160) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
    """,
    # 2. Fast NIC / Passport & Blacklist lookup indexes
    """
    CREATE INDEX IF NOT EXISTS idx_gst_guests_org_id_number
        ON gst.guests (organization_id, LOWER(id_number))
        WHERE id_number <> ''
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_gst_guests_org_dnr
        ON gst.guests (organization_id, do_not_rent)
        WHERE do_not_rent = TRUE
    """,
    # 3. Chronological Guest Notes & Security Alerts timeline (Opera / Mews Notes)
    """
    CREATE TABLE IF NOT EXISTS gst.guest_notes (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        guest_code      VARCHAR(32) NOT NULL,
        category        VARCHAR(32) NOT NULL DEFAULT 'General',
        note            TEXT NOT NULL,
        is_pinned       BOOLEAN NOT NULL DEFAULT FALSE,
        created_by      VARCHAR(160) NOT NULL DEFAULT 'staff',
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_gst_guest_notes_lookup
        ON gst.guest_notes (organization_id, guest_code, is_pinned DESC, created_at DESC)
    """,
    # 4. Strict tenant RLS policy on gst.guest_notes
    "ALTER TABLE gst.guest_notes ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_gst_guest_notes ON gst.guest_notes",
    """
    CREATE POLICY tenant_rls_gst_guest_notes ON gst.guest_notes
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
)


async def ensure_phase25_b6_schema(session: AsyncSession) -> None:
    """Idempotently ensure Phase 25 B6 guest profile columns, indexes, notes table & RLS exist."""
    ready = (
        await session.execute(
            text(
                """
                SELECT (
                    to_regclass('gst.guest_notes') IS NOT NULL
                    AND EXISTS (
                        SELECT 1 FROM information_schema.columns
                        WHERE table_schema = 'gst' AND table_name = 'guests' AND column_name = 'blacklisted_by'
                    )
                )
                """
            )
        )
    ).scalar()
    if ready:
        return

    for stmt in PHASE25_B6_DDL:
        await session.execute(text(stmt))
