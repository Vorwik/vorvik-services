"""Idempotent Phase 12C (Guest Merge, Accompanying Guests, HK Photo Proof, Amenity Audits & Weekly Staff Roster) schema guard."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE12C_DDL: tuple[str, ...] = (
    """
    ALTER TABLE ops.housekeeping_tasks
        ADD COLUMN IF NOT EXISTS completion_photo_url TEXT NOT NULL DEFAULT ''
    """,
    """
    CREATE TABLE IF NOT EXISTS ops.accompanying_guests (
        id               UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id  UUID NOT NULL,
        property_id      UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        reservation_code VARCHAR(32) NOT NULL,
        full_name        VARCHAR(160) NOT NULL,
        id_type          VARCHAR(32) NOT NULL DEFAULT 'Passport',
        id_number        VARCHAR(80) NOT NULL DEFAULT '',
        nationality      VARCHAR(80) NOT NULL DEFAULT '',
        relationship     VARCHAR(64) NOT NULL DEFAULT 'Companion',
        created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ops_accomp_guests_res
        ON ops.accompanying_guests (organization_id, reservation_code)
    """,
    """
    CREATE TABLE IF NOT EXISTS ops.room_amenity_logs (
        id                     UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id        UUID NOT NULL,
        property_id            UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        room_number            VARCHAR(32) NOT NULL,
        housekeeping_task_code VARCHAR(32) NOT NULL DEFAULT '',
        item_name              VARCHAR(120) NOT NULL,
        qty_used               INT NOT NULL DEFAULT 1 CHECK (qty_used > 0),
        charged_to_folio       BOOLEAN NOT NULL DEFAULT FALSE,
        logged_by              VARCHAR(160) NOT NULL DEFAULT '',
        created_at             TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ops_amenity_logs_prop_created
        ON ops.room_amenity_logs (organization_id, property_id, created_at DESC)
    """,
    """
    CREATE TABLE IF NOT EXISTS ops.staff_shifts_roster (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        staff_name      VARCHAR(160) NOT NULL,
        department      VARCHAR(64) NOT NULL DEFAULT 'Front Desk',
        shift_date      DATE NOT NULL,
        shift_slot      VARCHAR(24) NOT NULL DEFAULT 'Morning',
        notes           VARCHAR(200) NOT NULL DEFAULT '',
        updated_by      VARCHAR(160) NOT NULL DEFAULT '',
        updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (property_id, staff_name, shift_date)
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ops_staff_roster_prop_date
        ON ops.staff_shifts_roster (organization_id, property_id, shift_date)
    """,
    # Strict PostgreSQL RLS
    "ALTER TABLE ops.accompanying_guests ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_ops_accompanying_guests ON ops.accompanying_guests",
    """
    CREATE POLICY tenant_rls_ops_accompanying_guests ON ops.accompanying_guests
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    "ALTER TABLE ops.room_amenity_logs ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_ops_room_amenity_logs ON ops.room_amenity_logs",
    """
    CREATE POLICY tenant_rls_ops_room_amenity_logs ON ops.room_amenity_logs
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    "ALTER TABLE ops.staff_shifts_roster ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_ops_staff_shifts_roster ON ops.staff_shifts_roster",
    """
    CREATE POLICY tenant_rls_ops_staff_shifts_roster ON ops.staff_shifts_roster
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
)


async def ensure_phase12c_schema(session: AsyncSession) -> None:
    """Idempotently create Phase 12C tables/columns with fast-path check."""
    ready = (
        await session.execute(
            text(
                """
                SELECT (
                    to_regclass('ops.accompanying_guests') IS NOT NULL
                    AND to_regclass('ops.room_amenity_logs') IS NOT NULL
                    AND to_regclass('ops.staff_shifts_roster') IS NOT NULL
                    AND EXISTS (
                        SELECT 1 FROM information_schema.columns
                        WHERE table_schema = 'ops' AND table_name = 'housekeeping_tasks' AND column_name = 'completion_photo_url'
                    )
                )
                """
            )
        )
    ).scalar()
    if ready:
        return
    for ddl in PHASE12C_DDL:
        await session.execute(text(ddl))
