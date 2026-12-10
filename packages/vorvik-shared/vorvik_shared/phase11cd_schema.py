"""Idempotent Phase 11C + 11D (Day-Use, Group Check-In, Linen & Laundry Vendor Tracker) schema guard."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE11CD_DDL: tuple[str, ...] = (
    # Phase 11C: Day-Use & Group Booking columns on res.reservations
    """
    ALTER TABLE res.reservations
        ADD COLUMN IF NOT EXISTS stay_type VARCHAR(16) NOT NULL DEFAULT 'overnight',
        ADD COLUMN IF NOT EXISTS day_use_start_time VARCHAR(10) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS day_use_end_time VARCHAR(10) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS group_code VARCHAR(32) NOT NULL DEFAULT ''
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_res_reservations_org_group
        ON res.reservations (organization_id, group_code)
        WHERE group_code <> ''
    """,
    # Phase 11D: Linen Inventory & Laundry Vendor Batches
    """
    CREATE TABLE IF NOT EXISTS ops.linen_items (
        id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id     UUID NOT NULL,
        property_id         UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        item_name           VARCHAR(160) NOT NULL,
        category            VARCHAR(64) NOT NULL DEFAULT 'Bedding',
        total_stock         INT NOT NULL DEFAULT 0,
        in_house_clean      INT NOT NULL DEFAULT 0,
        in_house_dirty      INT NOT NULL DEFAULT 0,
        at_laundry          INT NOT NULL DEFAULT 0,
        damaged_lost        INT NOT NULL DEFAULT 0,
        replacement_cost    NUMERIC(10,2) NOT NULL DEFAULT 0.00,
        updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS idx_ops_linen_org_prop_name
        ON ops.linen_items (organization_id, property_id, LOWER(item_name))
    """,
    """
    CREATE TABLE IF NOT EXISTS ops.laundry_batches (
        id                   UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id      UUID NOT NULL,
        property_id          UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        batch_code           VARCHAR(32) NOT NULL UNIQUE,
        vendor_name          VARCHAR(160) NOT NULL,
        vendor_phone         VARCHAR(40) NOT NULL DEFAULT '',
        sent_date            DATE NOT NULL DEFAULT CURRENT_DATE,
        expected_return_date DATE,
        status               VARCHAR(24) NOT NULL DEFAULT 'sent' CHECK (status IN ('sent', 'partial_return', 'returned')),
        items_sent           JSONB NOT NULL DEFAULT '[]'::jsonb,
        items_returned       JSONB NOT NULL DEFAULT '[]'::jsonb,
        total_sent_qty       INT NOT NULL DEFAULT 0,
        total_returned_qty   INT NOT NULL DEFAULT 0,
        discrepancy_count    INT NOT NULL DEFAULT 0,
        laundry_cost         NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        notes                TEXT NOT NULL DEFAULT '',
        sent_by              VARCHAR(160) NOT NULL DEFAULT '',
        received_by          VARCHAR(160) NOT NULL DEFAULT '',
        received_at          TIMESTAMPTZ,
        created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ops_laundry_batches_org_prop_status
        ON ops.laundry_batches (organization_id, property_id, status, created_at DESC)
    """,
    # Strict PostgreSQL RLS on Linen & Laundry tables
    "ALTER TABLE ops.linen_items ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_ops_linen_items ON ops.linen_items",
    """
    CREATE POLICY tenant_rls_ops_linen_items ON ops.linen_items
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    "ALTER TABLE ops.laundry_batches ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_ops_laundry_batches ON ops.laundry_batches",
    """
    CREATE POLICY tenant_rls_ops_laundry_batches ON ops.laundry_batches
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
)


async def ensure_phase11cd_schema(session: AsyncSession) -> None:
    """Idempotently create Phase 11C/11D schema with fast-path to prevent concurrent DDL locks."""
    ready = (
        await session.execute(
            text(
                """
                SELECT (
                    to_regclass('ops.linen_items') IS NOT NULL
                    AND to_regclass('ops.laundry_batches') IS NOT NULL
                    AND EXISTS (
                        SELECT 1 FROM information_schema.columns
                        WHERE table_schema = 'res' AND table_name = 'reservations' AND column_name = 'group_code'
                    )
                )
                """
            )
        )
    ).scalar()
    if ready:
        return
    for ddl in PHASE11CD_DDL:
        await session.execute(text(ddl))
