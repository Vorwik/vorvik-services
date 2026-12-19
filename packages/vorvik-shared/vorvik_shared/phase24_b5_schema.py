"""Phase 24 (RFQ B5): Master Group Bookings, Master Folios, Billing Routing & Bulk Operations."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE24_B5_DDL: tuple[str, ...] = (
    # 1. Master Group & Event Bookings registry (Opera / Cloudbeds / Mews Block Header)
    """
    CREATE TABLE IF NOT EXISTS res.group_bookings (
        id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id     UUID NOT NULL,
        property_id         UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        group_code          VARCHAR(32) NOT NULL UNIQUE,
        group_name          VARCHAR(160) NOT NULL,
        event_type          VARCHAR(48) NOT NULL DEFAULT 'Event',
        company_name        VARCHAR(160) NOT NULL DEFAULT '',
        lead_guest_name     VARCHAR(160) NOT NULL DEFAULT '',
        lead_email          VARCHAR(255) NOT NULL DEFAULT 'group@guest.local',
        lead_phone          VARCHAR(64) NOT NULL DEFAULT '',
        check_in_date       DATE NOT NULL,
        check_out_date      DATE NOT NULL,
        cutoff_date         DATE,
        status              VARCHAR(32) NOT NULL DEFAULT 'Confirmed'
                            CHECK (status IN (
                                'Tentative',
                                'Confirmed',
                                'Partially Checked In',
                                'Checked In',
                                'Partially Checked Out',
                                'Checked Out',
                                'Cancelled',
                                'No-Show'
                            )),
        billing_mode        VARCHAR(32) NOT NULL DEFAULT 'master_consolidated'
                            CHECK (billing_mode IN ('master_consolidated', 'split_per_room', 'hybrid_master_rooms')),
        master_folio_id     UUID,
        master_folio_code   VARCHAR(32) NOT NULL DEFAULT '',
        package_code        VARCHAR(32) NOT NULL DEFAULT '',
        promo_code          VARCHAR(32) NOT NULL DEFAULT '',
        group_discount_pct  NUMERIC(5,2) NOT NULL DEFAULT 0.00,
        rate_mode           VARCHAR(16) NOT NULL DEFAULT 'custom',
        notes               TEXT NOT NULL DEFAULT '',
        status_reason       TEXT NOT NULL DEFAULT '',
        created_by          VARCHAR(160) NOT NULL DEFAULT 'staff',
        created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_res_group_bookings_org_prop
        ON res.group_bookings (organization_id, property_id, status, check_in_date DESC)
    """,
    # 2. Foreign-key linkage from res.reservations -> res.group_bookings + Group Billing Mode flags on bil.folios
    """
    ALTER TABLE res.reservations
        ADD COLUMN IF NOT EXISTS group_id UUID REFERENCES res.group_bookings(id) ON DELETE SET NULL
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_res_reservations_group_id
        ON res.reservations (group_id)
        WHERE group_id IS NOT NULL
    """,
    """
    ALTER TABLE bil.folios
        ADD COLUMN IF NOT EXISTS group_code      VARCHAR(32) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS is_master_folio BOOLEAN NOT NULL DEFAULT FALSE
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_bil_folios_group_code
        ON bil.folios (organization_id, group_code)
        WHERE group_code <> ''
    """,
    # 3. Strict tenant RLS policy on res.group_bookings
    "ALTER TABLE res.group_bookings ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_res_group_bookings ON res.group_bookings",
    """
    CREATE POLICY tenant_rls_res_group_bookings ON res.group_bookings
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
)


async def ensure_phase24_b5_schema(session: AsyncSession) -> None:
    """Idempotently ensure Phase 24 B5 master group bookings, master folio columns & RLS exist."""
    ready = (
        await session.execute(
            text(
                """
                SELECT (
                    to_regclass('res.group_bookings') IS NOT NULL
                    AND EXISTS (
                        SELECT 1 FROM information_schema.columns
                        WHERE table_schema = 'res' AND table_name = 'reservations' AND column_name = 'group_id'
                    )
                    AND EXISTS (
                        SELECT 1 FROM information_schema.columns
                        WHERE table_schema = 'bil' AND table_name = 'folios' AND column_name = 'is_master_folio'
                    )
                )
                """
            )
        )
    ).scalar()
    if ready:
        return

    for stmt in PHASE24_B5_DDL:
        await session.execute(text(stmt))
