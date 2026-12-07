"""Phase 2 Tape Chart & Real Stay Lifecycle: room_blocks (btree_gist), maintenance_tickets, guest ID/DNR, reservation dynamic pricing.

Revision ID: 20261209_01
Revises: 20261208_01
Create Date: 2026-12-09
"""
from __future__ import annotations

from alembic import op

revision = "20261209_01"
down_revision = "20261208_01"
branch_labels = None
depends_on = None

PHASE2_STATEMENTS: list[str] = [
    'CREATE EXTENSION IF NOT EXISTS "btree_gist"',
    "CREATE SEQUENCE IF NOT EXISTS ops.housekeeping_code_seq START WITH 200",
    "CREATE SEQUENCE IF NOT EXISTS ops.maintenance_code_seq START WITH 1001",
    "CREATE SEQUENCE IF NOT EXISTS bil.folio_code_seq START WITH 4100",
    """
    CREATE TABLE IF NOT EXISTS prop.room_blocks (
        id                    UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id       UUID NOT NULL,
        property_id           UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        room_id               UUID REFERENCES prop.rooms(id) ON DELETE CASCADE,
        room_number           VARCHAR(32) NOT NULL,
        block_type            VARCHAR(16) NOT NULL DEFAULT 'OOO',
        start_date            DATE NOT NULL,
        end_date              DATE NOT NULL,
        block_range           DATERANGE GENERATED ALWAYS AS (daterange(start_date, end_date, '[)')) STORED,
        reason                TEXT NOT NULL DEFAULT '',
        maintenance_ticket_id UUID,
        external_uid          VARCHAR(255),
        is_active             BOOLEAN NOT NULL DEFAULT TRUE,
        created_by            UUID,
        created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        CONSTRAINT chk_room_block_dates CHECK (end_date > start_date)
    )
    """,
    """
    DO $$
    BEGIN
        IF NOT EXISTS (
            SELECT 1 FROM pg_constraint WHERE conname = 'excl_room_blocks_no_overlap'
        ) THEN
            ALTER TABLE prop.room_blocks
            ADD CONSTRAINT excl_room_blocks_no_overlap
            EXCLUDE USING gist (
                property_id WITH =,
                room_number WITH =,
                block_range WITH &&
            ) WHERE (is_active = TRUE);
        END IF;
    END$$
    """,
    """
    CREATE TABLE IF NOT EXISTS ops.maintenance_tickets (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL,
        code            VARCHAR(32) NOT NULL UNIQUE,
        room_number     VARCHAR(32) NOT NULL,
        title           VARCHAR(160) NOT NULL,
        description     TEXT NOT NULL DEFAULT '',
        priority        VARCHAR(24) NOT NULL DEFAULT 'High',
        status          VARCHAR(24) NOT NULL DEFAULT 'Open',
        blocks_room     BOOLEAN NOT NULL DEFAULT FALSE,
        ooo_start_date  DATE,
        ooo_end_date    DATE,
        reported_by     VARCHAR(160) NOT NULL DEFAULT '',
        assigned_to     VARCHAR(160),
        resolved_at     TIMESTAMPTZ,
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    ALTER TABLE gst.guests
        ADD COLUMN IF NOT EXISTS id_type VARCHAR(32) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS id_number VARCHAR(80) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS nationality VARCHAR(80) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS address TEXT NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS vip_flag BOOLEAN NOT NULL DEFAULT FALSE,
        ADD COLUMN IF NOT EXISTS do_not_rent BOOLEAN NOT NULL DEFAULT FALSE,
        ADD COLUMN IF NOT EXISTS dnr_reason TEXT NOT NULL DEFAULT ''
    """,
    """
    ALTER TABLE res.reservations
        ADD COLUMN IF NOT EXISTS room_type_id UUID,
        ADD COLUMN IF NOT EXISTS promo_code VARCHAR(40),
        ADD COLUMN IF NOT EXISTS subtotal_amount NUMERIC(12,2) NOT NULL DEFAULT 0,
        ADD COLUMN IF NOT EXISTS discount_amount NUMERIC(12,2) NOT NULL DEFAULT 0,
        ADD COLUMN IF NOT EXISTS service_charge_amount NUMERIC(12,2) NOT NULL DEFAULT 0,
        ADD COLUMN IF NOT EXISTS total_amount NUMERIC(12,2) NOT NULL DEFAULT 0,
        ADD COLUMN IF NOT EXISTS nightly_breakdown JSONB NOT NULL DEFAULT '[]'::jsonb,
        ADD COLUMN IF NOT EXISTS special_requests TEXT NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS guest_id_type VARCHAR(32) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS guest_id_number VARCHAR(80) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS guest_nationality VARCHAR(80) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS guest_address TEXT NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS checked_in_at TIMESTAMPTZ,
        ADD COLUMN IF NOT EXISTS checked_out_at TIMESTAMPTZ
    """,
    "CREATE INDEX IF NOT EXISTS idx_room_blocks_org_prop ON prop.room_blocks (organization_id, property_id, start_date, end_date)",
    "CREATE INDEX IF NOT EXISTS idx_maint_org_prop ON ops.maintenance_tickets (organization_id, property_id, status)",
    "CREATE INDEX IF NOT EXISTS idx_res_org_prop_dates ON res.reservations (organization_id, property_id, check_in_date, check_out_date)",
]


def upgrade() -> None:
    for sql in PHASE2_STATEMENTS:
        op.execute(sql)


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS ops.maintenance_tickets")
    op.execute("DROP TABLE IF EXISTS prop.room_blocks")
