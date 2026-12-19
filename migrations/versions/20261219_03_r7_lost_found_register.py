"""R7 Enterprise Lost & Found Register, Custody Chain & Retention Schema.

Revision ID: 20261219_03
Revises: 20261219_02
Create Date: 2026-12-19
"""
from __future__ import annotations

from alembic import op

from vorvik_shared.phase20_r7_schema import PHASE20_R7_DDL

revision = "20261219_03"
down_revision = "20261219_02"
branch_labels = None
depends_on = None


def upgrade() -> None:
    for sql in PHASE20_R7_DDL:
        op.execute(sql)


def downgrade() -> None:
    op.execute("DROP POLICY IF EXISTS tenant_rls_ops_lost_found_events ON ops.lost_and_found_events")
    op.execute("DROP INDEX IF EXISTS ops.idx_ops_lost_found_events_item")
    op.execute("DROP INDEX IF EXISTS ops.idx_ops_lost_found_org_prop_status")
    op.execute("DROP TABLE IF EXISTS ops.lost_and_found_events")
    op.execute("ALTER TABLE ops.lost_and_found DROP CONSTRAINT IF EXISTS chk_lost_and_found_status")
    op.execute(
        """
        ALTER TABLE ops.lost_and_found
            DROP COLUMN IF EXISTS photo_url,
            DROP COLUMN IF EXISTS disposal_reason,
            DROP COLUMN IF EXISTS disposed_at,
            DROP COLUMN IF EXISTS disposed_by,
            DROP COLUMN IF EXISTS handover_by,
            DROP COLUMN IF EXISTS shipping_address,
            DROP COLUMN IF EXISTS tracking_number,
            DROP COLUMN IF EXISTS handover_method,
            DROP COLUMN IF EXISTS claimant_id_number,
            DROP COLUMN IF EXISTS claimant_id_type,
            DROP COLUMN IF EXISTS contacted_by,
            DROP COLUMN IF EXISTS contacted_at,
            DROP COLUMN IF EXISTS found_at,
            DROP COLUMN IF EXISTS guest_phone,
            DROP COLUMN IF EXISTS guest_email,
            DROP COLUMN IF EXISTS reservation_code,
            DROP COLUMN IF EXISTS retention_until,
            DROP COLUMN IF EXISTS storage_location,
            DROP COLUMN IF EXISTS is_valuable,
            DROP COLUMN IF EXISTS category;
        """
    )
    op.execute(
        """
        ALTER TABLE ops.lost_and_found
            ADD CONSTRAINT chk_lost_and_found_status
            CHECK (status IN ('stored', 'claimed', 'disposed'));
        """
    )
