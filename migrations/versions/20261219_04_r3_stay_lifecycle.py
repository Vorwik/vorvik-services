"""R3 Stay Lifecycle Policies, Early Check-In / Late Check-Out Fees & Stay Event Trail.

Revision ID: 20261219_04
Revises: 20261219_03
Create Date: 2026-12-19
"""
from __future__ import annotations

from alembic import op

from vorvik_shared.phase21_r3_schema import PHASE21_R3_DDL

revision = "20261219_04"
down_revision = "20261219_03"
branch_labels = None
depends_on = None


def upgrade() -> None:
    for sql in PHASE21_R3_DDL:
        op.execute(sql)


def downgrade() -> None:
    op.execute("DROP POLICY IF EXISTS tenant_rls_ops_stay_events ON ops.stay_events")
    op.execute("DROP INDEX IF EXISTS ops.idx_ops_stay_events_prop_created")
    op.execute("DROP INDEX IF EXISTS ops.idx_ops_stay_events_res")
    op.execute("DROP TABLE IF EXISTS ops.stay_events")
    op.execute(
        """
        ALTER TABLE ops.front_desk_items
            DROP COLUMN IF EXISTS late_checkout_fee,
            DROP COLUMN IF EXISTS late_checkout_time,
            DROP COLUMN IF EXISTS late_checkout_approved,
            DROP COLUMN IF EXISTS early_checkin_fee,
            DROP COLUMN IF EXISTS early_checkin_time,
            DROP COLUMN IF EXISTS early_checkin_approved;
        """
    )
    op.execute(
        """
        ALTER TABLE res.reservations
            DROP COLUMN IF EXISTS room_move_count,
            DROP COLUMN IF EXISTS late_checkout_fee,
            DROP COLUMN IF EXISTS late_checkout_time,
            DROP COLUMN IF EXISTS late_checkout_approved,
            DROP COLUMN IF EXISTS early_checkin_fee,
            DROP COLUMN IF EXISTS early_checkin_time,
            DROP COLUMN IF EXISTS early_checkin_approved;
        """
    )
    op.execute(
        """
        ALTER TABLE prop.properties
            DROP COLUMN IF EXISTS late_checkout_cutoff_time,
            DROP COLUMN IF EXISTS late_checkout_fee_value,
            DROP COLUMN IF EXISTS late_checkout_fee_type,
            DROP COLUMN IF EXISTS early_checkin_fee_value,
            DROP COLUMN IF EXISTS early_checkin_fee_type;
        """
    )
