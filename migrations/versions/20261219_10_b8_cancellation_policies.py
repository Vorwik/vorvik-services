"""B8 Cancellation Policy Engine: Tiered Rules, Penalty Fee & Auto Refund Tracking.

Revision ID: 20261219_10
Revises: 20261219_09
Create Date: 2026-12-19
"""
from __future__ import annotations

from alembic import op

from vorvik_shared.phase27_b8_schema import PHASE27_B8_DDL

revision = "20261219_10"
down_revision = "20261219_09"
branch_labels = None
depends_on = None


def upgrade() -> None:
    for sql in PHASE27_B8_DDL:
        op.execute(sql)


def downgrade() -> None:
    op.execute("DROP POLICY IF EXISTS tenant_rls_prop_cancellation_policies ON prop.cancellation_policies")
    op.execute(
        """
        ALTER TABLE res.reservations
            DROP COLUMN IF EXISTS cancelled_at,
            DROP COLUMN IF EXISTS refund_amount,
            DROP COLUMN IF EXISTS cancellation_fee_amount,
            DROP COLUMN IF EXISTS cancellation_policy_name,
            DROP COLUMN IF EXISTS cancellation_policy_id
        """
    )
    op.execute("DROP INDEX IF EXISTS prop.idx_prop_cancel_policies_lookup")
    op.execute("DROP TABLE IF EXISTS prop.cancellation_policies")
