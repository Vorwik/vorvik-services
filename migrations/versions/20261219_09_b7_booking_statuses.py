"""B7 Booking Statuses: Pending, Awaiting payment, Confirmed, Checked-in, Checked-out, Cancelled, No-show.

Revision ID: 20261219_09
Revises: 20261219_08
Create Date: 2026-12-19
"""
from __future__ import annotations

from alembic import op

from vorvik_shared.phase26_b7_schema import PHASE26_B7_DDL

revision = "20261219_09"
down_revision = "20261219_08"
branch_labels = None
depends_on = None


def upgrade() -> None:
    for sql in PHASE26_B7_DDL:
        op.execute(sql)


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS res.idx_res_reservations_status_lookup")
    op.execute(
        """
        ALTER TABLE res.reservations
            DROP COLUMN IF EXISTS status_updated_by,
            DROP COLUMN IF EXISTS status_updated_at,
            DROP COLUMN IF EXISTS awaiting_payment_deadline
        """
    )
