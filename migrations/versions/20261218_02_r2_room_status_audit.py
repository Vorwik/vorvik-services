"""R2 Live Room Status Management, Canonical 8 Statuses & Enhanced Audit History.

Revision ID: 20261218_02
Revises: 20261218_01
Create Date: 2026-12-18
"""
from __future__ import annotations

from alembic import op

from vorvik_shared.phase17_r2_schema import PHASE17_R2_DDL

revision = "20261218_02"
down_revision = "20261218_01"
branch_labels = None
depends_on = None


def upgrade() -> None:
    for sql in PHASE17_R2_DDL:
        op.execute(sql)


def downgrade() -> None:
    op.execute("DROP POLICY IF EXISTS tenant_rls_room_status_history ON prop.room_status_history")
    op.execute("DROP INDEX IF EXISTS prop.idx_prop_room_status_history_prop_time")
    op.execute("DROP INDEX IF EXISTS prop.idx_prop_room_status_history_room_time")
    op.execute(
        """
        ALTER TABLE prop.room_status_history
            DROP COLUMN IF EXISTS source,
            DROP COLUMN IF EXISTS reason,
            DROP COLUMN IF EXISTS actor_role,
            DROP COLUMN IF EXISTS actor_name,
            DROP COLUMN IF EXISTS actor_email,
            DROP COLUMN IF EXISTS property_id;
        """
    )
