"""R4 Room Blocking (Maintenance & Owner Use) Audit Columns, Indexes & RLS.

Revision ID: 20261219_01
Revises: 20261218_02
Create Date: 2026-12-19
"""
from __future__ import annotations

from alembic import op

from vorvik_shared.phase18_r4_schema import PHASE18_R4_DDL

revision = "20261219_01"
down_revision = "20261218_02"
branch_labels = None
depends_on = None


def upgrade() -> None:
    for sql in PHASE18_R4_DDL:
        op.execute(sql)


def downgrade() -> None:
    op.execute("DROP POLICY IF EXISTS tenant_rls_room_blocks ON prop.room_blocks")
    op.execute("DROP INDEX IF EXISTS prop.idx_prop_room_blocks_room_dates")
    op.execute("DROP INDEX IF EXISTS prop.idx_prop_room_blocks_active_lookup")
    op.execute(
        """
        ALTER TABLE prop.room_blocks
            DROP COLUMN IF EXISTS release_reason,
            DROP COLUMN IF EXISTS released_by_email,
            DROP COLUMN IF EXISTS released_by,
            DROP COLUMN IF EXISTS released_at,
            DROP COLUMN IF EXISTS updated_at,
            DROP COLUMN IF EXISTS created_by_name,
            DROP COLUMN IF EXISTS created_by_email;
        """
    )
