"""B5 Group & Bulk Bookings: Master Group Registry, Master Folio Routing & Rooming List.

Revision ID: 20261219_07
Revises: 20261219_06
Create Date: 2026-12-19
"""
from __future__ import annotations

from alembic import op

from vorvik_shared.phase24_b5_schema import PHASE24_B5_DDL

revision = "20261219_07"
down_revision = "20261219_06"
branch_labels = None
depends_on = None


def upgrade() -> None:
    for sql in PHASE24_B5_DDL:
        op.execute(sql)


def downgrade() -> None:
    op.execute("DROP POLICY IF EXISTS tenant_rls_res_group_bookings ON res.group_bookings")
    op.execute("DROP INDEX IF EXISTS bil.idx_bil_folios_group_code")
    op.execute(
        """
        ALTER TABLE bil.folios
            DROP COLUMN IF EXISTS is_master_folio,
            DROP COLUMN IF EXISTS group_code
        """
    )
    op.execute("DROP INDEX IF EXISTS res.idx_res_reservations_group_id")
    op.execute(
        """
        ALTER TABLE res.reservations
            DROP COLUMN IF EXISTS group_id
        """
    )
    op.execute("DROP INDEX IF EXISTS res.idx_res_group_bookings_org_prop")
    op.execute("DROP TABLE IF EXISTS res.group_bookings")
