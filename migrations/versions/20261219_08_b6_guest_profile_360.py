"""B6 Guest Profile Database: Identity Indexing, Guest 360 Fields, Notes Timeline & Blacklist Audit.

Revision ID: 20261219_08
Revises: 20261219_07
Create Date: 2026-12-19
"""
from __future__ import annotations

from alembic import op

from vorvik_shared.phase25_b6_schema import PHASE25_B6_DDL

revision = "20261219_08"
down_revision = "20261219_07"
branch_labels = None
depends_on = None


def upgrade() -> None:
    for sql in PHASE25_B6_DDL:
        op.execute(sql)


def downgrade() -> None:
    op.execute("DROP POLICY IF EXISTS tenant_rls_gst_guest_notes ON gst.guest_notes")
    op.execute("DROP INDEX IF EXISTS gst.idx_gst_guest_notes_lookup")
    op.execute("DROP TABLE IF EXISTS gst.guest_notes")
    op.execute("DROP INDEX IF EXISTS gst.idx_gst_guests_org_dnr")
    op.execute("DROP INDEX IF EXISTS gst.idx_gst_guests_org_id_number")
    op.execute(
        """
        ALTER TABLE gst.guests
            DROP COLUMN IF EXISTS updated_at,
            DROP COLUMN IF EXISTS blacklisted_by,
            DROP COLUMN IF EXISTS blacklisted_at,
            DROP COLUMN IF EXISTS marketing_opt_in,
            DROP COLUMN IF EXISTS vehicle_plate,
            DROP COLUMN IF EXISTS emergency_contact,
            DROP COLUMN IF EXISTS company_name,
            DROP COLUMN IF EXISTS gender,
            DROP COLUMN IF EXISTS date_of_birth
        """
    )
