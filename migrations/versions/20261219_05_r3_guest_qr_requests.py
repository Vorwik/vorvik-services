"""R3 Guest QR Self-Service Stay Requests (Extension, Early C/I, Late C/O, Room Upgrade, Express C/O).

Revision ID: 20261219_05
Revises: 20261219_04
Create Date: 2026-12-19
"""
from __future__ import annotations

from alembic import op

from vorvik_shared.phase22_r3_qr_schema import PHASE22_R3_QR_DDL

revision = "20261219_05"
down_revision = "20261219_04"
branch_labels = None
depends_on = None


def upgrade() -> None:
    for sql in PHASE22_R3_QR_DDL:
        op.execute(sql)


def downgrade() -> None:
    op.execute("DROP POLICY IF EXISTS tenant_rls_ops_stay_qr_requests ON ops.stay_qr_requests")
    op.execute("DROP INDEX IF EXISTS ops.idx_ops_stay_qr_req_res")
    op.execute("DROP INDEX IF EXISTS ops.idx_ops_stay_qr_req_prop_status")
    op.execute("DROP TABLE IF EXISTS ops.stay_qr_requests")
