"""Phase 5 Two-Way OTA iCal Sync & Channel Connections.

Revision ID: 20261212_01
Revises: 20261210_01
Create Date: 2026-12-12
"""
from __future__ import annotations

from alembic import op

from vorvik_shared.phase5_schema import PHASE5_DDL

revision = "20261212_01"
down_revision = "20261210_01"
branch_labels = None
depends_on = None


def upgrade() -> None:
    for sql in PHASE5_DDL:
        op.execute(sql)


def downgrade() -> None:
    op.execute("ALTER TABLE prop.room_blocks DROP COLUMN IF EXISTS external_uid")
    op.execute("ALTER TABLE prop.room_blocks DROP COLUMN IF EXISTS channel_connection_id")
    op.execute("DROP TABLE IF EXISTS res.channel_connections")
