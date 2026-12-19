"""Complete F&B POS, KOT, BOT, Inventory, Cash Shifts, QR & Mobile Suite.

Revision ID: 20261219_11
Revises: 20261219_10
Create Date: 2026-12-19
"""
from __future__ import annotations

from alembic import op

from vorvik_shared.phase28_fnb_schema import ALL_PHASE28_FNB_DDL

revision = "20261219_11"
down_revision = "20261219_10"
branch_labels = None
depends_on = None


def upgrade() -> None:
    for sql in ALL_PHASE28_FNB_DDL:
        op.execute(sql)


def downgrade() -> None:
    op.execute(
        """
        ALTER TABLE IF EXISTS kit.inventory_items
            DROP COLUMN IF EXISTS prevent_negative_stock,
            DROP COLUMN IF EXISTS expiry_date,
            DROP COLUMN IF EXISTS storage_location,
            DROP COLUMN IF EXISTS conversion_factor,
            DROP COLUMN IF EXISTS purchase_unit,
            DROP COLUMN IF EXISTS sku
        """
    )
    op.execute("DROP SCHEMA IF EXISTS fnb CASCADE")
