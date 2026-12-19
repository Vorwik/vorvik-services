"""B4 Rate Management: Occupancy Pricing, Stackable Special Offers, Packages & Promo Rules.

Revision ID: 20261219_06
Revises: 20261219_05
Create Date: 2026-12-19
"""
from __future__ import annotations

from alembic import op

from vorvik_shared.phase23_b4_schema import PHASE23_B4_DDL

revision = "20261219_06"
down_revision = "20261219_05"
branch_labels = None
depends_on = None


def upgrade() -> None:
    for sql in PHASE23_B4_DDL:
        op.execute(sql)


def downgrade() -> None:
    op.execute("DROP POLICY IF EXISTS tenant_rls_prop_packages ON prop.packages")
    op.execute("DROP INDEX IF EXISTS prop.idx_prop_packages_lookup")
    op.execute("DROP TABLE IF EXISTS prop.packages")
    op.execute(
        """
        ALTER TABLE res.reservations
            DROP COLUMN IF EXISTS occupancy_surcharge_amount,
            DROP COLUMN IF EXISTS package_amount,
            DROP COLUMN IF EXISTS package_code,
            DROP COLUMN IF EXISTS children,
            DROP COLUMN IF EXISTS adults
        """
    )
    op.execute(
        """
        ALTER TABLE prop.promo_codes
            DROP COLUMN IF EXISTS min_subtotal,
            DROP COLUMN IF EXISTS min_nights
        """
    )
    op.execute(
        """
        ALTER TABLE prop.rate_plans
            DROP COLUMN IF EXISTS is_stackable,
            DROP COLUMN IF EXISTS max_nights,
            DROP COLUMN IF EXISTS advance_max_days,
            DROP COLUMN IF EXISTS advance_min_days,
            DROP COLUMN IF EXISTS rule_type
        """
    )
    op.execute(
        """
        ALTER TABLE prop.room_types
            DROP COLUMN IF EXISTS extra_child_rate,
            DROP COLUMN IF EXISTS extra_adult_rate,
            DROP COLUMN IF EXISTS base_occupancy
        """
    )
