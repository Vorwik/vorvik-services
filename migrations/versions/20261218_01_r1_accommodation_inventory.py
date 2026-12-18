"""R1 Multi-Category Accommodations, Dormitory Halls & Beds, Facilities Inheritance & Multi-Photo Inventory.

Revision ID: 20261218_01
Revises: 20261214_01
Create Date: 2026-12-18
"""
from __future__ import annotations

from alembic import op

from vorvik_shared.phase16_r1_schema import PHASE16_R1_DDL

revision = "20261218_01"
down_revision = "20261214_01"
branch_labels = None
depends_on = None


def upgrade() -> None:
    for sql in PHASE16_R1_DDL:
        op.execute(sql)


def downgrade() -> None:
    op.execute("DROP TRIGGER IF EXISTS trg_enforce_dormitory_hall_bed_conflict ON res.reservations")
    op.execute("DROP FUNCTION IF EXISTS res.fn_enforce_dormitory_hall_bed_conflict()")
    op.execute("DROP TABLE IF EXISTS prop.accommodation_photos")
    op.execute("DROP TABLE IF EXISTS prop.room_unit_facilities")
    op.execute("DROP TABLE IF EXISTS prop.room_type_facilities")
    op.execute("DROP TABLE IF EXISTS prop.facilities")
    op.execute("ALTER TABLE prop.rooms DROP CONSTRAINT IF EXISTS chk_prop_rooms_dorm_parent")
    op.execute("ALTER TABLE prop.rooms DROP CONSTRAINT IF EXISTS chk_prop_rooms_category")
    op.execute(
        """
        ALTER TABLE prop.rooms
            DROP COLUMN IF EXISTS operational_status,
            DROP COLUMN IF EXISTS location_label,
            DROP COLUMN IF EXISTS bed_config,
            DROP COLUMN IF EXISTS bedroom_count,
            DROP COLUMN IF EXISTS total_capacity,
            DROP COLUMN IF EXISTS max_children,
            DROP COLUMN IF EXISTS max_adults,
            DROP COLUMN IF EXISTS description,
            DROP COLUMN IF EXISTS unit_name,
            DROP COLUMN IF EXISTS parent_unit_id,
            DROP COLUMN IF EXISTS category
        """
    )
    op.execute("ALTER TABLE prop.room_types DROP CONSTRAINT IF EXISTS chk_prop_room_types_category")
    op.execute(
        """
        ALTER TABLE prop.room_types
            DROP COLUMN IF EXISTS bedroom_count,
            DROP COLUMN IF EXISTS category
        """
    )
