"""Phase 6 hardening: zero-double-booking GIST exclusion constraint, sequence, and S3 folio_documents.

Revision ID: 20261203_01
Revises:
Create Date: 2026-12-03
"""
from __future__ import annotations

from alembic import op

revision = "20261203_01"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute('CREATE EXTENSION IF NOT EXISTS "btree_gist"')
    op.execute("CREATE SEQUENCE IF NOT EXISTS res.reservation_code_seq START WITH 8860")

    # Generated half-open [check_in_date, check_out_date) date range for ACID overlap checks
    op.execute(
        """
        ALTER TABLE res.reservations
        ADD COLUMN IF NOT EXISTS stay_range DATERANGE
        GENERATED ALWAYS AS (daterange(check_in_date, check_out_date, '[)')) STORED
        """
    )

    op.execute(
        """
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint WHERE conname = 'excl_res_no_double_booking'
            ) THEN
                ALTER TABLE res.reservations
                ADD CONSTRAINT excl_res_no_double_booking
                EXCLUDE USING gist (
                    property_id WITH =,
                    room_number WITH =,
                    stay_range WITH &&
                ) WHERE (booking_status NOT IN ('Cancelled', 'Checked Out'));
            END IF;
        END$$;
        """
    )

    op.execute(
        """
        CREATE TABLE IF NOT EXISTS bil.folio_documents (
            id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
            organization_id UUID NOT NULL,
            folio_id        UUID NOT NULL REFERENCES bil.folios(id) ON DELETE CASCADE,
            folio_code      VARCHAR(32) NOT NULL,
            s3_bucket       VARCHAR(128) NOT NULL,
            s3_key          VARCHAR(512) NOT NULL,
            content_type    VARCHAR(128) NOT NULL DEFAULT 'application/pdf',
            size_bytes      INT NOT NULL,
            sha256          VARCHAR(64) NOT NULL,
            created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (organization_id, folio_code)
        )
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS bil.folio_documents")
    op.execute(
        "ALTER TABLE res.reservations DROP CONSTRAINT IF EXISTS excl_res_no_double_booking"
    )
    op.execute("ALTER TABLE res.reservations DROP COLUMN IF EXISTS stay_range")
    op.execute("DROP SEQUENCE IF EXISTS res.reservation_code_seq")
