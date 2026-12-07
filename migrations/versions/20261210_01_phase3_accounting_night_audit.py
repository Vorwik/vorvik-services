"""Phase 3 Commercial Accounting, Split Folios, Idempotent Night Audit & Cash Shifts.

Revision ID: 20261210_01
Revises: 20261209_01
Create Date: 2026-12-10
"""
from __future__ import annotations

from alembic import op

revision = "20261210_01"
down_revision = "20261209_01"
branch_labels = None
depends_on = None

PHASE3_STATEMENTS: list[str] = [
    "CREATE SEQUENCE IF NOT EXISTS ops.shift_code_seq START WITH 1001",
    """
    ALTER TABLE bil.folio_items
        ADD COLUMN IF NOT EXISTS window_no INT NOT NULL DEFAULT 1,
        ADD COLUMN IF NOT EXISTS category VARCHAR(32) NOT NULL DEFAULT 'room',
        ADD COLUMN IF NOT EXISTS charge_date DATE NOT NULL DEFAULT CURRENT_DATE,
        ADD COLUMN IF NOT EXISTS tax_amount NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        ADD COLUMN IF NOT EXISTS is_voided BOOLEAN NOT NULL DEFAULT FALSE,
        ADD COLUMN IF NOT EXISTS void_reason TEXT NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS posted_by VARCHAR(160) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS night_audit_run_id UUID
    """,
    """
    DO $$
    BEGIN
        IF EXISTS (
            SELECT 1 FROM information_schema.columns
            WHERE table_schema = 'bil'
              AND table_name = 'folio_items'
              AND column_name = 'posted_by'
              AND data_type = 'uuid'
        ) THEN
            ALTER TABLE bil.folio_items
                ALTER COLUMN posted_by TYPE VARCHAR(160) USING COALESCE(posted_by::text, ''),
                ALTER COLUMN posted_by SET DEFAULT '';
        END IF;
    END$$;
    """,
    """
    CREATE TABLE IF NOT EXISTS bil.payments (
        id               UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id  UUID NOT NULL,
        folio_id         UUID NOT NULL REFERENCES bil.folios(id),
        amount           NUMERIC(12, 2) NOT NULL,
        currency         CHAR(3) NOT NULL DEFAULT 'USD',
        method           VARCHAR(64) NOT NULL,
        status           VARCHAR(32) NOT NULL DEFAULT 'Captured',
        idempotency_key  VARCHAR(255),
        provider_ref     VARCHAR(128),
        created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    ALTER TABLE bil.payments
        ADD COLUMN IF NOT EXISTS window_no INT NOT NULL DEFAULT 1,
        ADD COLUMN IF NOT EXISTS reference_no VARCHAR(120) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS shift_id UUID,
        ADD COLUMN IF NOT EXISTS received_by VARCHAR(160) NOT NULL DEFAULT ''
    """,
    """
    CREATE TABLE IF NOT EXISTS ops.night_audit_runs (
        id                   UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id      UUID NOT NULL,
        property_id          UUID NOT NULL,
        business_date        DATE NOT NULL,
        status               VARCHAR(24) NOT NULL DEFAULT 'Completed',
        rooms_posted         INT NOT NULL DEFAULT 0,
        room_revenue_posted  NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        tax_posted           NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        no_shows_marked      INT NOT NULL DEFAULT 0,
        unsettled_departures INT NOT NULL DEFAULT 0,
        flash_report         JSONB NOT NULL DEFAULT '{}'::jsonb,
        run_by_email         VARCHAR(255) NOT NULL DEFAULT '',
        completed_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (property_id, business_date)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS ops.cash_shifts (
        id                      UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id         UUID NOT NULL,
        property_id             UUID NOT NULL,
        code                    VARCHAR(32) NOT NULL UNIQUE,
        staff_id                UUID,
        staff_email             VARCHAR(255) NOT NULL,
        staff_name              VARCHAR(160) NOT NULL,
        status                  VARCHAR(16) NOT NULL DEFAULT 'Open',
        opening_cash            NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        cash_collected          NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        card_pos_collected      NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        bank_transfer_collected NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        expected_cash           NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        actual_cash             NUMERIC(12,2),
        variance                NUMERIC(12,2),
        handover_notes          TEXT NOT NULL DEFAULT '',
        opened_at               TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        closed_at               TIMESTAMPTZ
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_night_audit_org_prop ON ops.night_audit_runs (organization_id, property_id, business_date DESC)",
    "CREATE INDEX IF NOT EXISTS idx_cash_shifts_org_prop ON ops.cash_shifts (organization_id, property_id, opened_at DESC)",
]


def upgrade() -> None:
    for sql in PHASE3_STATEMENTS:
        op.execute(sql)


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS ops.cash_shifts")
    op.execute("DROP TABLE IF EXISTS ops.night_audit_runs")
