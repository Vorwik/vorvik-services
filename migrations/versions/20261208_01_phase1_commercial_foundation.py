"""Phase 1 Commercial Foundation: multi-currency properties, room_types, rate_plans, promo_codes, staff_invitations, audit_logs.

Revision ID: 20261208_01
Revises: 20261203_01
Create Date: 2026-12-08
"""
from __future__ import annotations

from alembic import op

revision = "20261208_01"
down_revision = "20261203_01"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # 1. Commercial property profile & tax/currency/onboarding fields
    op.execute(
        """
        ALTER TABLE prop.properties
            ADD COLUMN IF NOT EXISTS legal_name VARCHAR(200) NOT NULL DEFAULT '',
            ADD COLUMN IF NOT EXISTS tax_id VARCHAR(64) NOT NULL DEFAULT '',
            ADD COLUMN IF NOT EXISTS address TEXT NOT NULL DEFAULT '',
            ADD COLUMN IF NOT EXISTS country VARCHAR(80) NOT NULL DEFAULT '',
            ADD COLUMN IF NOT EXISTS currency_code VARCHAR(8) NOT NULL DEFAULT 'USD',
            ADD COLUMN IF NOT EXISTS tax_mode VARCHAR(16) NOT NULL DEFAULT 'exclusive',
            ADD COLUMN IF NOT EXISTS tax_rate_pct NUMERIC(5,2) NOT NULL DEFAULT 0.00,
            ADD COLUMN IF NOT EXISTS service_charge_pct NUMERIC(5,2) NOT NULL DEFAULT 0.00,
            ADD COLUMN IF NOT EXISTS business_date DATE NOT NULL DEFAULT CURRENT_DATE,
            ADD COLUMN IF NOT EXISTS booking_enabled BOOLEAN NOT NULL DEFAULT TRUE,
            ADD COLUMN IF NOT EXISTS onboarding_completed BOOLEAN NOT NULL DEFAULT FALSE,
            ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        """
    )

    # Mark existing Alder House sandbox properties as onboarded
    op.execute(
        """
        UPDATE prop.properties
        SET onboarding_completed = TRUE,
            currency_code = 'CHF',
            tax_rate_pct = 3.80,
            country = CASE WHEN country = '' THEN 'Switzerland' ELSE country END,
            legal_name = CASE WHEN legal_name = '' THEN name || ' Hospitality AG' ELSE legal_name END
        WHERE organization_id = '11111111-1111-1111-1111-111111111111'
        """
    )

    # 2. Room Types catalog per property
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS prop.room_types (
            id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
            organization_id UUID NOT NULL,
            property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
            code            VARCHAR(32) NOT NULL,
            name            VARCHAR(120) NOT NULL,
            description     TEXT NOT NULL DEFAULT '',
            base_rate       NUMERIC(12,2) NOT NULL DEFAULT 100.00,
            max_adults      INT NOT NULL DEFAULT 2,
            max_children    INT NOT NULL DEFAULT 1,
            bed_config      VARCHAR(120) NOT NULL DEFAULT 'Queen Bed',
            size_sqm        INT NOT NULL DEFAULT 26,
            amenities       JSONB NOT NULL DEFAULT '[]'::jsonb,
            is_active       BOOLEAN NOT NULL DEFAULT TRUE,
            created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (property_id, code)
        )
        """
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS idx_room_types_org_prop ON prop.room_types (organization_id, property_id)"
    )

    # 3. Link prop.rooms to prop.room_types + per-room override & soft active flag
    op.execute(
        """
        ALTER TABLE prop.rooms
            ADD COLUMN IF NOT EXISTS room_type_id UUID REFERENCES prop.room_types(id) ON DELETE SET NULL,
            ADD COLUMN IF NOT EXISTS base_rate_override NUMERIC(12,2),
            ADD COLUMN IF NOT EXISTS is_active BOOLEAN NOT NULL DEFAULT TRUE,
            ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        """
    )

    # Backfill room_types for existing Alder House rooms
    op.execute(
        """
        INSERT INTO prop.room_types (organization_id, property_id, code, name, base_rate, max_adults, max_children, bed_config, size_sqm, amenities)
        SELECT DISTINCT
            r.organization_id,
            r.property_id,
            UPPER(REGEXP_REPLACE(LEFT(r.room_type, 16), '[^A-Za-z0-9]+', '_', 'g')),
            r.room_type,
            CASE
                WHEN r.room_type ILIKE '%Suite%' THEN 420.00
                WHEN r.room_type ILIKE '%Deluxe%' THEN 280.00
                WHEN r.room_type ILIKE '%Superior%' THEN 220.00
                ELSE 165.00
            END,
            CASE WHEN r.room_type ILIKE '%Suite%' THEN 4 ELSE 2 END,
            CASE WHEN r.room_type ILIKE '%Suite%' THEN 2 ELSE 1 END,
            CASE
                WHEN r.room_type ILIKE '%Twin%' THEN '2 Twin Beds'
                WHEN r.room_type ILIKE '%King%' OR r.room_type ILIKE '%Suite%' THEN 'King Bed'
                ELSE 'Queen Bed'
            END,
            CASE
                WHEN r.room_type ILIKE '%Suite%' THEN 54
                WHEN r.room_type ILIKE '%Deluxe%' THEN 34
                WHEN r.room_type ILIKE '%Superior%' THEN 30
                ELSE 26
            END,
            '["High-Speed Wi-Fi","Air Conditioning","Smart TV","In-Room Safe"]'::jsonb
        FROM prop.rooms r
        ON CONFLICT (property_id, code) DO NOTHING
        """
    )
    op.execute(
        """
        UPDATE prop.rooms r
        SET room_type_id = rt.id
        FROM prop.room_types rt
        WHERE r.property_id = rt.property_id
          AND r.room_type = rt.name
          AND r.room_type_id IS NULL
        """
    )

    # 4. Seasonal & Weekend Rate Plans
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS prop.rate_plans (
            id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
            organization_id UUID NOT NULL,
            property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
            room_type_id    UUID REFERENCES prop.room_types(id) ON DELETE CASCADE,
            name            VARCHAR(120) NOT NULL,
            start_date      DATE NOT NULL,
            end_date        DATE NOT NULL,
            days_of_week    JSONB NOT NULL DEFAULT '[0,1,2,3,4,5,6]'::jsonb,
            modifier_type   VARCHAR(16) NOT NULL DEFAULT 'fixed',
            modifier_value  NUMERIC(12,2) NOT NULL,
            min_nights      INT NOT NULL DEFAULT 1,
            priority        INT NOT NULL DEFAULT 10,
            is_active       BOOLEAN NOT NULL DEFAULT TRUE,
            created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            CHECK (end_date >= start_date),
            CHECK (modifier_type IN ('fixed', 'percent', 'delta'))
        )
        """
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS idx_rate_plans_org_prop ON prop.rate_plans (organization_id, property_id, start_date, end_date)"
    )

    # 5. Promo Codes
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS prop.promo_codes (
            id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
            organization_id UUID NOT NULL,
            property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
            code            VARCHAR(40) NOT NULL,
            description     VARCHAR(200) NOT NULL DEFAULT '',
            discount_type   VARCHAR(16) NOT NULL DEFAULT 'percent',
            discount_value  NUMERIC(12,2) NOT NULL,
            valid_from      DATE,
            valid_to        DATE,
            max_uses        INT,
            current_uses    INT NOT NULL DEFAULT 0,
            is_active       BOOLEAN NOT NULL DEFAULT TRUE,
            created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (property_id, code),
            CHECK (discount_type IN ('percent', 'fixed')),
            CHECK (discount_value >= 0)
        )
        """
    )

    # 6. Tokenized Staff Invitations (one-time invite links)
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS iam.staff_invitations (
            id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
            organization_id UUID NOT NULL,
            user_id         UUID NOT NULL REFERENCES iam.users(id) ON DELETE CASCADE,
            email           VARCHAR(255) NOT NULL,
            role            VARCHAR(40) NOT NULL,
            token_hash      VARCHAR(64) NOT NULL UNIQUE,
            expires_at      TIMESTAMPTZ NOT NULL,
            accepted_at     TIMESTAMPTZ,
            created_by      UUID,
            created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """
    )

    # 7. Enrich immutable iam.audit_logs
    op.execute(
        """
        ALTER TABLE iam.audit_logs
            ADD COLUMN IF NOT EXISTS actor_email VARCHAR(255) NOT NULL DEFAULT '',
            ADD COLUMN IF NOT EXISTS actor_role VARCHAR(40) NOT NULL DEFAULT '',
            ADD COLUMN IF NOT EXISTS property_id UUID,
            ADD COLUMN IF NOT EXISTS reason TEXT NOT NULL DEFAULT '',
            ADD COLUMN IF NOT EXISTS ip_address VARCHAR(64) NOT NULL DEFAULT '',
            ADD COLUMN IF NOT EXISTS correlation_id VARCHAR(128) NOT NULL DEFAULT ''
        """
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS idx_audit_logs_org_created ON iam.audit_logs (organization_id, created_at DESC)"
    )


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS iam.staff_invitations")
    op.execute("DROP TABLE IF EXISTS prop.promo_codes")
    op.execute("DROP TABLE IF EXISTS prop.rate_plans")
    op.execute("ALTER TABLE prop.rooms DROP COLUMN IF EXISTS room_type_id")
    op.execute("ALTER TABLE prop.rooms DROP COLUMN IF EXISTS base_rate_override")
    op.execute("ALTER TABLE prop.rooms DROP COLUMN IF EXISTS is_active")
    op.execute("DROP TABLE IF EXISTS prop.room_types")
