"""Idempotent Phase 7 (Commercial Wow Features) schema guard shared across VORWIK microservices."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE7_DDL: tuple[str, ...] = (
    """
    ALTER TABLE prop.properties
        ADD COLUMN IF NOT EXISTS ota_commission_pct NUMERIC(5,2) NOT NULL DEFAULT 18.00,
        ADD COLUMN IF NOT EXISTS owner_phone VARCHAR(40) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS google_review_url TEXT NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS map_url TEXT NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS returning_promo_code VARCHAR(40) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS website_tagline VARCHAR(200) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS website_about TEXT NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS website_theme VARCHAR(24) NOT NULL DEFAULT 'emerald',
        ADD COLUMN IF NOT EXISTS website_amenities JSONB NOT NULL DEFAULT '[]'::jsonb,
        ADD COLUMN IF NOT EXISTS website_instagram VARCHAR(255) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS website_email VARCHAR(160) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS website_hero_image TEXT NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS website_gallery JSONB NOT NULL DEFAULT '[]'::jsonb,
        ADD COLUMN IF NOT EXISTS website_reviews JSONB NOT NULL DEFAULT '[]'::jsonb
    """,
    """
    ALTER TABLE prop.room_types
        ADD COLUMN IF NOT EXISTS image_url TEXT NOT NULL DEFAULT ''
    """,
    """
    ALTER TABLE res.reservations
        ADD COLUMN IF NOT EXISTS checkin_token VARCHAR(64),
        ADD COLUMN IF NOT EXISTS pre_checkin_completed BOOLEAN NOT NULL DEFAULT FALSE,
        ADD COLUMN IF NOT EXISTS pre_checkin_at TIMESTAMPTZ,
        ADD COLUMN IF NOT EXISTS guest_eta VARCHAR(32) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS guest_signature VARCHAR(160) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS vehicle_plate VARCHAR(40) NOT NULL DEFAULT ''
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS idx_res_checkin_token_unique
        ON res.reservations (checkin_token)
        WHERE checkin_token IS NOT NULL
    """,
    """
    CREATE TABLE IF NOT EXISTS ops.concierge_items (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        name            VARCHAR(140) NOT NULL,
        description     TEXT NOT NULL DEFAULT '',
        category        VARCHAR(32) NOT NULL DEFAULT 'upsell',
        price           NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        is_active       BOOLEAN NOT NULL DEFAULT TRUE,
        sort_order      INT NOT NULL DEFAULT 10,
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS ops.concierge_requests (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        reservation_id  UUID,
        reservation_code VARCHAR(40) NOT NULL DEFAULT '',
        room_number     VARCHAR(32) NOT NULL,
        guest_name      VARCHAR(160) NOT NULL,
        item_id         UUID REFERENCES ops.concierge_items(id) ON DELETE SET NULL,
        item_name       VARCHAR(160) NOT NULL,
        category        VARCHAR(32) NOT NULL DEFAULT 'upsell',
        quantity        INT NOT NULL DEFAULT 1,
        unit_price      NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        total_price     NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        notes           TEXT NOT NULL DEFAULT '',
        status          VARCHAR(24) NOT NULL DEFAULT 'Pending',
        posted_to_folio BOOLEAN NOT NULL DEFAULT FALSE,
        handled_by      VARCHAR(160) NOT NULL DEFAULT '',
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_concierge_items_org_prop
        ON ops.concierge_items (organization_id, property_id, is_active)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_concierge_requests_org_prop
        ON ops.concierge_requests (organization_id, property_id, status, created_at DESC)
    """,
)

_PHASE7_READY = False


async def ensure_phase7_schema(session: AsyncSession) -> None:
    """Ensure Phase 7 tables & columns exist (runs once per serverless container)."""
    global _PHASE7_READY
    if _PHASE7_READY:
        return
    for sql in PHASE7_DDL:
        await session.execute(text(sql))
    await session.commit()
    _PHASE7_READY = True
