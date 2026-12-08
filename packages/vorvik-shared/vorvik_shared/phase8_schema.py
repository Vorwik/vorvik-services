"""Idempotent Phase 8 (Local Partner Rail v2) schema guard shared across VORWIK microservices."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE8_DDL: tuple[str, ...] = (
    """
    ALTER TABLE ops.concierge_items
        ADD COLUMN IF NOT EXISTS requires_partner BOOLEAN NOT NULL DEFAULT FALSE,
        ADD COLUMN IF NOT EXISTS partner_category VARCHAR(32) NOT NULL DEFAULT ''
    """,
    """
    UPDATE ops.concierge_items
    SET requires_partner = TRUE,
        partner_category = 'transfer'
    WHERE category = 'transport' AND partner_category = ''
    """,
    """
    CREATE TABLE IF NOT EXISTS ops.partners (
        id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id     UUID NOT NULL,
        property_id         UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        name                VARCHAR(140) NOT NULL,
        service_category    VARCHAR(32) NOT NULL DEFAULT 'transfer',
        whatsapp_phone      VARCHAR(40) NOT NULL,
        vehicle_plate       VARCHAR(40) NOT NULL DEFAULT '',
        photo_data_url      TEXT NOT NULL DEFAULT '',
        default_guest_price NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        partner_payout_cost NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        notes               TEXT NOT NULL DEFAULT '',
        rating_avg          NUMERIC(3,2) NOT NULL DEFAULT 5.00,
        rating_count        INT NOT NULL DEFAULT 0,
        sort_priority       INT NOT NULL DEFAULT 100,
        is_active           BOOLEAN NOT NULL DEFAULT TRUE,
        created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ops_partners_org_prop_cat
        ON ops.partners (organization_id, property_id, service_category, is_active, sort_priority DESC, rating_avg DESC)
    """,
    """
    CREATE TABLE IF NOT EXISTS ops.partner_jobs (
        id                   UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id      UUID NOT NULL,
        property_id          UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        reservation_id       UUID,
        reservation_code     VARCHAR(40) NOT NULL DEFAULT '',
        room_number          VARCHAR(32) NOT NULL DEFAULT '',
        guest_name           VARCHAR(160) NOT NULL,
        concierge_request_id UUID,
        concierge_item_id    UUID,
        partner_id           UUID REFERENCES ops.partners(id) ON DELETE SET NULL,
        partner_name         VARCHAR(140) NOT NULL DEFAULT '',
        partner_phone        VARCHAR(40) NOT NULL DEFAULT '',
        vehicle_plate        VARCHAR(40) NOT NULL DEFAULT '',
        partner_photo        TEXT NOT NULL DEFAULT '',
        service_category     VARCHAR(32) NOT NULL DEFAULT 'transfer',
        item_name            VARCHAR(160) NOT NULL,
        pickup_code          VARCHAR(8) NOT NULL,
        pickup_details       TEXT NOT NULL DEFAULT '',
        guest_price          NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        partner_cost         NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        hotel_margin         NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        currency             VARCHAR(8) NOT NULL DEFAULT 'USD',
        status               VARCHAR(24) NOT NULL DEFAULT 'requested',
        folio_id             UUID,
        folio_code           VARCHAR(32) NOT NULL DEFAULT '',
        folio_item_id        UUID,
        payout_settled       BOOLEAN NOT NULL DEFAULT FALSE,
        payout_batch_ref     VARCHAR(64) NOT NULL DEFAULT '',
        settled_at           TIMESTAMPTZ,
        guest_rating         INT,
        guest_feedback       TEXT NOT NULL DEFAULT '',
        rated_at             TIMESTAMPTZ,
        magic_token          VARCHAR(64),
        handled_by           VARCHAR(160) NOT NULL DEFAULT '',
        relayed_at           TIMESTAMPTZ,
        confirmed_at         TIMESTAMPTZ,
        completed_at         TIMESTAMPTZ,
        cancelled_at         TIMESTAMPTZ,
        created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ops_partner_jobs_org_prop_status
        ON ops.partner_jobs (organization_id, property_id, status, created_at DESC)
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS idx_ops_partner_jobs_magic_token
        ON ops.partner_jobs (magic_token)
        WHERE magic_token IS NOT NULL
    """,
    "ALTER TABLE ops.partners ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_ops_partners ON ops.partners",
    """
    CREATE POLICY tenant_rls_ops_partners ON ops.partners
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    "ALTER TABLE ops.partner_jobs ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_ops_partner_jobs ON ops.partner_jobs",
    """
    CREATE POLICY tenant_rls_ops_partner_jobs ON ops.partner_jobs
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    """
    CREATE TABLE IF NOT EXISTS ops.device_push_tokens (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        user_id         UUID NOT NULL,
        role            VARCHAR(32) NOT NULL DEFAULT '',
        expo_push_token VARCHAR(255) NOT NULL,
        platform        VARCHAR(24) NOT NULL DEFAULT 'mobile',
        is_active       BOOLEAN NOT NULL DEFAULT TRUE,
        updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (user_id, expo_push_token)
    )
    """,
    "ALTER TABLE ops.device_push_tokens ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_ops_device_push_tokens ON ops.device_push_tokens",
    """
    CREATE POLICY tenant_rls_ops_device_push_tokens ON ops.device_push_tokens
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
)

_PHASE8_READY = False


async def ensure_phase8_schema(session: AsyncSession) -> None:
    """Ensure Phase 8 Partner Rail tables & RLS policies exist (runs once per serverless container)."""
    global _PHASE8_READY
    if _PHASE8_READY:
        return
    try:
        for sql in PHASE8_DDL:
            async with session.begin_nested():
                await session.execute(text(sql))
        await session.commit()
    except Exception:
        await session.rollback()
    _PHASE8_READY = True
