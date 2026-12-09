"""Idempotent Phase 9 (VORWIK Reputation Intelligence & Review-to-Recovery) schema guard."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE9_DDL: tuple[str, ...] = (
    "CREATE SCHEMA IF NOT EXISTS rep",
    """
    CREATE TABLE IF NOT EXISTS rep.feedback_entries (
        id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id     UUID NOT NULL,
        property_id         UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        source              VARCHAR(32) NOT NULL DEFAULT 'qr_form',
        external_id         VARCHAR(128),
        idempotency_key     VARCHAR(128),
        guest_name          VARCHAR(160) NOT NULL DEFAULT 'Anonymous Guest',
        guest_email         VARCHAR(255) NOT NULL DEFAULT '',
        guest_phone         VARCHAR(64) NOT NULL DEFAULT '',
        is_anonymous        BOOLEAN NOT NULL DEFAULT FALSE,
        room_number         VARCHAR(32) NOT NULL DEFAULT '',
        reservation_code    VARCHAR(40) NOT NULL DEFAULT '',
        stay_date           DATE,
        rating              INT NOT NULL CHECK (rating >= 1 AND rating <= 5),
        comment             TEXT NOT NULL DEFAULT '',
        detected_language   VARCHAR(16) NOT NULL DEFAULT 'en',
        overall_sentiment   VARCHAR(16) NOT NULL DEFAULT 'neutral',
        sentiment_score     NUMERIC(5,3) NOT NULL DEFAULT 0.000,
        confidence          NUMERIC(4,3) NOT NULL DEFAULT 0.500,
        needs_human_review  BOOLEAN NOT NULL DEFAULT FALSE,
        topics              JSONB NOT NULL DEFAULT '[]'::jsonb,
        positive_highlights JSONB NOT NULL DEFAULT '[]'::jsonb,
        complaint_slugs     JSONB NOT NULL DEFAULT '[]'::jsonb,
        ai_provider         VARCHAR(32) NOT NULL DEFAULT 'builtin',
        ai_model            VARCHAR(64) NOT NULL DEFAULT 'vorwik-absa-v1',
        analysis_status     VARCHAR(24) NOT NULL DEFAULT 'completed',
        human_corrected     BOOLEAN NOT NULL DEFAULT FALSE,
        corrected_by        VARCHAR(160) NOT NULL DEFAULT '',
        corrected_at        TIMESTAMPTZ,
        correction_note     TEXT NOT NULL DEFAULT '',
        anonymized_at       TIMESTAMPTZ,
        created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_rep_feedback_org_prop_created
        ON rep.feedback_entries (organization_id, property_id, created_at DESC)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_rep_feedback_org_sentiment
        ON rep.feedback_entries (organization_id, overall_sentiment, rating)
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS idx_rep_feedback_org_idemp
        ON rep.feedback_entries (organization_id, idempotency_key)
        WHERE idempotency_key IS NOT NULL AND idempotency_key <> ''
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS idx_rep_feedback_org_ext
        ON rep.feedback_entries (organization_id, source, external_id)
        WHERE external_id IS NOT NULL AND external_id <> ''
    """,
    """
    CREATE TABLE IF NOT EXISTS rep.aspect_sentiments (
        id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id     UUID NOT NULL,
        property_id         UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        feedback_id         UUID NOT NULL REFERENCES rep.feedback_entries(id) ON DELETE CASCADE,
        aspect              VARCHAR(32) NOT NULL,
        sentiment           VARCHAR(16) NOT NULL DEFAULT 'neutral',
        score               NUMERIC(5,3) NOT NULL DEFAULT 0.000,
        confidence          NUMERIC(4,3) NOT NULL DEFAULT 0.500,
        evidence_snippet    TEXT NOT NULL DEFAULT '',
        department          VARCHAR(32) NOT NULL DEFAULT 'management',
        is_human_corrected  BOOLEAN NOT NULL DEFAULT FALSE,
        created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_rep_aspects_org_feedback
        ON rep.aspect_sentiments (organization_id, feedback_id)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_rep_aspects_org_aspect_sent
        ON rep.aspect_sentiments (organization_id, property_id, aspect, sentiment)
    """,
    """
    CREATE TABLE IF NOT EXISTS rep.recovery_tasks (
        id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id     UUID NOT NULL,
        property_id         UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        feedback_id         UUID NOT NULL REFERENCES rep.feedback_entries(id) ON DELETE CASCADE,
        code                VARCHAR(32) NOT NULL UNIQUE,
        department          VARCHAR(32) NOT NULL DEFAULT 'management',
        aspect              VARCHAR(32) NOT NULL DEFAULT 'service',
        complaint_slug      VARCHAR(64) NOT NULL DEFAULT '',
        title               VARCHAR(200) NOT NULL,
        recommended_action  TEXT NOT NULL DEFAULT '',
        room_number         VARCHAR(32) NOT NULL DEFAULT '',
        priority            VARCHAR(16) NOT NULL DEFAULT 'medium',
        severity_score      INT NOT NULL DEFAULT 2,
        recurrence_count    INT NOT NULL DEFAULT 1,
        status              VARCHAR(24) NOT NULL DEFAULT 'open',
        assigned_staff      VARCHAR(160) NOT NULL DEFAULT '',
        linked_hk_code      VARCHAR(32) NOT NULL DEFAULT '',
        linked_mt_code      VARCHAR(32) NOT NULL DEFAULT '',
        resolution_notes    TEXT NOT NULL DEFAULT '',
        resolved_by         VARCHAR(160) NOT NULL DEFAULT '',
        resolved_at         TIMESTAMPTZ,
        resolution_minutes  INT,
        created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_rep_recovery_org_prop_status
        ON rep.recovery_tasks (organization_id, property_id, status, priority, created_at DESC)
    """,
    """
    CREATE TABLE IF NOT EXISTS rep.response_drafts (
        id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id     UUID NOT NULL,
        property_id         UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        feedback_id         UUID NOT NULL REFERENCES rep.feedback_entries(id) ON DELETE CASCADE,
        language            VARCHAR(16) NOT NULL DEFAULT 'en',
        tone                VARCHAR(24) NOT NULL DEFAULT 'warm_professional',
        draft_text          TEXT NOT NULL,
        approved_text       TEXT NOT NULL DEFAULT '',
        status              VARCHAR(24) NOT NULL DEFAULT 'draft',
        ai_provider         VARCHAR(32) NOT NULL DEFAULT 'builtin',
        approved_by         VARCHAR(160) NOT NULL DEFAULT '',
        approved_at         TIMESTAMPTZ,
        published_channel   VARCHAR(32) NOT NULL DEFAULT '',
        published_at        TIMESTAMPTZ,
        created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_rep_responses_org_feedback
        ON rep.response_drafts (organization_id, feedback_id, created_at DESC)
    """,
    """
    CREATE TABLE IF NOT EXISTS rep.source_connections (
        id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id     UUID NOT NULL,
        property_id         UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        provider            VARCHAR(40) NOT NULL,
        display_name        VARCHAR(140) NOT NULL,
        external_location_id VARCHAR(160) NOT NULL DEFAULT '',
        auth_mode           VARCHAR(32) NOT NULL DEFAULT 'authorized_api',
        status              VARCHAR(24) NOT NULL DEFAULT 'configured',
        config_meta         JSONB NOT NULL DEFAULT '{}'::jsonb,
        last_synced_at      TIMESTAMPTZ,
        created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS rep.retention_policies (
        id                   UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id      UUID NOT NULL UNIQUE,
        pii_retention_days   INT NOT NULL DEFAULT 365,
        auto_anonymize_guest BOOLEAN NOT NULL DEFAULT FALSE,
        require_human_reply  BOOLEAN NOT NULL DEFAULT TRUE,
        allow_anonymous_qr   BOOLEAN NOT NULL DEFAULT TRUE,
        privacy_notice       TEXT NOT NULL DEFAULT 'Your feedback helps our team improve your stay. Personal details are handled strictly under our property privacy policy.',
        updated_by           VARCHAR(160) NOT NULL DEFAULT '',
        updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    # Strict PostgreSQL Row-Level Security on every rep.* table
    "ALTER TABLE rep.feedback_entries ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_rep_feedback_entries ON rep.feedback_entries",
    """
    CREATE POLICY tenant_rls_rep_feedback_entries ON rep.feedback_entries
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    "ALTER TABLE rep.aspect_sentiments ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_rep_aspect_sentiments ON rep.aspect_sentiments",
    """
    CREATE POLICY tenant_rls_rep_aspect_sentiments ON rep.aspect_sentiments
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    "ALTER TABLE rep.recovery_tasks ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_rep_recovery_tasks ON rep.recovery_tasks",
    """
    CREATE POLICY tenant_rls_rep_recovery_tasks ON rep.recovery_tasks
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    "ALTER TABLE rep.response_drafts ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_rep_response_drafts ON rep.response_drafts",
    """
    CREATE POLICY tenant_rls_rep_response_drafts ON rep.response_drafts
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    "ALTER TABLE rep.source_connections ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_rep_source_connections ON rep.source_connections",
    """
    CREATE POLICY tenant_rls_rep_source_connections ON rep.source_connections
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    "ALTER TABLE rep.retention_policies ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_rep_retention_policies ON rep.retention_policies",
    """
    CREATE POLICY tenant_rls_rep_retention_policies ON rep.retention_policies
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
)


async def ensure_phase9_schema(session: AsyncSession) -> None:
    """Idempotently create the rep.* schema, tables, indexes, and RLS policies."""
    for ddl in PHASE9_DDL:
        await session.execute(text(ddl))
