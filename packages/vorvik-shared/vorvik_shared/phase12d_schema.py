"""Idempotent Phase 12D (Automation Rules, Unified Guest Inbox & Audit Queues) schema guard."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE12D_DDL: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS ops.automation_rules (
        id                UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id   UUID NOT NULL,
        property_id       UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        name              VARCHAR(160) NOT NULL,
        trigger_event     VARCHAR(48) NOT NULL,
        action_type       VARCHAR(48) NOT NULL,
        requires_approval BOOLEAN NOT NULL DEFAULT TRUE,
        is_active         BOOLEAN NOT NULL DEFAULT TRUE,
        config            JSONB NOT NULL DEFAULT '{}'::jsonb,
        created_by        VARCHAR(160) NOT NULL DEFAULT '',
        created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (property_id, trigger_event, action_type)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS ops.automation_runs (
        id               UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id  UUID NOT NULL,
        property_id      UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        rule_id          UUID REFERENCES ops.automation_rules(id) ON DELETE SET NULL,
        rule_name        VARCHAR(160) NOT NULL DEFAULT '',
        trigger_event    VARCHAR(48) NOT NULL,
        entity_ref       VARCHAR(80) NOT NULL DEFAULT '',
        summary          VARCHAR(240) NOT NULL DEFAULT '',
        proposed_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
        status           VARCHAR(24) NOT NULL DEFAULT 'pending_approval',
        executed_by      VARCHAR(160) NOT NULL DEFAULT '',
        created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        resolved_at      TIMESTAMPTZ
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ops_auto_runs_org_prop_status
        ON ops.automation_runs (organization_id, property_id, status, created_at DESC)
    """,
    """
    CREATE TABLE IF NOT EXISTS ops.guest_messages (
        id               UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id  UUID NOT NULL,
        property_id      UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        reservation_code VARCHAR(32) NOT NULL DEFAULT '',
        guest_name       VARCHAR(160) NOT NULL DEFAULT '',
        phone_or_email   VARCHAR(160) NOT NULL DEFAULT '',
        channel          VARCHAR(32) NOT NULL DEFAULT 'WhatsApp',
        direction        VARCHAR(16) NOT NULL DEFAULT 'outbound',
        subject          VARCHAR(200) NOT NULL DEFAULT '',
        body             TEXT NOT NULL DEFAULT '',
        sent_by          VARCHAR(160) NOT NULL DEFAULT '',
        created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ops_guest_messages_org_prop_created
        ON ops.guest_messages (organization_id, property_id, created_at DESC)
    """,
    # Strict PostgreSQL RLS
    "ALTER TABLE ops.automation_rules ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_ops_automation_rules ON ops.automation_rules",
    """
    CREATE POLICY tenant_rls_ops_automation_rules ON ops.automation_rules
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    "ALTER TABLE ops.automation_runs ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_ops_automation_runs ON ops.automation_runs",
    """
    CREATE POLICY tenant_rls_ops_automation_runs ON ops.automation_runs
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    "ALTER TABLE ops.guest_messages ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_ops_guest_messages ON ops.guest_messages",
    """
    CREATE POLICY tenant_rls_ops_guest_messages ON ops.guest_messages
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
)


async def ensure_phase12d_schema(session: AsyncSession) -> None:
    """Idempotently create Phase 12D Automation & Unified Inbox tables."""
    ready = (
        await session.execute(
            text(
                """
                SELECT (
                    to_regclass('ops.automation_rules') IS NOT NULL
                    AND to_regclass('ops.automation_runs') IS NOT NULL
                    AND to_regclass('ops.guest_messages') IS NOT NULL
                )
                """
            )
        )
    ).scalar()
    if ready:
        return
    for ddl in PHASE12D_DDL:
        await session.execute(text(ddl))
