"""Phase 19 (RFQ R6 + System Audit) Schema: Maintenance Assignment/Resolution Columns, Ticket Timeline & Audit Indexes."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE19_R6_DDL: tuple[str, ...] = (
    """
    ALTER TABLE ops.maintenance_tickets
        ADD COLUMN IF NOT EXISTS category VARCHAR(48) NOT NULL DEFAULT 'General',
        ADD COLUMN IF NOT EXISTS assigned_at TIMESTAMPTZ,
        ADD COLUMN IF NOT EXISTS assigned_by VARCHAR(160) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS started_at TIMESTAMPTZ,
        ADD COLUMN IF NOT EXISTS resolved_by VARCHAR(160) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS resolution_notes TEXT NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS estimated_cost NUMERIC(12,2) NOT NULL DEFAULT 0;
    """,
    """
    CREATE TABLE IF NOT EXISTS ops.maintenance_logs (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL,
        ticket_id       UUID NOT NULL REFERENCES ops.maintenance_tickets(id) ON DELETE CASCADE,
        ticket_code     VARCHAR(32) NOT NULL,
        room_number     VARCHAR(32) NOT NULL,
        event_type      VARCHAR(32) NOT NULL,
        actor_id        UUID,
        actor_email     VARCHAR(160) NOT NULL DEFAULT '',
        actor_name      VARCHAR(160) NOT NULL DEFAULT '',
        actor_role      VARCHAR(64) NOT NULL DEFAULT '',
        from_status     VARCHAR(24) NOT NULL DEFAULT '',
        to_status       VARCHAR(24) NOT NULL DEFAULT '',
        assigned_to     VARCHAR(160),
        notes           TEXT NOT NULL DEFAULT '',
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ops_maint_logs_ticket
        ON ops.maintenance_logs (organization_id, ticket_code, created_at DESC);
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ops_maint_logs_room
        ON ops.maintenance_logs (organization_id, property_id, room_number, created_at DESC);
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ops_maint_tickets_room_created
        ON ops.maintenance_tickets (organization_id, property_id, room_number, created_at DESC);
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_audit_logs_org_action_created
        ON iam.audit_logs (organization_id, action, created_at DESC);
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_audit_logs_org_entity_created
        ON iam.audit_logs (organization_id, entity_ref, created_at DESC);
    """,
    """
    ALTER TABLE ops.maintenance_logs ENABLE ROW LEVEL SECURITY;
    """,
    """
    DO $$
    BEGIN
        IF NOT EXISTS (
            SELECT 1 FROM pg_policies
            WHERE schemaname = 'ops'
              AND tablename = 'maintenance_logs'
              AND policyname = 'tenant_rls_maintenance_logs'
        ) THEN
            CREATE POLICY tenant_rls_maintenance_logs ON ops.maintenance_logs
                USING (organization_id::text = NULLIF(current_setting('app.current_org_id', true), ''))
                WITH CHECK (organization_id::text = NULLIF(current_setting('app.current_org_id', true), ''));
        END IF;
    END $$;
    """,
)


async def ensure_phase19_r6_schema(session: AsyncSession) -> None:
    """Idempotently ensure R6 maintenance log columns, timeline table, audit indexes, and RLS exist."""
    ready = (
        await session.execute(
            text(
                """
                SELECT (to_regclass('ops.maintenance_logs') IS NOT NULL)
                   AND EXISTS (
                       SELECT 1 FROM information_schema.columns
                       WHERE table_schema = 'ops'
                         AND table_name = 'maintenance_tickets'
                         AND column_name = 'resolution_notes'
                   )
                """
            )
        )
    ).scalar()
    if ready:
        return
    for stmt in PHASE19_R6_DDL:
        await session.execute(text(stmt))
