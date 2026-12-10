"""Idempotent Phase 11B (Front Desk Shift Logbook, Guest Traces, Lost & Found, Loan Items) schema guard."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE11_DDL: tuple[str, ...] = (
    # 1. Front Desk Shift Handover Logbook
    """
    CREATE TABLE IF NOT EXISTS ops.shift_logbook (
        id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id     UUID NOT NULL,
        property_id         UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        shift_date          DATE NOT NULL DEFAULT CURRENT_DATE,
        shift_name          VARCHAR(24) NOT NULL DEFAULT 'Morning',
        category            VARCHAR(32) NOT NULL DEFAULT 'Handover',
        room_number         VARCHAR(32) NOT NULL DEFAULT '',
        message             TEXT NOT NULL,
        pinned              BOOLEAN NOT NULL DEFAULT FALSE,
        created_by          VARCHAR(160) NOT NULL DEFAULT '',
        acknowledged_by     VARCHAR(160) NOT NULL DEFAULT '',
        acknowledged_at     TIMESTAMPTZ,
        created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ops_logbook_org_prop_date
        ON ops.shift_logbook (organization_id, property_id, pinned DESC, created_at DESC)
    """,
    # 2. Dated Guest Traces & Reminders
    """
    CREATE TABLE IF NOT EXISTS ops.guest_traces (
        id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id     UUID NOT NULL,
        property_id         UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        reservation_code    VARCHAR(40) NOT NULL DEFAULT '',
        room_number         VARCHAR(32) NOT NULL DEFAULT '',
        guest_name          VARCHAR(160) NOT NULL DEFAULT '',
        department          VARCHAR(32) NOT NULL DEFAULT 'Front Desk',
        title               VARCHAR(200) NOT NULL,
        notes               TEXT NOT NULL DEFAULT '',
        due_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        status              VARCHAR(24) NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'snoozed', 'done')),
        created_by          VARCHAR(160) NOT NULL DEFAULT '',
        completed_by        VARCHAR(160) NOT NULL DEFAULT '',
        completed_at        TIMESTAMPTZ,
        created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ops_traces_org_prop_status_due
        ON ops.guest_traces (organization_id, property_id, status, due_at ASC)
    """,
    # 3. Lost & Found Registry
    """
    CREATE TABLE IF NOT EXISTS ops.lost_and_found (
        id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id     UUID NOT NULL,
        property_id         UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        item_code           VARCHAR(32) NOT NULL UNIQUE,
        item_name           VARCHAR(180) NOT NULL,
        description         TEXT NOT NULL DEFAULT '',
        location_found      VARCHAR(120) NOT NULL DEFAULT '',
        room_number         VARCHAR(32) NOT NULL DEFAULT '',
        guest_name          VARCHAR(160) NOT NULL DEFAULT '',
        found_by            VARCHAR(160) NOT NULL DEFAULT '',
        status              VARCHAR(24) NOT NULL DEFAULT 'stored' CHECK (status IN ('stored', 'claimed', 'disposed')),
        claimed_by          VARCHAR(160) NOT NULL DEFAULT '',
        claimed_at          TIMESTAMPTZ,
        notes               TEXT NOT NULL DEFAULT '',
        created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ops_lost_found_org_prop_status
        ON ops.lost_and_found (organization_id, property_id, status, created_at DESC)
    """,
    # 4. Guest Loan Items (Umbrellas, Adapters, Baby Cots, Irons)
    """
    CREATE TABLE IF NOT EXISTS ops.loan_items (
        id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id     UUID NOT NULL,
        property_id         UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        item_name           VARCHAR(160) NOT NULL,
        quantity            INT NOT NULL DEFAULT 1,
        room_number         VARCHAR(32) NOT NULL DEFAULT '',
        reservation_code    VARCHAR(40) NOT NULL DEFAULT '',
        guest_name          VARCHAR(160) NOT NULL DEFAULT '',
        deposit_amount      NUMERIC(10,2) NOT NULL DEFAULT 0.00,
        status              VARCHAR(24) NOT NULL DEFAULT 'lent' CHECK (status IN ('lent', 'returned', 'lost')),
        lent_by             VARCHAR(160) NOT NULL DEFAULT '',
        returned_by         VARCHAR(160) NOT NULL DEFAULT '',
        returned_at         TIMESTAMPTZ,
        notes               TEXT NOT NULL DEFAULT '',
        created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ops_loan_items_org_prop_status
        ON ops.loan_items (organization_id, property_id, status, room_number)
    """,
    # Strict Multi-Tenant PostgreSQL RLS on all 4 tables
    "ALTER TABLE ops.shift_logbook ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_ops_shift_logbook ON ops.shift_logbook",
    """
    CREATE POLICY tenant_rls_ops_shift_logbook ON ops.shift_logbook
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    "ALTER TABLE ops.guest_traces ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_ops_guest_traces ON ops.guest_traces",
    """
    CREATE POLICY tenant_rls_ops_guest_traces ON ops.guest_traces
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    "ALTER TABLE ops.lost_and_found ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_ops_lost_and_found ON ops.lost_and_found",
    """
    CREATE POLICY tenant_rls_ops_lost_and_found ON ops.lost_and_found
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    "ALTER TABLE ops.loan_items ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_ops_loan_items ON ops.loan_items",
    """
    CREATE POLICY tenant_rls_ops_loan_items ON ops.loan_items
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
)


async def ensure_phase11_schema(session: AsyncSession) -> None:
    """Idempotently create Phase 11B tables with fast-path to avoid concurrent policy lock contention."""
    exists = (
        await session.execute(
            text(
                """
                SELECT (
                    to_regclass('ops.shift_logbook') IS NOT NULL
                    AND to_regclass('ops.guest_traces') IS NOT NULL
                    AND to_regclass('ops.lost_and_found') IS NOT NULL
                    AND to_regclass('ops.loan_items') IS NOT NULL
                )
                """
            )
        )
    ).scalar()
    if exists:
        return
    for ddl in PHASE11_DDL:
        await session.execute(text(ddl))
