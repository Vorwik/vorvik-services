"""Idempotent Phase 10 (In-Stay Pulse, Dining/Buffet Voting & AI Kitchen Management) schema guard."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE10_DDL: tuple[str, ...] = (
    "CREATE SCHEMA IF NOT EXISTS rep",
    "CREATE SCHEMA IF NOT EXISTS kit",
    # --- 1. IN-STAY PULSE CHECKS ---
    """
    CREATE TABLE IF NOT EXISTS rep.pulse_checks (
        id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id     UUID NOT NULL,
        property_id         UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        room_number         VARCHAR(32) NOT NULL DEFAULT '',
        guest_name          VARCHAR(160) NOT NULL DEFAULT 'In-House Guest',
        mood                VARCHAR(16) NOT NULL CHECK (mood IN ('happy', 'okay', 'fix')),
        issues              JSONB NOT NULL DEFAULT '[]'::jsonb,
        note                TEXT NOT NULL DEFAULT '',
        language            VARCHAR(16) NOT NULL DEFAULT 'en',
        linked_task_code    VARCHAR(32) NOT NULL DEFAULT '',
        linked_hk_code      VARCHAR(32) NOT NULL DEFAULT '',
        linked_mt_code      VARCHAR(32) NOT NULL DEFAULT '',
        created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_rep_pulse_org_prop_created
        ON rep.pulse_checks (organization_id, property_id, created_at DESC)
    """,
    # --- 2. DINING / BUFFET DISHES & GUEST VOTES ---
    """
    CREATE TABLE IF NOT EXISTS rep.dining_dishes (
        id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id     UUID NOT NULL,
        property_id         UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        name                VARCHAR(180) NOT NULL,
        meal_session        VARCHAR(24) NOT NULL DEFAULT 'breakfast',
        category            VARCHAR(80) NOT NULL DEFAULT 'Main',
        price_label         VARCHAR(32) NOT NULL DEFAULT 'Included',
        dietary_tags        JSONB NOT NULL DEFAULT '[]'::jsonb,
        is_active           BOOLEAN NOT NULL DEFAULT TRUE,
        created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_rep_dishes_org_prop_session
        ON rep.dining_dishes (organization_id, property_id, meal_session, is_active)
    """,
    """
    CREATE TABLE IF NOT EXISTS rep.dish_votes (
        id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id     UUID NOT NULL,
        property_id         UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        dish_id             UUID NOT NULL REFERENCES rep.dining_dishes(id) ON DELETE CASCADE,
        meal_session        VARCHAR(24) NOT NULL DEFAULT 'breakfast',
        is_favourite        BOOLEAN NOT NULL DEFAULT FALSE,
        thumbs              VARCHAR(8) NOT NULL DEFAULT '' CHECK (thumbs IN ('', 'up', 'down')),
        issue_tags          JSONB NOT NULL DEFAULT '[]'::jsonb,
        room_number         VARCHAR(32) NOT NULL DEFAULT '',
        language            VARCHAR(16) NOT NULL DEFAULT 'en',
        created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_rep_dish_votes_org_prop_dish
        ON rep.dish_votes (organization_id, property_id, dish_id, created_at DESC)
    """,
    # --- 3. KITCHEN MANAGEMENT & AI SUPPLIER BILL SCANNER ---
    """
    CREATE TABLE IF NOT EXISTS kit.purchase_bills (
        id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id     UUID NOT NULL,
        property_id         UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        supplier_name       VARCHAR(160) NOT NULL,
        invoice_number      VARCHAR(80) NOT NULL DEFAULT '',
        invoice_date        DATE NOT NULL DEFAULT CURRENT_DATE,
        category            VARCHAR(64) NOT NULL DEFAULT 'Kitchen & F&B Supplies',
        currency            VARCHAR(8) NOT NULL DEFAULT 'USD',
        subtotal            NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        tax_amount          NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        grand_total         NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        entry_mode          VARCHAR(16) NOT NULL DEFAULT 'ai_scan',
        ai_provider         VARCHAR(32) NOT NULL DEFAULT 'manual',
        ai_confidence       NUMERIC(4,3) NOT NULL DEFAULT 1.000,
        posted_to_stock     BOOLEAN NOT NULL DEFAULT TRUE,
        posted_to_pnl       BOOLEAN NOT NULL DEFAULT TRUE,
        linked_expense_id   UUID,
        notes               TEXT NOT NULL DEFAULT '',
        created_by          VARCHAR(160) NOT NULL DEFAULT '',
        created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_kit_bills_org_prop_date
        ON kit.purchase_bills (organization_id, property_id, invoice_date DESC, created_at DESC)
    """,
    """
    CREATE TABLE IF NOT EXISTS kit.purchase_items (
        id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id     UUID NOT NULL,
        property_id         UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        bill_id             UUID NOT NULL REFERENCES kit.purchase_bills(id) ON DELETE CASCADE,
        ingredient_name     VARCHAR(160) NOT NULL,
        quantity            NUMERIC(12,3) NOT NULL DEFAULT 1.000,
        unit                VARCHAR(24) NOT NULL DEFAULT 'kg',
        unit_price          NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        line_total          NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        confidence          NUMERIC(4,3) NOT NULL DEFAULT 1.000,
        needs_verify        BOOLEAN NOT NULL DEFAULT FALSE,
        created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_kit_items_org_bill
        ON kit.purchase_items (organization_id, bill_id)
    """,
    """
    CREATE TABLE IF NOT EXISTS kit.inventory_items (
        id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id     UUID NOT NULL,
        property_id         UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        ingredient_name     VARCHAR(160) NOT NULL,
        category            VARCHAR(64) NOT NULL DEFAULT 'Produce & Vegetables',
        unit                VARCHAR(24) NOT NULL DEFAULT 'kg',
        current_stock       NUMERIC(12,3) NOT NULL DEFAULT 0.000,
        min_par_level       NUMERIC(12,3) NOT NULL DEFAULT 5.000,
        last_unit_cost      NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        prev_unit_cost      NUMERIC(12,2),
        price_change_pct    NUMERIC(6,2) NOT NULL DEFAULT 0.00,
        last_supplier       VARCHAR(160) NOT NULL DEFAULT '',
        updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS idx_kit_inv_org_prop_name
        ON kit.inventory_items (organization_id, property_id, LOWER(ingredient_name))
    """,
    """
    CREATE TABLE IF NOT EXISTS kit.stock_logs (
        id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id     UUID NOT NULL,
        property_id         UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        inventory_item_id   UUID NOT NULL REFERENCES kit.inventory_items(id) ON DELETE CASCADE,
        ingredient_name     VARCHAR(160) NOT NULL,
        log_type            VARCHAR(16) NOT NULL CHECK (log_type IN ('purchase', 'usage', 'waste')),
        quantity_delta      NUMERIC(12,3) NOT NULL,
        unit                VARCHAR(24) NOT NULL DEFAULT 'kg',
        estimated_cost      NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        reason              VARCHAR(240) NOT NULL DEFAULT '',
        logged_by           VARCHAR(160) NOT NULL DEFAULT '',
        created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_kit_logs_org_prop_type_created
        ON kit.stock_logs (organization_id, property_id, log_type, created_at DESC)
    """,
    # --- STRICT POSTGRESQL ROW-LEVEL SECURITY ON ALL PHASE 10 TABLES ---
    "ALTER TABLE rep.pulse_checks ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_rep_pulse_checks ON rep.pulse_checks",
    """
    CREATE POLICY tenant_rls_rep_pulse_checks ON rep.pulse_checks
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    "ALTER TABLE rep.dining_dishes ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_rep_dining_dishes ON rep.dining_dishes",
    """
    CREATE POLICY tenant_rls_rep_dining_dishes ON rep.dining_dishes
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    "ALTER TABLE rep.dish_votes ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_rep_dish_votes ON rep.dish_votes",
    """
    CREATE POLICY tenant_rls_rep_dish_votes ON rep.dish_votes
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    "ALTER TABLE kit.purchase_bills ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_kit_purchase_bills ON kit.purchase_bills",
    """
    CREATE POLICY tenant_rls_kit_purchase_bills ON kit.purchase_bills
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    "ALTER TABLE kit.purchase_items ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_kit_purchase_items ON kit.purchase_items",
    """
    CREATE POLICY tenant_rls_kit_purchase_items ON kit.purchase_items
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    "ALTER TABLE kit.inventory_items ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_kit_inventory_items ON kit.inventory_items",
    """
    CREATE POLICY tenant_rls_kit_inventory_items ON kit.inventory_items
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    "ALTER TABLE kit.stock_logs ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_kit_stock_logs ON kit.stock_logs",
    """
    CREATE POLICY tenant_rls_kit_stock_logs ON kit.stock_logs
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
)


async def ensure_phase10_schema(session: AsyncSession) -> None:
    """Idempotently create Phase 10 tables, indexes, and strict tenant RLS policies.

    Fast-paths when tables already exist to avoid concurrent DROP/CREATE POLICY lock contention.
    """
    exists = (
        await session.execute(
            text(
                """
                SELECT (
                    to_regclass('rep.pulse_checks') IS NOT NULL
                    AND to_regclass('rep.dining_dishes') IS NOT NULL
                    AND to_regclass('rep.dish_votes') IS NOT NULL
                    AND to_regclass('kit.purchase_bills') IS NOT NULL
                    AND to_regclass('kit.purchase_items') IS NOT NULL
                    AND to_regclass('kit.inventory_items') IS NOT NULL
                    AND to_regclass('kit.stock_logs') IS NOT NULL
                )
                """
            )
        )
    ).scalar()
    if exists:
        return
    for ddl in PHASE10_DDL:
        await session.execute(text(ddl))
