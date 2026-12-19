"""Phase 29 Schema: Finance & Accounts, Expenses, Approvals, Budgets, Cash Reconciliation & Procurement."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE29_FINANCE_DDL: tuple[str, ...] = (
    "CREATE SEQUENCE IF NOT EXISTS bil.expense_seq START 2001",
    "CREATE SEQUENCE IF NOT EXISTS bil.exp_pay_seq START 5001",
    "CREATE SEQUENCE IF NOT EXISTS bil.cash_mov_seq START 7001",
    "CREATE SEQUENCE IF NOT EXISTS fnb.grn_seq START 4001",
    "CREATE SEQUENCE IF NOT EXISTS bil.export_seq START 9001",
    # 1. Finance & Governance Policy Settings per Property
    """
    CREATE TABLE IF NOT EXISTS bil.finance_settings (
        property_id                UUID PRIMARY KEY REFERENCES prop.properties(id) ON DELETE CASCADE,
        organization_id            UUID NOT NULL,
        allow_self_expense_approval BOOLEAN NOT NULL DEFAULT FALSE,
        self_approval_max_amount   NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        small_expense_threshold    NUMERIC(12,2) NOT NULL DEFAULT 100.00,
        high_value_threshold       NUMERIC(12,2) NOT NULL DEFAULT 1000.00,
        budget_warn_thresholds     JSONB NOT NULL DEFAULT '[75, 90, 100]'::jsonb,
        allow_po_over_delivery     BOOLEAN NOT NULL DEFAULT FALSE,
        updated_by                 VARCHAR(160) NOT NULL DEFAULT '',
        updated_at                 TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    # 2. Configurable Hotel-Wide Expense Categories
    """
    CREATE TABLE IF NOT EXISTS bil.expense_categories (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        code            VARCHAR(32) NOT NULL,
        name            VARCHAR(80) NOT NULL,
        department      VARCHAR(64) NOT NULL DEFAULT 'General',
        description     VARCHAR(240) NOT NULL DEFAULT '',
        is_active       BOOLEAN NOT NULL DEFAULT TRUE,
        created_by      VARCHAR(160) NOT NULL DEFAULT '',
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (property_id, name)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_bil_exp_cats_org_prop ON bil.expense_categories (organization_id, property_id, is_active)",
    # 3. Extend bil.expenses non-destructively for E1-E2 full workflow
    """
    ALTER TABLE IF EXISTS bil.expenses
        ADD COLUMN IF NOT EXISTS title VARCHAR(180) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS category_id UUID,
        ADD COLUMN IF NOT EXISTS department VARCHAR(64) NOT NULL DEFAULT 'General',
        ADD COLUMN IF NOT EXISTS outlet_id UUID,
        ADD COLUMN IF NOT EXISTS supplier_id UUID,
        ADD COLUMN IF NOT EXISTS supplier_invoice_no VARCHAR(120) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS register_id UUID,
        ADD COLUMN IF NOT EXISTS shift_id UUID,
        ADD COLUMN IF NOT EXISTS approval_status VARCHAR(32) NOT NULL DEFAULT 'APPROVED',
        ADD COLUMN IF NOT EXISTS payment_status VARCHAR(24) NOT NULL DEFAULT 'UNPAID',
        ADD COLUMN IF NOT EXISTS paid_amount NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        ADD COLUMN IF NOT EXISTS submitted_by VARCHAR(160) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS submitted_at TIMESTAMPTZ,
        ADD COLUMN IF NOT EXISTS approved_by VARCHAR(160) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS approved_at TIMESTAMPTZ,
        ADD COLUMN IF NOT EXISTS rejected_by VARCHAR(160) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS rejected_at TIMESTAMPTZ,
        ADD COLUMN IF NOT EXISTS rejection_reason VARCHAR(300) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS clarification_notes TEXT NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS internal_notes TEXT NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS idempotency_key VARCHAR(160),
        ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    """,
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_bil_expenses_idem_unique ON bil.expenses (organization_id, idempotency_key) WHERE idempotency_key IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS idx_bil_expenses_approval_status ON bil.expenses (organization_id, property_id, approval_status, payment_status, bill_date DESC)",
    # 4. Private Receipt Attachments & Multi-file Metadata
    """
    CREATE TABLE IF NOT EXISTS bil.expense_attachments (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        expense_id      UUID NOT NULL REFERENCES bil.expenses(id) ON DELETE CASCADE,
        file_name       VARCHAR(180) NOT NULL,
        mime_type       VARCHAR(64) NOT NULL,
        file_size_bytes INT NOT NULL DEFAULT 0,
        storage_backend VARCHAR(24) NOT NULL DEFAULT 'local',
        object_key      VARCHAR(320) NOT NULL,
        uploaded_by     VARCHAR(160) NOT NULL DEFAULT '',
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_bil_exp_att_exp ON bil.expense_attachments (organization_id, expense_id)",
    # 5. Immutable Expense Approval Audit History
    """
    CREATE TABLE IF NOT EXISTS bil.expense_approvals (
        id               UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id  UUID NOT NULL,
        property_id      UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        expense_id       UUID NOT NULL REFERENCES bil.expenses(id) ON DELETE CASCADE,
        previous_status  VARCHAR(32) NOT NULL,
        new_status       VARCHAR(32) NOT NULL,
        action           VARCHAR(32) NOT NULL,
        actor_email      VARCHAR(160) NOT NULL,
        actor_role       VARCHAR(48) NOT NULL DEFAULT '',
        comment          VARCHAR(400) NOT NULL DEFAULT '',
        policy_exception BOOLEAN NOT NULL DEFAULT FALSE,
        created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_bil_exp_appr_exp ON bil.expense_approvals (organization_id, expense_id, created_at DESC)",
    # 6. Separate Expense Payments Ledger
    """
    CREATE TABLE IF NOT EXISTS bil.expense_payments (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        expense_id      UUID NOT NULL REFERENCES bil.expenses(id) ON DELETE CASCADE,
        payment_code    VARCHAR(32) NOT NULL,
        amount          NUMERIC(12,2) NOT NULL CHECK (amount > 0),
        payment_method  VARCHAR(48) NOT NULL,
        reference_no    VARCHAR(120) NOT NULL DEFAULT '',
        register_id     UUID,
        shift_id        UUID,
        notes           VARCHAR(240) NOT NULL DEFAULT '',
        idempotency_key VARCHAR(160),
        paid_by         VARCHAR(160) NOT NULL,
        paid_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_bil_exp_pay_idem ON bil.expense_payments (organization_id, idempotency_key) WHERE idempotency_key IS NOT NULL",
    # 7. Monthly Category & Department Budgets + Alert Log
    """
    CREATE TABLE IF NOT EXISTS bil.expense_budgets (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        category        VARCHAR(80) NOT NULL,
        department      VARCHAR(64) NOT NULL DEFAULT '',
        budget_year     INT NOT NULL,
        budget_month    INT NOT NULL CHECK (budget_month BETWEEN 1 AND 12),
        period_key      VARCHAR(7) NOT NULL,
        budget_amount   NUMERIC(12,2) NOT NULL CHECK (budget_amount >= 0),
        currency        VARCHAR(8) NOT NULL DEFAULT 'USD',
        warn_thresholds JSONB NOT NULL DEFAULT '[75, 90, 100]'::jsonb,
        is_active       BOOLEAN NOT NULL DEFAULT TRUE,
        created_by      VARCHAR(160) NOT NULL DEFAULT '',
        updated_by      VARCHAR(160) NOT NULL DEFAULT '',
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (property_id, category, department, period_key)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_bil_budgets_period ON bil.expense_budgets (organization_id, property_id, period_key)",
    """
    CREATE TABLE IF NOT EXISTS bil.budget_alerts (
        id             UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id    UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        budget_id      UUID NOT NULL REFERENCES bil.expense_budgets(id) ON DELETE CASCADE,
        period_key     VARCHAR(7) NOT NULL,
        threshold_pct  INT NOT NULL,
        approved_spent NUMERIC(12,2) NOT NULL,
        budget_amount  NUMERIC(12,2) NOT NULL,
        utilization_pct NUMERIC(6,2) NOT NULL,
        message        VARCHAR(300) NOT NULL,
        acknowledged   BOOLEAN NOT NULL DEFAULT FALSE,
        triggered_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (budget_id, threshold_pct)
    )
    """,
    # 8. Extend Existing F&B Cash Registers & Cashier Shifts for Hotel-Wide E3 Reconciliation
    """
    ALTER TABLE IF EXISTS fnb.cash_registers
        ADD COLUMN IF NOT EXISTS department VARCHAR(64) NOT NULL DEFAULT 'Restaurant'
    """,
    """
    ALTER TABLE IF EXISTS fnb.cashier_shifts
        ADD COLUMN IF NOT EXISTS department VARCHAR(64) NOT NULL DEFAULT 'Restaurant',
        ADD COLUMN IF NOT EXISTS cash_paid_out NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        ADD COLUMN IF NOT EXISTS cash_transfers NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        ADD COLUMN IF NOT EXISTS reconciliation_status VARCHAR(24) NOT NULL DEFAULT 'UNRECONCILED',
        ADD COLUMN IF NOT EXISTS reviewed_by VARCHAR(160) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS reviewed_at TIMESTAMPTZ,
        ADD COLUMN IF NOT EXISTS review_notes TEXT NOT NULL DEFAULT ''
    """,
    """
    CREATE TABLE IF NOT EXISTS bil.cash_movements (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        register_id     UUID NOT NULL REFERENCES fnb.cash_registers(id) ON DELETE CASCADE,
        shift_id        UUID NOT NULL REFERENCES fnb.cashier_shifts(id) ON DELETE CASCADE,
        movement_code   VARCHAR(32) NOT NULL,
        direction       VARCHAR(8) NOT NULL CHECK (direction IN ('IN', 'OUT')),
        movement_type   VARCHAR(32) NOT NULL,
        amount          NUMERIC(12,2) NOT NULL CHECK (amount >= 0),
        currency        VARCHAR(8) NOT NULL DEFAULT 'USD',
        reference_type  VARCHAR(32) NOT NULL DEFAULT '',
        reference_id    VARCHAR(120) NOT NULL DEFAULT '',
        description     VARCHAR(300) NOT NULL DEFAULT '',
        cashier_email   VARCHAR(160) NOT NULL,
        idempotency_key VARCHAR(160),
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_bil_cash_mov_idem ON bil.cash_movements (organization_id, idempotency_key) WHERE idempotency_key IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS idx_bil_cash_mov_shift ON bil.cash_movements (organization_id, shift_id, created_at DESC)",
    """
    CREATE TABLE IF NOT EXISTS bil.cash_reconciliations (
        id                   UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id      UUID NOT NULL,
        property_id          UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        register_id          UUID NOT NULL REFERENCES fnb.cash_registers(id) ON DELETE CASCADE,
        shift_id             UUID NOT NULL REFERENCES fnb.cashier_shifts(id) ON DELETE CASCADE,
        action_type          VARCHAR(32) NOT NULL DEFAULT 'close_count',
        expected_cash        NUMERIC(12,2) NOT NULL,
        actual_cash          NUMERIC(12,2) NOT NULL,
        variance             NUMERIC(12,2) NOT NULL,
        reconciliation_state VARCHAR(24) NOT NULL,
        adjustment_delta     NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        reason               VARCHAR(300) NOT NULL DEFAULT '',
        actor_email          VARCHAR(160) NOT NULL,
        created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_bil_cash_rec_shift ON bil.cash_reconciliations (organization_id, shift_id, created_at DESC)",
    # 9. Extend Existing Suppliers & Purchase Orders + Separate Goods Received Notes (GRN)
    """
    ALTER TABLE IF EXISTS fnb.suppliers
        ADD COLUMN IF NOT EXISTS supplier_code VARCHAR(32) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS category VARCHAR(64) NOT NULL DEFAULT 'General',
        ADD COLUMN IF NOT EXISTS address VARCHAR(240) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS city VARCHAR(80) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS country VARCHAR(80) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS tax_number VARCHAR(64) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS external_accounting_id VARCHAR(80) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS accounting_code VARCHAR(64) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS default_currency VARCHAR(8) NOT NULL DEFAULT 'USD',
        ADD COLUMN IF NOT EXISTS notes TEXT NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    """,
    """
    ALTER TABLE IF EXISTS fnb.purchase_orders
        ADD COLUMN IF NOT EXISTS department VARCHAR(64) NOT NULL DEFAULT 'Kitchen & F&B',
        ADD COLUMN IF NOT EXISTS destination_location VARCHAR(80) NOT NULL DEFAULT 'Main Kitchen',
        ADD COLUMN IF NOT EXISTS order_date DATE NOT NULL DEFAULT CURRENT_DATE,
        ADD COLUMN IF NOT EXISTS expected_delivery_date DATE,
        ADD COLUMN IF NOT EXISTS currency VARCHAR(8) NOT NULL DEFAULT 'USD',
        ADD COLUMN IF NOT EXISTS subtotal NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        ADD COLUMN IF NOT EXISTS discount_total NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        ADD COLUMN IF NOT EXISTS tax_total NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        ADD COLUMN IF NOT EXISTS submitted_by VARCHAR(160) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS submitted_at TIMESTAMPTZ,
        ADD COLUMN IF NOT EXISTS approved_by VARCHAR(160) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS approved_at TIMESTAMPTZ,
        ADD COLUMN IF NOT EXISTS rejected_by VARCHAR(160) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS rejected_at TIMESTAMPTZ,
        ADD COLUMN IF NOT EXISTS rejection_reason VARCHAR(300) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS sent_at TIMESTAMPTZ,
        ADD COLUMN IF NOT EXISTS supplier_confirmed BOOLEAN NOT NULL DEFAULT FALSE,
        ADD COLUMN IF NOT EXISTS amendment_history JSONB NOT NULL DEFAULT '[]'::jsonb
    """,
    """
    CREATE TABLE IF NOT EXISTS fnb.goods_received_notes (
        id                   UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id      UUID NOT NULL,
        property_id          UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        purchase_order_id    UUID NOT NULL REFERENCES fnb.purchase_orders(id) ON DELETE CASCADE,
        po_number            VARCHAR(32) NOT NULL,
        supplier_id          UUID REFERENCES fnb.suppliers(id) ON DELETE SET NULL,
        supplier_name        VARCHAR(160) NOT NULL,
        grn_number           VARCHAR(32) NOT NULL UNIQUE,
        destination_location VARCHAR(80) NOT NULL DEFAULT 'Main Store',
        delivery_note_no     VARCHAR(80) NOT NULL DEFAULT '',
        supplier_invoice_ref VARCHAR(120) NOT NULL DEFAULT '',
        delivery_date        DATE NOT NULL DEFAULT CURRENT_DATE,
        status               VARCHAR(24) NOT NULL DEFAULT 'POSTED',
        receiving_notes      TEXT NOT NULL DEFAULT '',
        attachment_url       TEXT NOT NULL DEFAULT '',
        idempotency_key      VARCHAR(160),
        received_by          VARCHAR(160) NOT NULL,
        verified_by          VARCHAR(160) NOT NULL DEFAULT '',
        created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_fnb_grn_idem ON fnb.goods_received_notes (organization_id, idempotency_key) WHERE idempotency_key IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS idx_fnb_grn_po ON fnb.goods_received_notes (organization_id, property_id, purchase_order_id, created_at DESC)",
    """
    CREATE TABLE IF NOT EXISTS fnb.goods_received_items (
        id                 UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id    UUID NOT NULL,
        grn_id             UUID NOT NULL REFERENCES fnb.goods_received_notes(id) ON DELETE CASCADE,
        purchase_order_id  UUID NOT NULL REFERENCES fnb.purchase_orders(id) ON DELETE CASCADE,
        inventory_item_id  UUID NOT NULL REFERENCES kit.inventory_items(id) ON DELETE RESTRICT,
        item_name          VARCHAR(160) NOT NULL,
        unit               VARCHAR(24) NOT NULL DEFAULT 'kg',
        ordered_qty        NUMERIC(12,4) NOT NULL DEFAULT 0,
        received_qty       NUMERIC(12,4) NOT NULL DEFAULT 0,
        accepted_qty       NUMERIC(12,4) NOT NULL DEFAULT 0,
        rejected_qty       NUMERIC(12,4) NOT NULL DEFAULT 0,
        damaged_qty        NUMERIC(12,4) NOT NULL DEFAULT 0,
        missing_qty        NUMERIC(12,4) NOT NULL DEFAULT 0,
        unit_cost          NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        stock_movement_id  UUID,
        notes              VARCHAR(240) NOT NULL DEFAULT '',
        created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    # 10. Link stock_movements to GRNs optionally
    """
    ALTER TABLE IF EXISTS fnb.stock_movements
        ADD COLUMN IF NOT EXISTS grn_id UUID,
        ADD COLUMN IF NOT EXISTS grn_item_id UUID
    """,
    # 11. Financial Export Jobs & Download History
    """
    CREATE TABLE IF NOT EXISTS bil.finance_export_jobs (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        export_code     VARCHAR(32) NOT NULL,
        export_type     VARCHAR(48) NOT NULL,
        export_format   VARCHAR(12) NOT NULL,
        status          VARCHAR(24) NOT NULL DEFAULT 'COMPLETED',
        filters_json    JSONB NOT NULL DEFAULT '{}'::jsonb,
        row_count       INT NOT NULL DEFAULT 0,
        file_name       VARCHAR(180) NOT NULL,
        mime_type       VARCHAR(120) NOT NULL,
        storage_backend VARCHAR(24) NOT NULL DEFAULT 'local',
        object_key      VARCHAR(320) NOT NULL DEFAULT '',
        error_message   TEXT NOT NULL DEFAULT '',
        requested_by    VARCHAR(160) NOT NULL,
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        completed_at    TIMESTAMPTZ
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_bil_export_jobs_org_prop ON bil.finance_export_jobs (organization_id, property_id, created_at DESC)",
)

_FINANCE_RLS_TABLES: tuple[str, ...] = (
    "bil.finance_settings",
    "bil.expense_categories",
    "bil.expense_attachments",
    "bil.expense_approvals",
    "bil.expense_payments",
    "bil.expense_budgets",
    "bil.budget_alerts",
    "bil.cash_movements",
    "bil.cash_reconciliations",
    "fnb.goods_received_notes",
    "fnb.goods_received_items",
    "bil.finance_export_jobs",
)


def _finance_rls_statements() -> list[str]:
    stmts: list[str] = []
    for tbl in _FINANCE_RLS_TABLES:
        pol = "tenant_rls_" + tbl.replace(".", "_")
        stmts.append(f"ALTER TABLE {tbl} ENABLE ROW LEVEL SECURITY")
        stmts.append(f"DROP POLICY IF EXISTS {pol} ON {tbl}")
        stmts.append(
            f"""
            CREATE POLICY {pol} ON {tbl}
                USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
                WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
            """
        )
    return stmts


ALL_PHASE29_FINANCE_DDL: tuple[str, ...] = PHASE29_FINANCE_DDL + tuple(_finance_rls_statements())


async def _is_phase29_ready(session: AsyncSession) -> bool:
    return bool(
        (
            await session.execute(
                text(
                    """
                    SELECT (
                        to_regclass('bil.expense_categories') IS NOT NULL
                        AND to_regclass('bil.expense_budgets') IS NOT NULL
                        AND to_regclass('bil.cash_movements') IS NOT NULL
                        AND to_regclass('fnb.goods_received_notes') IS NOT NULL
                        AND to_regclass('bil.finance_export_jobs') IS NOT NULL
                    )
                    """
                )
            )
        ).scalar()
    )


async def ensure_phase29_finance_schema(session: AsyncSession) -> None:
    """Idempotently ensure Phase 29 Finance & Accounts schema exists with fast-path & lock safety."""
    if await _is_phase29_ready(session):
        return
    await session.execute(text("SELECT pg_advisory_xact_lock(292901)"))
    if await _is_phase29_ready(session):
        return
    for ddl in ALL_PHASE29_FINANCE_DDL:
        await session.execute(text(ddl))
