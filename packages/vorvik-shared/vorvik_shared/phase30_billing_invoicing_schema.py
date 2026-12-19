"""
VORWIK Phase 30 Schema — Requirement 4.5 Complete Billing & Invoicing.

Extends existing bil.folios, bil.folio_items, bil.payments, prop.properties,
and adds bil.bills, bil.tax_components, bil.discount_policies, bil.discount_requests,
bil.payment_allocations, bil.charge_split_groups, bil.document_sequences,
bil.fiscal_documents, bil.document_deliveries, bil.refund_requests,
bil.corporate_invoices, bil.corporate_payments, bil.business_day_closures,
and bil.night_audit_logs with property/tenant scoping and RLS policies.
"""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE30_BILLING_DDL: list[str] = [
    # 1. Extend prop.properties for Business Day, Night Audit & Sequential Numbering prefixes
    "ALTER TABLE prop.properties ADD COLUMN IF NOT EXISTS timezone VARCHAR(64) NOT NULL DEFAULT 'Asia/Colombo'",
    "ALTER TABLE prop.properties ADD COLUMN IF NOT EXISTS night_audit_time VARCHAR(16) NOT NULL DEFAULT '23:30'",
    "ALTER TABLE prop.properties ADD COLUMN IF NOT EXISTS business_day_close_time VARCHAR(16) NOT NULL DEFAULT '23:59'",
    "ALTER TABLE prop.properties ADD COLUMN IF NOT EXISTS room_posting_mode VARCHAR(32) NOT NULL DEFAULT 'upfront_or_nightly'",
    "ALTER TABLE prop.properties ADD COLUMN IF NOT EXISTS auto_apply_advances BOOLEAN NOT NULL DEFAULT TRUE",
    "ALTER TABLE prop.properties ADD COLUMN IF NOT EXISTS discount_before_tax BOOLEAN NOT NULL DEFAULT TRUE",
    "ALTER TABLE prop.properties ADD COLUMN IF NOT EXISTS invoice_prefix VARCHAR(16) NOT NULL DEFAULT 'INV'",
    "ALTER TABLE prop.properties ADD COLUMN IF NOT EXISTS receipt_prefix VARCHAR(16) NOT NULL DEFAULT 'RCP'",
    "ALTER TABLE prop.properties ADD COLUMN IF NOT EXISTS credit_note_prefix VARCHAR(16) NOT NULL DEFAULT 'CN'",
    "ALTER TABLE prop.properties ADD COLUMN IF NOT EXISTS proforma_prefix VARCHAR(16) NOT NULL DEFAULT 'PRO'",
    "ALTER TABLE prop.properties ADD COLUMN IF NOT EXISTS invoice_terms TEXT NOT NULL DEFAULT ''",
    # 2. Extend res.reservations for stay billing arrangement & routing config
    "ALTER TABLE res.reservations ADD COLUMN IF NOT EXISTS billing_arrangement VARCHAR(40) NOT NULL DEFAULT 'guest_all'",
    "ALTER TABLE res.reservations ADD COLUMN IF NOT EXISTS billing_routing_rules JSONB NOT NULL DEFAULT '{}'::jsonb",
    # 3. Extend bil.folios for Master Folio tracking, guest/company linking, advances & close lock
    "ALTER TABLE bil.folios ADD COLUMN IF NOT EXISTS guest_id UUID",
    "ALTER TABLE bil.folios ADD COLUMN IF NOT EXISTS corporate_account_id UUID",
    "ALTER TABLE bil.folios ADD COLUMN IF NOT EXISTS billing_arrangement VARCHAR(40) NOT NULL DEFAULT 'guest_all'",
    "ALTER TABLE bil.folios ADD COLUMN IF NOT EXISTS advance_balance NUMERIC(12, 2) NOT NULL DEFAULT 0.00",
    "ALTER TABLE bil.folios ADD COLUMN IF NOT EXISTS business_date DATE",
    "ALTER TABLE bil.folios ADD COLUMN IF NOT EXISTS closed_at TIMESTAMPTZ",
    "ALTER TABLE bil.folios ADD COLUMN IF NOT EXISTS closed_by VARCHAR(160) NOT NULL DEFAULT ''",
    # 4. Multiple Bills & Payers under One Master Folio
    """
    CREATE TABLE IF NOT EXISTS bil.bills (
        id                   UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id      UUID NOT NULL,
        property_id          UUID NOT NULL,
        folio_id             UUID NOT NULL REFERENCES bil.folios(id) ON DELETE CASCADE,
        bill_number          INT NOT NULL DEFAULT 1,
        label                VARCHAR(120) NOT NULL DEFAULT 'Guest Bill 1',
        payer_type           VARCHAR(32) NOT NULL DEFAULT 'guest',
        payer_name           VARCHAR(160) NOT NULL DEFAULT '',
        payer_email          VARCHAR(160) NOT NULL DEFAULT '',
        payer_phone          VARCHAR(64) NOT NULL DEFAULT '',
        payer_tax_id         VARCHAR(80) NOT NULL DEFAULT '',
        payer_address        TEXT NOT NULL DEFAULT '',
        corporate_account_id UUID,
        total_amount         NUMERIC(12, 2) NOT NULL DEFAULT 0.00,
        paid_amount          NUMERIC(12, 2) NOT NULL DEFAULT 0.00,
        balance_amount       NUMERIC(12, 2) NOT NULL DEFAULT 0.00,
        status               VARCHAR(32) NOT NULL DEFAULT 'OPEN',
        finalized_at         TIMESTAMPTZ,
        finalized_by         VARCHAR(160) NOT NULL DEFAULT '',
        created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (folio_id, bill_number)
    )
    """,
    # 5. Extend bil.folio_items for lifecycle, idempotent source refs, tax snapshots & multi-bill routing
    "ALTER TABLE bil.folio_items ADD COLUMN IF NOT EXISTS bill_id UUID REFERENCES bil.bills(id) ON DELETE SET NULL",
    "ALTER TABLE bil.folio_items ADD COLUMN IF NOT EXISTS source_module VARCHAR(40) NOT NULL DEFAULT 'manual'",
    "ALTER TABLE bil.folio_items ADD COLUMN IF NOT EXISTS source_ref VARCHAR(160)",
    "ALTER TABLE bil.folio_items ADD COLUMN IF NOT EXISTS quantity NUMERIC(12, 3) NOT NULL DEFAULT 1.000",
    "ALTER TABLE bil.folio_items ADD COLUMN IF NOT EXISTS unit_price NUMERIC(12, 2)",
    "ALTER TABLE bil.folio_items ADD COLUMN IF NOT EXISTS subtotal_amount NUMERIC(12, 2)",
    "ALTER TABLE bil.folio_items ADD COLUMN IF NOT EXISTS discount_amount NUMERIC(12, 2) NOT NULL DEFAULT 0.00",
    "ALTER TABLE bil.folio_items ADD COLUMN IF NOT EXISTS tax_snapshot JSONB NOT NULL DEFAULT '{}'::jsonb",
    "ALTER TABLE bil.folio_items ADD COLUMN IF NOT EXISTS charge_status VARCHAR(32) NOT NULL DEFAULT 'POSTED'",
    "ALTER TABLE bil.folio_items ADD COLUMN IF NOT EXISTS service_date DATE",
    "ALTER TABLE bil.folio_items ADD COLUMN IF NOT EXISTS business_date DATE",
    "ALTER TABLE bil.folio_items ADD COLUMN IF NOT EXISTS parent_item_id UUID",
    "ALTER TABLE bil.folio_items ADD COLUMN IF NOT EXISTS split_group_id UUID",
    "ALTER TABLE bil.folio_items ADD COLUMN IF NOT EXISTS tax_exempt BOOLEAN NOT NULL DEFAULT FALSE",
    """
    CREATE UNIQUE INDEX IF NOT EXISTS ux_bil_folio_items_source_idemp
    ON bil.folio_items (organization_id, folio_id, source_module, source_ref)
    WHERE source_ref IS NOT NULL AND is_voided = FALSE
    """,
    # 6. Charge split preview/restore tracking (before finalization)
    """
    CREATE TABLE IF NOT EXISTS bil.charge_split_groups (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL,
        folio_id        UUID NOT NULL REFERENCES bil.folios(id) ON DELETE CASCADE,
        parent_item_id  UUID NOT NULL,
        split_mode      VARCHAR(24) NOT NULL,
        original_amount NUMERIC(12, 2) NOT NULL,
        original_tax    NUMERIC(12, 2) NOT NULL DEFAULT 0.00,
        child_item_ids  JSONB NOT NULL DEFAULT '[]'::jsonb,
        allocations     JSONB NOT NULL DEFAULT '[]'::jsonb,
        status          VARCHAR(24) NOT NULL DEFAULT 'APPLIED',
        created_by      VARCHAR(160) NOT NULL,
        restored_by     VARCHAR(160) NOT NULL DEFAULT '',
        restored_at     TIMESTAMPTZ,
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    # 7. I2 Configurable Multi-Tax & Service Charge Components
    """
    CREATE TABLE IF NOT EXISTS bil.tax_components (
        id                    UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id       UUID NOT NULL,
        property_id           UUID NOT NULL,
        code                  VARCHAR(32) NOT NULL,
        name                  VARCHAR(120) NOT NULL,
        description           TEXT NOT NULL DEFAULT '',
        component_kind        VARCHAR(32) NOT NULL DEFAULT 'tax',
        rate_type             VARCHAR(24) NOT NULL DEFAULT 'percentage',
        rate_value            NUMERIC(12, 4) NOT NULL DEFAULT 0.0000,
        tax_mode              VARCHAR(24) NOT NULL DEFAULT 'exclusive',
        applicable_categories JSONB NOT NULL DEFAULT '["all"]'::jsonb,
        calc_order            INT NOT NULL DEFAULT 10,
        is_compound           BOOLEAN NOT NULL DEFAULT FALSE,
        compound_on_codes     JSONB NOT NULL DEFAULT '[]'::jsonb,
        allow_exemption       BOOLEAN NOT NULL DEFAULT TRUE,
        effective_from        DATE,
        effective_to          DATE,
        is_active             BOOLEAN NOT NULL DEFAULT TRUE,
        updated_by            VARCHAR(160) NOT NULL DEFAULT '',
        created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (property_id, code)
    )
    """,
    # 8. I3 Role-Based Discount Policies & Approval Workflow
    """
    CREATE TABLE IF NOT EXISTS bil.discount_policies (
        id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id     UUID NOT NULL,
        property_id         UUID NOT NULL,
        role_name           VARCHAR(64) NOT NULL,
        max_pct             NUMERIC(6, 2) NOT NULL DEFAULT 0.00,
        max_fixed_amount    NUMERIC(12, 2) NOT NULL DEFAULT 0.00,
        allow_self_approval BOOLEAN NOT NULL DEFAULT FALSE,
        updated_by          VARCHAR(160) NOT NULL DEFAULT '',
        updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (property_id, role_name)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS bil.discount_requests (
        id                UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id   UUID NOT NULL,
        property_id       UUID NOT NULL,
        folio_id          UUID NOT NULL REFERENCES bil.folios(id) ON DELETE CASCADE,
        bill_id           UUID REFERENCES bil.bills(id) ON DELETE SET NULL,
        folio_item_id     UUID,
        scope             VARCHAR(24) NOT NULL DEFAULT 'bill',
        discount_type     VARCHAR(24) NOT NULL DEFAULT 'percentage',
        discount_value    NUMERIC(12, 2) NOT NULL,
        original_amount   NUMERIC(12, 2) NOT NULL,
        discount_amount   NUMERIC(12, 2) NOT NULL,
        reason            TEXT NOT NULL,
        requested_by      VARCHAR(160) NOT NULL,
        requested_by_role VARCHAR(64) NOT NULL DEFAULT '',
        status            VARCHAR(24) NOT NULL DEFAULT 'PENDING_APPROVAL',
        reviewed_by       VARCHAR(160) NOT NULL DEFAULT '',
        reviewed_at       TIMESTAMPTZ,
        decision_note     TEXT NOT NULL DEFAULT '',
        applied_item_id   UUID,
        created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    # 9. I4 Separate Payments/Advances vs Many-to-Many Bill Allocations
    "ALTER TABLE bil.payments ADD COLUMN IF NOT EXISTS payment_code VARCHAR(36)",
    "ALTER TABLE bil.payments ADD COLUMN IF NOT EXISTS property_id UUID",
    "ALTER TABLE bil.payments ADD COLUMN IF NOT EXISTS is_advance BOOLEAN NOT NULL DEFAULT FALSE",
    "ALTER TABLE bil.payments ADD COLUMN IF NOT EXISTS allocated_amount NUMERIC(12, 2) NOT NULL DEFAULT 0.00",
    "ALTER TABLE bil.payments ADD COLUMN IF NOT EXISTS unallocated_amount NUMERIC(12, 2) NOT NULL DEFAULT 0.00",
    "ALTER TABLE bil.payments ADD COLUMN IF NOT EXISTS refunded_amount NUMERIC(12, 2) NOT NULL DEFAULT 0.00",
    "ALTER TABLE bil.payments ADD COLUMN IF NOT EXISTS payer_name VARCHAR(160) NOT NULL DEFAULT ''",
    "ALTER TABLE bil.payments ADD COLUMN IF NOT EXISTS webhook_event_id VARCHAR(160)",
    "ALTER TABLE bil.payments ADD COLUMN IF NOT EXISTS provider_payload JSONB NOT NULL DEFAULT '{}'::jsonb",
    """
    CREATE TABLE IF NOT EXISTS bil.payment_allocations (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL,
        payment_id      UUID NOT NULL REFERENCES bil.payments(id) ON DELETE CASCADE,
        folio_id        UUID NOT NULL REFERENCES bil.folios(id) ON DELETE CASCADE,
        bill_id         UUID REFERENCES bil.bills(id) ON DELETE SET NULL,
        window_no       INT NOT NULL DEFAULT 1,
        amount          NUMERIC(12, 2) NOT NULL CHECK (amount > 0),
        allocation_type VARCHAR(32) NOT NULL DEFAULT 'payment',
        idempotency_key VARCHAR(160),
        created_by      VARCHAR(160) NOT NULL DEFAULT '',
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (organization_id, idempotency_key)
    )
    """,
    "CREATE SEQUENCE IF NOT EXISTS bil.payment_code_seq START WITH 1001",
    # 10. I5 Sequential Numbering, Immutable Fiscal Documents & Delivery Tracking
    """
    CREATE TABLE IF NOT EXISTS bil.document_sequences (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL,
        doc_type        VARCHAR(32) NOT NULL,
        period_year     INT NOT NULL,
        prefix          VARCHAR(16) NOT NULL,
        last_number     INT NOT NULL DEFAULT 0,
        updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (property_id, doc_type, period_year)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS bil.fiscal_documents (
        id                    UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id       UUID NOT NULL,
        property_id           UUID NOT NULL,
        folio_id              UUID REFERENCES bil.folios(id) ON DELETE SET NULL,
        bill_id               UUID REFERENCES bil.bills(id) ON DELETE SET NULL,
        corporate_invoice_id  UUID,
        reference_document_id UUID,
        doc_type              VARCHAR(32) NOT NULL,
        doc_number            VARCHAR(48) NOT NULL,
        status                VARCHAR(24) NOT NULL DEFAULT 'ISSUED',
        issue_date            DATE NOT NULL,
        business_date         DATE,
        currency              CHAR(3) NOT NULL DEFAULT 'USD',
        payer_name            VARCHAR(160) NOT NULL DEFAULT '',
        payer_email           VARCHAR(160) NOT NULL DEFAULT '',
        payer_tax_id          VARCHAR(80) NOT NULL DEFAULT '',
        subtotal_amount       NUMERIC(12, 2) NOT NULL DEFAULT 0.00,
        discount_amount       NUMERIC(12, 2) NOT NULL DEFAULT 0.00,
        service_charge_amount NUMERIC(12, 2) NOT NULL DEFAULT 0.00,
        tax_amount            NUMERIC(12, 2) NOT NULL DEFAULT 0.00,
        total_amount          NUMERIC(12, 2) NOT NULL DEFAULT 0.00,
        advances_applied      NUMERIC(12, 2) NOT NULL DEFAULT 0.00,
        paid_amount           NUMERIC(12, 2) NOT NULL DEFAULT 0.00,
        balance_amount        NUMERIC(12, 2) NOT NULL DEFAULT 0.00,
        reason                TEXT NOT NULL DEFAULT '',
        notes                 TEXT NOT NULL DEFAULT '',
        snapshot_json         JSONB NOT NULL,
        pdf_sha256            VARCHAR(64) NOT NULL DEFAULT '',
        issued_by             VARCHAR(160) NOT NULL DEFAULT '',
        created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (property_id, doc_number)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS bil.document_deliveries (
        id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id     UUID NOT NULL,
        property_id         UUID NOT NULL,
        document_id         UUID NOT NULL REFERENCES bil.fiscal_documents(id) ON DELETE CASCADE,
        channel             VARCHAR(24) NOT NULL,
        recipient           VARCHAR(180) NOT NULL,
        status              VARCHAR(24) NOT NULL DEFAULT 'QUEUED',
        provider            VARCHAR(48) NOT NULL DEFAULT '',
        provider_message_id VARCHAR(160) NOT NULL DEFAULT '',
        error_message       TEXT NOT NULL DEFAULT '',
        attempt_count       INT NOT NULL DEFAULT 1,
        sent_by             VARCHAR(160) NOT NULL DEFAULT '',
        sent_at             TIMESTAMPTZ,
        created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    # 11. I6 Refund Requests & Approval Governance
    """
    CREATE TABLE IF NOT EXISTS bil.refund_requests (
        id                UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id   UUID NOT NULL,
        property_id       UUID NOT NULL,
        folio_id          UUID NOT NULL REFERENCES bil.folios(id) ON DELETE CASCADE,
        bill_id           UUID REFERENCES bil.bills(id) ON DELETE SET NULL,
        payment_id        UUID REFERENCES bil.payments(id) ON DELETE SET NULL,
        credit_note_id    UUID,
        amount            NUMERIC(12, 2) NOT NULL CHECK (amount > 0),
        refund_method     VARCHAR(48) NOT NULL DEFAULT 'Cash',
        reason            TEXT NOT NULL,
        status            VARCHAR(24) NOT NULL DEFAULT 'PENDING_APPROVAL',
        requested_by      VARCHAR(160) NOT NULL,
        requested_by_role VARCHAR(64) NOT NULL DEFAULT '',
        approved_by       VARCHAR(160) NOT NULL DEFAULT '',
        approved_at       TIMESTAMPTZ,
        provider_ref      VARCHAR(160) NOT NULL DEFAULT '',
        decision_note     TEXT NOT NULL DEFAULT '',
        completed_at      TIMESTAMPTZ,
        created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    # 12. I8 Corporate Invoices & Payments (Consolidated AR Ledger)
    "ALTER TABLE prop.corporate_accounts ADD COLUMN IF NOT EXISTS tax_id VARCHAR(80) NOT NULL DEFAULT ''",
    "ALTER TABLE prop.corporate_accounts ADD COLUMN IF NOT EXISTS billing_address TEXT NOT NULL DEFAULT ''",
    "ALTER TABLE prop.corporate_accounts ADD COLUMN IF NOT EXISTS contact_person VARCHAR(120) NOT NULL DEFAULT ''",
    "ALTER TABLE prop.corporate_accounts ADD COLUMN IF NOT EXISTS billing_instructions TEXT NOT NULL DEFAULT ''",
    """
    CREATE TABLE IF NOT EXISTS bil.corporate_invoices (
        id                   UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id      UUID NOT NULL,
        property_id          UUID NOT NULL,
        corporate_account_id UUID NOT NULL,
        fiscal_document_id   UUID,
        invoice_number       VARCHAR(48) NOT NULL,
        issue_date           DATE NOT NULL,
        due_date             DATE NOT NULL,
        currency             CHAR(3) NOT NULL DEFAULT 'USD',
        total_amount         NUMERIC(12, 2) NOT NULL DEFAULT 0.00,
        paid_amount          NUMERIC(12, 2) NOT NULL DEFAULT 0.00,
        credited_amount      NUMERIC(12, 2) NOT NULL DEFAULT 0.00,
        balance_amount       NUMERIC(12, 2) NOT NULL DEFAULT 0.00,
        status               VARCHAR(24) NOT NULL DEFAULT 'ISSUED',
        folio_links          JSONB NOT NULL DEFAULT '[]'::jsonb,
        notes                TEXT NOT NULL DEFAULT '',
        created_by           VARCHAR(160) NOT NULL DEFAULT '',
        created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (property_id, invoice_number)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS bil.corporate_payments (
        id                   UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id      UUID NOT NULL,
        property_id          UUID NOT NULL,
        corporate_account_id UUID NOT NULL,
        corporate_invoice_id UUID NOT NULL REFERENCES bil.corporate_invoices(id) ON DELETE CASCADE,
        amount               NUMERIC(12, 2) NOT NULL CHECK (amount > 0),
        method               VARCHAR(48) NOT NULL DEFAULT 'Bank Transfer',
        reference_no         VARCHAR(120) NOT NULL DEFAULT '',
        idempotency_key      VARCHAR(160),
        received_by          VARCHAR(160) NOT NULL DEFAULT '',
        created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (organization_id, idempotency_key)
    )
    """,
    # 13. I7 Property Business-Day Closures & Night-Audit Exception Logs
    """
    CREATE TABLE IF NOT EXISTS bil.business_day_closures (
        id                     UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id        UUID NOT NULL,
        property_id            UUID NOT NULL,
        business_date          DATE NOT NULL,
        status                 VARCHAR(24) NOT NULL DEFAULT 'OPEN',
        execution_id           UUID,
        rooms_posted           INT NOT NULL DEFAULT 0,
        rooms_skipped          INT NOT NULL DEFAULT 0,
        failures_count         INT NOT NULL DEFAULT 0,
        retry_count            INT NOT NULL DEFAULT 0,
        closing_snapshot       JSONB NOT NULL DEFAULT '{}'::jsonb,
        closed_by              VARCHAR(160) NOT NULL DEFAULT '',
        closed_at              TIMESTAMPTZ,
        reopened_by            VARCHAR(160) NOT NULL DEFAULT '',
        reopened_at            TIMESTAMPTZ,
        reopen_reason          TEXT NOT NULL DEFAULT '',
        created_at             TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (property_id, business_date)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS bil.night_audit_logs (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL,
        business_date   DATE NOT NULL,
        execution_id    UUID NOT NULL,
        reservation_id  VARCHAR(40) NOT NULL DEFAULT '',
        folio_id        UUID,
        step            VARCHAR(40) NOT NULL DEFAULT 'room_post',
        status          VARCHAR(24) NOT NULL DEFAULT 'POSTED',
        amount          NUMERIC(12, 2) NOT NULL DEFAULT 0.00,
        message         TEXT NOT NULL DEFAULT '',
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    # Indexes
    "CREATE INDEX IF NOT EXISTS ix_bil_bills_folio ON bil.bills (organization_id, folio_id)",
    "CREATE INDEX IF NOT EXISTS ix_bil_tax_comp_prop ON bil.tax_components (organization_id, property_id, calc_order)",
    "CREATE INDEX IF NOT EXISTS ix_bil_disc_req_prop ON bil.discount_requests (organization_id, property_id, status)",
    "CREATE INDEX IF NOT EXISTS ix_bil_pay_alloc_pay ON bil.payment_allocations (organization_id, payment_id)",
    "CREATE INDEX IF NOT EXISTS ix_bil_fiscal_docs_folio ON bil.fiscal_documents (organization_id, property_id, folio_id, doc_type)",
    "CREATE INDEX IF NOT EXISTS ix_bil_corp_inv_prop ON bil.corporate_invoices (organization_id, property_id, corporate_account_id, status)",
    "CREATE INDEX IF NOT EXISTS ix_bil_bday_prop ON bil.business_day_closures (organization_id, property_id, business_date)",
]

_RLS_TABLES = (
    "bil.bills",
    "bil.charge_split_groups",
    "bil.tax_components",
    "bil.discount_policies",
    "bil.discount_requests",
    "bil.payment_allocations",
    "bil.document_sequences",
    "bil.fiscal_documents",
    "bil.document_deliveries",
    "bil.refund_requests",
    "bil.corporate_invoices",
    "bil.corporate_payments",
    "bil.business_day_closures",
    "bil.night_audit_logs",
)

for _tbl in _RLS_TABLES:
    PHASE30_BILLING_DDL.append(f"ALTER TABLE {_tbl} ENABLE ROW LEVEL SECURITY")
    PHASE30_BILLING_DDL.append(f"DROP POLICY IF EXISTS tenant_isolation ON {_tbl}")
    PHASE30_BILLING_DDL.append(
        f"CREATE POLICY tenant_isolation ON {_tbl} USING (organization_id = current_setting('app.current_org_id', true)::uuid)"
    )


async def _is_phase30_ready(session: AsyncSession) -> bool:
    return bool(
        (
            await session.execute(
                text(
                    """
                    SELECT (
                        to_regclass('bil.bills') IS NOT NULL
                        AND to_regclass('bil.tax_components') IS NOT NULL
                        AND to_regclass('bil.payment_allocations') IS NOT NULL
                        AND to_regclass('bil.fiscal_documents') IS NOT NULL
                        AND to_regclass('bil.night_audit_logs') IS NOT NULL
                    )
                    """
                )
            )
        ).scalar()
    )


async def ensure_phase30_billing_schema(session: AsyncSession) -> None:
    """Idempotently create or upgrade all Phase 30 Billing & Invoicing tables and indexes."""
    if await _is_phase30_ready(session):
        return
    await session.execute(text("SELECT pg_advisory_xact_lock(303001)"))
    if await _is_phase30_ready(session):
        return
    for ddl in PHASE30_BILLING_DDL:
        await session.execute(text(ddl))
