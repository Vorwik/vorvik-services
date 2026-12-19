"""Idempotent Phase 28 (Complete F&B POS, KOT, BOT, Inventory, Cash Shifts, QR & Mobile Suite) schema guard."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE28_FNB_DDL: tuple[str, ...] = (
    "CREATE SCHEMA IF NOT EXISTS fnb",
    "CREATE SCHEMA IF NOT EXISTS kit",
    "CREATE SEQUENCE IF NOT EXISTS fnb.order_seq START WITH 6001",
    "CREATE SEQUENCE IF NOT EXISTS fnb.ticket_seq START WITH 8001",
    "CREATE SEQUENCE IF NOT EXISTS fnb.shift_seq START WITH 1001",
    "CREATE SEQUENCE IF NOT EXISTS fnb.po_seq START WITH 3001",
    # 1. Outlets
    """
    CREATE TABLE IF NOT EXISTS fnb.outlets (
        id                   UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id      UUID NOT NULL,
        property_id          UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        code                 VARCHAR(32) NOT NULL,
        name                 VARCHAR(140) NOT NULL,
        description          TEXT NOT NULL DEFAULT '',
        outlet_type          VARCHAR(32) NOT NULL DEFAULT 'restaurant',
        location             VARCHAR(120) NOT NULL DEFAULT '',
        opening_hours        JSONB NOT NULL DEFAULT '{"open":"06:30","close":"23:00"}'::jsonb,
        operating_days       JSONB NOT NULL DEFAULT '[0,1,2,3,4,5,6]'::jsonb,
        currency             CHAR(3) NOT NULL DEFAULT 'USD',
        tax_rate_pct         NUMERIC(6,2),
        service_charge_pct   NUMERIC(6,2),
        order_enabled        BOOLEAN NOT NULL DEFAULT TRUE,
        qr_ordering_enabled  BOOLEAN NOT NULL DEFAULT TRUE,
        room_service_enabled BOOLEAN NOT NULL DEFAULT TRUE,
        stock_deduction_mode VARCHAR(24) NOT NULL DEFAULT 'on_submit',
        is_active            BOOLEAN NOT NULL DEFAULT TRUE,
        created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (property_id, code)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_fnb_outlets_org_prop ON fnb.outlets (organization_id, property_id, is_active)",
    # 2. Configurable Preparation Stations (Kitchen, Bar, Coffee, Dessert, Grill, Cold Kitchen, etc.)
    """
    CREATE TABLE IF NOT EXISTS fnb.preparation_stations (
        id                    UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id       UUID NOT NULL,
        property_id           UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        outlet_id             UUID REFERENCES fnb.outlets(id) ON DELETE CASCADE,
        code                  VARCHAR(32) NOT NULL,
        name                  VARCHAR(120) NOT NULL,
        station_type          VARCHAR(24) NOT NULL DEFAULT 'kitchen',
        ticket_prefix         VARCHAR(8) NOT NULL DEFAULT 'KOT',
        display_device        VARCHAR(100) NOT NULL DEFAULT '',
        assigned_roles        JSONB NOT NULL DEFAULT '["Owner","Manager","F&B Manager","Kitchen / Chef","Bartender"]'::jsonb,
        settings              JSONB NOT NULL DEFAULT jsonb_build_object('soundAlert', true, 'warnMinutes', 12, 'criticalMinutes', 20),
        is_default_for_outlet BOOLEAN NOT NULL DEFAULT FALSE,
        is_fallback           BOOLEAN NOT NULL DEFAULT FALSE,
        sort_order            INT NOT NULL DEFAULT 0,
        is_active             BOOLEAN NOT NULL DEFAULT TRUE,
        created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (property_id, code)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_fnb_stations_outlet ON fnb.preparation_stations (organization_id, property_id, outlet_id, station_type)",
    # 3. Categories
    """
    CREATE TABLE IF NOT EXISTS fnb.categories (
        id                 UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id    UUID NOT NULL,
        property_id        UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        outlet_id          UUID REFERENCES fnb.outlets(id) ON DELETE CASCADE,
        default_station_id UUID REFERENCES fnb.preparation_stations(id) ON DELETE SET NULL,
        name               VARCHAR(100) NOT NULL,
        description        VARCHAR(300) NOT NULL DEFAULT '',
        image_url          TEXT NOT NULL DEFAULT '',
        display_order      INT NOT NULL DEFAULT 0,
        is_active          BOOLEAN NOT NULL DEFAULT TRUE,
        created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_fnb_categories_org_prop ON fnb.categories (organization_id, property_id, outlet_id, display_order)",
    # 4. Menu Items
    """
    CREATE TABLE IF NOT EXISTS fnb.menu_items (
        id                        UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id           UUID NOT NULL,
        property_id               UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        outlet_id                 UUID REFERENCES fnb.outlets(id) ON DELETE CASCADE,
        category_id               UUID REFERENCES fnb.categories(id) ON DELETE SET NULL,
        station_id                UUID REFERENCES fnb.preparation_stations(id) ON DELETE SET NULL,
        sku                       VARCHAR(48) NOT NULL DEFAULT '',
        name                      VARCHAR(160) NOT NULL,
        description               TEXT NOT NULL DEFAULT '',
        image_url                 TEXT NOT NULL DEFAULT '',
        base_price                NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        selling_price             NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        cost_estimate             NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        prep_time_minutes         INT NOT NULL DEFAULT 12,
        tax_category              VARCHAR(32) NOT NULL DEFAULT 'standard',
        service_charge_applicable BOOLEAN NOT NULL DEFAULT TRUE,
        availability_status       VARCHAR(24) NOT NULL DEFAULT 'available',
        available_schedule        JSONB NOT NULL DEFAULT '{}'::jsonb,
        dietary_tags              JSONB NOT NULL DEFAULT '[]'::jsonb,
        allergens                 JSONB NOT NULL DEFAULT '[]'::jsonb,
        item_type                 VARCHAR(24) NOT NULL DEFAULT 'food',
        linked_dining_dish_id     UUID,
        is_active                 BOOLEAN NOT NULL DEFAULT TRUE,
        created_at                TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at                TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_fnb_items_org_prop ON fnb.menu_items (organization_id, property_id, outlet_id, category_id, availability_status)",
    # 5. Variants (Portion sizes)
    """
    CREATE TABLE IF NOT EXISTS fnb.item_variants (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        menu_item_id    UUID NOT NULL REFERENCES fnb.menu_items(id) ON DELETE CASCADE,
        name            VARCHAR(80) NOT NULL,
        sku             VARCHAR(48) NOT NULL DEFAULT '',
        price           NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        is_default      BOOLEAN NOT NULL DEFAULT FALSE,
        sort_order      INT NOT NULL DEFAULT 0,
        is_active       BOOLEAN NOT NULL DEFAULT TRUE
    )
    """,
    # 6. Modifier Groups, Modifiers & Item Links
    """
    CREATE TABLE IF NOT EXISTS fnb.modifier_groups (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        name            VARCHAR(100) NOT NULL,
        selection_mode  VARCHAR(16) NOT NULL DEFAULT 'multiple',
        is_required     BOOLEAN NOT NULL DEFAULT FALSE,
        min_select      INT NOT NULL DEFAULT 0,
        max_select      INT NOT NULL DEFAULT 5,
        is_active       BOOLEAN NOT NULL DEFAULT TRUE,
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fnb.modifiers (
        id                UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id   UUID NOT NULL,
        property_id       UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        group_id          UUID NOT NULL REFERENCES fnb.modifier_groups(id) ON DELETE CASCADE,
        name              VARCHAR(100) NOT NULL,
        price_delta       NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        is_default        BOOLEAN NOT NULL DEFAULT FALSE,
        inventory_item_id UUID,
        ingredient_qty    NUMERIC(12,4) NOT NULL DEFAULT 0.0000,
        ingredient_unit   VARCHAR(24) NOT NULL DEFAULT 'unit',
        is_active         BOOLEAN NOT NULL DEFAULT TRUE
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fnb.item_modifier_groups (
        menu_item_id      UUID NOT NULL REFERENCES fnb.menu_items(id) ON DELETE CASCADE,
        modifier_group_id UUID NOT NULL REFERENCES fnb.modifier_groups(id) ON DELETE CASCADE,
        organization_id   UUID NOT NULL,
        PRIMARY KEY (menu_item_id, modifier_group_id)
    )
    """,
    # 7. Dining Areas, Tables & Secure Guest QR Tokens
    """
    CREATE TABLE IF NOT EXISTS fnb.dining_areas (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        outlet_id       UUID REFERENCES fnb.outlets(id) ON DELETE CASCADE,
        name            VARCHAR(100) NOT NULL,
        floor_label     VARCHAR(40) NOT NULL DEFAULT 'Ground',
        sort_order      INT NOT NULL DEFAULT 0,
        is_active       BOOLEAN NOT NULL DEFAULT TRUE
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fnb.tables (
        id                   UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id      UUID NOT NULL,
        property_id          UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        outlet_id            UUID REFERENCES fnb.outlets(id) ON DELETE CASCADE,
        area_id              UUID REFERENCES fnb.dining_areas(id) ON DELETE SET NULL,
        table_number         VARCHAR(32) NOT NULL,
        name                 VARCHAR(80) NOT NULL DEFAULT '',
        capacity             INT NOT NULL DEFAULT 4,
        status               VARCHAR(24) NOT NULL DEFAULT 'AVAILABLE',
        pos_x                INT NOT NULL DEFAULT 0,
        pos_y                INT NOT NULL DEFAULT 0,
        shape                VARCHAR(16) NOT NULL DEFAULT 'square',
        active_order_id      UUID,
        merged_into_table_id UUID,
        is_active            BOOLEAN NOT NULL DEFAULT TRUE,
        updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (property_id, outlet_id, table_number)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_fnb_tables_org_prop ON fnb.tables (organization_id, property_id, outlet_id, status)",
    """
    CREATE TABLE IF NOT EXISTS fnb.qr_tokens (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        token           VARCHAR(48) NOT NULL UNIQUE,
        outlet_id       UUID REFERENCES fnb.outlets(id) ON DELETE CASCADE,
        table_id        UUID REFERENCES fnb.tables(id) ON DELETE SET NULL,
        room_number     VARCHAR(32) NOT NULL DEFAULT '',
        label           VARCHAR(120) NOT NULL DEFAULT '',
        qr_type         VARCHAR(16) NOT NULL DEFAULT 'table',
        scan_count      INT NOT NULL DEFAULT 0,
        is_active       BOOLEAN NOT NULL DEFAULT TRUE,
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    # 8. Central Parent Orders, Items, KOT/BOT Tickets & Status Audit History
    """
    CREATE TABLE IF NOT EXISTS fnb.orders (
        id                   UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id      UUID NOT NULL,
        property_id          UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        outlet_id            UUID REFERENCES fnb.outlets(id) ON DELETE SET NULL,
        order_number         VARCHAR(32) NOT NULL UNIQUE,
        source               VARCHAR(24) NOT NULL DEFAULT 'waiter_web',
        order_type           VARCHAR(24) NOT NULL DEFAULT 'dine_in',
        order_status         VARCHAR(24) NOT NULL DEFAULT 'SUBMITTED',
        payment_status       VARCHAR(24) NOT NULL DEFAULT 'UNPAID',
        table_id             UUID REFERENCES fnb.tables(id) ON DELETE SET NULL,
        table_label          VARCHAR(64) NOT NULL DEFAULT '',
        room_number          VARCHAR(32) NOT NULL DEFAULT '',
        reservation_code     VARCHAR(32) NOT NULL DEFAULT '',
        guest_id             UUID,
        guest_name           VARCHAR(160) NOT NULL DEFAULT '',
        guest_count          INT NOT NULL DEFAULT 1,
        folio_code           VARCHAR(32) NOT NULL DEFAULT '',
        currency             CHAR(3) NOT NULL DEFAULT 'USD',
        subtotal             NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        modifier_total       NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        discount_total       NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        tax_total            NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        service_charge_total NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        total_amount         NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        paid_amount          NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        refunded_amount      NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        balance_due          NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        applied_promotion_id UUID,
        applied_discount_lbl VARCHAR(120) NOT NULL DEFAULT '',
        bill_requested       BOOLEAN NOT NULL DEFAULT FALSE,
        notes                TEXT NOT NULL DEFAULT '',
        priority             VARCHAR(16) NOT NULL DEFAULT 'normal',
        stock_deducted       BOOLEAN NOT NULL DEFAULT FALSE,
        approval_required    BOOLEAN NOT NULL DEFAULT FALSE,
        approved_by          VARCHAR(160) NOT NULL DEFAULT '',
        idempotency_key      VARCHAR(160),
        created_by           VARCHAR(160) NOT NULL DEFAULT '',
        created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (organization_id, idempotency_key)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_fnb_orders_org_prop_status ON fnb.orders (organization_id, property_id, order_status, created_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_fnb_orders_table ON fnb.orders (organization_id, table_id, order_status)",
    """
    CREATE TABLE IF NOT EXISTS fnb.order_items (
        id                    UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id       UUID NOT NULL,
        property_id           UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        order_id              UUID NOT NULL REFERENCES fnb.orders(id) ON DELETE CASCADE,
        menu_item_id          UUID REFERENCES fnb.menu_items(id) ON DELETE SET NULL,
        variant_id            UUID REFERENCES fnb.item_variants(id) ON DELETE SET NULL,
        station_id            UUID REFERENCES fnb.preparation_stations(id) ON DELETE SET NULL,
        item_name             VARCHAR(160) NOT NULL,
        variant_name          VARCHAR(80) NOT NULL DEFAULT '',
        quantity              INT NOT NULL DEFAULT 1,
        unit_price            NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        modifiers_unit_price  NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        modifiers_json        JSONB NOT NULL DEFAULT '[]'::jsonb,
        line_subtotal         NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        tax_amount            NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        service_charge_amount NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        line_total            NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        item_status           VARCHAR(24) NOT NULL DEFAULT 'NEW',
        prep_notes            VARCHAR(240) NOT NULL DEFAULT '',
        is_complimentary      BOOLEAN NOT NULL DEFAULT FALSE,
        void_reason           VARCHAR(240) NOT NULL DEFAULT '',
        voided_by             VARCHAR(160) NOT NULL DEFAULT '',
        voided_at             TIMESTAMPTZ,
        stock_deducted_qty    INT NOT NULL DEFAULT 0,
        created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at            TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_fnb_order_items_order ON fnb.order_items (organization_id, order_id, item_status)",
    """
    CREATE TABLE IF NOT EXISTS fnb.preparation_tickets (
        id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id     UUID NOT NULL,
        property_id         UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        outlet_id           UUID REFERENCES fnb.outlets(id) ON DELETE SET NULL,
        order_id            UUID NOT NULL REFERENCES fnb.orders(id) ON DELETE CASCADE,
        station_id          UUID NOT NULL REFERENCES fnb.preparation_stations(id) ON DELETE CASCADE,
        ticket_number       VARCHAR(32) NOT NULL UNIQUE,
        ticket_kind         VARCHAR(16) NOT NULL DEFAULT 'KOT',
        ticket_status       VARCHAR(24) NOT NULL DEFAULT 'NEW',
        priority            VARCHAR(16) NOT NULL DEFAULT 'normal',
        is_delayed          BOOLEAN NOT NULL DEFAULT FALSE,
        is_addendum         BOOLEAN NOT NULL DEFAULT FALSE,
        internal_notes      TEXT NOT NULL DEFAULT '',
        assigned_staff_name VARCHAR(120) NOT NULL DEFAULT '',
        created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        acknowledged_at     TIMESTAMPTZ,
        started_at          TIMESTAMPTZ,
        ready_at            TIMESTAMPTZ,
        served_at           TIMESTAMPTZ,
        updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_fnb_tickets_station_status ON fnb.preparation_tickets (organization_id, property_id, ticket_kind, station_id, ticket_status, created_at ASC)",
    """
    CREATE TABLE IF NOT EXISTS fnb.preparation_ticket_items (
        id             UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        ticket_id      UUID NOT NULL REFERENCES fnb.preparation_tickets(id) ON DELETE CASCADE,
        order_item_id  UUID NOT NULL REFERENCES fnb.order_items(id) ON DELETE CASCADE,
        menu_item_name VARCHAR(160) NOT NULL,
        variant_name   VARCHAR(80) NOT NULL DEFAULT '',
        quantity       INT NOT NULL DEFAULT 1,
        modifiers_json JSONB NOT NULL DEFAULT '[]'::jsonb,
        prep_notes     VARCHAR(240) NOT NULL DEFAULT '',
        status         VARCHAR(24) NOT NULL DEFAULT 'NEW',
        ready_at       TIMESTAMPTZ,
        served_at      TIMESTAMPTZ,
        updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fnb.order_status_history (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL,
        order_id        UUID,
        ticket_id       UUID,
        entity_type     VARCHAR(24) NOT NULL DEFAULT 'order',
        previous_status VARCHAR(32) NOT NULL DEFAULT '',
        new_status      VARCHAR(32) NOT NULL,
        reason          VARCHAR(300) NOT NULL DEFAULT '',
        actor_email     VARCHAR(160) NOT NULL DEFAULT '',
        actor_role      VARCHAR(40) NOT NULL DEFAULT '',
        metadata        JSONB NOT NULL DEFAULT '{}'::jsonb,
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    # 9. Inventory Extensions, Suppliers, Recipes, Deductions, Movements & Purchase Orders
    """
    ALTER TABLE IF EXISTS kit.inventory_items
        ADD COLUMN IF NOT EXISTS sku VARCHAR(48) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS purchase_unit VARCHAR(24) NOT NULL DEFAULT 'kg',
        ADD COLUMN IF NOT EXISTS conversion_factor NUMERIC(12,4) NOT NULL DEFAULT 1.0000,
        ADD COLUMN IF NOT EXISTS storage_location VARCHAR(80) NOT NULL DEFAULT 'Main Store',
        ADD COLUMN IF NOT EXISTS expiry_date DATE,
        ADD COLUMN IF NOT EXISTS prevent_negative_stock BOOLEAN NOT NULL DEFAULT TRUE
    """,
    """
    CREATE TABLE IF NOT EXISTS fnb.suppliers (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        name            VARCHAR(160) NOT NULL,
        contact_name    VARCHAR(120) NOT NULL DEFAULT '',
        phone           VARCHAR(48) NOT NULL DEFAULT '',
        email           VARCHAR(160) NOT NULL DEFAULT '',
        payment_terms   VARCHAR(80) NOT NULL DEFAULT 'Net 15',
        is_active       BOOLEAN NOT NULL DEFAULT TRUE,
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fnb.recipes (
        id                UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id   UUID NOT NULL,
        property_id       UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        menu_item_id      UUID NOT NULL REFERENCES fnb.menu_items(id) ON DELETE CASCADE,
        variant_id        UUID REFERENCES fnb.item_variants(id) ON DELETE CASCADE,
        inventory_item_id UUID NOT NULL REFERENCES kit.inventory_items(id) ON DELETE CASCADE,
        qty_per_unit      NUMERIC(12,4) NOT NULL CHECK (qty_per_unit > 0),
        unit              VARCHAR(24) NOT NULL DEFAULT 'kg',
        created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (property_id, menu_item_id, inventory_item_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fnb.stock_deduction_ledger (
        id                UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id   UUID NOT NULL,
        order_id          UUID NOT NULL REFERENCES fnb.orders(id) ON DELETE CASCADE,
        order_item_id     UUID NOT NULL REFERENCES fnb.order_items(id) ON DELETE CASCADE,
        inventory_item_id UUID NOT NULL,
        deducted_qty      NUMERIC(12,4) NOT NULL,
        created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (order_item_id, inventory_item_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fnb.stock_movements (
        id                UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id   UUID NOT NULL,
        property_id       UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        inventory_item_id UUID NOT NULL REFERENCES kit.inventory_items(id) ON DELETE CASCADE,
        ingredient_name   VARCHAR(160) NOT NULL,
        movement_type     VARCHAR(24) NOT NULL,
        quantity_delta    NUMERIC(12,4) NOT NULL,
        unit              VARCHAR(24) NOT NULL,
        stock_before      NUMERIC(12,4) NOT NULL DEFAULT 0,
        stock_after       NUMERIC(12,4) NOT NULL DEFAULT 0,
        unit_cost         NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        storage_location  VARCHAR(80) NOT NULL DEFAULT 'Main Store',
        reference_code    VARCHAR(64) NOT NULL DEFAULT '',
        reason            VARCHAR(240) NOT NULL DEFAULT '',
        actor_email       VARCHAR(160) NOT NULL DEFAULT '',
        created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_fnb_stock_mov_org_prop ON fnb.stock_movements (organization_id, property_id, created_at DESC)",
    """
    CREATE TABLE IF NOT EXISTS fnb.purchase_orders (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        po_number       VARCHAR(32) NOT NULL UNIQUE,
        supplier_id     UUID REFERENCES fnb.suppliers(id) ON DELETE SET NULL,
        supplier_name   VARCHAR(160) NOT NULL,
        status          VARCHAR(24) NOT NULL DEFAULT 'draft',
        items           JSONB NOT NULL DEFAULT '[]'::jsonb,
        total_cost      NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        notes           VARCHAR(300) NOT NULL DEFAULT '',
        created_by      VARCHAR(160) NOT NULL DEFAULT '',
        received_by     VARCHAR(160) NOT NULL DEFAULT '',
        received_at     TIMESTAMPTZ,
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    # 10. Promotions, Approvals, Cash Registers, Shifts, Split Bills & Payments
    """
    CREATE TABLE IF NOT EXISTS fnb.promotions (
        id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id     UUID NOT NULL,
        property_id         UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        outlet_id           UUID REFERENCES fnb.outlets(id) ON DELETE CASCADE,
        code                VARCHAR(40) NOT NULL,
        name                VARCHAR(140) NOT NULL,
        promo_type          VARCHAR(24) NOT NULL DEFAULT 'percentage',
        discount_value      NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        target_category_id  UUID REFERENCES fnb.categories(id) ON DELETE SET NULL,
        target_menu_item_id UUID REFERENCES fnb.menu_items(id) ON DELETE SET NULL,
        start_time          VARCHAR(8) NOT NULL DEFAULT '',
        end_time            VARCHAR(8) NOT NULL DEFAULT '',
        days_of_week        JSONB NOT NULL DEFAULT '[0,1,2,3,4,5,6]'::jsonb,
        valid_from          DATE,
        valid_to            DATE,
        min_order_amount    NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        requires_approval   BOOLEAN NOT NULL DEFAULT FALSE,
        is_active           BOOLEAN NOT NULL DEFAULT TRUE,
        created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (property_id, code)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fnb.approvals (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        order_id        UUID NOT NULL REFERENCES fnb.orders(id) ON DELETE CASCADE,
        order_item_id   UUID,
        action_type     VARCHAR(24) NOT NULL,
        requested_by    VARCHAR(160) NOT NULL,
        approved_by     VARCHAR(160) NOT NULL DEFAULT '',
        reason          VARCHAR(300) NOT NULL DEFAULT '',
        amount          NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        status          VARCHAR(16) NOT NULL DEFAULT 'approved',
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        decided_at      TIMESTAMPTZ
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fnb.cash_registers (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        outlet_id       UUID REFERENCES fnb.outlets(id) ON DELETE SET NULL,
        code            VARCHAR(32) NOT NULL,
        name            VARCHAR(100) NOT NULL,
        location        VARCHAR(100) NOT NULL DEFAULT '',
        is_active       BOOLEAN NOT NULL DEFAULT TRUE,
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (property_id, code)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fnb.cashier_shifts (
        id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id     UUID NOT NULL,
        property_id         UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        register_id         UUID NOT NULL REFERENCES fnb.cash_registers(id) ON DELETE CASCADE,
        outlet_id           UUID REFERENCES fnb.outlets(id) ON DELETE SET NULL,
        shift_code          VARCHAR(32) NOT NULL UNIQUE,
        cashier_email       VARCHAR(160) NOT NULL,
        cashier_name        VARCHAR(160) NOT NULL,
        status              VARCHAR(16) NOT NULL DEFAULT 'OPEN',
        opening_balance     NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        cash_sales          NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        card_sales          NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        bank_transfer_sales NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        room_charge_sales   NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        cash_refunds        NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        cash_adjustments    NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        expected_cash       NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        actual_cash         NUMERIC(12,2),
        variance            NUMERIC(12,2),
        closing_notes       TEXT NOT NULL DEFAULT '',
        opened_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        closed_at           TIMESTAMPTZ
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fnb.split_bills (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        order_id        UUID NOT NULL REFERENCES fnb.orders(id) ON DELETE CASCADE,
        bill_code       VARCHAR(40) NOT NULL,
        split_mode      VARCHAR(16) NOT NULL DEFAULT 'full',
        item_ids        JSONB NOT NULL DEFAULT '[]'::jsonb,
        amount_due      NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        amount_paid     NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        status          VARCHAR(24) NOT NULL DEFAULT 'UNPAID',
        guest_label     VARCHAR(80) NOT NULL DEFAULT 'Check 1',
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fnb.payments (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        order_id        UUID NOT NULL REFERENCES fnb.orders(id) ON DELETE CASCADE,
        split_bill_id   UUID REFERENCES fnb.split_bills(id) ON DELETE SET NULL,
        shift_id        UUID REFERENCES fnb.cashier_shifts(id) ON DELETE SET NULL,
        payment_method  VARCHAR(32) NOT NULL,
        amount          NUMERIC(12,2) NOT NULL,
        refunded_amount NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        status          VARCHAR(24) NOT NULL DEFAULT 'COMPLETED',
        reference_no    VARCHAR(120) NOT NULL DEFAULT '',
        folio_code      VARCHAR(32) NOT NULL DEFAULT '',
        folio_item_id   UUID,
        idempotency_key VARCHAR(160),
        processed_by    VARCHAR(160) NOT NULL DEFAULT '',
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (organization_id, idempotency_key)
    )
    """,
    # 11. Persistent Realtime Events Stream & Optional Thermal Printing Profiles
    """
    CREATE TABLE IF NOT EXISTS fnb.realtime_events (
        seq             BIGSERIAL PRIMARY KEY,
        event_id        UUID NOT NULL DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL,
        outlet_id       UUID,
        station_id      UUID,
        event_type      VARCHAR(64) NOT NULL,
        payload         JSONB NOT NULL DEFAULT '{}'::jsonb,
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_fnb_rt_events_cursor ON fnb.realtime_events (organization_id, property_id, seq)",
    """
    CREATE TABLE IF NOT EXISTS fnb.print_configs (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        station_id      UUID REFERENCES fnb.preparation_stations(id) ON DELETE CASCADE,
        outlet_id       UUID REFERENCES fnb.outlets(id) ON DELETE CASCADE,
        printer_name    VARCHAR(100) NOT NULL,
        printer_role    VARCHAR(24) NOT NULL DEFAULT 'kot',
        connection_type VARCHAR(24) NOT NULL DEFAULT 'network_escpos',
        endpoint_uri    VARCHAR(200) NOT NULL DEFAULT '',
        paper_width_mm  INT NOT NULL DEFAULT 80,
        is_active       BOOLEAN NOT NULL DEFAULT TRUE,
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
)

# Tables with organization_id that must enforce PostgreSQL tenant RLS
_FNB_RLS_TABLES: tuple[str, ...] = (
    "fnb.outlets",
    "fnb.preparation_stations",
    "fnb.categories",
    "fnb.menu_items",
    "fnb.item_variants",
    "fnb.modifier_groups",
    "fnb.modifiers",
    "fnb.item_modifier_groups",
    "fnb.dining_areas",
    "fnb.tables",
    "fnb.qr_tokens",
    "fnb.orders",
    "fnb.order_items",
    "fnb.preparation_tickets",
    "fnb.preparation_ticket_items",
    "fnb.order_status_history",
    "fnb.suppliers",
    "fnb.recipes",
    "fnb.stock_deduction_ledger",
    "fnb.stock_movements",
    "fnb.purchase_orders",
    "fnb.promotions",
    "fnb.approvals",
    "fnb.cash_registers",
    "fnb.cashier_shifts",
    "fnb.split_bills",
    "fnb.payments",
    "fnb.realtime_events",
    "fnb.print_configs",
)


def _rls_statements() -> list[str]:
    stmts: list[str] = []
    for tbl in _FNB_RLS_TABLES:
        policy_name = "tenant_rls_" + tbl.replace(".", "_")
        stmts.append(f"ALTER TABLE {tbl} ENABLE ROW LEVEL SECURITY")
        stmts.append(f"DROP POLICY IF EXISTS {policy_name} ON {tbl}")
        stmts.append(
            f"""
            CREATE POLICY {policy_name} ON {tbl}
                USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
                WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
            """
        )
    return stmts


ALL_PHASE28_FNB_DDL: tuple[str, ...] = PHASE28_FNB_DDL + tuple(_rls_statements())


async def _is_phase28_ready(session: AsyncSession) -> bool:
    return bool(
        (
            await session.execute(
                text(
                    """
                    SELECT (
                        to_regclass('fnb.outlets') IS NOT NULL
                        AND to_regclass('fnb.preparation_tickets') IS NOT NULL
                        AND to_regclass('fnb.realtime_events') IS NOT NULL
                        AND to_regclass('fnb.cashier_shifts') IS NOT NULL
                        AND to_regclass('fnb.stock_deduction_ledger') IS NOT NULL
                    )
                    """
                )
            )
        ).scalar()
    )


async def ensure_phase28_fnb_schema(session: AsyncSession) -> None:
    """Idempotently ensure complete F&B schema & tables exist with fast-path & lock safety."""
    if await _is_phase28_ready(session):
        return
    # fnb.recipes and fnb.stock_movements reference kit.inventory_items(id)
    from vorvik_shared.phase10_schema import ensure_phase10_schema

    await ensure_phase10_schema(session)
    await session.execute(text("SELECT pg_advisory_xact_lock(282801)"))
    if await _is_phase28_ready(session):
        return
    for ddl in ALL_PHASE28_FNB_DDL:
        await session.execute(text(ddl))
