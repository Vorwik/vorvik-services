"""Idempotent Phase 12B (Restaurant/Bar POS, KOT Display & Dish Recipe Stock Deduction) schema guard."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE12B_DDL: tuple[str, ...] = (
    "CREATE SEQUENCE IF NOT EXISTS kit.pos_order_seq START WITH 4001",
    """
    ALTER TABLE rep.dining_dishes
        ADD COLUMN IF NOT EXISTS unit_price NUMERIC(10,2) NOT NULL DEFAULT 15.00
    """,
    """
    CREATE TABLE IF NOT EXISTS kit.pos_orders (
        id               UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id  UUID NOT NULL,
        property_id      UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        order_code       VARCHAR(32) NOT NULL UNIQUE,
        table_label      VARCHAR(48) NOT NULL DEFAULT 'Table 1',
        guest_name       VARCHAR(160) NOT NULL DEFAULT '',
        room_number      VARCHAR(32) NOT NULL DEFAULT '',
        reservation_code VARCHAR(32) NOT NULL DEFAULT '',
        folio_code       VARCHAR(32) NOT NULL DEFAULT '',
        status           VARCHAR(24) NOT NULL DEFAULT 'open',
        payment_method   VARCHAR(32) NOT NULL DEFAULT '',
        currency         CHAR(3) NOT NULL DEFAULT 'USD',
        subtotal         NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        service_charge   NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        tax_amount       NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        total_amount     NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        items            JSONB NOT NULL DEFAULT '[]'::jsonb,
        stock_deducted   BOOLEAN NOT NULL DEFAULT FALSE,
        notes            VARCHAR(300) NOT NULL DEFAULT '',
        created_by       VARCHAR(160) NOT NULL DEFAULT '',
        created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_kit_pos_orders_org_prop_created
        ON kit.pos_orders (organization_id, property_id, created_at DESC)
    """,
    """
    CREATE TABLE IF NOT EXISTS kit.dish_recipes (
        id                UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id   UUID NOT NULL,
        property_id       UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        dish_id           UUID NOT NULL REFERENCES rep.dining_dishes(id) ON DELETE CASCADE,
        inventory_item_id UUID NOT NULL REFERENCES kit.inventory_items(id) ON DELETE CASCADE,
        qty_per_serving   NUMERIC(12,3) NOT NULL CHECK (qty_per_serving > 0),
        unit              VARCHAR(24) NOT NULL DEFAULT 'kg',
        created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (property_id, dish_id, inventory_item_id)
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_kit_dish_recipes_dish
        ON kit.dish_recipes (organization_id, property_id, dish_id)
    """,
    # Strict PostgreSQL RLS
    "ALTER TABLE kit.pos_orders ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_kit_pos_orders ON kit.pos_orders",
    """
    CREATE POLICY tenant_rls_kit_pos_orders ON kit.pos_orders
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    "ALTER TABLE kit.dish_recipes ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_kit_dish_recipes ON kit.dish_recipes",
    """
    CREATE POLICY tenant_rls_kit_dish_recipes ON kit.dish_recipes
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
)


async def ensure_phase12b_schema(session: AsyncSession) -> None:
    """Idempotently create Phase 12B POS & Dish Recipe tables with fast-path check."""
    ready = (
        await session.execute(
            text(
                """
                SELECT (
                    to_regclass('kit.pos_orders') IS NOT NULL
                    AND to_regclass('kit.dish_recipes') IS NOT NULL
                    AND EXISTS (
                        SELECT 1 FROM information_schema.columns
                        WHERE table_schema = 'rep' AND table_name = 'dining_dishes' AND column_name = 'unit_price'
                    )
                )
                """
            )
        )
    ).scalar()
    if ready:
        return
    for ddl in PHASE12B_DDL:
        await session.execute(text(ddl))
