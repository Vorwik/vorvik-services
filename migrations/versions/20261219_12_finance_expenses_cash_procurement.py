"""Phase 29: Finance & Accounts, Expenses, Approvals, Budgets, Cash Reconciliation, Procurement & Exports (E1-E5).

Revision ID: 20261219_12
Revises: 20261219_11
Create Date: 2026-12-19 22:45:00
"""

from __future__ import annotations

from alembic import op

from vorvik_shared.phase29_finance_schema import ALL_PHASE29_FINANCE_DDL

revision = "20261219_12"
down_revision = "20261219_11"
branch_labels = None
depends_on = None


def upgrade() -> None:
    for ddl in ALL_PHASE29_FINANCE_DDL:
        op.execute(ddl)


def downgrade() -> None:
    for tbl in (
        "bil.finance_export_jobs",
        "fnb.goods_received_items",
        "fnb.goods_received_notes",
        "bil.cash_reconciliations",
        "bil.cash_movements",
        "bil.budget_alerts",
        "bil.expense_budgets",
        "bil.expense_payments",
        "bil.expense_approvals",
        "bil.expense_attachments",
        "bil.expense_categories",
        "bil.finance_settings",
    ):
        op.execute(f"DROP TABLE IF EXISTS {tbl} CASCADE")
    for seq in (
        "bil.export_seq",
        "fnb.grn_seq",
        "bil.cash_mov_seq",
        "bil.exp_pay_seq",
        "bil.expense_seq",
    ):
        op.execute(f"DROP SEQUENCE IF EXISTS {seq}")
