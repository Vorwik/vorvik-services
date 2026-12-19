"""Phase 30 — Requirement 4.5 Billing & Invoicing (Master Folio, Multi-Bills, Multi-Tax, Discounts, Advances, Fiscal Docs, Credit Notes, Corporate AR & Night Audit).

Revision ID: 20261219_13
Revises: 20261219_12
Create Date: 2026-12-19
"""

from __future__ import annotations

from alembic import op
from sqlalchemy import text

from vorvik_shared.phase30_billing_invoicing_schema import PHASE30_BILLING_DDL

revision = "20261219_13"
down_revision = "20261219_12"
branch_labels = None
depends_on = None


def upgrade() -> None:
    conn = op.get_bind()
    for ddl in PHASE30_BILLING_DDL:
        conn.execute(text(ddl))


def downgrade() -> None:
    conn = op.get_bind()
    for tbl in (
        "bil.night_audit_logs",
        "bil.business_day_closures",
        "bil.corporate_payments",
        "bil.corporate_invoices",
        "bil.refund_requests",
        "bil.document_deliveries",
        "bil.fiscal_documents",
        "bil.document_sequences",
        "bil.payment_allocations",
        "bil.discount_requests",
        "bil.discount_policies",
        "bil.tax_components",
        "bil.charge_split_groups",
        "bil.bills",
    ):
        conn.execute(text(f"DROP TABLE IF EXISTS {tbl} CASCADE"))
