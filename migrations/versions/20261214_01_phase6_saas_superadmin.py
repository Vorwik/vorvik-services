"""Phase 6 Sales-Led SaaS Billing Packages, Tenant Subscriptions, Inquiries & Website Analytics.

Revision ID: 20261214_01
Revises: 20261212_01
Create Date: 2026-12-14
"""
from __future__ import annotations

from alembic import op

from vorvik_shared.phase6_schema import PHASE6_DDL

revision = "20261214_01"
down_revision = "20261212_01"
branch_labels = None
depends_on = None


def upgrade() -> None:
    for sql in PHASE6_DDL:
        op.execute(sql)


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS iam.web_analytics_events")
    op.execute("DROP TABLE IF EXISTS iam.sales_inquiries")
    op.execute("DROP TABLE IF EXISTS iam.org_subscriptions")
    op.execute("DROP TABLE IF EXISTS iam.billing_packages")
