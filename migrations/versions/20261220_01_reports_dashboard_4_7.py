"""Phase 31 — Requirement 4.7 Reports & Dashboard (Export Jobs, Scheduled Daily Summaries & Reporting Indexes).

Revision ID: 20261220_01
Revises: 20261219_13
Create Date: 2026-12-20
"""

from __future__ import annotations

from alembic import op
from sqlalchemy import text

from vorvik_shared.phase31_reports_schema import PHASE31_REPORTS_DDL

revision = "20261220_01"
down_revision = "20261219_13"
branch_labels = None
depends_on = None


def upgrade() -> None:
    conn = op.get_bind()
    for ddl in PHASE31_REPORTS_DDL:
        conn.execute(text(ddl))


def downgrade() -> None:
    conn = op.get_bind()
    for tbl in (
        "ana.scheduled_report_deliveries",
        "ana.scheduled_report_configs",
        "ana.report_export_jobs",
    ):
        conn.execute(text(f"DROP TABLE IF EXISTS {tbl} CASCADE"))
