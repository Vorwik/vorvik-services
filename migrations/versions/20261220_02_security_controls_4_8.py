"""Phase 32 — Requirement 4.8 Users, Custom Roles, Account Lockout, TOTP 2FA & Audit Diffs.

Revision ID: 20261220_02
Revises: 20261220_01
Create Date: 2026-12-20
"""

from __future__ import annotations

from alembic import op
from sqlalchemy import text

from vorvik_shared.phase32_security_controls_schema import PHASE32_SECURITY_DDL

revision = "20261220_02"
down_revision = "20261220_01"
branch_labels = None
depends_on = None


def upgrade() -> None:
    conn = op.get_bind()
    for ddl in PHASE32_SECURITY_DDL:
        conn.execute(text(ddl))


def downgrade() -> None:
    conn = op.get_bind()
    for tbl in ("iam.org_security_policies", "iam.custom_roles"):
        conn.execute(text(f"DROP TABLE IF EXISTS {tbl} CASCADE"))
