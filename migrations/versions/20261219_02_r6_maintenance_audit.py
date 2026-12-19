"""R6 Maintenance Log Workflow, Per-Room Repair History & Audit Indexes.

Revision ID: 20261219_02
Revises: 20261219_01
Create Date: 2026-12-19
"""
from __future__ import annotations

from alembic import op

from vorvik_shared.phase19_r6_schema import PHASE19_R6_DDL

revision = "20261219_02"
down_revision = "20261219_01"
branch_labels = None
depends_on = None


def upgrade() -> None:
    for sql in PHASE19_R6_DDL:
        op.execute(sql)


def downgrade() -> None:
    op.execute("DROP POLICY IF EXISTS tenant_rls_maintenance_logs ON ops.maintenance_logs")
    op.execute("DROP INDEX IF EXISTS iam.idx_audit_logs_org_entity_created")
    op.execute("DROP INDEX IF EXISTS iam.idx_audit_logs_org_action_created")
    op.execute("DROP INDEX IF EXISTS ops.idx_ops_maint_tickets_room_created")
    op.execute("DROP INDEX IF EXISTS ops.idx_ops_maint_logs_room")
    op.execute("DROP INDEX IF EXISTS ops.idx_ops_maint_logs_ticket")
    op.execute("DROP TABLE IF EXISTS ops.maintenance_logs")
    op.execute(
        """
        ALTER TABLE ops.maintenance_tickets
            DROP COLUMN IF EXISTS estimated_cost,
            DROP COLUMN IF EXISTS resolution_notes,
            DROP COLUMN IF EXISTS resolved_by,
            DROP COLUMN IF EXISTS started_at,
            DROP COLUMN IF EXISTS assigned_by,
            DROP COLUMN IF EXISTS assigned_at,
            DROP COLUMN IF EXISTS category;
        """
    )
