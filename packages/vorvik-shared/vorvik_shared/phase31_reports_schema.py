"""Phase 31 — Requirement 4.7 Reports & Dashboard Schema (`ana` schema, export jobs, scheduled owner summaries & reporting indexes)."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE31_REPORTS_DDL: list[str] = [
    "CREATE SCHEMA IF NOT EXISTS ana",
    # 1. Tracked PDF / Excel / CSV report export jobs
    """
    CREATE TABLE IF NOT EXISTS ana.report_export_jobs (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        export_code     VARCHAR(40) NOT NULL,
        report_type     VARCHAR(64) NOT NULL,
        export_format   VARCHAR(16) NOT NULL CHECK (export_format IN ('pdf', 'xlsx', 'csv')),
        status          VARCHAR(24) NOT NULL DEFAULT 'COMPLETED' CHECK (status IN ('PENDING', 'PROCESSING', 'COMPLETED', 'FAILED')),
        filters_json    JSONB NOT NULL DEFAULT jsonb_build_object(),
        summary_json    JSONB NOT NULL DEFAULT jsonb_build_object(),
        row_count       INT NOT NULL DEFAULT 0,
        file_name       VARCHAR(240) NOT NULL DEFAULT '',
        mime_type       VARCHAR(120) NOT NULL DEFAULT 'application/pdf',
        storage_backend VARCHAR(24) NOT NULL DEFAULT 'local',
        object_key      TEXT NOT NULL DEFAULT '',
        error_message   TEXT NOT NULL DEFAULT '',
        requested_by    VARCHAR(160) NOT NULL DEFAULT '',
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        completed_at    TIMESTAMPTZ
    )
    """,
    # 2. Scheduled Daily Owner Summary configuration (email & WhatsApp)
    """
    CREATE TABLE IF NOT EXISTS ana.scheduled_report_configs (
        id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id     UUID NOT NULL,
        property_id         UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        schedule_name       VARCHAR(120) NOT NULL DEFAULT 'Daily Owner Summary',
        enabled             BOOLEAN NOT NULL DEFAULT TRUE,
        delivery_channel    VARCHAR(16) NOT NULL DEFAULT 'email' CHECK (delivery_channel IN ('email', 'whatsapp', 'both')),
        recipient_emails    JSONB NOT NULL DEFAULT jsonb_build_array(),
        recipient_whatsapp  VARCHAR(64) NOT NULL DEFAULT '',
        whatsapp_consent    BOOLEAN NOT NULL DEFAULT TRUE,
        delivery_time       VARCHAR(8) NOT NULL DEFAULT ('08' || chr(58) || '00'),
        timezone            VARCHAR(64) NOT NULL DEFAULT 'Asia/Colombo',
        include_pdf         BOOLEAN NOT NULL DEFAULT TRUE,
        currency_code       VARCHAR(8) NOT NULL DEFAULT '',
        sections_config     JSONB NOT NULL DEFAULT jsonb_build_object('operations', true, 'financial', true, 'sales', true, 'reservations', true, 'alerts', true),
        last_dispatched_date DATE,
        created_by          VARCHAR(160) NOT NULL DEFAULT '',
        updated_by          VARCHAR(160) NOT NULL DEFAULT '',
        created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    # 3. Idempotent delivery attempt log with per-property-schedule-business_date deduplication key
    """
    CREATE TABLE IF NOT EXISTS ana.scheduled_report_deliveries (
        id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id     UUID NOT NULL,
        property_id         UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        schedule_id         UUID NOT NULL REFERENCES ana.scheduled_report_configs(id) ON DELETE CASCADE,
        business_date       DATE NOT NULL,
        delivery_key        VARCHAR(160) NOT NULL,
        channel             VARCHAR(16) NOT NULL CHECK (channel IN ('email', 'whatsapp')),
        recipient           VARCHAR(200) NOT NULL DEFAULT '',
        status              VARCHAR(24) NOT NULL DEFAULT 'QUEUED' CHECK (status IN ('QUEUED', 'SENT', 'DELIVERED', 'FAILED', 'RETRYING')),
        attempt_count       INT NOT NULL DEFAULT 1,
        provider_name       VARCHAR(64) NOT NULL DEFAULT '',
        provider_message_id VARCHAR(180) NOT NULL DEFAULT '',
        error_message       TEXT NOT NULL DEFAULT '',
        summary_snapshot    JSONB NOT NULL DEFAULT jsonb_build_object(),
        triggered_by        VARCHAR(64) NOT NULL DEFAULT 'scheduler',
        sent_at             TIMESTAMPTZ,
        created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (organization_id, schedule_id, business_date, channel, recipient)
    )
    """,
    # Indexes for reporting performance & history queries
    "CREATE INDEX IF NOT EXISTS ix_ana_export_jobs_prop ON ana.report_export_jobs (organization_id, property_id, created_at DESC)",
    "CREATE INDEX IF NOT EXISTS ix_ana_sched_cfg_prop ON ana.scheduled_report_configs (organization_id, property_id, enabled)",
    "CREATE INDEX IF NOT EXISTS ix_ana_sched_del_prop ON ana.scheduled_report_deliveries (organization_id, property_id, business_date DESC, created_at DESC)",
    "CREATE INDEX IF NOT EXISTS ix_res_rep_prop_dates ON res.reservations (organization_id, property_id, check_in_date, check_out_date, booking_status)",
    "CREATE INDEX IF NOT EXISTS ix_bil_fi_rep_folio_cat ON bil.folio_items (organization_id, folio_id, is_voided, category, created_at DESC)",
    "CREATE INDEX IF NOT EXISTS ix_bil_pay_rep_prop_stat ON bil.payments (organization_id, property_id, status, is_advance, created_at DESC)",
    "CREATE INDEX IF NOT EXISTS ix_fnb_ord_rep_prop_stat ON fnb.orders (organization_id, property_id, order_status, created_at DESC)",
    "CREATE INDEX IF NOT EXISTS ix_bil_exp_rep_prop_date ON bil.expenses (organization_id, property_id, approval_status, payment_status, bill_date DESC)",
]

_ANA_RLS_TABLES = (
    "ana.report_export_jobs",
    "ana.scheduled_report_configs",
    "ana.scheduled_report_deliveries",
)

for _tbl in _ANA_RLS_TABLES:
    PHASE31_REPORTS_DDL.append(f"ALTER TABLE {_tbl} ENABLE ROW LEVEL SECURITY")
    PHASE31_REPORTS_DDL.append(f"DROP POLICY IF EXISTS tenant_isolation ON {_tbl}")
    PHASE31_REPORTS_DDL.append(
        f"CREATE POLICY tenant_isolation ON {_tbl} USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)"
    )


async def _is_phase31_ready(session: AsyncSession) -> bool:
    return bool(
        (
            await session.execute(
                text(
                    """
                    SELECT (
                        to_regclass('ana.report_export_jobs') IS NOT NULL
                        AND to_regclass('ana.scheduled_report_configs') IS NOT NULL
                        AND to_regclass('ana.scheduled_report_deliveries') IS NOT NULL
                    )
                    """
                )
            )
        ).scalar()
    )


_REPORTING_PREREQS_DONE = False


async def _ensure_reporting_prereq_schemas(session: AsyncSession) -> None:
    """Ensure all cross-domain tables/columns queried by Requirement 4.7 reports exist on live Postgres."""
    global _REPORTING_PREREQS_DONE
    if _REPORTING_PREREQS_DONE or not hasattr(session, "begin_nested"):
        return

    from vorvik_shared.phase3_schema import ensure_phase3_schema
    from vorvik_shared.phase7_schema import ensure_phase7_schema
    from vorvik_shared.phase11cd_schema import ensure_phase11cd_schema
    from vorvik_shared.phase16_r1_schema import ensure_phase16_r1_schema
    from vorvik_shared.phase17_r2_schema import ensure_phase17_r2_schema
    from vorvik_shared.phase18_r4_schema import ensure_phase18_r4_schema
    from vorvik_shared.phase26_b7_schema import ensure_phase26_b7_schema
    from vorvik_shared.phase27_b8_schema import ensure_phase27_b8_schema
    from vorvik_shared.phase28_fnb_schema import ensure_phase28_fnb_schema
    from vorvik_shared.phase29_finance_schema import ensure_phase29_finance_schema
    from vorvik_shared.phase30_billing_invoicing_schema import ensure_phase30_billing_schema

    all_ok = True
    for fn in (
        ensure_phase3_schema,
        ensure_phase7_schema,
        ensure_phase11cd_schema,
        ensure_phase16_r1_schema,
        ensure_phase17_r2_schema,
        ensure_phase18_r4_schema,
        ensure_phase26_b7_schema,
        ensure_phase27_b8_schema,
        ensure_phase28_fnb_schema,
        ensure_phase29_finance_schema,
        ensure_phase30_billing_schema,
    ):
        try:
            async with session.begin_nested():
                await fn(session)
        except Exception:
            all_ok = False
    if all_ok:
        _REPORTING_PREREQS_DONE = True


async def ensure_phase31_reports_schema(session: AsyncSession) -> None:
    """Idempotently ensure Phase 31 reporting tables, prerequisite cross-domain schemas, RLS policies, and indexes."""
    await _ensure_reporting_prereq_schemas(session)
    if await _is_phase31_ready(session):
        return
    await session.execute(text("SELECT pg_advisory_xact_lock(313101)"))
    if await _is_phase31_ready(session):
        return
    for ddl in PHASE31_REPORTS_DDL:
        if ddl.strip().startswith("CREATE INDEX") and hasattr(session, "begin_nested"):
            try:
                async with session.begin_nested():
                    await session.execute(text(ddl))
            except Exception:
                pass
        else:
            await session.execute(text(ddl))
