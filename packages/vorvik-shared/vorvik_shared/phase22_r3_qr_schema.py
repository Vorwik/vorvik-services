"""Phase 22 (RFQ R3 Guest QR): Self-Service Stay Extension, Early C/I, Late C/O, Room Upgrade & Express C/O Requests."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE22_R3_QR_DDL: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS ops.stay_qr_requests (
        id                 UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id    UUID NOT NULL,
        property_id        UUID NOT NULL,
        reservation_code   VARCHAR(32) NOT NULL,
        guest_name         VARCHAR(160) NOT NULL DEFAULT '',
        room_number        VARCHAR(32) NOT NULL DEFAULT '',
        source             VARCHAR(24) NOT NULL DEFAULT 'stay_qr',
        request_type       VARCHAR(32) NOT NULL
                           CHECK (request_type IN ('stay_extension', 'early_checkin', 'late_checkout', 'room_change', 'express_checkout')),
        requested_check_out DATE,
        delta_nights       INT NOT NULL DEFAULT 0,
        requested_time     VARCHAR(10) NOT NULL DEFAULT '',
        target_room_type   VARCHAR(80) NOT NULL DEFAULT '',
        target_room_number VARCHAR(32) NOT NULL DEFAULT '',
        quoted_amount      NUMERIC(12,2) NOT NULL DEFAULT 0.00,
        currency           VARCHAR(8) NOT NULL DEFAULT 'USD',
        guest_notes        TEXT NOT NULL DEFAULT '',
        status             VARCHAR(24) NOT NULL DEFAULT 'pending'
                           CHECK (status IN ('pending', 'approved', 'declined', 'cancelled')),
        fee_waived         BOOLEAN NOT NULL DEFAULT FALSE,
        reviewed_by        VARCHAR(160) NOT NULL DEFAULT '',
        reviewed_at        TIMESTAMPTZ,
        staff_notes        TEXT NOT NULL DEFAULT '',
        created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ops_stay_qr_req_prop_status
        ON ops.stay_qr_requests (organization_id, property_id, status, created_at DESC);
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ops_stay_qr_req_res
        ON ops.stay_qr_requests (organization_id, reservation_code, created_at DESC);
    """,
    """
    ALTER TABLE ops.stay_qr_requests ENABLE ROW LEVEL SECURITY;
    """,
    """
    DO $$
    BEGIN
        IF NOT EXISTS (
            SELECT 1 FROM pg_policies
            WHERE schemaname = 'ops'
              AND tablename = 'stay_qr_requests'
              AND policyname = 'tenant_rls_ops_stay_qr_requests'
        ) THEN
            CREATE POLICY tenant_rls_ops_stay_qr_requests ON ops.stay_qr_requests
                USING (organization_id::text = NULLIF(current_setting('app.current_org_id', true), ''))
                WITH CHECK (organization_id::text = NULLIF(current_setting('app.current_org_id', true), ''));
        END IF;
    END $$;
    """,
)


async def ensure_phase22_r3_qr_schema(session: AsyncSession) -> None:
    """Idempotently ensure R3 Guest QR Requests table, indexes, and RLS exist."""
    ready = (
        await session.execute(
            text("SELECT to_regclass('ops.stay_qr_requests') IS NOT NULL")
        )
    ).scalar()
    if ready:
        return
    for stmt in PHASE22_R3_QR_DDL:
        await session.execute(text(stmt))
