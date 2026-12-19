"""Phase 26 (RFQ B7): Reservation Status Metadata, Payment-Hold Deadlines & Status Audit Columns."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

PHASE26_B7_DDL: tuple[str, ...] = (
    """
    ALTER TABLE res.reservations
        ADD COLUMN IF NOT EXISTS awaiting_payment_deadline TIMESTAMPTZ,
        ADD COLUMN IF NOT EXISTS status_updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        ADD COLUMN IF NOT EXISTS status_updated_by         VARCHAR(160) NOT NULL DEFAULT ''
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_res_reservations_status_lookup
        ON res.reservations (organization_id, property_id, booking_status, check_in_date)
    """,
)


async def ensure_phase26_b7_schema(session: AsyncSession) -> None:
    """Idempotently ensure Phase 26 B7 reservation status audit & payment-hold columns exist."""
    ready = (
        await session.execute(
            text(
                """
                SELECT EXISTS (
                    SELECT 1 FROM information_schema.columns
                    WHERE table_schema = 'res'
                      AND table_name = 'reservations'
                      AND column_name = 'awaiting_payment_deadline'
                )
                """
            )
        )
    ).scalar()
    if ready:
        return

    for stmt in PHASE26_B7_DDL:
        await session.execute(text(stmt))
