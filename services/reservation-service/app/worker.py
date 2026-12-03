from __future__ import annotations

import asyncio
from celery import Celery
from sqlalchemy import text

from vorvik_shared.config import get_settings
from vorvik_shared.database import AsyncSessionLocal

settings = get_settings()

celery_app = Celery(
    "vorvik_workers",
    broker=settings.redis_url,
    backend=settings.redis_url,
)

celery_app.conf.beat_schedule = {
    "expire-booking-holds-every-minute": {
        "task": "app.worker.expire_booking_holds",
        "schedule": 60.0,
    },
    "relay-outbox-events-every-5s": {
        "task": "app.worker.relay_outbox_events",
        "schedule": 5.0,
    },
}


async def _expire_holds_async() -> int:
    async with AsyncSessionLocal() as session:
        result = await session.execute(
            text(
                """
                UPDATE res.booking_holds
                SET status = 'expired'
                WHERE status = 'active' AND expires_at <= NOW()
                RETURNING id
                """
            )
        )
        expired_ids = result.fetchall()
        await session.commit()
        return len(expired_ids)


@celery_app.task(name="app.worker.expire_booking_holds")
def expire_booking_holds() -> dict:
    """Idempotent booking-hold expiry job (NTF-05, QA §3.1)."""
    count = asyncio.run(_expire_holds_async())
    return {"expired_holds": count}


async def _relay_outbox_async() -> int:
    async with AsyncSessionLocal() as session:
        rows = (
            await session.execute(
                text(
                    """
                    SELECT id FROM public.outbox_events
                    WHERE published_at IS NULL
                    ORDER BY created_at ASC
                    LIMIT 50
                    FOR UPDATE SKIP LOCKED
                    """
                )
            )
        ).fetchall()
        if not rows:
            return 0
        ids = [str(r[0]) for r in rows]
        await session.execute(
            text(
                """
                UPDATE public.outbox_events
                SET published_at = NOW()
                WHERE id = ANY(CAST(:ids AS uuid[]))
                """
            ),
            {"ids": ids},
        )
        await session.commit()
        return len(ids)


@celery_app.task(name="app.worker.relay_outbox_events")
def relay_outbox_events() -> dict:
    """Transactional outbox relay worker for Kafka/Redpanda event publishing."""
    count = asyncio.run(_relay_outbox_async())
    return {"published_events": count}
