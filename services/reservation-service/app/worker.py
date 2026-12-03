from __future__ import annotations

import asyncio
import json
import logging
from celery import Celery
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from vorvik_shared.config import get_settings
from vorvik_shared.events import build_event_envelope, publish_events_batch

logger = logging.getLogger("vorvik.worker")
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


def _make_worker_session() -> tuple[object, async_sessionmaker[AsyncSession]]:
    """Use NullPool so each Celery asyncio.run() invocation gets a clean asyncpg loop."""
    engine = create_async_engine(settings.database_url, poolclass=NullPool, future=True)
    return engine, async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)


async def _expire_holds_async() -> int:
    engine, session_factory = _make_worker_session()
    try:
        async with session_factory() as session:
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
    finally:
        await engine.dispose()


@celery_app.task(name="app.worker.expire_booking_holds")
def expire_booking_holds() -> dict:
    """Idempotent booking-hold expiry job (NTF-05, QA §3.1)."""
    count = asyncio.run(_expire_holds_async())
    return {"expired_holds": count}


async def _relay_outbox_async() -> int:
    engine, session_factory = _make_worker_session()
    try:
        async with session_factory() as session:
            rows = (
                await session.execute(
                    text(
                        """
                        SELECT id, organization_id, property_id, aggregate_type,
                               aggregate_id, event_type, payload, created_at
                        FROM public.outbox_events
                        WHERE published_at IS NULL
                        ORDER BY created_at ASC
                        LIMIT 50
                        FOR UPDATE SKIP LOCKED
                        """
                    )
                )
            ).mappings().all()
            if not rows:
                return 0

            envelopes = []
            for r in rows:
                payload = r["payload"]
                if isinstance(payload, str):
                    payload = json.loads(payload)
                envelopes.append(
                    build_event_envelope(
                        event_id=str(r["id"]),
                        event_type=r["event_type"],
                        organization_id=str(r["organization_id"]),
                        property_id=str(r["property_id"]) if r["property_id"] else None,
                        aggregate_type=r["aggregate_type"],
                        aggregate_id=str(r["aggregate_id"]),
                        payload=payload if isinstance(payload, dict) else {},
                        occurred_at=r["created_at"],
                    )
                )

            # Publish to Redpanda/Kafka BEFORE marking published_at (at-least-once guarantee)
            published_ids = await publish_events_batch(envelopes)
            if not published_ids:
                return 0

            await session.execute(
                text(
                    """
                    UPDATE public.outbox_events
                    SET published_at = NOW()
                    WHERE id = ANY(CAST(:ids AS uuid[]))
                    """
                ),
                {"ids": published_ids},
            )
            await session.commit()
            logger.info("Relayed %d outbox events to Redpanda topic vorvik.events", len(published_ids))
            return len(published_ids)
    finally:
        await engine.dispose()


@celery_app.task(name="app.worker.relay_outbox_events")
def relay_outbox_events() -> dict:
    """Transactional outbox relay worker for Kafka/Redpanda event publishing."""
    count = asyncio.run(_relay_outbox_async())
    return {"published_events": count}
