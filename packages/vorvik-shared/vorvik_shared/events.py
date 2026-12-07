from __future__ import annotations

import asyncio
import json
import logging
import os
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone
from typing import Any

from .config import get_settings

logger = logging.getLogger("vorvik.events")

VORVIK_EVENTS_TOPIC = "vorvik.events"


def build_event_envelope(
    *,
    event_id: str,
    event_type: str,
    organization_id: str,
    property_id: str | None,
    aggregate_type: str,
    aggregate_id: str,
    payload: dict[str, Any],
    occurred_at: datetime | None = None,
) -> dict[str, Any]:
    ts = occurred_at or datetime.now(timezone.utc)
    return {
        "event_id": str(event_id),
        "event_type": event_type,
        "organization_id": str(organization_id),
        "property_id": str(property_id) if property_id else None,
        "aggregate_type": aggregate_type,
        "aggregate_id": str(aggregate_id),
        "payload": payload,
        "occurred_at": ts.isoformat(),
    }


def partition_key_for_event(envelope: dict[str, Any]) -> bytes:
    """Preserve strict per-aggregate ordering within each hotel tenant."""
    return f"{envelope['organization_id']}:{envelope['aggregate_id']}".encode("utf-8")


def trigger_outbox_relay() -> None:
    """Fire-and-forget Celery task kick for sub-second outbox -> Kafka delivery (Beat remains safety net)."""
    try:
        from celery import Celery

        settings = get_settings()
        Celery("vorvik_trigger", broker=settings.redis_url).send_task(
            "app.worker.relay_outbox_events"
        )
    except Exception as exc:
        logger.debug("Outbox relay trigger skipped (Beat will sweep): %s", exc)


async def claim_event_once(session, event_id: str, consumer_name: str) -> bool:
    """Effectively-once Kafka consumer deduplication backed by public.processed_events."""
    if not event_id:
        return True
    from sqlalchemy import text

    res = await session.execute(
        text(
            """
            INSERT INTO public.processed_events (event_id, consumer_name)
            VALUES (CAST(:eid AS uuid), :consumer)
            ON CONFLICT (event_id, consumer_name) DO NOTHING
            RETURNING event_id
            """
        ),
        {"eid": str(event_id), "consumer": consumer_name},
    )
    return res.first() is not None


async def publish_events_batch(
    envelopes: list[dict[str, Any]],
    *,
    topic: str = VORVIK_EVENTS_TOPIC,
) -> list[str]:
    """Publish outbox event envelopes to Kafka/Redpanda and return acknowledged event IDs."""
    if not envelopes:
        return []

    from aiokafka import AIOKafkaProducer

    settings = get_settings()
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
        acks="all",
        request_timeout_ms=10000,
    )
    published_ids: list[str] = []
    await producer.start()
    try:
        for env in envelopes:
            await producer.send_and_wait(
                topic,
                value=env,
                key=partition_key_for_event(env),
            )
            published_ids.append(str(env["event_id"]))
    finally:
        await producer.stop()
    return published_ids


async def run_event_consumer(
    *,
    group_id: str,
    handler: Callable[[dict[str, Any]], Awaitable[None]],
    stop_event: asyncio.Event,
    topic: str = VORVIK_EVENTS_TOPIC,
) -> None:
    """Resilient Kafka/Redpanda consumer loop suitable for FastAPI lifespan background tasks."""
    if os.getenv("ENABLE_KAFKA_CONSUMERS", "true").lower() in {"0", "false", "no"}:
        logger.info("Kafka consumer [%s] disabled via ENABLE_KAFKA_CONSUMERS=false", group_id)
        return
    from aiokafka import AIOKafkaConsumer

    settings = get_settings()
    backoff = 2.0

    while not stop_event.is_set():
        consumer = AIOKafkaConsumer(
            topic,
            bootstrap_servers=settings.kafka_bootstrap_servers,
            group_id=group_id,
            auto_offset_reset="earliest",
            enable_auto_commit=True,
            value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
        )
        try:
            await consumer.start()
            logger.info("Kafka consumer [%s] subscribed to topic '%s'", group_id, topic)
            backoff = 2.0
            while not stop_event.is_set():
                records = await consumer.getmany(timeout_ms=1000, max_records=25)
                for _tp, msgs in records.items():
                    for msg in msgs:
                        try:
                            if isinstance(msg.value, dict):
                                await handler(msg.value)
                        except Exception as exc:
                            logger.exception(
                                "Kafka consumer [%s] failed handling event %s: %s",
                                group_id,
                                msg.value.get("event_id") if isinstance(msg.value, dict) else "?",
                                exc,
                            )
        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.warning(
                "Kafka consumer [%s] disconnected (%s); retrying in %.1fs",
                group_id,
                exc,
                backoff,
            )
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=backoff)
            except asyncio.TimeoutError:
                pass
            backoff = min(backoff * 2, 15.0)
        finally:
            try:
                await consumer.stop()
            except Exception:
                pass
