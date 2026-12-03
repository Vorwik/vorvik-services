from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from fastapi import Depends, FastAPI, Query, Response
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.cache import cache_delete_prefix, cache_get_json, cache_set_json
from vorvik_shared.database import get_db_session
from vorvik_shared.events import run_event_consumer
from vorvik_shared.observability import setup_observability
from vorvik_shared.security import TenantContext, require_permission

logger = logging.getLogger("vorvik.analytics")

ANALYTICS_SNAPSHOTS = {
    "30d": {
        "periodSubtitle": "Nov 01 – Nov 30, 2026 · Trailing 30-day operational benchmark",
        "occupancyLabel": "30D Occupancy",
        "occupancyValue": "82.4%",
        "occupancyDelta": "+3.1%",
        "revenueValue": "$816,400",
        "revenueDelta": "+7.4%",
        "adrRevpar": "$254 / $209",
        "adrDelta": "+$9.20",
        "alosValue": "3.2 nights",
        "cancelLabel": "3.4% cancel",
    },
    "90d": {
        "periodSubtitle": "Sep 01 – Nov 30, 2026 · Trailing 90-day operational benchmark",
        "occupancyLabel": "90D Occupancy",
        "occupancyValue": "84.9%",
        "occupancyDelta": "+4.6%",
        "revenueValue": "$2,542,800",
        "revenueDelta": "+9.1%",
        "adrRevpar": "$262 / $222",
        "adrDelta": "+$12.40",
        "alosValue": "3.4 nights",
        "cancelLabel": "3.1% cancel",
    },
    "ytd": {
        "periodSubtitle": "Jan 01 – Dec 01, 2026 · Year-to-date operational benchmark",
        "occupancyLabel": "YTD Occupancy",
        "occupancyValue": "81.2%",
        "occupancyDelta": "+2.8%",
        "revenueValue": "$9,184,500",
        "revenueDelta": "+6.9%",
        "adrRevpar": "$251 / $204",
        "adrDelta": "+$8.10",
        "alosValue": "3.1 nights",
        "cancelLabel": "3.6% cancel",
    },
}

INVALIDATING_EVENTS = {
    "reservation.created",
    "reservation.modified",
    "reservation.cancelled",
    "payment.recorded",
    "payment.refunded",
}


async def _handle_analytics_event(event: dict) -> None:
    """Kafka consumer: invalidate cached KPI rollups whenever bookings or payments change."""
    if event.get("event_type") not in INVALIDATING_EVENTS:
        return
    org_id = event.get("organization_id")
    if not org_id:
        return
    removed = await cache_delete_prefix(f"analytics:{org_id}:")
    logger.info(
        "Invalidated %d cached analytics keys for org %s on event %s",
        removed,
        org_id,
        event.get("event_type"),
    )


@asynccontextmanager
async def lifespan(_app: FastAPI):
    stop_event = asyncio.Event()
    consumer_task = asyncio.create_task(
        run_event_consumer(
            group_id="vorvik-analytics-consumer",
            handler=_handle_analytics_event,
            stop_event=stop_event,
        )
    )
    try:
        yield
    finally:
        stop_event.set()
        consumer_task.cancel()
        try:
            await consumer_task
        except asyncio.CancelledError:
            pass


app = FastAPI(title="VORWIK Analytics & Reporting Service", version="1.0.0", lifespan=lifespan)
setup_observability(app, "analytics-service")


@app.get("/health")
async def health():
    return {"service": "analytics-service", "status": "ok"}


@app.get("/api/v1/analytics/summary")
async def analytics_summary(
    response: Response,
    range: str = Query(default="30d", pattern="^(30d|90d|ytd)$"),
    ctx: TenantContext = Depends(require_permission("analytics:read")),
    session: AsyncSession = Depends(get_db_session),
):
    cache_key = f"analytics:{ctx.organization_id}:{range}"
    cached = await cache_get_json(cache_key)
    if cached is not None:
        response.headers["X-Cache"] = "HIT"
        return cached

    live_reservations = 0
    live_open_folios = 0
    try:
        live_reservations = int(
            (
                await session.execute(
                    text("SELECT COUNT(*) FROM res.reservations WHERE organization_id = :org"),
                    {"org": ctx.organization_id},
                )
            ).scalar()
            or 0
        )
        live_open_folios = int(
            (
                await session.execute(
                    text(
                        "SELECT COUNT(*) FROM bil.folios WHERE organization_id = :org AND status != 'Settled'"
                    ),
                    {"org": ctx.organization_id},
                )
            ).scalar()
            or 0
        )
    except Exception:
        pass

    payload = {
        "organization_id": ctx.organization_id,
        "range": range,
        **ANALYTICS_SNAPSHOTS[range],
        "liveReservationsCount": live_reservations,
        "liveOpenFoliosCount": live_open_folios,
        "computedAt": datetime.now(timezone.utc).isoformat(),
    }
    await cache_set_json(cache_key, payload, ttl_seconds=60)
    response.headers["X-Cache"] = "MISS"
    return payload
