from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass
from typing import Any

from redis.asyncio import Redis

from .config import get_settings

logger = logging.getLogger("vorvik.cache")

_redis_client: Redis | None = None
_local_rl_buckets: dict[str, tuple[int, float]] = {}


def get_redis() -> Redis:
    global _redis_client
    if _redis_client is None:
        settings = get_settings()
        _redis_client = Redis.from_url(
            settings.redis_url,
            decode_responses=True,
            socket_connect_timeout=1.5,
            socket_timeout=1.5,
        )
    return _redis_client


async def cache_get_json(key: str) -> Any | None:
    try:
        raw = await get_redis().get(key)
        return json.loads(raw) if raw is not None else None
    except Exception as exc:
        logger.debug("Redis cache get skipped for %s: %s", key, exc)
        return None


async def cache_set_json(key: str, value: Any, ttl_seconds: int = 60) -> None:
    try:
        await get_redis().set(key, json.dumps(value, default=str), ex=ttl_seconds)
    except Exception as exc:
        logger.debug("Redis cache set skipped for %s: %s", key, exc)


async def cache_delete(*keys: str) -> None:
    if not keys:
        return
    try:
        await get_redis().delete(*keys)
    except Exception as exc:
        logger.debug("Redis cache delete skipped: %s", exc)


async def cache_delete_prefix(prefix: str) -> int:
    """Non-blocking SCAN-based prefix invalidation (safe for production Redis)."""
    deleted = 0
    try:
        client = get_redis()
        cursor = 0
        pattern = f"{prefix}*"
        while True:
            cursor, keys = await client.scan(cursor=cursor, match=pattern, count=100)
            if keys:
                deleted += int(await client.delete(*keys))
            if cursor == 0:
                break
    except Exception as exc:
        logger.debug("Redis prefix invalidation skipped for %s: %s", prefix, exc)
    return deleted


@dataclass(frozen=True)
class RateLimitResult:
    allowed: bool
    limit: int
    remaining: int
    retry_after: int


async def check_rate_limit(
    key: str,
    *,
    limit: int = 10,
    window_seconds: int = 60,
    client: Redis | None = None,
) -> RateLimitResult:
    """Fixed-window Redis rate limiter with graceful fail-open if Redis is unreachable."""
    try:
        r = client or get_redis()
        count = int(await r.incr(key))
        if count == 1:
            await r.expire(key, window_seconds)
        ttl = int(await r.ttl(key))
        retry_after = ttl if ttl > 0 else window_seconds
        remaining = max(0, limit - count)
        return RateLimitResult(
            allowed=count <= limit,
            limit=limit,
            remaining=remaining,
            retry_after=0 if count <= limit else retry_after,
        )
    except Exception as exc:
        logger.debug("Redis rate limit fallback (in-memory) for %s: %s", key, exc)
        now = time.monotonic()
        count, exp = _local_rl_buckets.get(key, (0, now + window_seconds))
        if now >= exp:
            count = 0
            exp = now + window_seconds
        count += 1
        _local_rl_buckets[key] = (count, exp)
        retry_after = max(1, int(exp - now))
        return RateLimitResult(
            allowed=count <= limit,
            limit=limit,
            remaining=max(0, limit - count),
            retry_after=0 if count <= limit else retry_after,
        )
