"""
VORWIK PMS Unified ASGI Entrypoint for $0 Render Free Tier (Modular-Monolith Mode).

Composes all 7 independent FastAPI microservices into a single ASGI process so
https://api.vorwik.com runs cleanly on Render's free tier (512 MB RAM) backed by
Neon PostgreSQL 16 + Upstash Redis — while preserving 100% independent microservice
deployments for Docker Compose and Kubernetes Helm.
"""

from __future__ import annotations

import asyncio
import importlib.util
import json
import logging
import os
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from types import ModuleType

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import text
from starlette.middleware import Middleware

from vorvik_shared.database import AsyncSessionLocal
from vorvik_shared.events import build_event_envelope
from vorvik_shared.observability import setup_observability
from vorvik_shared.vercel_adapter import _CorsSafeInner500Middleware

logger = logging.getLogger("vorvik.render_gateway")

ROOT_DIR = Path(__file__).resolve().parent.parent
SERVICES_DIR = ROOT_DIR / "services"


def _load_service_module(service_folder: str) -> ModuleType:
    module_name = f"vorvik_svc_{service_folder.replace('-', '_')}"
    file_path = SERVICES_DIR / service_folder / "app" / "main.py"
    spec = importlib.util.spec_from_file_location(module_name, file_path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Unable to load service module: {file_path}")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = mod
    spec.loader.exec_module(mod)
    return mod


# Load all 7 bounded-context FastAPI services
_identity_mod = _load_service_module("identity-service")
_property_mod = _load_service_module("property-service")
_reservation_mod = _load_service_module("reservation-service")
_guest_mod = _load_service_module("guest-service")
_billing_mod = _load_service_module("billing-service")
_operations_mod = _load_service_module("operations-service")
_analytics_mod = _load_service_module("analytics-service")

_SERVICE_MODULES = [
    _identity_mod,
    _property_mod,
    _reservation_mod,
    _guest_mod,
    _billing_mod,
    _operations_mod,
    _analytics_mod,
]


async def _bootstrap_database() -> None:
    """Ensure extensions, bounded-context schemas, and outbox tables exist on fresh Neon/Postgres DBs."""
    bootstrap_ddl = [
        'CREATE EXTENSION IF NOT EXISTS "uuid-ossp"',
        'CREATE EXTENSION IF NOT EXISTS "btree_gist"',
        "CREATE SCHEMA IF NOT EXISTS iam",
        "CREATE SCHEMA IF NOT EXISTS prop",
        "CREATE SCHEMA IF NOT EXISTS res",
        "CREATE SCHEMA IF NOT EXISTS gst",
        "CREATE SCHEMA IF NOT EXISTS bil",
        "CREATE SCHEMA IF NOT EXISTS ops",
        "CREATE SCHEMA IF NOT EXISTS ana",
        """
        CREATE OR REPLACE FUNCTION iam.current_org_id() RETURNS uuid AS $$
        BEGIN
          RETURN NULLIF(current_setting('app.current_org_id', true), '')::uuid;
        END;
        $$ LANGUAGE plpgsql STABLE
        """,
        """
        CREATE TABLE IF NOT EXISTS public.outbox_events (
            id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
            organization_id UUID NOT NULL,
            property_id     UUID,
            aggregate_type  VARCHAR(64) NOT NULL,
            aggregate_id    UUID NOT NULL,
            event_type      VARCHAR(128) NOT NULL,
            schema_version  INT NOT NULL DEFAULT 1,
            payload         JSONB NOT NULL,
            correlation_id  VARCHAR(128),
            created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            published_at    TIMESTAMPTZ
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_outbox_unpublished
            ON public.outbox_events (created_at)
            WHERE published_at IS NULL
        """,
        """
        CREATE TABLE IF NOT EXISTS public.processed_events (
            event_id      UUID NOT NULL,
            consumer_name VARCHAR(128) NOT NULL,
            processed_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (event_id, consumer_name)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS public.idempotency_keys (
            organization_id UUID NOT NULL,
            endpoint        VARCHAR(255) NOT NULL,
            idempotency_key VARCHAR(255) NOT NULL,
            response_status INT NOT NULL,
            response_body   JSONB NOT NULL,
            created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (organization_id, endpoint, idempotency_key)
        )
        """,
    ]
    async with AsyncSessionLocal() as session:
        for ddl in bootstrap_ddl:
            await session.execute(text(ddl))
        await session.commit()

    # Run each bounded-context schema initializer & idempotent seed
    for init_fn in [
        _identity_mod.init_iam_schema,
        _property_mod.init_property_schema,
        _reservation_mod.init_reservation_schema,
        _guest_mod.init_guest_schema,
        _billing_mod.init_billing_schema,
        _operations_mod.init_operations_schema,
    ]:
        await init_fn()


async def dispatch_pending_outbox_once() -> int:
    """Process unpublished outbox events in-process (works on both Render and Vercel Serverless)."""
    handlers = [
        _billing_mod._handle_billing_event,
        _operations_mod._handle_operations_event,
        _analytics_mod._handle_analytics_event,
    ]
    async with AsyncSessionLocal() as session:
        rows = (
            await session.execute(
                text(
                    """
                    SELECT id, organization_id, property_id, aggregate_type,
                           aggregate_id, event_type, payload, created_at
                    FROM public.outbox_events
                    WHERE published_at IS NULL
                    ORDER BY created_at ASC
                    LIMIT 25
                    FOR UPDATE SKIP LOCKED
                    """
                )
            )
        ).mappings().all()

        if not rows:
            return 0

        ids: list[str] = []
        for r in rows:
            payload = r["payload"]
            if isinstance(payload, str):
                payload = json.loads(payload)
            env = build_event_envelope(
                event_id=str(r["id"]),
                event_type=r["event_type"],
                organization_id=str(r["organization_id"]),
                property_id=str(r["property_id"]) if r["property_id"] else None,
                aggregate_type=r["aggregate_type"],
                aggregate_id=str(r["aggregate_id"]),
                payload=payload if isinstance(payload, dict) else {},
                occurred_at=r["created_at"],
            )
            for h in handlers:
                try:
                    await h(env)
                except Exception as exc:
                    logger.warning("In-process handler error on %s: %s", env["event_type"], exc)
            ids.append(str(r["id"]))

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


async def _in_process_outbox_dispatcher(stop_event: asyncio.Event) -> None:
    """Background outbox sweep for long-lived single-container hosting (Render)."""
    while not stop_event.is_set():
        try:
            await dispatch_pending_outbox_once()
        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.debug("In-process outbox sweep skipped: %s", exc)

        try:
            await asyncio.wait_for(stop_event.wait(), timeout=3.0)
        except asyncio.TimeoutError:
            pass


_IS_VERCEL = os.getenv("VERCEL") == "1"


@asynccontextmanager
async def lifespan(_app: FastAPI):
    if os.getenv("SKIP_DB_BOOTSTRAP", "false").lower() not in {"1", "true", "yes"}:
        try:
            await _bootstrap_database()
            logger.info("VORWIK unified database schemas initialized cleanly.")
        except Exception as exc:
            logger.exception("Database bootstrap warning: %s", exc)

    if _IS_VERCEL:
        yield
        return

    stop_event = asyncio.Event()
    dispatcher_task = asyncio.create_task(_in_process_outbox_dispatcher(stop_event))
    try:
        yield
    finally:
        stop_event.set()
        dispatcher_task.cancel()
        try:
            await dispatcher_task
        except asyncio.CancelledError:
            pass


app = FastAPI(
    title="VORWIK PMS Unified Enterprise API",
    version="1.0.0",
    lifespan=lifespan,
)

_extra_origins = [
    o.strip().rstrip("/")
    for o in os.getenv("VORWIK_CORS_ORIGINS", "").split(",")
    if o.strip()
]
app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "https://vorwik.com",
        "https://www.vorwik.com",
        "http://localhost:3000",
        "http://localhost:3005",
        *_extra_origins,
    ],
    allow_origin_regex=r"^https://vorwik(?:-[a-zA-Z0-9-]+)?\.vercel\.app$",
    allow_credentials=True,
    allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
    allow_headers=[
        "Authorization",
        "Content-Type",
        "X-Property-ID",
        "X-Organization-ID",
        "Idempotency-Key",
        "X-Correlation-ID",
    ],
    expose_headers=[
        "X-Cache",
        "X-Correlation-ID",
        "X-RateLimit-Limit",
        "X-RateLimit-Remaining",
        "Retry-After",
        "X-Storage-Backend",
    ],
)

setup_observability(app, "vorvik-unified-api")


@app.middleware("http")
async def serverless_outbox_flush(request, call_next):
    """On Vercel Serverless, flush newly written outbox events inline after write mutations."""
    response = await call_next(request)
    if _IS_VERCEL and request.method in {"POST", "PATCH", "PUT"} and response.status_code < 300:
        if request.url.path.startswith("/api/v1/") and not request.url.path.startswith("/api/v1/auth"):
            try:
                await dispatch_pending_outbox_once()
            except Exception as exc:
                logger.debug("Serverless outbox flush skipped: %s", exc)
    return response

# Mount all /api/v1/* routes (including APIRouter includes) from all 7 microservices cleanly
for _mod in _SERVICE_MODULES:
    for _route in _mod.app.router.routes:
        _path = getattr(_route, "path", "")
        if _path.startswith("/api/v1"):
            app.router.routes.append(_route)
        elif hasattr(_route, "original_router") and any(
            getattr(_sub, "path", "").startswith("/api/v1")
            for _sub in getattr(_route.original_router, "routes", ())
        ):
            app.router.routes.append(_route)


app.user_middleware.append(Middleware(_CorsSafeInner500Middleware))
app.middleware_stack = None


@app.get("/health")
async def health():
    return {
        "service": "vorvik-api-gateway",
        "mode": "vercel-serverless" if _IS_VERCEL else "unified-render",
        "status": "ok",
        "services": [
            "identity-service",
            "property-service",
            "reservation-service",
            "guest-service",
            "billing-service",
            "operations-service",
            "analytics-service",
        ],
    }


@app.get("/")
async def root():
    return {
        "name": "VORWIK PMS API",
        "docs": "/docs",
        "health": "/health",
        "web": os.getenv("PUBLIC_WEB_URL", "https://vorwik.com"),
    }
