from __future__ import annotations

import json
import logging
import os
import re
import time
from datetime import datetime, timezone
from uuid import uuid4

from fastapi import FastAPI, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

from vorvik_shared.audit import attach_universal_audit_middleware

HTTP_REQUESTS_TOTAL = Counter(
    "vorvik_http_requests_total",
    "Total HTTP requests served by VORWIK microservices",
    ["service", "method", "path", "status"],
)

HTTP_REQUEST_DURATION = Histogram(
    "vorvik_http_request_duration_seconds",
    "HTTP request latency in seconds",
    ["service", "method", "path"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)

HTTP_IN_PROGRESS = Gauge(
    "vorvik_http_requests_in_progress",
    "Current in-flight HTTP requests",
    ["service"],
)

_UUID_RE = re.compile(
    r"/[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}(?=/|$)"
)
_DOMAIN_CODE_RE = re.compile(r"/(?:VRV|FOL|HK|ST|GST)-\d+(?=/|$)")
_NUMERIC_SEG_RE = re.compile(r"/\d+(?=/|$)")

_access_logger = logging.getLogger("vorvik.access")
if not _access_logger.handlers:
    _handler = logging.StreamHandler()
    _handler.setFormatter(logging.Formatter("%(message)s"))
    _access_logger.addHandler(_handler)
    _access_logger.setLevel(logging.INFO)
    _access_logger.propagate = False


def normalize_metric_path(path: str) -> str:
    """Collapse dynamic path identifiers into {id} to prevent Prometheus label cardinality blowups."""
    clean = path.split("?", 1)[0]
    clean = _UUID_RE.sub("/{id}", clean)
    clean = _DOMAIN_CODE_RE.sub("/{id}", clean)
    clean = _NUMERIC_SEG_RE.sub("/{id}", clean)
    return clean or "/"


def _setup_otel_tracing(app: FastAPI, service_name: str) -> None:
    endpoint = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "").strip()
    if not endpoint:
        return
    try:
        from opentelemetry import trace
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
        from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor

        traces_url = endpoint.rstrip("/")
        if not traces_url.endswith("/v1/traces"):
            traces_url = f"{traces_url}/v1/traces"

        resource = Resource.create({"service.name": service_name})
        provider = TracerProvider(resource=resource)
        exporter = OTLPSpanExporter(endpoint=traces_url, timeout=3)
        provider.add_span_processor(BatchSpanProcessor(exporter))
        trace.set_tracer_provider(provider)
        FastAPIInstrumentor.instrument_app(app, excluded_urls="/metrics,/health")
    except Exception as exc:
        _access_logger.warning(
            json.dumps(
                {
                    "ts": datetime.now(timezone.utc).isoformat(),
                    "level": "WARNING",
                    "service": service_name,
                    "event": "otel_init_skipped",
                    "detail": str(exc),
                }
            )
        )


def setup_observability(app: FastAPI, service_name: str) -> None:
    """Attach universal audit logging, Prometheus /metrics, X-Correlation-ID structured JSON logs, and OpenTelemetry tracing."""
    if getattr(app.state, "_vorvik_observability_ready", False):
        return
    app.state._vorvik_observability_ready = True
    attach_universal_audit_middleware(app, service_name)

    @app.get("/metrics", include_in_schema=False)
    async def prometheus_metrics() -> Response:
        return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.middleware("http")
    async def observability_middleware(request: Request, call_next):
        raw_path = request.url.path
        if raw_path == "/metrics":
            return await call_next(request)

        correlation_id = (
            request.headers.get("X-Correlation-ID")
            or request.headers.get("X-Request-ID")
            or uuid4().hex
        )
        route_path = normalize_metric_path(raw_path)
        method = request.method
        start = time.perf_counter()

        HTTP_IN_PROGRESS.labels(service=service_name).inc()
        status_code = 500
        try:
            response = await call_next(request)
            status_code = response.status_code
            response.headers["X-Correlation-ID"] = correlation_id
            response.headers.setdefault("X-Content-Type-Options", "nosniff")
            response.headers.setdefault("X-Frame-Options", "DENY")
            response.headers.setdefault("Referrer-Policy", "no-referrer")
            if raw_path.startswith("/api/v1/auth/"):
                response.headers.setdefault("Cache-Control", "no-store")
            return response
        finally:
            duration = time.perf_counter() - start
            HTTP_IN_PROGRESS.labels(service=service_name).dec()
            HTTP_REQUESTS_TOTAL.labels(
                service=service_name,
                method=method,
                path=route_path,
                status=str(status_code),
            ).inc()
            HTTP_REQUEST_DURATION.labels(
                service=service_name,
                method=method,
                path=route_path,
            ).observe(duration)

            if raw_path != "/health":
                _access_logger.info(
                    json.dumps(
                        {
                            "ts": datetime.now(timezone.utc).isoformat(),
                            "level": "ERROR" if status_code >= 500 else "INFO",
                            "service": service_name,
                            "correlation_id": correlation_id,
                            "method": method,
                            "path": raw_path,
                            "route": route_path,
                            "status": status_code,
                            "duration_ms": round(duration * 1000, 2),
                        }
                    )
                )

    _setup_otel_tracing(app, service_name)
