"""Shared loader for running each VORWIK microservice as an isolated Vercel Serverless Function."""

from __future__ import annotations

import importlib.util
import logging
import os
import sys
from pathlib import Path

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from starlette.middleware import Middleware

_logger = logging.getLogger("vorvik.vercel_adapter")


class _CorsSafeInner500Middleware:
    """Catch unhandled route exceptions INSIDE CORSMiddleware so browsers still receive JSON + CORS headers."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        response_started = False

        async def _send_wrapper(message):
            nonlocal response_started
            if message["type"] == "http.response.start":
                response_started = True
            await send(message)

        try:
            await self.app(scope, receive, _send_wrapper)
        except Exception as exc:
            _logger.exception(
                "Unhandled exception on %s %s",
                scope.get("method", "?"),
                scope.get("path", "?"),
                exc_info=exc,
            )
            if not response_started:
                resp = JSONResponse(
                    status_code=500,
                    content={"detail": f"Internal server error ({type(exc).__name__}). Please retry or contact support."},
                )
                await resp(scope, receive, send)
                return
            raise


def attach_production_cors(app: FastAPI) -> FastAPI:
    if getattr(app.state, "_vorvik_cors_attached", False):
        return app
    app.state._vorvik_cors_attached = True

    if not getattr(app.state, "_vorvik_inner500_attached", False):
        app.state._vorvik_inner500_attached = True
        app.user_middleware.append(Middleware(_CorsSafeInner500Middleware))
        app.middleware_stack = None
    extra_origins = [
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
            *extra_origins,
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
    return app


def load_isolated_service(service_folder: str, repo_root: Path) -> FastAPI:
    """Import ONLY the single target microservice into its own isolated serverless runtime."""
    os.environ.setdefault("ENABLE_KAFKA_CONSUMERS", "false")
    os.environ.setdefault("SERVICE_NAME", service_folder)

    module_name = f"vorvik_isolated_{service_folder.replace('-', '_')}"
    file_path = repo_root / "services" / service_folder / "app" / "main.py"
    spec = importlib.util.spec_from_file_location(module_name, file_path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Cannot load isolated microservice: {file_path}")

    mod = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = mod
    spec.loader.exec_module(mod)
    return attach_production_cors(mod.app)
