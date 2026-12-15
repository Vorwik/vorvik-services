"""Shared loader for running each VORWIK microservice as an isolated Vercel Serverless Function."""

from __future__ import annotations

import importlib.util
import os
import sys
from pathlib import Path

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware


def attach_production_cors(app: FastAPI) -> FastAPI:
    if getattr(app.state, "_vorvik_cors_attached", False):
        return app
    app.state._vorvik_cors_attached = True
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
