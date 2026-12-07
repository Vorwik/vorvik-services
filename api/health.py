from __future__ import annotations

import sys
from pathlib import Path

from fastapi import FastAPI

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "packages" / "vorvik-shared"))

from vorvik_shared.vercel_adapter import attach_production_cors

app = attach_production_cors(FastAPI(title="VORWIK Edge API Gateway Health"))


@app.get("/health")
@app.get("/")
async def gateway_health():
    return {
        "service": "vorvik-api-gateway",
        "mode": "vercel-isolated-microservices",
        "status": "ok",
        "microservices": [
            "identity-service",
            "property-service",
            "reservation-service",
            "guest-service",
            "billing-service",
            "operations-service",
            "analytics-service",
        ],
    }
