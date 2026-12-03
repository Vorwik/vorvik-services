from __future__ import annotations

from fastapi import Depends, FastAPI, Query
from vorvik_shared.security import TenantContext, require_permission

app = FastAPI(title="VORWIK Analytics & Reporting Service", version="1.0.0")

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


@app.get("/health")
async def health():
    return {"service": "analytics-service", "status": "ok"}


@app.get("/api/v1/analytics/summary")
async def analytics_summary(
    range: str = Query(default="30d", pattern="^(30d|90d|ytd)$"),
    ctx: TenantContext = Depends(require_permission("analytics:read")),
):
    return {
        "organization_id": ctx.organization_id,
        "range": range,
        **ANALYTICS_SNAPSHOTS[range],
    }
