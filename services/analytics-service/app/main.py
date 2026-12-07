from __future__ import annotations

import asyncio
import csv
import io
import logging
from contextlib import asynccontextmanager
from datetime import date, datetime, timezone
from decimal import Decimal

from fastapi import Depends, FastAPI, HTTPException, Query, Response
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.cache import cache_delete_prefix, cache_get_json, cache_set_json
from vorvik_shared.database import get_db_session, set_tenant_rls_context
from vorvik_shared.entitlements import require_feature
from vorvik_shared.events import run_event_consumer
from vorvik_shared.observability import setup_observability
from vorvik_shared.security import TenantContext, require_permission

logger = logging.getLogger("vorvik.analytics")

INVALIDATING_EVENTS = {
    "reservation.created",
    "reservation.modified",
    "reservation.cancelled",
    "payment.recorded",
    "payment.refunded",
}


async def _handle_analytics_event(event: dict) -> None:
    if event.get("event_type") not in INVALIDATING_EVENTS:
        return
    org_id = event.get("organization_id")
    if org_id:
        await cache_delete_prefix(f"analytics:{org_id}:")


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


app = FastAPI(title="VORWIK Commercial Analytics & Accountant Exports Service", version="2.0.0", lifespan=lifespan)
setup_observability(app, "analytics-service")


async def _resolve_property(
    session: AsyncSession,
    ctx: TenantContext,
    requested_property_id: str | None = None,
) -> dict:
    candidate = requested_property_id or ctx.active_property_id
    if candidate:
        row = (
            await session.execute(
                text(
                    """
                    SELECT id, slug, name, currency_code, business_date
                    FROM prop.properties
                    WHERE organization_id = :org AND (CAST(id AS text) = :cand OR slug = :cand)
                    """
                ),
                {"org": ctx.organization_id, "cand": candidate},
            )
        ).mappings().first()
        if not row:
            raise HTTPException(status_code=404, detail="Property not found")
        ctx.assert_tenant_scope(ctx.organization_id, str(row["id"]))
        return dict(row)

    row = (
        await session.execute(
            text(
                """
                SELECT id, slug, name, currency_code, business_date
                FROM prop.properties
                WHERE organization_id = :org
                ORDER BY created_at ASC, rooms_count DESC
                LIMIT 1
                """
            ),
            {"org": ctx.organization_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="No properties configured")
    ctx.assert_tenant_scope(ctx.organization_id, str(row["id"]))
    return dict(row)


@app.get("/health")
async def health():
    return {"service": "analytics-service", "status": "ok"}


@app.get("/api/v1/analytics/summary")
async def analytics_summary(
    response: Response,
    range: str = Query(default="30d", pattern="^(30d|90d|ytd)$"),
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("analytics:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_property(session, ctx, property_id)
    prop_id = str(prop["id"])
    curr = prop["currency_code"] or "USD"

    cache_key = f"analytics:{ctx.organization_id}:{prop_id}:{range}"
    cached = await cache_get_json(cache_key)
    if cached is not None:
        response.headers["X-Cache"] = "HIT"
        return cached

    total_rooms = int(
        (
            await session.execute(
                text("SELECT COUNT(*) FROM prop.rooms WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE"),
                {"org": ctx.organization_id, "pid": prop_id},
            )
        ).scalar()
        or 0
    )
    occupied_rooms = int(
        (
            await session.execute(
                text(
                    "SELECT COUNT(*) FROM prop.rooms "
                    "WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE AND occupancy = 'Occupied'"
                ),
                {"org": ctx.organization_id, "pid": prop_id},
            )
        ).scalar()
        or 0
    )

    res_stats = (
        await session.execute(
            text(
                """
                SELECT
                    COUNT(*) AS total_res,
                    COUNT(*) FILTER (WHERE booking_status = 'Cancelled') AS cancelled_res,
                    COALESCE(AVG(nights) FILTER (WHERE booking_status <> 'Cancelled'), 0) AS avg_los,
                    COALESCE(AVG(nightly_rate) FILTER (WHERE booking_status <> 'Cancelled'), 0) AS adr,
                    COALESCE(SUM(COALESCE(NULLIF(total_amount, 0), nightly_rate * nights + tax_amount)) FILTER (WHERE booking_status <> 'Cancelled'), 0) AS gross_rev
                FROM res.reservations
                WHERE organization_id = :org AND property_id = :pid
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().first()

    open_folios = int(
        (
            await session.execute(
                text(
                    "SELECT COUNT(*) FROM bil.folios "
                    "WHERE organization_id = :org AND property_id = :pid AND status != 'Settled'"
                ),
                {"org": ctx.organization_id, "pid": prop_id},
            )
        ).scalar()
        or 0
    )

    occ_pct = round((occupied_rooms / total_rooms) * 100, 1) if total_rooms > 0 else 0.0
    adr = float(res_stats["adr"] or 0) if res_stats else 0.0
    revpar = round(adr * (occ_pct / 100.0), 2)
    gross_rev = float(res_stats["gross_rev"] or 0) if res_stats else 0.0
    total_res = int(res_stats["total_res"] or 0) if res_stats else 0
    cancelled_res = int(res_stats["cancelled_res"] or 0) if res_stats else 0
    cancel_pct = round((cancelled_res / total_res) * 100, 1) if total_res > 0 else 0.0
    avg_los = round(float(res_stats["avg_los"] or 0), 1) if res_stats else 0.0

    range_lbl = {"30d": "30-Day", "90d": "90-Day", "ytd": "Year-to-Date"}[range]
    payload = {
        "organization_id": ctx.organization_id,
        "property_id": prop_id,
        "propertyName": prop["name"],
        "currencyCode": curr,
        "range": range,
        "periodSubtitle": f"{prop['name']} · Live {range_lbl} PostgreSQL Ledger Rollup",
        "occupancyLabel": "Live Occupancy",
        "occupancyValue": f"{occ_pct:.1f}%",
        "occupancyDelta": f"{occupied_rooms}/{total_rooms} rooms",
        "revenueValue": f"{curr} {gross_rev:,.2f}",
        "revenueDelta": f"{total_res} bookings",
        "adrRevpar": f"{curr} {adr:,.2f} / {curr} {revpar:,.2f}",
        "adrDelta": "Live ADR / RevPAR",
        "alosValue": f"{avg_los:.1f} nights",
        "cancelLabel": f"{cancel_pct:.1f}% cancel",
        "liveReservationsCount": total_res,
        "liveOpenFoliosCount": open_folios,
        "computedAt": datetime.now(timezone.utc).isoformat(),
    }
    await cache_set_json(cache_key, payload, ttl_seconds=30)
    response.headers["X-Cache"] = "MISS"
    return payload


def _csv_response(filename: str, headers: list[str], rows: list[list]) -> Response:
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(headers)
    writer.writerows(rows)
    return Response(
        content=buf.getvalue().encode("utf-8"),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@app.get("/api/v1/exports/arrivals.csv")
async def export_arrivals_csv(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("analytics:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "advanced_analytics")
    prop = await _resolve_property(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT code, guest_name, email, phone, room_number, room_type,
                       check_in_date, check_out_date, nights, channel, booking_status,
                       total_amount, paid_amount, special_requests
                FROM res.reservations
                WHERE organization_id = :org AND property_id = :pid AND booking_status = 'Confirmed'
                ORDER BY check_in_date ASC
                """
            ),
            {"org": ctx.organization_id, "pid": str(prop["id"])},
        )
    ).all()
    return _csv_response(
        f"{prop['slug']}-arrivals-{date.today().isoformat()}.csv",
        ["Reservation", "Guest", "Email", "Phone", "Room", "Room Type", "Check-In", "Check-Out", "Nights", "Channel", "Status", "Total", "Paid", "Special Requests"],
        [[str(v) if v is not None else "" for v in r] for r in rows],
    )


@app.get("/api/v1/exports/in-house.csv")
async def export_in_house_csv(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("analytics:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """Fire-safety & police compliance in-house guest register (Room, Name, Passport/ID, Nationality)."""
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "advanced_analytics")
    prop = await _resolve_property(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT room_number, code, guest_name, guests_label, guest_id_type,
                       guest_id_number, guest_nationality, guest_address,
                       check_in_date, check_out_date, phone, email
                FROM res.reservations
                WHERE organization_id = :org AND property_id = :pid AND booking_status = 'Checked In'
                ORDER BY room_number ASC
                """
            ),
            {"org": ctx.organization_id, "pid": str(prop["id"])},
        )
    ).all()
    return _csv_response(
        f"{prop['slug']}-in-house-register-{date.today().isoformat()}.csv",
        ["Room", "Reservation", "Guest Name", "Guests", "ID Type", "ID / Passport #", "Nationality", "Address", "Check-In", "Check-Out", "Phone", "Email"],
        [[str(v) if v is not None else "" for v in r] for r in rows],
    )


@app.get("/api/v1/exports/revenue-ledger.csv")
async def export_revenue_ledger_csv(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("analytics:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """Accountant itemized revenue & payments ledger (non-voided append-only folio lines)."""
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "advanced_analytics")
    prop = await _resolve_property(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT fi.charge_date, f.code AS folio_code, f.reservation_id, f.guest_name,
                       fi.window_no, fi.category, fi.label, fi.currency, fi.amount, fi.tax_amount,
                       fi.is_credit, fi.posted_by, fi.created_at
                FROM bil.folio_items fi
                JOIN bil.folios f ON f.id = fi.folio_id
                WHERE fi.organization_id = :org AND f.property_id = :pid AND fi.is_voided = FALSE
                ORDER BY fi.created_at DESC
                """
            ),
            {"org": ctx.organization_id, "pid": str(prop["id"])},
        )
    ).all()
    return _csv_response(
        f"{prop['slug']}-revenue-ledger-{date.today().isoformat()}.csv",
        ["Charge Date", "Folio", "Reservation", "Guest", "Window", "Category", "Description", "Currency", "Amount", "Tax", "Is Credit", "Posted By", "Timestamp"],
        [[str(v) if v is not None else "" for v in r] for r in rows],
    )


@app.get("/api/v1/exports/tax-summary.csv")
async def export_tax_summary_csv(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("analytics:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """Payment method & tax collection summary for monthly VAT/GST filing."""
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "advanced_analytics")
    prop = await _resolve_property(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT p.method, p.currency, COUNT(*) AS payment_count,
                       COALESCE(SUM(p.amount), 0) AS total_collected
                FROM bil.payments p
                JOIN bil.folios f ON f.id = p.folio_id
                WHERE p.organization_id = :org AND f.property_id = :pid
                GROUP BY p.method, p.currency
                ORDER BY total_collected DESC
                """
            ),
            {"org": ctx.organization_id, "pid": str(prop["id"])},
        )
    ).all()
    return _csv_response(
        f"{prop['slug']}-tax-payments-summary-{date.today().isoformat()}.csv",
        ["Payment Method", "Currency", "Transactions", "Total Collected"],
        [[str(v) if v is not None else "" for v in r] for r in rows],
    )
