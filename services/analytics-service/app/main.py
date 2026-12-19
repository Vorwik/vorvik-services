from __future__ import annotations

import asyncio
import csv
import io
import logging
import sys
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from fastapi import Depends, FastAPI, HTTPException, Query, Response
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.cache import cache_delete_prefix, cache_get_json, cache_set_json
from vorvik_shared.database import get_db_session, set_tenant_rls_context
from vorvik_shared.entitlements import require_feature
from vorvik_shared.events import run_event_consumer
from vorvik_shared.observability import setup_observability
from vorvik_shared.phase7_schema import ensure_phase7_schema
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

import reporting_engine as _reporting_engine_mod  # noqa: E402
import reporting_exports_schedules as _reporting_exports_mod  # noqa: E402

app.include_router(_reporting_engine_mod.router)
app.include_router(_reporting_exports_mod.router)

async def _ensure_ota_commission_column(session: AsyncSession) -> None:
    try:
        await ensure_phase7_schema(session)
    except Exception:
        await session.rollback()


async def _resolve_property(
    session: AsyncSession,
    ctx: TenantContext,
    requested_property_id: str | None = None,
) -> dict:
    await _ensure_ota_commission_column(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    candidate = requested_property_id or ctx.active_property_id
    if candidate:
        row = (
            await session.execute(
                text(
                    """
                    SELECT id, slug, name, currency_code, business_date,
                           COALESCE(ota_commission_pct, 18.00) AS ota_commission_pct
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
                SELECT id, slug, name, currency_code, business_date,
                       COALESCE(ota_commission_pct, 18.00) AS ota_commission_pct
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
    range_key: str = Query(default="30d", alias="range", pattern="^(7d|30d|90d|ytd)$"),
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("analytics:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_property(session, ctx, property_id)
    prop_id = str(prop["id"])
    curr = prop["currency_code"] or "USD"
    bdate = prop["business_date"] or date.today()

    cache_key = f"analytics:{ctx.organization_id}:{prop_id}:{range_key}"
    cached = await cache_get_json(cache_key)
    if cached is not None:
        response.headers["X-Cache"] = "HIT"
        return cached

    if range_key == "7d":
        start_date = bdate - timedelta(days=6)
    elif range_key == "30d":
        start_date = bdate - timedelta(days=29)
    elif range_key == "90d":
        start_date = bdate - timedelta(days=89)
    else:
        start_date = date(bdate.year, 1, 1)

    # 1. Live Room Inventory & Housekeeping Readiness Breakdown
    rm_stats = (
        await session.execute(
            text(
                """
                SELECT
                    COUNT(*) AS total_rooms,
                    COUNT(*) FILTER (WHERE occupancy = 'Occupied') AS occupied_rooms,
                    COUNT(*) FILTER (WHERE occupancy = 'Out of Order') AS ooo_rooms,
                    COUNT(*) FILTER (WHERE occupancy = 'Available') AS available_rooms,
                    COUNT(*) FILTER (WHERE housekeeping = 'Inspected') AS inspected_rooms,
                    COUNT(*) FILTER (WHERE housekeeping = 'Clean') AS clean_rooms,
                    COUNT(*) FILTER (WHERE housekeeping = 'Cleaning') AS cleaning_rooms,
                    COUNT(*) FILTER (WHERE housekeeping = 'Dirty') AS dirty_rooms,
                    COUNT(*) FILTER (WHERE occupancy = 'Available' AND housekeeping IN ('Inspected', 'Clean')) AS avail_clean,
                    COUNT(*) FILTER (WHERE occupancy = 'Available' AND housekeeping = 'Dirty') AS avail_dirty
                FROM prop.rooms
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().first()

    total_rooms = int(rm_stats["total_rooms"] or 0) if rm_stats else 0
    occupied_rooms = int(rm_stats["occupied_rooms"] or 0) if rm_stats else 0
    ooo_rooms = int(rm_stats["ooo_rooms"] or 0) if rm_stats else 0
    available_rooms = int(rm_stats["available_rooms"] or 0) if rm_stats else 0
    inspected_rooms = int(rm_stats["inspected_rooms"] or 0) if rm_stats else 0
    clean_rooms = int(rm_stats["clean_rooms"] or 0) if rm_stats else 0
    cleaning_rooms = int(rm_stats["cleaning_rooms"] or 0) if rm_stats else 0
    dirty_rooms = int(rm_stats["dirty_rooms"] or 0) if rm_stats else 0
    avail_clean = int(rm_stats["avail_clean"] or 0) if rm_stats else 0
    avail_dirty = int(rm_stats["avail_dirty"] or 0) if rm_stats else 0

    # 2. Live Arrivals / Departures / In-House Today
    ops_stats = (
        await session.execute(
            text(
                """
                SELECT
                    COUNT(*) FILTER (WHERE check_in_date = :bd AND booking_status NOT IN ('Cancelled', 'No-Show')) AS arrivals_today,
                    COUNT(*) FILTER (WHERE check_out_date = :bd AND booking_status IN ('Checked In', 'Checked Out')) AS departures_today,
                    COUNT(*) FILTER (WHERE booking_status IN ('Confirmed', 'Pending', 'Awaiting payment') AND check_in_date <= :bd) AS pending_checkins,
                    COUNT(*) FILTER (WHERE booking_status = 'Checked In') AS in_house_count,
                    COALESCE(SUM(nightly_rate) FILTER (WHERE booking_status = 'Checked In'), 0) AS in_house_daily_rev
                FROM res.reservations
                WHERE organization_id = :org AND property_id = :pid
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "bd": bdate},
        )
    ).mappings().first()

    # 3. Live Period Reservation KPIs (range-scoped, falling back to all-time if check_in is future-booked)
    res_stats = (
        await session.execute(
            text(
                """
                SELECT
                    COUNT(*) AS total_res,
                    COUNT(*) FILTER (WHERE booking_status NOT IN ('Cancelled', 'No-Show')) AS active_res,
                    COUNT(*) FILTER (WHERE booking_status = 'Cancelled') AS cancelled_res,
                    COUNT(*) FILTER (WHERE booking_status NOT IN ('Cancelled', 'No-Show') AND LOWER(channel) LIKE '%direct%') AS direct_res,
                    COALESCE(AVG(nights) FILTER (WHERE booking_status NOT IN ('Cancelled', 'No-Show')), 0) AS avg_los,
                    COALESCE(AVG(nightly_rate) FILTER (WHERE booking_status NOT IN ('Cancelled', 'No-Show')), 0) AS adr,
                    COALESCE(SUM(COALESCE(NULLIF(total_amount, 0), nightly_rate * nights + tax_amount)) FILTER (WHERE booking_status NOT IN ('Cancelled', 'No-Show')), 0) AS gross_rev
                FROM res.reservations
                WHERE organization_id = :org AND property_id = :pid
                  AND (check_in_date >= :sd OR DATE(created_at) >= :sd)
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "sd": start_date},
        )
    ).mappings().first()

    # 4. Today's Posted Folio Charges (or In-House nightly revenue if no charges posted yet today)
    today_folio_rev = float(
        (
            await session.execute(
                text(
                    """
                    SELECT COALESCE(SUM(fi.amount), 0)
                    FROM bil.folio_items fi
                    JOIN bil.folios f ON f.id = fi.folio_id
                    WHERE fi.organization_id = :org AND f.property_id = :pid
                      AND fi.is_voided = FALSE AND fi.is_credit = FALSE AND fi.amount > 0
                      AND fi.charge_date = :bd
                    """
                ),
                {"org": ctx.organization_id, "pid": prop_id, "bd": bdate},
            )
        ).scalar()
        or 0
    )
    in_house_daily_rev = float(ops_stats["in_house_daily_rev"] or 0) if ops_stats else 0.0
    today_revenue = round(max(today_folio_rev, in_house_daily_rev), 2)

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

    # 5. Live Revenue by Room Type
    rt_rows = (
        await session.execute(
            text(
                """
                SELECT room_type,
                       COUNT(*) AS bookings,
                       COALESCE(SUM(COALESCE(NULLIF(total_amount, 0), nightly_rate * nights + tax_amount)), 0) AS revenue
                FROM res.reservations
                WHERE organization_id = :org AND property_id = :pid
                  AND booking_status NOT IN ('Cancelled', 'No-Show')
                  AND (check_in_date >= :sd OR DATE(created_at) >= :sd)
                GROUP BY room_type
                ORDER BY revenue DESC
                LIMIT 8
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "sd": start_date},
        )
    ).mappings().all()

    # 6. Live Revenue by Booking Channel
    ch_rows = (
        await session.execute(
            text(
                """
                SELECT channel,
                       COUNT(*) AS bookings,
                       COALESCE(SUM(COALESCE(NULLIF(total_amount, 0), nightly_rate * nights + tax_amount)), 0) AS revenue
                FROM res.reservations
                WHERE organization_id = :org AND property_id = :pid
                  AND booking_status NOT IN ('Cancelled', 'No-Show')
                  AND (check_in_date >= :sd OR DATE(created_at) >= :sd)
                GROUP BY channel
                ORDER BY revenue DESC
                LIMIT 8
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "sd": start_date},
        )
    ).mappings().all()

    # 7. Live 7-Bucket Revenue Trend (computed from real reservations + folio charges!)
    trend_days = 7 if range_key == "7d" else (30 if range_key == "30d" else 90)
    bucket_count = 7
    bucket_span = max(1, trend_days // bucket_count)
    trend_start = bdate - timedelta(days=bucket_span * bucket_count - 1)
    daily_rows = (
        await session.execute(
            text(
                """
                SELECT check_in_date AS dt,
                       COUNT(*) AS bookings,
                       COALESCE(SUM(COALESCE(NULLIF(total_amount, 0), nightly_rate * nights + tax_amount)), 0) AS rev
                FROM res.reservations
                WHERE organization_id = :org AND property_id = :pid
                  AND booking_status NOT IN ('Cancelled', 'No-Show')
                  AND check_in_date >= :ts AND check_in_date <= :te
                GROUP BY check_in_date
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "ts": trend_start, "te": bdate + timedelta(days=6)},
        )
    ).mappings().all()
    rev_by_day: dict[date, tuple[float, int]] = {
        r["dt"]: (float(r["rev"] or 0), int(r["bookings"] or 0)) for r in daily_rows if r["dt"]
    }
    daily_trend = []
    for i in range(bucket_count):
        b_start = trend_start + timedelta(days=i * bucket_span)
        b_end = b_start + timedelta(days=bucket_span - 1)
        b_rev = 0.0
        b_bk = 0
        d_cur = b_start
        while d_cur <= b_end:
            rv, bk = rev_by_day.get(d_cur, (0.0, 0))
            b_rev += rv
            b_bk += bk
            d_cur += timedelta(days=1)
        daily_trend.append(
            {
                "label": b_start.strftime("%a %d") if bucket_span == 1 else b_start.strftime("%b %d"),
                "date": b_start.isoformat(),
                "revenue": round(b_rev, 2),
                "bookings": b_bk,
                "isCurrent": b_start <= bdate <= b_end,
            }
        )

    occ_pct = round((occupied_rooms / total_rooms) * 100, 1) if total_rooms > 0 else 0.0
    adr = round(float(res_stats["adr"] or 0), 2) if res_stats else 0.0
    revpar = round(adr * (occ_pct / 100.0), 2)
    gross_rev = round(float(res_stats["gross_rev"] or 0), 2) if res_stats else 0.0
    total_res = int(res_stats["total_res"] or 0) if res_stats else 0
    active_res = int(res_stats["active_res"] or 0) if res_stats else 0
    cancelled_res = int(res_stats["cancelled_res"] or 0) if res_stats else 0
    direct_res = int(res_stats["direct_res"] or 0) if res_stats else 0
    direct_pct = round((direct_res / active_res) * 100, 1) if active_res > 0 else 0.0
    cancel_pct = round((cancelled_res / total_res) * 100, 1) if total_res > 0 else 0.0
    avg_los = round(float(res_stats["avg_los"] or 0), 1) if res_stats else 0.0

    rt_total = sum(float(r["revenue"] or 0) for r in rt_rows)
    room_type_breakdown = [
        {
            "name": r["room_type"],
            "bookings": int(r["bookings"] or 0),
            "revenue": round(float(r["revenue"] or 0), 2),
            "sharePct": round((float(r["revenue"] or 0) / rt_total) * 100, 1) if rt_total > 0 else 0.0,
        }
        for r in rt_rows
    ]

    ch_total = sum(float(r["revenue"] or 0) for r in ch_rows)
    channel_breakdown = [
        {
            "name": r["channel"],
            "bookings": int(r["bookings"] or 0),
            "revenue": round(float(r["revenue"] or 0), 2),
            "sharePct": round((float(r["revenue"] or 0) / ch_total) * 100, 1) if ch_total > 0 else 0.0,
            "isDirect": "direct" in (r["channel"] or "").lower(),
        }
        for r in ch_rows
    ]

    # 8. Live OTA Commission Savings Counter (YTD & Selected Period Direct Revenue × Property OTA Rate)
    ytd_start = date(bdate.year, 1, 1)
    ota_pct = float(prop.get("ota_commission_pct") if prop.get("ota_commission_pct") is not None else 18.0)
    direct_clause = (
        "LOWER(COALESCE(channel, 'direct')) NOT LIKE '%booking.com%' "
        "AND LOWER(COALESCE(channel, 'direct')) NOT LIKE '%airbnb%' "
        "AND LOWER(COALESCE(channel, 'direct')) NOT LIKE '%expedia%' "
        "AND LOWER(COALESCE(channel, 'direct')) NOT LIKE '%agoda%' "
        "AND LOWER(COALESCE(channel, 'direct')) NOT LIKE '%vrbo%' "
        "AND LOWER(COALESCE(channel, 'direct')) NOT LIKE '%trip.com%' "
        "AND LOWER(COALESCE(channel, 'direct')) NOT LIKE '%hotels.com%' "
        "AND LOWER(COALESCE(channel, 'direct')) NOT LIKE '%ota%'"
    )
    savings_row = (
        await session.execute(
            text(
                f"""
                SELECT
                    COUNT(*) FILTER (WHERE (check_in_date >= :ytd OR DATE(created_at) >= :ytd) AND ({direct_clause})) AS ytd_direct_bookings,
                    COALESCE(SUM(COALESCE(NULLIF(total_amount, 0), nightly_rate * nights + tax_amount))
                        FILTER (WHERE (check_in_date >= :ytd OR DATE(created_at) >= :ytd) AND ({direct_clause})), 0) AS ytd_direct_rev,
                    COALESCE(SUM(COALESCE(NULLIF(total_amount, 0), nightly_rate * nights + tax_amount))
                        FILTER (WHERE (check_in_date >= :ytd OR DATE(created_at) >= :ytd) AND NOT ({direct_clause})), 0) AS ytd_ota_rev,
                    COUNT(*) FILTER (WHERE (check_in_date >= :sd OR DATE(created_at) >= :sd) AND ({direct_clause})) AS period_direct_bookings,
                    COALESCE(SUM(COALESCE(NULLIF(total_amount, 0), nightly_rate * nights + tax_amount))
                        FILTER (WHERE (check_in_date >= :sd OR DATE(created_at) >= :sd) AND ({direct_clause})), 0) AS period_direct_rev
                FROM res.reservations
                WHERE organization_id = :org AND property_id = :pid
                  AND booking_status NOT IN ('Cancelled', 'No-Show')
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "ytd": ytd_start, "sd": start_date},
        )
    ).mappings().first()

    ytd_direct_bookings = int(savings_row["ytd_direct_bookings"] or 0) if savings_row else 0
    ytd_direct_rev = round(float(savings_row["ytd_direct_rev"] or 0), 2) if savings_row else 0.0
    ytd_ota_rev = round(float(savings_row["ytd_ota_rev"] or 0), 2) if savings_row else 0.0
    period_direct_bookings = int(savings_row["period_direct_bookings"] or 0) if savings_row else 0
    period_direct_rev = round(float(savings_row["period_direct_rev"] or 0), 2) if savings_row else 0.0
    ytd_commission_saved = round(ytd_direct_rev * (ota_pct / 100.0), 2)
    period_commission_saved = round(period_direct_rev * (ota_pct / 100.0), 2)
    ytd_ota_commission_paid = round(ytd_ota_rev * (ota_pct / 100.0), 2)
    ytd_total_rev = ytd_direct_rev + ytd_ota_rev
    ytd_direct_share_pct = round((ytd_direct_rev / ytd_total_rev) * 100.0, 1) if ytd_total_rev > 0 else 0.0

    range_lbl = {"7d": "7-Day", "30d": "30-Day", "90d": "90-Day", "ytd": "Year-to-Date"}[range_key]
    payload = {
        "organization_id": ctx.organization_id,
        "property_id": prop_id,
        "propertyName": prop["name"],
        "businessDate": bdate.isoformat(),
        "currencyCode": curr,
        "range": range_key,
        "periodSubtitle": f"{prop['name']} · Live {range_lbl} PostgreSQL Ledger ({start_date.isoformat()} – {bdate.isoformat()})",
        "occupancyLabel": f"{range_lbl} Occupancy",
        "occupancyValue": f"{occ_pct:.1f}%",
        "occupancyPct": occ_pct,
        "occupancyDelta": f"{occupied_rooms}/{total_rooms} rooms",
        "revenueValue": f"{curr} {gross_rev:,.2f}",
        "totalRevenue": gross_rev,
        "todayRevenue": today_revenue,
        "revenueDelta": f"{active_res} active bookings",
        "adr": adr,
        "revpar": revpar,
        "adrRevpar": f"{curr} {adr:,.2f} / {curr} {revpar:,.2f}",
        "adrDelta": "Live ADR / RevPAR",
        "alosValue": f"{avg_los:.1f} nights",
        "cancelLabel": f"{cancel_pct:.1f}% cancel",
        "directSharePct": direct_pct,
        "liveReservationsCount": active_res,
        "liveOpenFoliosCount": open_folios,
        "rooms": {
            "total": total_rooms,
            "occupied": occupied_rooms,
            "available": available_rooms,
            "ooo": ooo_rooms,
            "inspected": inspected_rooms,
            "clean": clean_rooms,
            "cleaning": cleaning_rooms,
            "dirty": dirty_rooms,
            "availableClean": avail_clean,
            "availableDirty": avail_dirty,
        },
        "operations": {
            "arrivalsToday": int(ops_stats["arrivals_today"] or 0) if ops_stats else 0,
            "departuresToday": int(ops_stats["departures_today"] or 0) if ops_stats else 0,
            "pendingCheckIns": int(ops_stats["pending_checkins"] or 0) if ops_stats else 0,
            "inHouseCount": int(ops_stats["in_house_count"] or 0) if ops_stats else 0,
        },
        "roomTypes": room_type_breakdown,
        "channels": channel_breakdown,
        "dailyTrend": daily_trend,
        "otaSavings": {
            "year": bdate.year,
            "otaCommissionPct": ota_pct,
            "ytdDirectBookings": ytd_direct_bookings,
            "ytdDirectRevenue": ytd_direct_rev,
            "ytdCommissionSaved": ytd_commission_saved,
            "ytdOtaRevenue": ytd_ota_rev,
            "ytdOtaCommissionPaidEst": ytd_ota_commission_paid,
            "ytdDirectSharePct": ytd_direct_share_pct,
            "periodDirectBookings": period_direct_bookings,
            "periodDirectRevenue": period_direct_rev,
            "periodCommissionSaved": period_commission_saved,
            "propertySlug": prop["slug"],
        },
        "computedAt": datetime.now(timezone.utc).isoformat(),
    }
    await cache_set_json(cache_key, payload, ttl_seconds=15)
    response.headers["X-Cache"] = "MISS"
    return payload


def _csv_response(filename: str, headers: list[str], rows: list[list]) -> Response:
    from vorvik_shared.security import sanitize_csv_cell

    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow([sanitize_csv_cell(h) for h in headers])
    writer.writerows([[sanitize_csv_cell(cell) for cell in row] for row in rows])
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
    await require_feature(session, ctx.organization_id, "night_audit")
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
    await require_feature(session, ctx.organization_id, "night_audit")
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
    await require_feature(session, ctx.organization_id, "night_audit")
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
    await require_feature(session, ctx.organization_id, "night_audit")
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


async def _query_guest_register(
    session: AsyncSession, org_id: str, prop_id: str, target_date: date
) -> list[dict]:
    rows = (
        await session.execute(
            text(
                """
                SELECT code, room_number, guest_name, guests_label,
                       COALESCE(guest_id_type, '') AS guest_id_type,
                       COALESCE(guest_id_number, '') AS guest_id_number,
                       COALESCE(guest_nationality, '') AS guest_nationality,
                       COALESCE(guest_address, '') AS guest_address,
                       COALESCE(vehicle_plate, '') AS vehicle_plate,
                       check_in_date, check_out_date, booking_status,
                       COALESCE(phone, '') AS phone, COALESCE(email, '') AS email
                FROM res.reservations
                WHERE organization_id = :org AND property_id = :pid
                  AND booking_status IN ('Checked In', 'Confirmed', 'Checked Out')
                  AND check_in_date <= :dt AND check_out_date >= :dt
                ORDER BY room_number ASC, check_in_date ASC
                """
            ),
            {"org": org_id, "pid": prop_id, "dt": target_date},
        )
    ).mappings().all()
    return [
        {
            "reservationCode": r["code"],
            "roomNumber": r["room_number"],
            "guestName": r["guest_name"],
            "guestsLabel": r["guests_label"] or "1 Adult",
            "idType": r["guest_id_type"] or "",
            "idNumber": r["guest_id_number"] or "",
            "nationality": r["guest_nationality"] or "",
            "address": r["guest_address"] or "",
            "vehiclePlate": r["vehicle_plate"] or "",
            "checkInDate": r["check_in_date"].isoformat() if r["check_in_date"] else "",
            "checkOutDate": r["check_out_date"].isoformat() if r["check_out_date"] else "",
            "status": r["booking_status"],
            "phone": r["phone"] or "",
            "email": r["email"] or "",
        }
        for r in rows
    ]


@app.get("/api/v1/analytics/guest-register")
async def get_legal_guest_register(
    register_date: str | None = Query(default=None, alias="date"),
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("reservations:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """Daily Tourist Police / SLTDA legal guest registration log (JSON for printable view)."""
    prop = await _resolve_property(session, ctx, property_id)
    target = date.fromisoformat(register_date) if register_date else (prop["business_date"] or date.today())
    entries = await _query_guest_register(session, ctx.organization_id, str(prop["id"]), target)
    return {
        "propertyName": prop["name"],
        "propertySlug": prop["slug"],
        "date": target.isoformat(),
        "totalGuests": len(entries),
        "missingIdCount": sum(1 for e in entries if not e["idNumber"]),
        "entries": entries,
    }


@app.get("/api/v1/exports/guest-register.csv")
async def export_legal_guest_register_csv(
    register_date: str | None = Query(default=None, alias="date"),
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("reservations:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """1-Click Tourist Police / SLTDA daily legal guest register CSV."""
    prop = await _resolve_property(session, ctx, property_id)
    target = date.fromisoformat(register_date) if register_date else (prop["business_date"] or date.today())
    entries = await _query_guest_register(session, ctx.organization_id, str(prop["id"]), target)
    return _csv_response(
        f"{prop['slug']}-legal-guest-register-{target.isoformat()}.csv",
        [
            "Room",
            "Reservation",
            "Guest Name",
            "Guests",
            "ID Type",
            "Passport / NIC #",
            "Nationality",
            "Address",
            "Vehicle Plate",
            "Check-In",
            "Check-Out",
            "Status",
            "Phone",
            "Email",
        ],
        [
            [
                e["roomNumber"],
                e["reservationCode"],
                e["guestName"],
                e["guestsLabel"],
                e["idType"],
                e["idNumber"],
                e["nationality"],
                e["address"],
                e["vehiclePlate"],
                e["checkInDate"],
                e["checkOutDate"],
                e["status"],
                e["phone"],
                e["email"],
            ]
            for e in entries
        ],
    )


@app.get("/api/v1/analytics/watchdog")
async def owner_leakage_watchdog(
    days: int = Query(default=30, ge=1, le=180),
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("audit:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """Owner Anti-Theft & Cash Leakage Watchdog (real SQL anomalies across shifts, voids, overrides, balances)."""
    prop = await _resolve_property(session, ctx, property_id)
    await require_feature(session, ctx.organization_id, "owner_watchdog")
    prop_id = str(prop["id"])
    curr = prop["currency_code"] or "USD"
    since_dt = datetime.now(timezone.utc) - timedelta(days=days)

    alerts: list[dict] = []

    # 1. Cash Drawer Variances
    try:
        shift_rows = (
            await session.execute(
                text(
                    """
                    SELECT code, staff_name, expected_cash, actual_cash, variance, closed_at
                    FROM ops.cash_shifts
                    WHERE organization_id = :org AND property_id = :pid
                      AND status = 'Closed' AND ABS(COALESCE(variance, 0)) > 0.01
                      AND closed_at >= :since
                    ORDER BY closed_at DESC
                    LIMIT 15
                    """
                ),
                {"org": ctx.organization_id, "pid": prop_id, "since": since_dt},
            )
        ).mappings().all()
        for r in shift_rows:
            var = float(r["variance"] or 0)
            alerts.append(
                {
                    "type": "cash_variance",
                    "severity": "high" if var < 0 else "medium",
                    "title": f"Cash Drawer Variance ({curr} {var:+,.2f})",
                    "detail": f"Shift {r['code']} by {r['staff_name']} — expected {curr} {float(r['expected_cash'] or 0):,.2f}, counted {curr} {float(r['actual_cash'] or 0):,.2f}.",
                    "actor": r["staff_name"],
                    "amount": abs(var),
                    "timestamp": r["closed_at"].isoformat() if r["closed_at"] else "",
                }
            )
    except Exception:
        await session.rollback()
        await set_tenant_rls_context(session, ctx.organization_id)

    # 2. Voided Folio Charges
    try:
        void_rows = (
            await session.execute(
                text(
                    """
                    SELECT f.code AS folio_code, f.guest_name, fi.label, fi.amount,
                           COALESCE(fi.void_reason, '') AS void_reason,
                           COALESCE(NULLIF(fi.posted_by, ''), 'Staff') AS actor,
                           fi.created_at AS ts
                    FROM bil.folio_items fi
                    JOIN bil.folios f ON f.id = fi.folio_id
                    WHERE fi.organization_id = :org AND f.property_id = :pid
                      AND fi.is_voided = TRUE AND fi.created_at >= :since
                    ORDER BY fi.created_at DESC
                    LIMIT 15
                    """
                ),
                {"org": ctx.organization_id, "pid": prop_id, "since": since_dt},
            )
        ).mappings().all()
        for r in void_rows:
            amt = abs(float(r["amount"] or 0))
            alerts.append(
                {
                    "type": "voided_charge",
                    "severity": "medium",
                    "title": f"Voided Charge ({curr} {amt:,.2f})",
                    "detail": f"{r['folio_code']} ({r['guest_name']}): '{r['label']}' voided. Reason: {r['void_reason'] or 'No reason noted'}",
                    "actor": str(r["actor"]),
                    "amount": amt,
                    "timestamp": r["ts"].isoformat() if r["ts"] else "",
                }
            )
    except Exception:
        await session.rollback()
        await set_tenant_rls_context(session, ctx.organization_id)

    # 3. Dirty-Room Check-In Overrides
    try:
        ovr_rows = (
            await session.execute(
                text(
                    """
                    SELECT actor_email, action, entity_ref, metadata, created_at
                    FROM iam.audit_logs
                    WHERE organization_id = :org
                      AND (property_id = :pid OR property_id IS NULL)
                      AND action IN ('frontdesk.dirty_checkin_override', 'frontdesk.dnr_override', 'frontdesk.dirty_override')
                      AND created_at >= :since
                    ORDER BY created_at DESC
                    LIMIT 10
                    """
                ),
                {"org": ctx.organization_id, "pid": prop_id, "since": since_dt},
            )
        ).mappings().all()
        for r in ovr_rows:
            meta = r["metadata"] or {}
            reason = (meta.get("reason") or meta.get("dnrReason") or "") if isinstance(meta, dict) else ""
            is_dnr = r["action"] == "frontdesk.dnr_override"
            alerts.append(
                {
                    "type": "dnr_override" if is_dnr else "dirty_override",
                    "severity": "high" if is_dnr else "medium",
                    "title": f"{'Do-Not-Rent Override' if is_dnr else 'Dirty-Room Check-In Override'} ({r['entity_ref']})",
                    "detail": (f"Guest check-in override on {r['entity_ref']}. " + (f"Note: {reason}" if reason else "")).strip(),
                    "actor": r["actor_email"] or "Staff",
                    "amount": 0.0,
                    "timestamp": r["created_at"].isoformat() if r["created_at"] else "",
                }
            )
    except Exception:
        await session.rollback()
        await set_tenant_rls_context(session, ctx.organization_id)

    # 4. Checked-Out Guests With Unsettled Balance
    try:
        unpaid_rows = (
            await session.execute(
                text(
                    """
                    SELECT f.code AS folio_code, f.guest_name, r.code AS res_code, r.room_number,
                           f.balance_amount AS balance, r.checked_out_at
                    FROM bil.folios f
                    JOIN res.reservations r ON r.code = f.reservation_id AND r.organization_id = f.organization_id
                    WHERE f.organization_id = :org AND f.property_id = :pid
                      AND r.booking_status = 'Checked Out'
                      AND f.balance_amount > 0.01
                    ORDER BY f.balance_amount DESC
                    LIMIT 10
                    """
                ),
                {"org": ctx.organization_id, "pid": prop_id},
            )
        ).mappings().all()
        for r in unpaid_rows:
            bal = float(r["balance"] or 0)
            alerts.append(
                {
                    "type": "unpaid_checkout",
                    "severity": "high",
                    "title": f"Checked Out With Unpaid Balance ({curr} {bal:,.2f})",
                    "detail": f"{r['res_code']} · {r['room_number']} ({r['guest_name']}) checked out with {curr} {bal:,.2f} open on {r['folio_code']}.",
                    "actor": "Front Desk",
                    "amount": bal,
                    "timestamp": r["checked_out_at"].isoformat() if r["checked_out_at"] else "",
                }
            )
    except Exception:
        await session.rollback()
        await set_tenant_rls_context(session, ctx.organization_id)

    # 5. Zero-Rate or Heavy-Discount Active Stays (>30% off room type base rate)
    try:
        disc_rows = (
            await session.execute(
                text(
                    """
                    SELECT r.code, r.room_number, r.guest_name, r.nightly_rate, rt.base_rate, r.created_at
                    FROM res.reservations r
                    LEFT JOIN prop.room_types rt ON rt.id = r.room_type_id
                    WHERE r.organization_id = :org AND r.property_id = :pid
                      AND r.booking_status IN ('Confirmed', 'Checked In')
                      AND (r.nightly_rate <= 0 OR (rt.base_rate IS NOT NULL AND rt.base_rate > 0 AND r.nightly_rate < rt.base_rate * 0.70))
                    ORDER BY r.created_at DESC
                    LIMIT 10
                    """
                ),
                {"org": ctx.organization_id, "pid": prop_id},
            )
        ).mappings().all()
        for r in disc_rows:
            nr = float(r["nightly_rate"] or 0)
            br = float(r["base_rate"] or 0)
            alerts.append(
                {
                    "type": "heavy_discount",
                    "severity": "high" if nr <= 0 else "medium",
                    "title": f"{'Complimentary / Zero-Rate Stay' if nr <= 0 else 'Heavy Rate Discount'} ({r['code']})",
                    "detail": f"{r['room_number']} ({r['guest_name']}): booked at {curr} {nr:,.2f}/nt" + (f" vs base {curr} {br:,.2f}/nt." if br > 0 else "."),
                    "actor": "Reservations",
                    "amount": max(0.0, br - nr),
                    "timestamp": r["created_at"].isoformat() if r["created_at"] else "",
                }
            )
    except Exception:
        await session.rollback()
        await set_tenant_rls_context(session, ctx.organization_id)

    high_count = sum(1 for a in alerts if a["severity"] == "high")
    total_at_risk = round(sum(float(a.get("amount") or 0) for a in alerts), 2)
    status_level = "alert" if high_count > 0 else ("attention" if len(alerts) > 0 else "clear")
    return {
        "propertyName": prop["name"],
        "currencyCode": curr,
        "days": days,
        "status": status_level,
        "totalAlerts": len(alerts),
        "highSeverityCount": high_count,
        "totalAtRisk": total_at_risk,
        "alerts": alerts[:25],
    }


@app.get("/api/v1/analytics/rescue-opportunities")
async def empty_room_rescue_opportunities(
    days: int = Query(default=14, ge=3, le=30),
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("analytics:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """Scan upcoming dates for low-occupancy gaps and generate 1-click Rescue Deal suggestions."""
    prop = await _resolve_property(session, ctx, property_id)
    await require_feature(session, ctx.organization_id, "rate_plans_promos")
    prop_id = str(prop["id"])
    curr = prop["currency_code"] or "USD"
    bdate = prop["business_date"] or date.today()
    start_d = bdate + timedelta(days=1)
    end_d = bdate + timedelta(days=days)

    rm_info = (
        await session.execute(
            text(
                """
                SELECT COUNT(*) AS total_rooms,
                       COALESCE(AVG(COALESCE(r.base_rate_override, rt.base_rate, 100)), 100) AS avg_rate
                FROM prop.rooms r
                LEFT JOIN prop.room_types rt ON rt.id = r.room_type_id
                WHERE r.organization_id = :org AND r.property_id = :pid
                  AND r.is_active = TRUE AND r.occupancy != 'Out of Order'
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().first()

    total_rooms = int(rm_info["total_rooms"] or 0) if rm_info else 0
    avg_rate = round(float(rm_info["avg_rate"] or 100.0), 2) if rm_info else 100.0
    if total_rooms == 0:
        return {
            "propertyName": prop["name"],
            "propertySlug": prop["slug"],
            "currencyCode": curr,
            "totalSellableRooms": 0,
            "avgNightlyRate": avg_rate,
            "opportunities": [],
        }

    booked_rows = (
        await session.execute(
            text(
                """
                SELECT check_in_date, check_out_date, room_number
                FROM res.reservations
                WHERE organization_id = :org AND property_id = :pid
                  AND booking_status NOT IN ('Cancelled', 'No-Show')
                  AND check_in_date < :ed AND check_out_date > :sd
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "sd": start_d, "ed": end_d + timedelta(days=1)},
        )
    ).mappings().all()

    block_rows = (
        await session.execute(
            text(
                """
                SELECT start_date, end_date, room_number
                FROM prop.room_blocks
                WHERE organization_id = :org AND property_id = :pid
                  AND is_active = TRUE
                  AND start_date < :ed AND end_date > :sd
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "sd": start_d, "ed": end_d + timedelta(days=1)},
        )
    ).mappings().all()

    day_stats: list[dict] = []
    cur = start_d
    while cur <= end_d:
        used_rooms = set()
        for b in booked_rows:
            if b["check_in_date"] <= cur < b["check_out_date"]:
                used_rooms.add(b["room_number"])
        for blk in block_rows:
            if blk["start_date"] <= cur < blk["end_date"]:
                used_rooms.add(blk["room_number"])
        occ = round((len(used_rooms) / total_rooms) * 100.0, 1)
        empty = max(0, total_rooms - len(used_rooms))
        day_stats.append({"date": cur, "occPct": occ, "emptyRooms": empty})
        cur += timedelta(days=1)

    # Group consecutive weak nights (<40% occupancy) into max 3 actionable rescue windows
    opportunities: list[dict] = []
    run: list[dict] = []
    for ds in day_stats + [{"date": None, "occPct": 100.0, "emptyRooms": 0}]:
        if ds["date"] is not None and ds["occPct"] < 40.0 and ds["emptyRooms"] > 0:
            run.append(ds)
        else:
            if run:
                # Take up to 4 nights per rescue offer
                chunk = run[:4]
                s_dt = chunk[0]["date"]
                e_dt = chunk[-1]["date"]
                avg_occ = round(sum(x["occPct"] for x in chunk) / len(chunk), 1)
                empty_rn = sum(x["emptyRooms"] for x in chunk)
                lost_rev = round(empty_rn * avg_rate, 2)
                disc = 20 if avg_occ < 20 else 15
                code = f"RESCUE{s_dt.strftime('%d%b').upper()}{disc}"
                opportunities.append(
                    {
                        "startDate": s_dt.isoformat(),
                        "endDate": e_dt.isoformat(),
                        "nights": len(chunk),
                        "avgOccupancyPct": avg_occ,
                        "emptyRoomNights": empty_rn,
                        "estimatedLostRevenue": lost_rev,
                        "suggestedDiscountPct": disc,
                        "suggestedPromoCode": code,
                    }
                )
            run = []

    opportunities.sort(key=lambda o: o["estimatedLostRevenue"], reverse=True)
    return {
        "propertyName": prop["name"],
        "propertySlug": prop["slug"],
        "currencyCode": curr,
        "totalSellableRooms": total_rooms,
        "avgNightlyRate": avg_rate,
        "opportunities": opportunities[:3],
    }


@app.get("/api/v1/analytics/forecast")
async def occupancy_and_rate_forecast(
    days: int = Query(default=30, ge=7, le=60),
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("analytics:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """30-day forward occupancy forecast, projected revenue, and dynamic rate multiplier recommendations."""
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_property(session, ctx, property_id)
    prop_id = str(prop["id"])
    curr = prop["currency_code"] or "USD"
    start_d = prop["business_date"] or date.today()
    end_d = start_d + timedelta(days=days - 1)

    rm_info = (
        await session.execute(
            text(
                """
                SELECT COUNT(*) AS total_rooms,
                       COALESCE(AVG(COALESCE(r.base_rate_override, rt.base_rate, 120)), 120) AS avg_rate
                FROM prop.rooms r
                LEFT JOIN prop.room_types rt ON rt.id = r.room_type_id
                WHERE r.organization_id = :org AND r.property_id = :pid
                  AND r.is_active = TRUE AND r.occupancy != 'Out of Order'
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().first()
    total_rooms = int(rm_info["total_rooms"] or 0) if rm_info else 0
    avg_rate = round(float(rm_info["avg_rate"] or 120.0), 2) if rm_info else 120.0

    booked_rows = (
        await session.execute(
            text(
                """
                SELECT check_in_date, check_out_date, room_number, nightly_rate
                FROM res.reservations
                WHERE organization_id = :org AND property_id = :pid
                  AND booking_status NOT IN ('Cancelled', 'No-Show')
                  AND check_in_date <= :ed AND check_out_date > :sd
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "sd": start_d, "ed": end_d + timedelta(days=1)},
        )
    ).mappings().all()

    forecast = []
    tot_rev = 0.0
    occ_sum = 0.0
    high_demand_days = 0
    for offset in range(days):
        d = start_d + timedelta(days=offset)
        rooms_booked = set()
        day_rev = 0.0
        for b in booked_rows:
            if b["check_in_date"] <= d < b["check_out_date"]:
                rooms_booked.add(b["room_number"])
                day_rev += float(b["nightly_rate"] or avg_rate)
        booked_cnt = len(rooms_booked)
        occ_pct = round((booked_cnt / total_rooms) * 100.0, 1) if total_rooms else 0.0
        is_wknd = d.weekday() in (4, 5)
        if occ_pct >= 75.0:
            action = "+15% Rate Boost"
            suggested_rate = round(avg_rate * 1.15, 2)
            high_demand_days += 1
        elif occ_pct >= 50.0 or is_wknd:
            action = "+5% Weekend/Demand"
            suggested_rate = round(avg_rate * 1.05, 2)
        elif offset <= 7 and occ_pct < 25.0:
            action = "-10% Last-Min Promo"
            suggested_rate = round(avg_rate * 0.90, 2)
        else:
            action = "Hold Base Rate"
            suggested_rate = avg_rate
        tot_rev += day_rev
        occ_sum += occ_pct
        forecast.append(
            {
                "date": d.isoformat(),
                "weekday": d.strftime("%a"),
                "bookedRooms": booked_cnt,
                "totalRooms": total_rooms,
                "occupancyPct": occ_pct,
                "confirmedRevenue": round(day_rev, 2),
                "recommendedAction": action,
                "suggestedRate": suggested_rate,
            }
        )

    avg_occ = round(occ_sum / max(1, len(forecast)), 1)
    return {
        "propertyName": prop["name"],
        "currencyCode": curr,
        "days": days,
        "totalSellableRooms": total_rooms,
        "avgBaseRate": avg_rate,
        "avgForecastOccupancyPct": avg_occ,
        "confirmedProjectedRevenue": round(tot_rev, 2),
        "highDemandDays": high_demand_days,
        "forecast": forecast,
    }
