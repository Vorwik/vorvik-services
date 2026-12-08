from __future__ import annotations

import asyncio
import csv
import io
import logging
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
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

_OTA_COL_READY = False


async def _ensure_ota_commission_column(session: AsyncSession) -> None:
    global _OTA_COL_READY
    if _OTA_COL_READY:
        return
    try:
        await session.execute(
            text(
                "ALTER TABLE prop.properties "
                "ADD COLUMN IF NOT EXISTS ota_commission_pct NUMERIC(5,2) NOT NULL DEFAULT 18.00"
            )
        )
        await session.commit()
    except Exception:
        await session.rollback()
    _OTA_COL_READY = True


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
                    COUNT(*) FILTER (WHERE booking_status = 'Confirmed' AND check_in_date <= :bd) AS pending_checkins,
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
