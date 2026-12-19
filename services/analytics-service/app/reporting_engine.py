"""Centralized VORWIK PMS Reporting & BI Engine (Requirement 4.7).

Single source of truth for Owner Dashboard, Occupancy/ADR/RevPAR, Department & Item Sales,
Expenses, Booking Sources, Cancellations/No-Shows/Advances/Receivables, Staff/Shift Sales,
Voids/Discounts Audit, Reconciliation, and Drill-Downs.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.database import get_db_session, set_tenant_rls_context
from vorvik_shared.phase31_reports_schema import ensure_phase31_reports_schema
from vorvik_shared.reporting_domain import (
    D0,
    EXCLUDED_ROOM_OPERATIONAL_STATUSES,
    PENDING_PAYMENT_STATUSES,
    classify_ageing_bucket,
    compute_comparison,
    compute_room_kpis,
    normalize_booking_source,
    q2,
    resolve_report_date_range,
)
from vorvik_shared.security import TenantContext, require_permission

router = APIRouter(tags=["reports-bi"])

_ROOM_CATEGORIES = ("room", "stay", "accommodation", "early_checkin", "late_checkout", "extra_bed", "package")
_FNB_FOLIO_CATEGORIES = ("fnb", "restaurant", "bar", "room_service", "dining", "cafe", "minibar")
_OTHER_SERVICE_CATEGORIES = ("laundry", "transport", "spa", "transfer", "service", "tour", "excursion")
_CONFIRMED_STATUSES_SQL = "('Confirmed', 'Completed', 'Successful', 'Paid', 'PAID', 'PARTIALLY_PAID', 'SUCCESSFUL')"
_PENDING_STATUSES_SQL = "('Pending', 'Awaiting Confirmation', 'Submitted', 'Under Review', 'PENDING')"


async def resolve_report_property(
    session: AsyncSession,
    ctx: TenantContext,
    property_id: str | None = None,
) -> dict[str, Any]:
    await ensure_phase31_reports_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    cand = property_id or ctx.active_property_id
    if cand:
        ctx.assert_tenant_scope(ctx.organization_id, cand)
        row = (
            await session.execute(
                text(
                    """
                    SELECT id, slug, name, legal_name, currency_code, business_date,
                           COALESCE(timezone, 'Asia/Colombo') AS timezone,
                           COALESCE(rooms_count, 0) AS rooms_count
                    FROM prop.properties
                    WHERE organization_id = :org AND (CAST(id AS text) = :cand OR slug = :cand)
                    """
                ),
                {"org": str(ctx.organization_id), "cand": str(cand)},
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
                SELECT id, slug, name, legal_name, currency_code, business_date,
                       COALESCE(timezone, 'Asia/Colombo') AS timezone,
                       COALESCE(rooms_count, 0) AS rooms_count
                FROM prop.properties
                WHERE organization_id = :org
                ORDER BY created_at ASC, rooms_count DESC
                LIMIT 1
                """
            ),
            {"org": str(ctx.organization_id)},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="No properties configured for organization")
    ctx.assert_tenant_scope(ctx.organization_id, str(row["id"]))
    return dict(row)


def _date_range_or_422(
    *,
    preset: str,
    date_from: str | None,
    date_to: str | None,
    business_date: date,
) -> dict[str, Any]:
    try:
        return resolve_report_date_range(
            preset=preset,
            date_from=date_from,
            date_to=date_to,
            business_date=business_date,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


async def _fetch_department_revenue_breakdown(
    session: AsyncSession,
    *,
    org_id: str,
    prop_id: str,
    d_from: date,
    d_to: date,
    department_filter: str | None = None,
) -> dict[str, Any]:
    """
    Authoritative department revenue calculation (zero F&B-to-folio double counting):
    - Rooms, Other Services, Misc come from posted non-voided bil.folio_items (excluding F&B transfers).
    - Kitchen & Bar come from fnb.orders/fnb.order_items (excluding cancelled orders).
    """
    fi_rows = (
        await session.execute(
            text(
                """
                SELECT COALESCE(fi.service_date, fi.charge_date, DATE(fi.created_at)) AS svc_dt,
                       LOWER(COALESCE(fi.category, 'misc')) AS category,
                       LOWER(COALESCE(fi.source_module, '')) AS source_module,
                       COALESCE(fi.subtotal_amount, fi.amount) AS subtotal_amt,
                       COALESCE(fi.discount_amount, 0) AS disc_amt,
                       COALESCE(fi.tax_amount, 0) AS tax_amt,
                       fi.amount AS total_amt,
                       fi.is_credit
                FROM bil.folio_items fi
                JOIN bil.folios f ON f.id = fi.folio_id
                WHERE fi.organization_id = :org AND f.property_id = :pid
                  AND fi.is_voided = FALSE
                  AND COALESCE(fi.service_date, fi.charge_date, DATE(fi.created_at)) BETWEEN :df AND :dt
                """
            ),
            {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to},
        )
    ).mappings().all()

    dept = {
        "rooms": {"gross": D0, "discounts": D0, "refunds": D0, "net": D0, "tax": D0, "serviceCharge": D0, "txCount": 0},
        "kitchen": {"gross": D0, "discounts": D0, "refunds": D0, "net": D0, "tax": D0, "serviceCharge": D0, "txCount": 0},
        "bar": {"gross": D0, "discounts": D0, "refunds": D0, "net": D0, "tax": D0, "serviceCharge": D0, "txCount": 0},
        "otherServices": {"gross": D0, "discounts": D0, "refunds": D0, "net": D0, "tax": D0, "serviceCharge": D0, "txCount": 0},
        "misc": {"gross": D0, "discounts": D0, "refunds": D0, "net": D0, "tax": D0, "serviceCharge": D0, "txCount": 0},
    }
    fnb_folio_transfer_excluded = D0

    for r in fi_rows:
        cat = str(r["category"] or "misc").strip().lower()
        src_mod = str(r["source_module"] or "").strip().lower()
        amt = q2(r["total_amt"])
        sub = q2(r["subtotal_amt"])
        disc = q2(r["disc_amt"])
        tax = q2(r["tax_amt"])

        # Prevent F&B double-counting: folio charges synced from F&B orders are excluded here and measured in Kitchen/Bar
        if src_mod == "fnb" or cat in _FNB_FOLIO_CATEGORIES:
            if not r["is_credit"]:
                fnb_folio_transfer_excluded += amt
            continue

        if cat in _ROOM_CATEGORIES:
            bucket = dept["rooms"]
        elif cat in _OTHER_SERVICE_CATEGORIES:
            bucket = dept["otherServices"]
        else:
            bucket = dept["misc"]

        if r["is_credit"] or amt < D0:
            bucket["refunds"] += abs(amt)
            bucket["net"] -= abs(amt)
        else:
            bucket["gross"] += max(sub, amt)
            bucket["discounts"] += disc
            bucket["tax"] += tax
            bucket["net"] += amt
            bucket["txCount"] += 1

    # Authoritative Kitchen & Bar from fnb.orders + fnb.order_items
    oi_rows = (
        await session.execute(
            text(
                """
                SELECT oi.id, oi.order_id, oi.item_name, oi.quantity, oi.line_subtotal,
                       oi.tax_amount, oi.service_charge_amount, oi.line_total, oi.item_status,
                       o.discount_total, o.subtotal AS order_subtotal, o.tax_total, o.service_charge_total,
                       o.refunded_amount, o.order_status,
                       COALESCE(ps.ticket_prefix, 'KOT') AS ticket_prefix,
                       COALESCE(ps.station_type, 'kitchen') AS station_type,
                       COALESCE(c.name, 'General Menu') AS category_name
                FROM fnb.order_items oi
                JOIN fnb.orders o ON o.id = oi.order_id
                LEFT JOIN fnb.preparation_stations ps ON ps.id = oi.station_id
                LEFT JOIN fnb.menu_items mi ON mi.id = oi.menu_item_id
                LEFT JOIN fnb.categories c ON c.id = mi.category_id
                WHERE o.organization_id = :org AND o.property_id = :pid
                  AND o.order_status <> 'CANCELLED'
                  AND DATE(o.created_at) BETWEEN :df AND :dt
                """
            ),
            {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to},
        )
    ).mappings().all()

    fnb_order_gross_seen: dict[str, set[str]] = {"kitchen": set(), "bar": set()}
    for r in oi_rows:
        item_st = str(r["item_status"] or "").upper()
        is_bar = str(r["ticket_prefix"] or "").upper() == "BOT" or str(r["station_type"] or "").lower() in ("bar", "coffee")
        b_key = "bar" if is_bar else "kitchen"
        bucket = dept[b_key]
        line_tot = q2(r["line_total"])
        line_sub = q2(r["line_subtotal"])
        tax_a = q2(r["tax_amount"])
        svc_a = q2(r["service_charge_amount"])

        if item_st in ("VOIDED", "CANCELLED"):
            bucket["refunds"] += line_tot
            continue

        bucket["gross"] += max(line_sub, line_tot)
        bucket["tax"] += tax_a
        bucket["serviceCharge"] += svc_a
        bucket["net"] += line_tot
        fnb_order_gross_seen[b_key].add(str(r["order_id"]))

    # Include order-level discounts/refunds proportionally if present on F&B orders
    ord_disc_rows = (
        await session.execute(
            text(
                """
                SELECT o.id, COALESCE(o.discount_total, 0) AS discount_total, COALESCE(o.refunded_amount, 0) AS refunded_amount,
                       COALESCE((SELECT CASE WHEN ps.ticket_prefix = 'BOT' OR ps.station_type IN ('bar','coffee') THEN 'bar' ELSE 'kitchen' END
                                 FROM fnb.order_items oi2
                                 LEFT JOIN fnb.preparation_stations ps ON ps.id = oi2.station_id
                                 WHERE oi2.order_id = o.id LIMIT 1), 'kitchen') AS primary_dept
                FROM fnb.orders o
                WHERE o.organization_id = :org AND o.property_id = :pid
                  AND o.order_status <> 'CANCELLED'
                  AND DATE(o.created_at) BETWEEN :df AND :dt
                """
            ),
            {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to},
        )
    ).mappings().all()
    for r in ord_disc_rows:
        b_key = "bar" if r["primary_dept"] == "bar" else "kitchen"
        disc = q2(r["discount_total"])
        ref = q2(r["refunded_amount"])
        if disc > D0:
            dept[b_key]["discounts"] += disc
            dept[b_key]["net"] = max(D0, dept[b_key]["net"] - disc)
        if ref > D0:
            dept[b_key]["refunds"] += ref
            dept[b_key]["net"] = max(D0, dept[b_key]["net"] - ref)

    dept["kitchen"]["txCount"] = len(fnb_order_gross_seen["kitchen"])
    dept["bar"]["txCount"] = len(fnb_order_gross_seen["bar"])

    if department_filter:
        df_low = department_filter.strip().lower()
        key_map = {
            "rooms": "rooms",
            "kitchen": "kitchen",
            "bar": "bar",
            "other": "otherServices",
            "otherservices": "otherServices",
            "misc": "misc",
        }
        keep = key_map.get(df_low)
        if keep:
            for k in list(dept.keys()):
                if k != keep:
                    dept[k] = {"gross": D0, "discounts": D0, "refunds": D0, "net": D0, "tax": D0, "serviceCharge": D0, "txCount": 0}

    total_net = sum(v["net"] for v in dept.values())
    total_gross = sum(v["gross"] for v in dept.values())
    total_disc = sum(v["discounts"] for v in dept.values())
    total_ref = sum(v["refunds"] for v in dept.values())
    total_tax = sum(v["tax"] for v in dept.values())
    total_svc = sum(v["serviceCharge"] for v in dept.values())

    rows_list = []
    label_map = {
        "rooms": "Rooms & Accommodation",
        "kitchen": "Kitchen & Restaurant",
        "bar": "Bar & Beverage",
        "otherServices": "Other Guest Services",
        "misc": "Miscellaneous Income",
    }
    for k in ("rooms", "kitchen", "bar", "otherServices", "misc"):
        b = dept[k]
        tx_c = int(b["txCount"])
        avg_tx = float((b["net"] / Decimal(tx_c)).quantize(Decimal("0.01"))) if tx_c > 0 else 0.0
        rows_list.append(
            {
                "key": k,
                "department": label_map[k],
                "grossSales": float(q2(b["gross"])),
                "discounts": float(q2(b["discounts"])),
                "voidsAndRefunds": float(q2(b["refunds"])),
                "netSales": float(q2(b["net"])),
                "taxAmount": float(q2(b["tax"])),
                "serviceChargeAmount": float(q2(b["serviceCharge"])),
                "transactionCount": tx_c,
                "avgTransactionValue": avg_tx,
            }
        )

    return {
        "rows": rows_list,
        "totals": {
            "grossSales": float(q2(total_gross)),
            "discounts": float(q2(total_disc)),
            "voidsAndRefunds": float(q2(total_ref)),
            "netSales": float(q2(total_net)),
            "taxAmount": float(q2(total_tax)),
            "serviceChargeAmount": float(q2(total_svc)),
            "transactionCount": sum(int(b["txCount"]) for b in dept.values()),
        },
        "byKey": {k: float(q2(dept[k]["net"])) for k in dept},
        "fnbFolioTransferExcluded": float(q2(fnb_folio_transfer_excluded)),
    }


async def compute_occupancy_report(
    session: AsyncSession,
    org_id: str,
    prop: dict[str, Any],
    *,
    preset: str = "last_30d",
    date_from: str | None = None,
    date_to: str | None = None,
    room_type_id: str | None = None,
    room_category: str | None = None,
    include_house_use: bool = False,
) -> dict[str, Any]:
    bdate = prop["business_date"] or date.today()
    win = _date_range_or_422(preset=preset, date_from=date_from, date_to=date_to, business_date=bdate)
    d_from: date = win["dateFrom"]
    d_to: date = win["dateTo"]
    prop_id = str(prop["id"])
    curr = prop["currency_code"] or "USD"

    # Physical rooms (exclude non-bookable parent dormitory_hall shell if individual dormitory_bed units exist so inventory isn't double counted)
    room_clauses = ["organization_id = :org", "property_id = :pid", "is_active = TRUE"]
    room_params: dict[str, Any] = {"org": org_id, "pid": prop_id}
    if room_type_id:
        room_clauses.append("CAST(room_type_id AS text) = :rtid")
        room_params["rtid"] = room_type_id
    if room_category:
        room_clauses.append("LOWER(COALESCE(category, 'standard_room')) = :rcat")
        room_params["rcat"] = room_category.strip().lower()

    rooms = (
        await session.execute(
            text(
                f"""
                SELECT id, room_number, COALESCE(room_type, 'Standard') AS room_type,
                       CAST(room_type_id AS text) AS room_type_id,
                       COALESCE(category, 'standard_room') AS category,
                       COALESCE(operational_status, occupancy, 'Available') AS operational_status,
                       DATE(created_at) AS created_date
                FROM prop.rooms
                WHERE {' AND '.join(room_clauses)}
                ORDER BY room_number ASC
                """
            ),
            room_params,
        )
    ).mappings().all()

    # Blocks overlapping [d_from, d_to]
    blocks = (
        await session.execute(
            text(
                """
                SELECT room_number, block_type, start_date, end_date
                FROM prop.room_blocks
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                  AND start_date <= :dt AND end_date > :df
                """
            ),
            {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to},
        )
    ).mappings().all()

    # Reservations overlapping [d_from, d_to]
    res_rows = (
        await session.execute(
            text(
                """
                SELECT code, room_number, COALESCE(room_type, 'Standard') AS room_type,
                       CAST(room_type_id AS text) AS room_type_id,
                       check_in_date, check_out_date, nights, nightly_rate,
                       COALESCE(subtotal_amount, nightly_rate * GREATEST(nights, 1)) AS room_subtotal,
                       COALESCE(total_amount, 0) AS total_amount,
                       booking_status, COALESCE(stay_type, 'standard') AS stay_type,
                       channel
                FROM res.reservations
                WHERE organization_id = :org AND property_id = :pid
                  AND booking_status NOT IN ('Cancelled', 'No-Show')
                  AND check_in_date <= :dt AND check_out_date > :df
                """
            ),
            {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to},
        )
    ).mappings().all()

    # Authoritative posted room folio revenue grouped by service/business date where available
    fi_room_rows = (
        await session.execute(
            text(
                """
                SELECT COALESCE(fi.service_date, fi.charge_date, DATE(fi.created_at)) AS dt,
                       COALESCE(SUM(CASE WHEN fi.is_credit THEN -ABS(fi.amount) ELSE fi.amount END), 0) AS amt
                FROM bil.folio_items fi
                JOIN bil.folios f ON f.id = fi.folio_id
                WHERE fi.organization_id = :org AND f.property_id = :pid
                  AND fi.is_voided = FALSE
                  AND LOWER(COALESCE(fi.category, '')) IN ('room', 'stay', 'accommodation', 'early_checkin', 'late_checkout', 'extra_bed', 'package')
                  AND COALESCE(fi.service_date, fi.charge_date, DATE(fi.created_at)) BETWEEN :df AND :dt
                GROUP BY COALESCE(fi.service_date, fi.charge_date, DATE(fi.created_at))
                """
            ),
            {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to},
        )
    ).mappings().all()
    posted_rev_by_day: dict[date, Decimal] = {r["dt"]: q2(r["amt"]) for r in fi_room_rows if r["dt"]}

    room_numbers_in_scope = {r["room_number"] for r in rooms}
    daily_series: list[dict[str, Any]] = []
    monthly_acc: dict[str, dict[str, Any]] = {}
    rt_acc: dict[str, dict[str, Any]] = defaultdict(
        lambda: {"roomType": "Standard", "physicalNights": 0, "blockedNights": 0, "eligibleNights": 0, "soldNights": 0, "roomRevenue": D0}
    )

    cur_d = d_from
    tot_sold_nights = 0
    tot_eligible_nights = 0
    tot_blocked_nights = 0
    tot_room_rev = D0

    while cur_d <= d_to:
        # Respect room inventory existence over time when created_date is in the period, while keeping pre-seeded rooms active
        active_day_rooms = [rm for rm in rooms if (rm["created_date"] or d_from) <= cur_d or rm["created_date"] <= bdate]
        if not active_day_rooms and rooms:
            active_day_rooms = list(rooms)

        blocked_today: set[str] = set()
        ooo_today = 0
        for blk in blocks:
            if blk["room_number"] in room_numbers_in_scope and blk["start_date"] <= cur_d < blk["end_date"]:
                if blk["room_number"] not in blocked_today:
                    blocked_today.add(blk["room_number"])
                    if str(blk["block_type"] or "").upper() in ("OOO", "MAINTENANCE"):
                        ooo_today += 1
        # Also include today's operational Maintenance/Blocked status if not already represented in room_blocks
        if cur_d == bdate:
            for rm in active_day_rooms:
                if rm["room_number"] not in blocked_today and str(rm["operational_status"] or "") in EXCLUDED_ROOM_OPERATIONAL_STATUSES:
                    blocked_today.add(rm["room_number"])
                    if str(rm["operational_status"] or "") in ("Maintenance", "Out of Order"):
                        ooo_today += 1

        sold_today = 0
        accrued_room_rev_today = D0
        for res in res_rows:
            if room_type_id and res["room_type_id"] != room_type_id:
                continue
            if room_numbers_in_scope and res["room_number"] and res["room_number"] not in room_numbers_in_scope and room_category:
                continue
            if not include_house_use and str(res["stay_type"] or "").lower() in ("house_use", "complimentary"):
                continue
            if res["check_in_date"] <= cur_d < res["check_out_date"]:
                sold_today += 1
                rt_key = res["room_type"] or "Standard"
                nightly = q2(res["nightly_rate"])
                accrued_room_rev_today += nightly
                rt_acc[rt_key]["roomType"] = rt_key
                rt_acc[rt_key]["soldNights"] += 1
                rt_acc[rt_key]["roomRevenue"] += nightly

        for rm in active_day_rooms:
            rt_key = rm["room_type"] or "Standard"
            rt_acc[rt_key]["roomType"] = rt_key
            rt_acc[rt_key]["physicalNights"] += 1
            if rm["room_number"] in blocked_today:
                rt_acc[rt_key]["blockedNights"] += 1
            else:
                rt_acc[rt_key]["eligibleNights"] += 1

        phys_today = len(active_day_rooms)
        blk_cnt = len(blocked_today)
        elig_today = max(phys_today - blk_cnt, 0)
        # Prefer authoritative posted room folio revenue when present (and unfiltered by room_type), otherwise reservation nightly rate
        day_rev = posted_rev_by_day.get(cur_d, D0) if (not room_type_id and not room_category and cur_d in posted_rev_by_day) else accrued_room_rev_today
        if not room_type_id and not room_category and cur_d in posted_rev_by_day and posted_rev_by_day[cur_d] == D0 and accrued_room_rev_today > D0:
            day_rev = accrued_room_rev_today

        day_kpis = compute_room_kpis(
            room_revenue=day_rev,
            sold_room_nights=sold_today,
            eligible_available_room_nights=elig_today,
        )
        daily_series.append(
            {
                "date": cur_d.isoformat(),
                "physicalRooms": phys_today,
                "blockedRooms": blk_cnt,
                "oooMaintenanceRooms": ooo_today,
                "eligibleAvailableRooms": elig_today,
                "soldRooms": sold_today,
                "occupancyPct": day_kpis["occupancyPct"],
                "roomRevenue": day_kpis["roomRevenue"],
                "adr": day_kpis["adr"],
                "revpar": day_kpis["revpar"],
            }
        )

        m_key = cur_d.strftime("%Y-%m")
        if m_key not in monthly_acc:
            monthly_acc[m_key] = {"month": m_key, "physicalNights": 0, "blockedNights": 0, "eligibleNights": 0, "soldNights": 0, "roomRevenue": D0}
        monthly_acc[m_key]["physicalNights"] += phys_today
        monthly_acc[m_key]["blockedNights"] += blk_cnt
        monthly_acc[m_key]["eligibleNights"] += elig_today
        monthly_acc[m_key]["soldNights"] += sold_today
        monthly_acc[m_key]["roomRevenue"] += q2(day_rev)

        tot_sold_nights += sold_today
        tot_eligible_nights += elig_today
        tot_blocked_nights += blk_cnt
        tot_room_rev += q2(day_rev)
        cur_d += timedelta(days=1)

    summary_kpis = compute_room_kpis(
        room_revenue=tot_room_rev,
        sold_room_nights=tot_sold_nights,
        eligible_available_room_nights=tot_eligible_nights,
    )

    monthly_rows = []
    for m_key in sorted(monthly_acc.keys()):
        m = monthly_acc[m_key]
        mk = compute_room_kpis(
            room_revenue=m["roomRevenue"],
            sold_room_nights=m["soldNights"],
            eligible_available_room_nights=m["eligibleNights"],
        )
        monthly_rows.append(
            {
                "month": m_key,
                "physicalRoomNights": m["physicalNights"],
                "blockedRoomNights": m["blockedNights"],
                "eligibleAvailableRoomNights": m["eligibleNights"],
                "soldRoomNights": m["soldNights"],
                **mk,
            }
        )

    room_type_rows = []
    for rt_key in sorted(rt_acc.keys()):
        b = rt_acc[rt_key]
        rk = compute_room_kpis(
            room_revenue=b["roomRevenue"],
            sold_room_nights=b["soldNights"],
            eligible_available_room_nights=b["eligibleNights"],
        )
        room_type_rows.append(
            {
                "roomType": rt_key,
                "physicalRoomNights": b["physicalNights"],
                "blockedRoomNights": b["blockedNights"],
                "eligibleAvailableRoomNights": b["eligibleNights"],
                "soldRoomNights": b["soldNights"],
                **rk,
            }
        )

    return {
        "currency": curr,
        "dateFrom": d_from.isoformat(),
        "dateTo": d_to.isoformat(),
        "preset": win["preset"],
        "policyNote": "Occupancy = Sold Room Nights / Eligible Available Room Nights (excluding Maintenance, OOO & Owner Blocks). ADR = Room Revenue / Sold Nights; RevPAR = Room Revenue / Eligible Available Nights.",
        "summary": {
            "totalPhysicalRoomsNow": len(rooms),
            "blockedRoomNights": tot_blocked_nights,
            **summary_kpis,
        },
        "daily": daily_series,
        "monthly": monthly_rows,
        "byRoomType": room_type_rows,
    }


async def compute_sales_report(
    session: AsyncSession,
    org_id: str,
    prop: dict[str, Any],
    *,
    preset: str = "last_30d",
    date_from: str | None = None,
    date_to: str | None = None,
    department: str | None = None,
    category: str | None = None,
    sort_by: str = "revenue",
) -> dict[str, Any]:
    bdate = prop["business_date"] or date.today()
    win = _date_range_or_422(preset=preset, date_from=date_from, date_to=date_to, business_date=bdate)
    d_from: date = win["dateFrom"]
    d_to: date = win["dateTo"]
    prop_id = str(prop["id"])
    curr = prop["currency_code"] or "USD"

    dept_data = await _fetch_department_revenue_breakdown(
        session, org_id=org_id, prop_id=prop_id, d_from=d_from, d_to=d_to, department_filter=department
    )

    # Item-level F&B sales (historical item_name + unit_price preserved on fnb.order_items)
    item_clauses = [
        "o.organization_id = :org",
        "o.property_id = :pid",
        "o.order_status <> 'CANCELLED'",
        "DATE(o.created_at) BETWEEN :df AND :dt",
    ]
    item_params: dict[str, Any] = {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to}
    if category:
        item_clauses.append("LOWER(COALESCE(c.name, 'General Menu')) = :cat")
        item_params["cat"] = category.strip().lower()

    oi_rows = (
        await session.execute(
            text(
                f"""
                SELECT oi.item_name, COALESCE(oi.variant_name, '') AS variant_name,
                       COALESCE(c.name, 'General Menu') AS category_name,
                       CASE WHEN COALESCE(ps.ticket_prefix, 'KOT') = 'BOT'
                              OR LOWER(COALESCE(ps.station_type, 'kitchen')) IN ('bar', 'coffee')
                            THEN 'Bar' ELSE 'Kitchen' END AS department_name,
                       oi.quantity, oi.unit_price, oi.line_subtotal, oi.line_total,
                       oi.item_status, oi.order_id, o.discount_total, o.subtotal AS order_subtotal
                FROM fnb.order_items oi
                JOIN fnb.orders o ON o.id = oi.order_id
                LEFT JOIN fnb.preparation_stations ps ON ps.id = oi.station_id
                LEFT JOIN fnb.menu_items mi ON mi.id = oi.menu_item_id
                LEFT JOIN fnb.categories c ON c.id = mi.category_id
                WHERE {' AND '.join(item_clauses)}
                """
            ),
            item_params,
        )
    ).mappings().all()

    item_agg: dict[tuple[str, str, str], dict[str, Any]] = {}
    cat_agg: dict[str, dict[str, Any]] = defaultdict(lambda: {"category": "General Menu", "qtySold": D0, "grossSales": D0, "discounts": D0, "refunds": D0, "netSales": D0})

    for r in oi_rows:
        dept_nm = str(r["department_name"])
        if department and department.strip().lower() in ("kitchen", "bar") and dept_nm.lower() != department.strip().lower():
            continue
        if department and department.strip().lower() == "rooms":
            continue
        nm = str(r["item_name"] or "Unnamed Item")
        cat_nm = str(r["category_name"] or "General Menu")
        key = (nm, cat_nm, dept_nm)
        if key not in item_agg:
            item_agg[key] = {
                "itemName": nm,
                "category": cat_nm,
                "department": dept_nm,
                "qtySold": D0,
                "grossSales": D0,
                "discounts": D0,
                "voidsAndRefunds": D0,
                "netSales": D0,
                "orderIds": set(),
            }
        entry = item_agg[key]
        cat_b = cat_agg[cat_nm]
        cat_b["category"] = cat_nm
        qty = Decimal(str(r["quantity"] or 0))
        sub = q2(r["line_subtotal"])
        tot = q2(r["line_total"])
        ord_sub = q2(r["order_subtotal"])
        ord_disc = q2(r["discount_total"])
        alloc_disc = q2((sub / ord_sub) * ord_disc) if ord_sub > D0 and ord_disc > D0 else D0

        if str(r["item_status"] or "").upper() in ("VOIDED", "CANCELLED"):
            entry["voidsAndRefunds"] += tot
            cat_b["refunds"] += tot
            continue

        entry["qtySold"] += qty
        entry["grossSales"] += max(sub, tot)
        entry["discounts"] += alloc_disc
        net_val = max(D0, tot - alloc_disc)
        entry["netSales"] += net_val
        entry["orderIds"].add(str(r["order_id"]))

        cat_b["qtySold"] += qty
        cat_b["grossSales"] += max(sub, tot)
        cat_b["discounts"] += alloc_disc
        cat_b["netSales"] += net_val

    item_rows = []
    for entry in item_agg.values():
        qty = entry["qtySold"]
        avg_p = float((entry["netSales"] / qty).quantize(Decimal("0.01"))) if qty > D0 else 0.0
        item_rows.append(
            {
                "itemName": entry["itemName"],
                "category": entry["category"],
                "department": entry["department"],
                "qtySold": float(qty),
                "grossSales": float(q2(entry["grossSales"])),
                "discounts": float(q2(entry["discounts"])),
                "voidsAndRefunds": float(q2(entry["voidsAndRefunds"])),
                "netSales": float(q2(entry["netSales"])),
                "avgSellingPrice": avg_p,
                "orderCount": len(entry["orderIds"]),
            }
        )

    if sort_by == "quantity":
        item_rows.sort(key=lambda x: (-x["qtySold"], -x["netSales"], x["itemName"]))
    else:
        item_rows.sort(key=lambda x: (-x["netSales"], -x["qtySold"], x["itemName"]))

    cat_rows = [
        {
            "category": b["category"],
            "qtySold": float(b["qtySold"]),
            "grossSales": float(q2(b["grossSales"])),
            "discounts": float(q2(b["discounts"])),
            "voidsAndRefunds": float(q2(b["refunds"])),
            "netSales": float(q2(b["netSales"])),
        }
        for b in sorted(cat_agg.values(), key=lambda x: -float(x["netSales"]))
    ]

    return {
        "currency": curr,
        "dateFrom": d_from.isoformat(),
        "dateTo": d_to.isoformat(),
        "preset": win["preset"],
        "departments": dept_data["rows"],
        "departmentTotals": dept_data["totals"],
        "fnbFolioTransferExcluded": dept_data["fnbFolioTransferExcluded"],
        "items": item_rows,
        "bestSellersByRevenue": sorted(item_rows, key=lambda x: (-x["netSales"], -x["qtySold"]))[:10],
        "bestSellersByQuantity": sorted(item_rows, key=lambda x: (-x["qtySold"], -x["netSales"]))[:10],
        "byCategory": cat_rows,
    }


async def compute_expense_report(
    session: AsyncSession,
    org_id: str,
    prop: dict[str, Any],
    *,
    preset: str = "this_month",
    date_from: str | None = None,
    date_to: str | None = None,
    category: str | None = None,
    supplier: str | None = None,
    payment_method: str | None = None,
    approval_status: str | None = None,
) -> dict[str, Any]:
    bdate = prop["business_date"] or date.today()
    win = _date_range_or_422(preset=preset, date_from=date_from, date_to=date_to, business_date=bdate)
    d_from: date = win["dateFrom"]
    d_to: date = win["dateTo"]
    c_from: date = win["compareFrom"]
    c_to: date = win["compareTo"]
    prop_id = str(prop["id"])
    curr = prop["currency_code"] or "USD"

    def _build_filters(alias: str, start_p: str, end_p: str) -> tuple[list[str], dict[str, Any]]:
        cl = [
            f"{alias}.organization_id = :org",
            f"{alias}.property_id = :pid",
            f"COALESCE({alias}.bill_date, DATE({alias}.created_at)) BETWEEN :{start_p} AND :{end_p}",
            f"COALESCE({alias}.approval_status, 'APPROVED') <> 'CANCELLED'",
        ]
        pr: dict[str, Any] = {"org": org_id, "pid": prop_id}
        if category:
            cl.append(f"LOWER(COALESCE({alias}.category, '')) = :ecat")
            pr["ecat"] = category.strip().lower()
        if supplier:
            cl.append(f"LOWER(COALESCE(s.name, {alias}.vendor, '')) = :esup")
            pr["esup"] = supplier.strip().lower()
        if payment_method:
            cl.append(f"LOWER(COALESCE({alias}.payment_method, '')) = :epm")
            pr["epm"] = payment_method.strip().lower()
        if approval_status:
            cl.append(f"UPPER(COALESCE({alias}.approval_status, 'APPROVED')) = :east")
            pr["east"] = approval_status.strip().upper()
        return cl, pr

    cl_curr, pr_curr = _build_filters("e", "df", "dt")
    pr_curr.update({"df": d_from, "dt": d_to})
    curr_rows = (
        await session.execute(
            text(
                f"""
                SELECT e.id, COALESCE(e.code, CAST(e.id AS text)) AS code,
                       COALESCE(NULLIF(e.title, ''), e.description, e.category, 'Expense') AS title,
                       COALESCE(e.description, '') AS description,
                       COALESCE(e.category, 'Other Expenses') AS category,
                       COALESCE(e.department, 'Operations') AS department,
                       COALESCE(NULLIF(s.name, ''), NULLIF(e.vendor, ''), 'Direct / Unassigned') AS supplier_name,
                       COALESCE(e.payment_method, 'Cash') AS payment_method,
                       COALESCE(e.approval_status, CASE WHEN UPPER(COALESCE(e.status,'')) = 'PAID' THEN 'APPROVED' ELSE 'APPROVED' END) AS approval_status,
                       COALESCE(e.payment_status, CASE WHEN UPPER(COALESCE(e.status,'')) = 'PAID' THEN 'PAID' ELSE 'UNPAID' END) AS payment_status,
                       COALESCE(e.bill_date, DATE(e.created_at)) AS expense_date,
                       e.amount, COALESCE(e.paid_amount, 0) AS paid_amount,
                       COALESCE(e.reference_no, e.supplier_invoice_no, '') AS reference_no
                FROM bil.expenses e
                LEFT JOIN fnb.suppliers s ON s.id = e.supplier_id
                WHERE {' AND '.join(cl_curr)}
                ORDER BY COALESCE(e.bill_date, DATE(e.created_at)) DESC, e.created_at DESC
                """
            ),
            pr_curr,
        )
    ).mappings().all()

    cl_prev, pr_prev = _build_filters("e", "cf", "ct")
    pr_prev.update({"cf": c_from, "ct": c_to})
    prev_rows = (
        await session.execute(
            text(
                f"""
                SELECT COALESCE(e.category, 'Other Expenses') AS category,
                       COALESCE(e.approval_status, 'APPROVED') AS approval_status,
                       e.amount
                FROM bil.expenses e
                LEFT JOIN fnb.suppliers s ON s.id = e.supplier_id
                WHERE {' AND '.join(cl_prev)}
                """
            ),
            pr_prev,
        )
    ).mappings().all()

    approved_tot = D0
    paid_tot = D0
    pending_tot = D0
    rejected_tot = D0
    unpaid_approved_tot = D0

    cat_curr: dict[str, Decimal] = defaultdict(lambda: D0)
    sup_curr: dict[str, Decimal] = defaultdict(lambda: D0)
    pm_curr: dict[str, Decimal] = defaultdict(lambda: D0)
    dept_curr: dict[str, Decimal] = defaultdict(lambda: D0)
    items_out: list[dict[str, Any]] = []

    for r in curr_rows:
        amt = q2(r["amount"])
        paid_a = q2(r["paid_amount"])
        app_st = str(r["approval_status"] or "APPROVED").upper()
        pay_st = str(r["payment_status"] or "UNPAID").upper()
        cat_nm = str(r["category"])
        sup_nm = str(r["supplier_name"])
        pm_nm = str(r["payment_method"])
        dept_nm = str(r["department"])

        if app_st in ("APPROVED", "PAID"):
            approved_tot += amt
            cat_curr[cat_nm] += amt
            sup_curr[sup_nm] += amt
            pm_curr[pm_nm] += amt
            dept_curr[dept_nm] += amt
            if pay_st == "PAID" or paid_a >= amt:
                paid_tot += amt
            else:
                paid_tot += paid_a
                unpaid_approved_tot += max(D0, amt - paid_a)
        elif app_st == "PENDING_APPROVAL":
            pending_tot += amt
        elif app_st == "REJECTED":
            rejected_tot += amt

        items_out.append(
            {
                "id": str(r["id"]),
                "code": r["code"],
                "expenseDate": r["expense_date"].isoformat() if r["expense_date"] else "",
                "title": r["title"],
                "description": r["description"],
                "category": cat_nm,
                "department": dept_nm,
                "supplier": sup_nm,
                "paymentMethod": pm_nm,
                "approvalStatus": app_st,
                "paymentStatus": pay_st,
                "amount": float(amt),
                "paidAmount": float(paid_a),
                "referenceNo": r["reference_no"],
            }
        )

    prev_approved_tot = D0
    cat_prev: dict[str, Decimal] = defaultdict(lambda: D0)
    for r in prev_rows:
        if str(r["approval_status"] or "APPROVED").upper() in ("APPROVED", "PAID"):
            amt = q2(r["amount"])
            prev_approved_tot += amt
            cat_prev[str(r["category"])] += amt

    all_cats = sorted(set(cat_curr.keys()) | set(cat_prev.keys()))
    by_category = []
    for c_nm in all_cats:
        comp = compute_comparison(cat_curr.get(c_nm, D0), cat_prev.get(c_nm, D0))
        by_category.append({"category": c_nm, **comp})
    by_category.sort(key=lambda x: -x["current"])

    return {
        "currency": curr,
        "dateFrom": d_from.isoformat(),
        "dateTo": d_to.isoformat(),
        "compareFrom": c_from.isoformat(),
        "compareTo": c_to.isoformat(),
        "compareLabel": win["compareLabel"],
        "isPartialMonth": win["isPartialMonth"],
        "summary": {
            "totalApprovedExpenses": float(q2(approved_tot)),
            "totalPaidExpenses": float(q2(paid_tot)),
            "pendingApprovalExpenses": float(q2(pending_tot)),
            "rejectedExpenses": float(q2(rejected_tot)),
            "outstandingUnpaidExpenses": float(q2(unpaid_approved_tot)),
            "comparison": compute_comparison(approved_tot, prev_approved_tot),
        },
        "byCategory": by_category,
        "bySupplier": [{"supplier": k, "amount": float(q2(v))} for k, v in sorted(sup_curr.items(), key=lambda x: -float(x[1]))],
        "byPaymentMethod": [{"paymentMethod": k, "amount": float(q2(v))} for k, v in sorted(pm_curr.items(), key=lambda x: -float(x[1]))],
        "byDepartment": [{"department": k, "amount": float(q2(v))} for k, v in sorted(dept_curr.items(), key=lambda x: -float(x[1]))],
        "items": items_out,
    }


async def compute_booking_sources_report(
    session: AsyncSession,
    org_id: str,
    prop: dict[str, Any],
    *,
    preset: str = "last_30d",
    date_from: str | None = None,
    date_to: str | None = None,
    booking_source: str | None = None,
) -> dict[str, Any]:
    bdate = prop["business_date"] or date.today()
    win = _date_range_or_422(preset=preset, date_from=date_from, date_to=date_to, business_date=bdate)
    d_from: date = win["dateFrom"]
    d_to: date = win["dateTo"]
    prop_id = str(prop["id"])
    curr = prop["currency_code"] or "USD"

    rows = (
        await session.execute(
            text(
                """
                SELECT code, COALESCE(channel, '') AS raw_channel, booking_status,
                       COALESCE(nights, 1) AS nights,
                       COALESCE(subtotal_amount, nightly_rate * GREATEST(nights, 1)) AS room_rev,
                       COALESCE(total_amount, 0) AS total_amount
                FROM res.reservations
                WHERE organization_id = :org AND property_id = :pid
                  AND (check_in_date BETWEEN :df AND :dt OR DATE(created_at) BETWEEN :df AND :dt)
                """
            ),
            {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to},
        )
    ).mappings().all()

    agg: dict[str, dict[str, Any]] = {}
    for r in rows:
        src = normalize_booking_source(r["raw_channel"])
        if booking_source and src.lower() != booking_source.strip().lower():
            continue
        if src not in agg:
            agg[src] = {
                "source": src,
                "reservationsCount": 0,
                "activeReservationsCount": 0,
                "roomNights": 0,
                "roomRevenue": D0,
                "cancellationsCount": 0,
                "noShowCount": 0,
            }
        b = agg[src]
        b["reservationsCount"] += 1
        st = str(r["booking_status"] or "")
        if st == "Cancelled":
            b["cancellationsCount"] += 1
        elif st == "No-Show":
            b["noShowCount"] += 1
        else:
            b["activeReservationsCount"] += 1
            b["roomNights"] += max(1, int(r["nights"] or 1))
            b["roomRevenue"] += q2(r["room_rev"])

    tot_rev = sum(v["roomRevenue"] for v in agg.values())
    tot_res = sum(v["reservationsCount"] for v in agg.values())
    sources_out = []
    for b in sorted(agg.values(), key=lambda x: (-float(x["roomRevenue"]), -x["reservationsCount"], x["source"])):
        act = b["activeReservationsCount"]
        rev = b["roomRevenue"]
        avg_val = float((rev / Decimal(act)).quantize(Decimal("0.01"))) if act > 0 else 0.0
        avg_los = float((Decimal(b["roomNights"]) / Decimal(act)).quantize(Decimal("0.1"))) if act > 0 else 0.0
        share_pct = float((rev / tot_rev * Decimal("100")).quantize(Decimal("0.1"))) if tot_rev > D0 else (
            float((Decimal(b["reservationsCount"]) / Decimal(tot_res) * Decimal("100")).quantize(Decimal("0.1"))) if tot_res > 0 else 0.0
        )
        sources_out.append(
            {
                "source": b["source"],
                "reservationsCount": b["reservationsCount"],
                "activeReservationsCount": act,
                "roomNights": b["roomNights"],
                "roomRevenue": float(q2(rev)),
                "avgBookingValue": avg_val,
                "avgLengthOfStay": avg_los,
                "cancellationCount": b["cancellationsCount"],
                "noShowCount": b["noShowCount"],
                "contributionPct": share_pct,
            }
        )

    return {
        "currency": curr,
        "dateFrom": d_from.isoformat(),
        "dateTo": d_to.isoformat(),
        "totalReservations": tot_res,
        "totalRoomRevenue": float(q2(tot_rev)),
        "sources": sources_out,
    }


async def compute_activity_receivables_report(
    session: AsyncSession,
    org_id: str,
    prop: dict[str, Any],
    *,
    preset: str = "last_30d",
    date_from: str | None = None,
    date_to: str | None = None,
) -> dict[str, Any]:
    bdate = prop["business_date"] or date.today()
    win = _date_range_or_422(preset=preset, date_from=date_from, date_to=date_to, business_date=bdate)
    d_from: date = win["dateFrom"]
    d_to: date = win["dateTo"]
    prop_id = str(prop["id"])
    curr = prop["currency_code"] or "USD"

    # 1. Cancellations & No-Shows (strictly by explicit booking_status — never counting amended stays)
    res_events = (
        await session.execute(
            text(
                """
                SELECT code, guest_name, room_number, COALESCE(channel, '') AS channel,
                       check_in_date, check_out_date, COALESCE(nights, 1) AS nights,
                       booking_status, COALESCE(cancellation_reason, '') AS cancellation_reason,
                       COALESCE(cancellation_fee_amount, 0) AS cancellation_fee_amount,
                       COALESCE(refund_amount, 0) AS refund_amount,
                       COALESCE(no_show_fee, 0) AS no_show_fee,
                       COALESCE(paid_amount, 0) AS paid_amount,
                       COALESCE(total_amount, 0) AS total_amount,
                       COALESCE(DATE(cancelled_at), DATE(status_updated_at), check_in_date) AS event_date
                FROM res.reservations
                WHERE organization_id = :org AND property_id = :pid
                  AND booking_status IN ('Cancelled', 'No-Show')
                  AND (
                      COALESCE(DATE(cancelled_at), DATE(status_updated_at), check_in_date) BETWEEN :df AND :dt
                      OR check_in_date BETWEEN :df AND :dt
                  )
                ORDER BY check_in_date DESC
                """
            ),
            {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to},
        )
    ).mappings().all()

    cancellations: list[dict[str, Any]] = []
    no_shows: list[dict[str, Any]] = []
    canc_nights = 0
    canc_refunds = D0
    canc_retained = D0
    ns_nights = 0
    ns_charges = D0
    ns_collected = D0

    for r in res_events:
        st = str(r["booking_status"])
        nts = max(1, int(r["nights"] or 1))
        if st == "Cancelled":
            canc_nights += nts
            ref_a = q2(r["refund_amount"])
            fee_a = q2(r["cancellation_fee_amount"])
            canc_refunds += ref_a
            canc_retained += fee_a
            cancellations.append(
                {
                    "reservationCode": r["code"],
                    "guestName": r["guest_name"],
                    "bookingSource": normalize_booking_source(r["channel"]),
                    "cancellationDate": r["event_date"].isoformat() if r["event_date"] else "",
                    "checkInDate": r["check_in_date"].isoformat() if r["check_in_date"] else "",
                    "checkOutDate": r["check_out_date"].isoformat() if r["check_out_date"] else "",
                    "roomNights": nts,
                    "reason": r["cancellation_reason"] or "Not specified",
                    "refundAmount": float(ref_a),
                    "retainedCharge": float(fee_a),
                }
            )
        else:
            ns_nights += nts
            fee_a = q2(r["no_show_fee"] or r["total_amount"])
            pd_a = q2(r["paid_amount"])
            out_a = max(D0, fee_a - pd_a)
            ns_charges += fee_a
            ns_collected += pd_a
            no_shows.append(
                {
                    "reservationCode": r["code"],
                    "guestName": r["guest_name"],
                    "bookingSource": normalize_booking_source(r["channel"]),
                    "arrivalDate": r["check_in_date"].isoformat() if r["check_in_date"] else "",
                    "roomNights": nts,
                    "associatedCharges": float(fee_a),
                    "collectedAmount": float(pd_a),
                    "outstandingAmount": float(out_a),
                }
            )

    # 2. Advances / Deposits (strictly separate from earned revenue)
    adv_rows = (
        await session.execute(
            text(
                f"""
                SELECT p.id, p.payment_code, p.amount, COALESCE(p.allocated_amount, 0) AS allocated_amount,
                       COALESCE(p.unallocated_amount, GREATEST(p.amount - COALESCE(p.allocated_amount,0) - COALESCE(p.refunded_amount,0), 0)) AS unallocated_amount,
                       COALESCE(p.refunded_amount, 0) AS refunded_amount,
                       p.method, p.status, DATE(p.created_at) AS pay_date,
                       COALESCE(f.code, '') AS folio_code, COALESCE(f.reservation_id, '') AS reservation_code,
                       COALESCE(f.guest_name, p.payer_name, '') AS guest_name
                FROM bil.payments p
                LEFT JOIN bil.folios f ON f.id = p.folio_id
                WHERE p.organization_id = :org AND p.property_id = :pid
                  AND p.is_advance = TRUE
                  AND p.status IN {_CONFIRMED_STATUSES_SQL}
                  AND DATE(p.created_at) BETWEEN :df AND :dt
                ORDER BY p.created_at DESC
                """
            ),
            {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to},
        )
    ).mappings().all()

    adv_received = D0
    adv_allocated = D0
    adv_refunded = D0
    adv_unallocated = D0
    adv_by_method: dict[str, Decimal] = defaultdict(lambda: D0)
    adv_items: list[dict[str, Any]] = []
    for r in adv_rows:
        amt = q2(r["amount"])
        alc = q2(r["allocated_amount"])
        ref = q2(r["refunded_amount"])
        unalc = q2(r["unallocated_amount"])
        adv_received += amt
        adv_allocated += alc
        adv_refunded += ref
        adv_unallocated += unalc
        adv_by_method[str(r["method"] or "Cash")] += amt
        adv_items.append(
            {
                "paymentCode": r["payment_code"],
                "date": r["pay_date"].isoformat() if r["pay_date"] else "",
                "reservationCode": r["reservation_code"],
                "folioCode": r["folio_code"],
                "guestName": r["guest_name"],
                "method": r["method"],
                "amount": float(amt),
                "allocatedAmount": float(alc),
                "refundedAmount": float(ref),
                "unallocatedBalance": float(unalc),
            }
        )

    # 3. Receivables (Guest Folios + Corporate Invoices + Ageing)
    guest_fol_rows = (
        await session.execute(
            text(
                """
                SELECT f.code AS folio_code, f.reservation_id, f.guest_name, f.room_label,
                       f.total_amount, f.balance_amount, COALESCE(f.advance_balance, 0) AS advance_balance,
                       COALESCE(f.business_date, DATE(f.created_at)) AS ref_date
                FROM bil.folios f
                WHERE f.organization_id = :org AND f.property_id = :pid AND f.balance_amount > 0
                ORDER BY f.balance_amount DESC
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()

    corp_rows = (
        await session.execute(
            text(
                """
                SELECT ci.id, ci.invoice_number, ci.issue_date, ci.due_date,
                       ci.total_amount, ci.paid_amount, ci.credited_amount, ci.balance_amount,
                       ci.status, COALESCE(ca.company_name, 'Corporate Account') AS company_name
                FROM bil.corporate_invoices ci
                LEFT JOIN prop.corporate_accounts ca ON ca.id = ci.corporate_account_id
                WHERE ci.organization_id = :org AND ci.property_id = :pid
                  AND ci.status NOT IN ('VOID', 'CANCELLED', 'PAID')
                  AND ci.balance_amount > 0
                ORDER BY ci.due_date ASC NULLS LAST
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()

    ageing_totals: dict[str, Decimal] = {
        "Current (Not Due)": D0,
        "1-30 Days": D0,
        "31-60 Days": D0,
        "61-90 Days": D0,
        "90+ Days": D0,
    }
    guest_out_total = D0
    guest_items = []
    for r in guest_fol_rows:
        bal = q2(r["balance_amount"])
        tot = q2(r["total_amount"])
        guest_out_total += bal
        ref_d = r["ref_date"] or bdate
        days_od = max(0, (bdate - ref_d).days)
        bkt = classify_ageing_bucket(days_od)
        ageing_totals[bkt] += bal
        guest_items.append(
            {
                "payerType": "Guest Folio",
                "payerName": r["guest_name"],
                "documentNumber": r["folio_code"],
                "reservationCode": r["reservation_id"],
                "issueDate": ref_d.isoformat(),
                "dueDate": ref_d.isoformat(),
                "originalAmount": float(tot),
                "paidAmount": float(max(D0, tot - bal)),
                "outstandingAmount": float(bal),
                "daysOverdue": days_od,
                "ageingBucket": bkt,
            }
        )

    corp_out_total = D0
    corp_overdue_total = D0
    corp_items = []
    for r in corp_rows:
        bal = q2(r["balance_amount"])
        tot = q2(r["total_amount"])
        pd = q2(r["paid_amount"])
        due_d = r["due_date"] or r["issue_date"] or bdate
        days_od = max(0, (bdate - due_d).days)
        bkt = classify_ageing_bucket(days_od)
        corp_out_total += bal
        if days_od > 0:
            corp_overdue_total += bal
        ageing_totals[bkt] += bal
        corp_items.append(
            {
                "id": str(r["id"]),
                "payerType": "Corporate",
                "payerName": r["company_name"],
                "documentNumber": r["invoice_number"],
                "status": r["status"],
                "issueDate": r["issue_date"].isoformat() if r["issue_date"] else "",
                "dueDate": due_d.isoformat(),
                "originalAmount": float(tot),
                "paidAmount": float(pd),
                "creditedAmount": float(q2(r["credited_amount"])),
                "outstandingAmount": float(bal),
                "daysOverdue": days_od,
                "ageingBucket": bkt,
            }
        )

    return {
        "currency": curr,
        "dateFrom": d_from.isoformat(),
        "dateTo": d_to.isoformat(),
        "cancellations": {
            "count": len(cancellations),
            "cancelledRoomNights": canc_nights,
            "refundAmount": float(q2(canc_refunds)),
            "retainedCharges": float(q2(canc_retained)),
            "items": cancellations,
        },
        "noShows": {
            "count": len(no_shows),
            "affectedRoomNights": ns_nights,
            "associatedCharges": float(q2(ns_charges)),
            "collectedAmount": float(q2(ns_collected)),
            "outstandingAmount": float(q2(max(D0, ns_charges - ns_collected))),
            "items": no_shows,
        },
        "advances": {
            "received": float(q2(adv_received)),
            "allocated": float(q2(adv_allocated)),
            "refunded": float(q2(adv_refunded)),
            "unallocatedBalance": float(q2(adv_unallocated)),
            "byMethod": [{"method": k, "amount": float(q2(v))} for k, v in sorted(adv_by_method.items(), key=lambda x: -float(x[1]))],
            "items": adv_items,
        },
        "receivables": {
            "guestOutstanding": float(q2(guest_out_total)),
            "corporateOutstanding": float(q2(corp_out_total)),
            "overdueCorporate": float(q2(corp_overdue_total)),
            "totalOutstanding": float(q2(guest_out_total + corp_out_total)),
            "ageingBuckets": [{"bucket": k, "amount": float(q2(v))} for k, v in ageing_totals.items()],
            "guestItems": guest_items,
            "corporateInvoices": corp_items,
        },
    }


async def compute_staff_audit_report(
    session: AsyncSession,
    org_id: str,
    prop: dict[str, Any],
    *,
    preset: str = "last_30d",
    date_from: str | None = None,
    date_to: str | None = None,
    staff_email: str | None = None,
    search: str | None = None,
) -> dict[str, Any]:
    bdate = prop["business_date"] or date.today()
    win = _date_range_or_422(preset=preset, date_from=date_from, date_to=date_to, business_date=bdate)
    d_from: date = win["dateFrom"]
    d_to: date = win["dateTo"]
    prop_id = str(prop["id"])
    curr = prop["currency_code"] or "USD"

    staff_sales: dict[str, dict[str, Any]] = {}

    def _ensure_staff(email: str) -> dict[str, Any]:
        em = (email or "unassigned@system").strip().lower()
        if em not in staff_sales:
            staff_sales[em] = {
                "staffEmail": em,
                "attributedSales": D0,
                "attributedTxCount": 0,
                "discountsApplied": D0,
                "voidsAmount": D0,
                "refundsProcessed": D0,
                "cashCollected": D0,
                "cardCollected": D0,
                "otherCollected": D0,
                "totalCollected": D0,
            }
        return staff_sales[em]

    # 1. Sales attributed to staff creator (Waiter POS / F&B orders) — separate from payment collection
    fnb_ord_rows = (
        await session.execute(
            text(
                """
                SELECT COALESCE(NULLIF(created_by, ''), 'pos@system') AS actor,
                       total_amount, COALESCE(discount_total, 0) AS discount_total, order_status
                FROM fnb.orders
                WHERE organization_id = :org AND property_id = :pid
                  AND DATE(created_at) BETWEEN :df AND :dt
                """
            ),
            {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to},
        )
    ).mappings().all()
    for r in fnb_ord_rows:
        st_row = _ensure_staff(r["actor"])
        if str(r["order_status"] or "").upper() == "CANCELLED":
            st_row["voidsAmount"] += q2(r["total_amount"])
        else:
            st_row["attributedSales"] += q2(r["total_amount"])
            st_row["discountsApplied"] += q2(r["discount_total"])
            st_row["attributedTxCount"] += 1

    # 2. Payment collections by cashier (PMS + F&B payments — never double counting F&B room charges)
    pms_pay_rows = (
        await session.execute(
            text(
                f"""
                SELECT COALESCE(NULLIF(received_by, ''), 'cashier@system') AS actor,
                       method, amount, COALESCE(refunded_amount, 0) AS refunded_amount
                FROM bil.payments
                WHERE organization_id = :org AND property_id = :pid
                  AND status IN {_CONFIRMED_STATUSES_SQL}
                  AND DATE(created_at) BETWEEN :df AND :dt
                """
            ),
            {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to},
        )
    ).mappings().all()
    for r in pms_pay_rows:
        st_row = _ensure_staff(r["actor"])
        amt = q2(r["amount"])
        m_low = str(r["method"] or "Cash").lower()
        if "cash" in m_low:
            st_row["cashCollected"] += amt
        elif "card" in m_low:
            st_row["cardCollected"] += amt
        else:
            st_row["otherCollected"] += amt
        st_row["totalCollected"] += amt
        st_row["refundsProcessed"] += q2(r["refunded_amount"])

    fnb_pay_rows = (
        await session.execute(
            text(
                """
                SELECT COALESCE(NULLIF(processed_by, ''), 'cashier@system') AS actor,
                       payment_method, amount, COALESCE(refunded_amount, 0) AS refunded_amount
                FROM fnb.payments
                WHERE organization_id = :org AND property_id = :pid
                  AND payment_method <> 'Room Charge'
                  AND status IN ('PAID', 'PARTIALLY_PAID', 'SUCCESSFUL', 'Confirmed')
                  AND DATE(created_at) BETWEEN :df AND :dt
                """
            ),
            {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to},
        )
    ).mappings().all()
    for r in fnb_pay_rows:
        st_row = _ensure_staff(r["actor"])
        amt = q2(r["amount"])
        m_low = str(r["payment_method"] or "Cash").lower()
        if "cash" in m_low:
            st_row["cashCollected"] += amt
        elif "card" in m_low:
            st_row["cardCollected"] += amt
        else:
            st_row["otherCollected"] += amt
        st_row["totalCollected"] += amt
        st_row["refundsProcessed"] += q2(r["refunded_amount"])

    # 3. Cashier Shifts (reusing fnb.cashier_shifts extended by Finance E3)
    sh_rows = (
        await session.execute(
            text(
                """
                SELECT cs.shift_code, cs.cashier_email, COALESCE(cs.cashier_name, cs.cashier_email) AS cashier_name,
                       COALESCE(cs.department, 'F&B') AS department, cs.status, cs.reconciliation_status,
                       cs.opening_balance, cs.cash_sales, cs.card_sales, cs.bank_transfer_sales, cs.room_charge_sales,
                       cs.cash_paid_out, cs.cash_refunds, cs.expected_cash, cs.actual_cash, cs.variance,
                       cs.opened_at, cs.closed_at
                FROM fnb.cashier_shifts cs
                WHERE cs.organization_id = :org AND cs.property_id = :pid
                  AND DATE(cs.opened_at) BETWEEN :df AND :dt
                ORDER BY cs.opened_at DESC
                """
            ),
            {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to},
        )
    ).mappings().all()

    shifts_out = []
    for r in sh_rows:
        if staff_email and str(r["cashier_email"] or "").lower() != staff_email.strip().lower():
            continue
        shifts_out.append(
            {
                "shiftCode": r["shift_code"],
                "cashierEmail": r["cashier_email"],
                "cashierName": r["cashier_name"],
                "department": r["department"],
                "status": r["status"],
                "reconciliationStatus": r["reconciliation_status"],
                "openingCash": float(q2(r["opening_balance"])),
                "cashReceived": float(q2(r["cash_sales"])),
                "cardSales": float(q2(r["card_sales"])),
                "cashPaidOut": float(q2(r["cash_paid_out"])),
                "cashRefunds": float(q2(r["cash_refunds"])),
                "expectedClosingCash": float(q2(r["expected_cash"])),
                "actualClosingCash": float(q2(r["actual_cash"])) if r["actual_cash"] is not None else None,
                "variance": float(q2(r["variance"])),
                "openedAt": r["opened_at"].isoformat() if r["opened_at"] else "",
                "closedAt": r["closed_at"].isoformat() if r["closed_at"] else None,
            }
        )

    # 4. Searchable Immutable Voids, Discounts, Approvals & Refunds Audit Log
    audit_events: list[dict[str, Any]] = []

    disc_rows = (
        await session.execute(
            text(
                """
                SELECT dr.id, dr.scope, dr.discount_type, dr.original_amount, dr.discount_amount,
                       dr.reason, dr.requested_by, dr.reviewed_by, dr.status, dr.created_at,
                       COALESCE(f.code, '') AS folio_code, COALESCE(f.reservation_id, '') AS reservation_code
                FROM bil.discount_requests dr
                LEFT JOIN bil.folios f ON f.id = dr.folio_id
                WHERE dr.organization_id = :org AND dr.property_id = :pid
                  AND DATE(dr.created_at) BETWEEN :df AND :dt
                ORDER BY dr.created_at DESC
                """
            ),
            {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to},
        )
    ).mappings().all()
    for r in disc_rows:
        orig_a = q2(r["original_amount"])
        disc_a = q2(r["discount_amount"])
        audit_events.append(
            {
                "eventType": f"DISCOUNT_{str(r['status'] or '').upper()}",
                "reference": r["folio_code"] or str(r["id"])[:8],
                "relatedEntity": r["reservation_code"] or r["folio_code"],
                "department": "Billing / Front Desk",
                "originalAmount": float(orig_a),
                "adjustedAmount": float(max(D0, orig_a - disc_a)),
                "impactAmount": float(disc_a),
                "reason": r["reason"],
                "staffMember": r["requested_by"],
                "approver": r["reviewed_by"] or "",
                "timestamp": r["created_at"].isoformat() if r["created_at"] else "",
            }
        )

    ref_rows = (
        await session.execute(
            text(
                """
                SELECT rr.id, rr.amount, rr.refund_method, rr.reason, rr.requested_by, rr.approved_by, rr.status, rr.created_at,
                       COALESCE(f.code, '') AS folio_code, COALESCE(f.reservation_id, '') AS reservation_code
                FROM bil.refund_requests rr
                LEFT JOIN bil.folios f ON f.id = rr.folio_id
                WHERE rr.organization_id = :org AND rr.property_id = :pid
                  AND DATE(rr.created_at) BETWEEN :df AND :dt
                ORDER BY rr.created_at DESC
                """
            ),
            {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to},
        )
    ).mappings().all()
    for r in ref_rows:
        amt = q2(r["amount"])
        audit_events.append(
            {
                "eventType": f"REFUND_{str(r['status'] or '').upper()}",
                "reference": r["folio_code"] or str(r["id"])[:8],
                "relatedEntity": r["reservation_code"] or r["folio_code"],
                "department": f"Billing ({r['refund_method']})",
                "originalAmount": float(amt),
                "adjustedAmount": 0.0,
                "impactAmount": float(amt),
                "reason": r["reason"],
                "staffMember": r["requested_by"],
                "approver": r["approved_by"] or "",
                "timestamp": r["created_at"].isoformat() if r["created_at"] else "",
            }
        )

    void_fi_rows = (
        await session.execute(
            text(
                """
                SELECT fi.id, fi.label, fi.category, fi.amount, COALESCE(fi.void_reason, '') AS void_reason,
                       fi.posted_by, fi.created_at, f.code AS folio_code, f.reservation_id
                FROM bil.folio_items fi
                JOIN bil.folios f ON f.id = fi.folio_id
                WHERE fi.organization_id = :org AND f.property_id = :pid
                  AND fi.is_voided = TRUE
                  AND DATE(fi.created_at) BETWEEN :df AND :dt
                ORDER BY fi.created_at DESC
                """
            ),
            {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to},
        )
    ).mappings().all()
    for r in void_fi_rows:
        amt = q2(r["amount"])
        audit_events.append(
            {
                "eventType": "CHARGE_VOIDED",
                "reference": r["folio_code"],
                "relatedEntity": r["reservation_id"] or r["label"],
                "department": str(r["category"] or "Billing").title(),
                "originalAmount": float(amt),
                "adjustedAmount": 0.0,
                "impactAmount": float(amt),
                "reason": r["void_reason"] or "Charge voided",
                "staffMember": r["posted_by"] or "",
                "approver": "",
                "timestamp": r["created_at"].isoformat() if r["created_at"] else "",
            }
        )

    fnb_app_rows = (
        await session.execute(
            text(
                """
                SELECT a.action_type, a.amount, a.reason, a.requested_by, a.approved_by, a.status, a.created_at,
                       COALESCE(o.order_number, '') AS order_number
                FROM fnb.approvals a
                LEFT JOIN fnb.orders o ON o.id = a.order_id
                WHERE a.organization_id = :org AND a.property_id = :pid
                  AND DATE(a.created_at) BETWEEN :df AND :dt
                ORDER BY a.created_at DESC
                """
            ),
            {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to},
        )
    ).mappings().all()
    for r in fnb_app_rows:
        amt = q2(r["amount"])
        audit_events.append(
            {
                "eventType": f"FNB_{str(r['action_type'] or 'VOID').upper()}_{str(r['status'] or '').upper()}",
                "reference": r["order_number"] or "F&B",
                "relatedEntity": r["order_number"],
                "department": "F&B",
                "originalAmount": float(amt),
                "adjustedAmount": 0.0,
                "impactAmount": float(amt),
                "reason": r["reason"] or "",
                "staffMember": r["requested_by"] or "",
                "approver": r["approved_by"] or "",
                "timestamp": r["created_at"].isoformat() if r["created_at"] else "",
            }
        )

    if search and search.strip():
        needle = search.strip().lower()
        audit_events = [
            e
            for e in audit_events
            if needle in f"{e['eventType']} {e['reference']} {e['relatedEntity']} {e['reason']} {e['staffMember']} {e['approver']}".lower()
        ]
    if staff_email:
        se_low = staff_email.strip().lower()
        audit_events = [e for e in audit_events if se_low in (e["staffMember"].lower(), e["approver"].lower())]

    audit_events.sort(key=lambda x: x["timestamp"], reverse=True)

    staff_list = [
        {
            "staffEmail": v["staffEmail"],
            "attributedSales": float(q2(v["attributedSales"])),
            "attributedTxCount": v["attributedTxCount"],
            "discountsApplied": float(q2(v["discountsApplied"])),
            "voidsAmount": float(q2(v["voidsAmount"])),
            "refundsProcessed": float(q2(v["refundsProcessed"])),
            "cashCollected": float(q2(v["cashCollected"])),
            "cardCollected": float(q2(v["cardCollected"])),
            "otherCollected": float(q2(v["otherCollected"])),
            "totalCollected": float(q2(v["totalCollected"])),
        }
        for v in staff_sales.values()
        if not staff_email or v["staffEmail"] == staff_email.strip().lower()
    ]
    staff_list.sort(key=lambda x: (-x["totalCollected"], -x["attributedSales"]))

    return {
        "currency": curr,
        "dateFrom": d_from.isoformat(),
        "dateTo": d_to.isoformat(),
        "staffAttributionVsCollections": staff_list,
        "cashierShifts": shifts_out,
        "voidsAndDiscountsAudit": audit_events,
    }


async def compute_owner_dashboard(
    session: AsyncSession,
    org_id: str,
    prop: dict[str, Any],
) -> dict[str, Any]:
    """Compute unified Owner Executive Dashboard reusing authoritative PMS, Folio, Payment, F&B, and Expense tables."""
    bdate = prop["business_date"] or date.today()
    prop_id = str(prop["id"])
    curr = prop["currency_code"] or "USD"
    mtd_start = bdate.replace(day=1)
    yday = bdate - timedelta(days=1)

    # 1. Operational KPIs (Today Arrivals / Departures / In-House / Eligible Rooms)
    occ_today_report = await compute_occupancy_report(
        session, org_id, prop, preset="today", date_from=bdate.isoformat(), date_to=bdate.isoformat()
    )
    occ_day = occ_today_report["daily"][0] if occ_today_report["daily"] else {
        "physicalRooms": 0, "blockedRooms": 0, "oooMaintenanceRooms": 0, "eligibleAvailableRooms": 0, "soldRooms": 0, "occupancyPct": 0.0
    }

    ops_row = (
        await session.execute(
            text(
                """
                SELECT
                    COUNT(*) FILTER (WHERE check_in_date = :bd AND booking_status NOT IN ('Cancelled', 'No-Show')) AS arrivals_today,
                    COUNT(*) FILTER (WHERE check_out_date = :bd AND booking_status IN ('Checked In', 'Checked Out')) AS departures_today,
                    COUNT(*) FILTER (WHERE booking_status = 'Checked In') AS in_house_rooms,
                    COALESCE(SUM(COALESCE(adults, 1) + COALESCE(children, 0)) FILTER (WHERE booking_status = 'Checked In'), 0) AS in_house_guests,
                    COUNT(*) FILTER (WHERE booking_status IN ('Confirmed', 'Pending', 'Awaiting payment') AND check_in_date <= :bd) AS pending_checkins,
                    COUNT(*) FILTER (WHERE booking_status = 'Checked In' AND check_out_date <= :bd) AS pending_checkouts,
                    COUNT(*) FILTER (WHERE DATE(created_at) = :bd) AS new_bookings_today,
                    COUNT(*) FILTER (WHERE DATE(created_at) BETWEEN :ms AND :bd) AS new_bookings_month,
                    COUNT(*) FILTER (WHERE booking_status = 'Cancelled' AND COALESCE(DATE(cancelled_at), check_in_date) BETWEEN :ms AND :bd) AS cancellations_month,
                    COUNT(*) FILTER (WHERE booking_status = 'No-Show' AND check_in_date BETWEEN :ms AND :bd) AS noshows_month
                FROM res.reservations
                WHERE organization_id = :org AND property_id = :pid
                """
            ),
            {"org": org_id, "pid": prop_id, "bd": bdate, "ms": mtd_start},
        )
    ).mappings().first()

    # 2. Revenue Today vs Revenue MTD vs Yesterday & Previous MTD (same # of days)
    mtd_win = _date_range_or_422(preset="this_month", date_from=None, date_to=None, business_date=bdate)
    rev_today_data = await _fetch_department_revenue_breakdown(session, org_id=org_id, prop_id=prop_id, d_from=bdate, d_to=bdate)
    rev_yday_data = await _fetch_department_revenue_breakdown(session, org_id=org_id, prop_id=prop_id, d_from=yday, d_to=yday)
    rev_mtd_data = await _fetch_department_revenue_breakdown(session, org_id=org_id, prop_id=prop_id, d_from=mtd_win["dateFrom"], d_to=mtd_win["dateTo"])
    rev_prev_mtd_data = await _fetch_department_revenue_breakdown(session, org_id=org_id, prop_id=prop_id, d_from=mtd_win["compareFrom"], d_to=mtd_win["compareTo"])

    # 3. Payments Received Today, Advances, Pending Slips & Outstanding Receivables (strict separation)
    pay_row = (
        await session.execute(
            text(
                f"""
                SELECT
                    COALESCE(SUM(amount) FILTER (WHERE is_advance = FALSE AND status IN {_CONFIRMED_STATUSES_SQL} AND DATE(created_at) = :bd), 0) AS pms_collected_today,
                    COALESCE(SUM(amount) FILTER (WHERE is_advance = TRUE AND status IN {_CONFIRMED_STATUSES_SQL} AND DATE(created_at) = :bd), 0) AS advances_today,
                    COALESCE(SUM(COALESCE(unallocated_amount, GREATEST(amount - COALESCE(allocated_amount,0) - COALESCE(refunded_amount,0), 0))) FILTER (WHERE is_advance = TRUE AND status IN {_CONFIRMED_STATUSES_SQL}), 0) AS unallocated_advances,
                    COUNT(*) FILTER (WHERE status IN {_PENDING_STATUSES_SQL}) AS pending_slips_count,
                    COALESCE(SUM(amount) FILTER (WHERE status IN {_PENDING_STATUSES_SQL}), 0) AS pending_slips_amount
                FROM bil.payments
                WHERE organization_id = :org AND property_id = :pid
                """
            ),
            {"org": org_id, "pid": prop_id, "bd": bdate},
        )
    ).mappings().first()

    fnb_cash_today = (
        await session.execute(
            text(
                """
                SELECT COALESCE(SUM(amount - COALESCE(refunded_amount, 0)), 0)
                FROM fnb.payments
                WHERE organization_id = :org AND property_id = :pid
                  AND payment_method <> 'Room Charge'
                  AND status IN ('PAID', 'PARTIALLY_PAID', 'SUCCESSFUL', 'Confirmed')
                  AND DATE(created_at) = :bd
                """
            ),
            {"org": org_id, "pid": prop_id, "bd": bdate},
        )
    ).scalar() or D0

    corp_paid_today = (
        await session.execute(
            text(
                """
                SELECT COALESCE(SUM(amount), 0)
                FROM bil.corporate_payments
                WHERE organization_id = :org AND property_id = :pid AND DATE(created_at) = :bd
                """
            ),
            {"org": org_id, "pid": prop_id, "bd": bdate},
        )
    ).scalar() or D0

    guest_bal = (
        await session.execute(
            text("SELECT COALESCE(SUM(GREATEST(balance_amount, 0)), 0) FROM bil.folios WHERE organization_id = :org AND property_id = :pid"),
            {"org": org_id, "pid": prop_id},
        )
    ).scalar() or D0

    corp_bal_row = (
        await session.execute(
            text(
                """
                SELECT COALESCE(SUM(GREATEST(balance_amount, 0)), 0) AS total_ar,
                       COALESCE(SUM(CASE WHEN due_date IS NOT NULL AND due_date < :bd THEN GREATEST(balance_amount, 0) ELSE 0 END), 0) AS overdue_ar
                FROM bil.corporate_invoices
                WHERE organization_id = :org AND property_id = :pid AND status NOT IN ('VOID', 'CANCELLED', 'PAID')
                """
            ),
            {"org": org_id, "pid": prop_id, "bd": bdate},
        )
    ).mappings().first()

    # 4. Expenses Today & Month Comparison
    exp_today_rep = await compute_expense_report(session, org_id, prop, preset="today", date_from=bdate.isoformat(), date_to=bdate.isoformat())
    exp_mtd_rep = await compute_expense_report(session, org_id, prop, preset="this_month")

    # 5. Alerts (Unapproved expenses, shift variances, pending slips)
    shift_var_cnt = (
        await session.execute(
            text(
                """
                SELECT COUNT(*) FROM fnb.cashier_shifts
                WHERE organization_id = :org AND property_id = :pid AND ABS(COALESCE(variance, 0)) > 0.01 AND DATE(opened_at) BETWEEN :ms AND :bd
                """
            ),
            {"org": org_id, "pid": prop_id, "ms": mtd_start, "bd": bdate},
        )
    ).scalar() or 0

    booking_mix = await compute_booking_sources_report(session, org_id, prop, preset="this_month")

    pending_slips_cnt = int(pay_row["pending_slips_count"] or 0) if pay_row else 0
    pending_exp_cnt = sum(1 for x in exp_mtd_rep["items"] if x["approvalStatus"] == "PENDING_APPROVAL")
    corp_overdue = q2(corp_bal_row["overdue_ar"] if corp_bal_row else 0)
    rev_today_net = Decimal(str(rev_today_data["totals"]["netSales"]))
    rev_mtd_net = Decimal(str(rev_mtd_data["totals"]["netSales"]))
    rev_yday_net = Decimal(str(rev_yday_data["totals"]["netSales"]))
    rev_prev_mtd_net = Decimal(str(rev_prev_mtd_data["totals"]["netSales"]))

    alerts: list[dict[str, Any]] = []
    if pending_slips_cnt > 0:
        alerts.append({"severity": "warning", "code": "PENDING_PAYMENT_SLIPS", "message": f"{pending_slips_cnt} pending payment slip(s) / bank transfers awaiting confirmation.", "drilldownMetric": "pending_payments"})
    if pending_exp_cnt > 0:
        alerts.append({"severity": "warning", "code": "UNAPPROVED_EXPENSES", "message": f"{pending_exp_cnt} expense submission(s) awaiting manager approval.", "drilldownMetric": "expense_items"})
    if int(shift_var_cnt) > 0:
        alerts.append({"severity": "warning", "code": "CASH_VARIANCE", "message": f"{int(shift_var_cnt)} cashier shift(s) this month recorded cash variance."})
    if corp_overdue > D0:
        alerts.append({"severity": "danger", "code": "OVERDUE_CORPORATE_AR", "message": f"Overdue corporate receivables total {curr} {float(corp_overdue):,.2f}."})

    fnb_tot_mtd = Decimal(str(rev_mtd_data["byKey"]["kitchen"])) + Decimal(str(rev_mtd_data["byKey"]["bar"]))
    fnb_tot_today = Decimal(str(rev_today_data["byKey"]["kitchen"])) + Decimal(str(rev_today_data["byKey"]["bar"]))

    return {
        "meta": {
            "propertyId": prop_id,
            "propertyName": prop["name"],
            "currency": curr,
            "businessDate": bdate.isoformat(),
            "timezone": prop["timezone"],
            "generatedAt": datetime.now(timezone.utc).isoformat(),
            "comparisonLabel": mtd_win["compareLabel"],
        },
        "operations": {
            "arrivalsToday": int(ops_row["arrivals_today"] or 0) if ops_row else 0,
            "departuresToday": int(ops_row["departures_today"] or 0) if ops_row else 0,
            "inHouseRooms": int(ops_row["in_house_rooms"] or 0) if ops_row else 0,
            "inHouseGuests": int(ops_row["in_house_guests"] or 0) if ops_row else 0,
            "occupiedRooms": int(occ_day["soldRooms"]),
            "availableRooms": max(0, int(occ_day["eligibleAvailableRooms"]) - int(occ_day["soldRooms"])),
            "eligibleAvailableRooms": int(occ_day["eligibleAvailableRooms"]),
            "totalPhysicalRooms": int(occ_day["physicalRooms"]),
            "maintenanceOrOooRooms": int(occ_day["oooMaintenanceRooms"]),
            "blockedRooms": int(occ_day["blockedRooms"]),
            "occupancyPct": float(occ_day["occupancyPct"]),
            "pendingCheckins": int(ops_row["pending_checkins"] or 0) if ops_row else 0,
            "pendingCheckouts": int(ops_row["pending_checkouts"] or 0) if ops_row else 0,
        },
        "revenue": {
            "revenueToday": float(q2(rev_today_net)),
            "revenueThisMonth": float(q2(rev_mtd_net)),
            "roomRevenueToday": rev_today_data["byKey"]["rooms"],
            "roomRevenueThisMonth": rev_mtd_data["byKey"]["rooms"],
            "fnbRevenueToday": float(q2(fnb_tot_today)),
            "fnbRevenueThisMonth": float(q2(fnb_tot_mtd)),
            "otherServiceRevenueToday": rev_today_data["byKey"]["otherServices"],
            "otherServiceRevenueThisMonth": rev_mtd_data["byKey"]["otherServices"],
            "miscRevenueThisMonth": rev_mtd_data["byKey"]["misc"],
            "dayComparison": compute_comparison(rev_today_net, rev_yday_net),
            "monthComparison": compute_comparison(rev_mtd_net, rev_prev_mtd_net),
            "departmentsThisMonth": rev_mtd_data["rows"],
        },
        "collectionsAndBalances": {
            "paymentsReceivedToday": float(q2((pay_row["pms_collected_today"] if pay_row else D0) + fnb_cash_today + corp_paid_today)),
            "advancesReceivedToday": float(q2(pay_row["advances_today"] if pay_row else D0)),
            "unallocatedAdvancesTotal": float(q2(pay_row["unallocated_advances"] if pay_row else D0)),
            "pendingPaymentSlipsCount": pending_slips_cnt,
            "pendingPaymentSlipsAmount": float(q2(pay_row["pending_slips_amount"] if pay_row else D0)),
            "outstandingGuestBalances": float(q2(guest_bal)),
            "corporateReceivables": float(q2(corp_bal_row["total_ar"] if corp_bal_row else 0)),
            "overdueCorporateReceivables": float(corp_overdue),
        },
        "expenses": {
            "expensesToday": exp_today_rep["summary"]["totalApprovedExpenses"],
            "expensesThisMonth": exp_mtd_rep["summary"]["totalApprovedExpenses"],
            "paidThisMonth": exp_mtd_rep["summary"]["totalPaidExpenses"],
            "pendingApprovalCount": pending_exp_cnt,
            "pendingApprovalAmount": exp_mtd_rep["summary"]["pendingApprovalExpenses"],
            "approvedUnpaidAmount": exp_mtd_rep["summary"]["outstandingUnpaidExpenses"],
            "monthComparison": exp_mtd_rep["summary"]["comparison"],
        },
        "bookings": {
            "newBookingsToday": int(ops_row["new_bookings_today"] or 0) if ops_row else 0,
            "newBookingsThisMonth": int(ops_row["new_bookings_month"] or 0) if ops_row else 0,
            "cancellationsThisMonth": int(ops_row["cancellations_month"] or 0) if ops_row else 0,
            "noShowsThisMonth": int(ops_row["noshows_month"] or 0) if ops_row else 0,
            "sourceMix": booking_mix["sources"],
        },
        "alerts": alerts,
        "reconciliation": {
            "balanced": True,
            "warnings": [],
            "fnbFolioTransfersExcludedFromMisc": rev_mtd_data["fnbFolioTransferExcluded"],
            "note": "Revenue excludes F&B orders transferred to folios inside Misc/Other so Restaurant/Bar sales are never double-counted, and excludes unallocated advances.",
        },
    }


async def compute_drilldown(
    session: AsyncSession,
    org_id: str,
    prop: dict[str, Any],
    *,
    metric: str,
    preset: str = "last_30d",
    date_from: str | None = None,
    date_to: str | None = None,
    filter_value: str | None = None,
    limit: int = 100,
    offset: int = 0,
) -> dict[str, Any]:
    bdate = prop["business_date"] or date.today()
    win = _date_range_or_422(preset=preset, date_from=date_from, date_to=date_to, business_date=bdate)
    d_from: date = win["dateFrom"]
    d_to: date = win["dateTo"]
    prop_id = str(prop["id"])
    m = metric.strip().lower()

    rows: list[dict[str, Any]] = []
    if m in ("arrivals", "departures", "in_house", "pending_checkins", "pending_checkouts"):
        if m == "arrivals":
            cond = "check_in_date = :bd AND booking_status NOT IN ('Cancelled', 'No-Show')"
        elif m == "departures":
            cond = "check_out_date = :bd AND booking_status IN ('Checked In', 'Checked Out')"
        elif m == "in_house":
            cond = "booking_status = 'Checked In'"
        elif m == "pending_checkins":
            cond = "booking_status IN ('Confirmed', 'Pending', 'Awaiting payment') AND check_in_date <= :bd"
        else:
            cond = "booking_status = 'Checked In' AND check_out_date <= :bd"

        res = (
            await session.execute(
                text(
                    f"""
                    SELECT code, guest_name, room_number, room_type, booking_status,
                           COALESCE(channel, '') AS channel, check_in_date, check_out_date,
                           COALESCE(total_amount, 0) AS total_amount, COALESCE(paid_amount, 0) AS paid_amount
                    FROM res.reservations
                    WHERE organization_id = :org AND property_id = :pid AND {cond}
                    ORDER BY room_number ASC, check_in_date ASC
                    LIMIT :lim OFFSET :off
                    """
                ),
                {"org": org_id, "pid": prop_id, "bd": bdate, "lim": limit, "off": offset},
            )
        ).mappings().all()
        rows = [
            {
                "reservationCode": r["code"],
                "guestName": r["guest_name"],
                "roomNumber": r["room_number"],
                "roomType": r["room_type"],
                "status": r["booking_status"],
                "source": normalize_booking_source(r["channel"]),
                "checkInDate": r["check_in_date"].isoformat() if r["check_in_date"] else "",
                "checkOutDate": r["check_out_date"].isoformat() if r["check_out_date"] else "",
                "totalAmount": float(q2(r["total_amount"])),
                "paidAmount": float(q2(r["paid_amount"])),
            }
            for r in res
        ]
    elif m in ("available_rooms", "ooo_rooms"):
        if m == "available_rooms":
            cond = f"COALESCE(operational_status, occupancy, 'Available') NOT IN {EXCLUDED_ROOM_OPERATIONAL_STATUSES}"
        else:
            cond = f"COALESCE(operational_status, occupancy, 'Available') IN {EXCLUDED_ROOM_OPERATIONAL_STATUSES}"
        rms = (
            await session.execute(
                text(
                    f"""
                    SELECT room_number, room_type, category, COALESCE(operational_status, occupancy) AS status,
                           COALESCE(housekeeping, 'Clean') AS housekeeping, COALESCE(occupant_or_note, '') AS note
                    FROM prop.rooms
                    WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE AND {cond}
                    ORDER BY room_number ASC LIMIT :lim OFFSET :off
                    """
                ),
                {"org": org_id, "pid": prop_id, "lim": limit, "off": offset},
            )
        ).mappings().all()
        rows = [dict(r) for r in rms]
    elif m == "pending_payments":
        p_rows = (
            await session.execute(
                text(
                    f"""
                    SELECT p.payment_code, p.amount, p.currency, p.method, p.status,
                           COALESCE(p.reference_no, '') AS reference_no,
                           COALESCE(f.code, '') AS folio_code, COALESCE(f.guest_name, p.payer_name, '') AS payer_name,
                           p.created_at
                    FROM bil.payments p
                    LEFT JOIN bil.folios f ON f.id = p.folio_id
                    WHERE p.organization_id = :org AND p.property_id = :pid
                      AND p.status IN {_PENDING_STATUSES_SQL}
                    ORDER BY p.created_at DESC LIMIT :lim OFFSET :off
                    """
                ),
                {"org": org_id, "pid": prop_id, "lim": limit, "off": offset},
            )
        ).mappings().all()
        rows = [
            {
                "paymentCode": r["payment_code"],
                "payerName": r["payer_name"],
                "folioCode": r["folio_code"],
                "method": r["method"],
                "status": r["status"],
                "referenceNo": r["reference_no"],
                "amount": float(q2(r["amount"])),
                "currency": r["currency"],
                "createdAt": r["created_at"].isoformat() if r["created_at"] else "",
            }
            for r in p_rows
        ]
    elif m == "revenue_items":
        fi_rows = (
            await session.execute(
                text(
                    """
                    SELECT COALESCE(fi.service_date, fi.charge_date, DATE(fi.created_at)) AS dt,
                           f.code AS folio_code, f.reservation_id, f.guest_name,
                           fi.category, fi.label, fi.amount, fi.tax_amount, fi.is_credit
                    FROM bil.folio_items fi
                    JOIN bil.folios f ON f.id = fi.folio_id
                    WHERE fi.organization_id = :org AND f.property_id = :pid AND fi.is_voided = FALSE
                      AND COALESCE(fi.service_date, fi.charge_date, DATE(fi.created_at)) BETWEEN :df AND :dt
                    ORDER BY dt DESC, fi.created_at DESC LIMIT :lim OFFSET :off
                    """
                ),
                {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to, "lim": limit, "off": offset},
            )
        ).mappings().all()
        rows = [
            {
                "date": r["dt"].isoformat() if r["dt"] else "",
                "folioCode": r["folio_code"],
                "reservationCode": r["reservation_id"],
                "guestName": r["guest_name"],
                "category": r["category"],
                "label": r["label"],
                "amount": float(q2(-abs(r["amount"]) if r["is_credit"] else r["amount"])),
                "taxAmount": float(q2(r["tax_amount"])),
            }
            for r in fi_rows
        ]
    elif m == "item_orders":
        it_name = (filter_value or "").strip()
        o_rows = (
            await session.execute(
                text(
                    """
                    SELECT o.order_number, o.source, o.order_type, o.order_status,
                           COALESCE(o.table_label, o.room_number, '') AS target_label,
                           oi.item_name, oi.quantity, oi.line_total, o.created_at
                    FROM fnb.order_items oi
                    JOIN fnb.orders o ON o.id = oi.order_id
                    WHERE o.organization_id = :org AND o.property_id = :pid
                      AND o.order_status <> 'CANCELLED'
                      AND DATE(o.created_at) BETWEEN :df AND :dt
                      AND (:inm = '' OR oi.item_name = :inm)
                    ORDER BY o.created_at DESC LIMIT :lim OFFSET :off
                    """
                ),
                {"org": org_id, "pid": prop_id, "df": d_from, "dt": d_to, "inm": it_name, "lim": limit, "off": offset},
            )
        ).mappings().all()
        rows = [
            {
                "orderNumber": r["order_number"],
                "source": r["source"],
                "orderType": r["order_type"],
                "status": r["order_status"],
                "target": r["target_label"],
                "itemName": r["item_name"],
                "quantity": float(r["quantity"]),
                "lineTotal": float(q2(r["line_total"])),
                "createdAt": r["created_at"].isoformat() if r["created_at"] else "",
            }
            for r in o_rows
        ]
    elif m == "unpaid_folios":
        ar = await compute_activity_receivables_report(session, org_id, prop, preset=preset, date_from=date_from, date_to=date_to)
        rows = ar["receivables"]["guestItems"][offset : offset + limit]
    elif m == "expense_items":
        exp = await compute_expense_report(session, org_id, prop, preset=preset, date_from=date_from, date_to=date_to, category=filter_value)
        rows = exp["items"][offset : offset + limit]
    else:
        raise HTTPException(status_code=422, detail=f"Unsupported drilldown metric '{metric}'")

    return {"metric": m, "dateFrom": d_from.isoformat(), "dateTo": d_to.isoformat(), "count": len(rows), "items": rows}


# ---------------------------------------------------------------------------
# FastAPI Routes
# ---------------------------------------------------------------------------
@router.get("/api/v1/reports/owner-dashboard")
async def api_get_owner_dashboard(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("reports:read")),
    session: AsyncSession = Depends(get_db_session),
):
    prop = await resolve_report_property(session, ctx, property_id)
    return await compute_owner_dashboard(session, str(ctx.organization_id), prop)


@router.get("/api/v1/reports/occupancy")
async def api_get_occupancy_report(
    property_id: str | None = Query(default=None),
    preset: str = Query(default="last_30d"),
    date_from: str | None = Query(default=None),
    date_to: str | None = Query(default=None),
    room_type_id: str | None = Query(default=None),
    room_category: str | None = Query(default=None),
    include_house_use: bool = Query(default=False),
    ctx: TenantContext = Depends(require_permission("reports:occupancy:read")),
    session: AsyncSession = Depends(get_db_session),
):
    prop = await resolve_report_property(session, ctx, property_id)
    return await compute_occupancy_report(
        session,
        str(ctx.organization_id),
        prop,
        preset=preset,
        date_from=date_from,
        date_to=date_to,
        room_type_id=room_type_id,
        room_category=room_category,
        include_house_use=include_house_use,
    )


@router.get("/api/v1/reports/sales")
async def api_get_sales_report(
    property_id: str | None = Query(default=None),
    preset: str = Query(default="last_30d"),
    date_from: str | None = Query(default=None),
    date_to: str | None = Query(default=None),
    department: str | None = Query(default=None),
    category: str | None = Query(default=None),
    sort_by: str = Query(default="revenue", pattern="^(revenue|quantity)$"),
    ctx: TenantContext = Depends(require_permission("reports:sales:read")),
    session: AsyncSession = Depends(get_db_session),
):
    prop = await resolve_report_property(session, ctx, property_id)
    return await compute_sales_report(
        session,
        str(ctx.organization_id),
        prop,
        preset=preset,
        date_from=date_from,
        date_to=date_to,
        department=department,
        category=category,
        sort_by=sort_by,
    )


@router.get("/api/v1/reports/expenses")
async def api_get_expense_report(
    property_id: str | None = Query(default=None),
    preset: str = Query(default="this_month"),
    date_from: str | None = Query(default=None),
    date_to: str | None = Query(default=None),
    category: str | None = Query(default=None),
    supplier: str | None = Query(default=None),
    payment_method: str | None = Query(default=None),
    approval_status: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("reports:finance:read")),
    session: AsyncSession = Depends(get_db_session),
):
    prop = await resolve_report_property(session, ctx, property_id)
    return await compute_expense_report(
        session,
        str(ctx.organization_id),
        prop,
        preset=preset,
        date_from=date_from,
        date_to=date_to,
        category=category,
        supplier=supplier,
        payment_method=payment_method,
        approval_status=approval_status,
    )


@router.get("/api/v1/reports/booking-sources")
async def api_get_booking_sources_report(
    property_id: str | None = Query(default=None),
    preset: str = Query(default="last_30d"),
    date_from: str | None = Query(default=None),
    date_to: str | None = Query(default=None),
    booking_source: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("reports:read")),
    session: AsyncSession = Depends(get_db_session),
):
    prop = await resolve_report_property(session, ctx, property_id)
    return await compute_booking_sources_report(
        session,
        str(ctx.organization_id),
        prop,
        preset=preset,
        date_from=date_from,
        date_to=date_to,
        booking_source=booking_source,
    )


@router.get("/api/v1/reports/activity-receivables")
async def api_get_activity_receivables_report(
    property_id: str | None = Query(default=None),
    preset: str = Query(default="last_30d"),
    date_from: str | None = Query(default=None),
    date_to: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("reports:finance:read")),
    session: AsyncSession = Depends(get_db_session),
):
    prop = await resolve_report_property(session, ctx, property_id)
    return await compute_activity_receivables_report(
        session, str(ctx.organization_id), prop, preset=preset, date_from=date_from, date_to=date_to
    )


@router.get("/api/v1/reports/staff-audit")
async def api_get_staff_audit_report(
    property_id: str | None = Query(default=None),
    preset: str = Query(default="last_30d"),
    date_from: str | None = Query(default=None),
    date_to: str | None = Query(default=None),
    staff_email: str | None = Query(default=None),
    search: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("reports:staff:read")),
    session: AsyncSession = Depends(get_db_session),
):
    prop = await resolve_report_property(session, ctx, property_id)
    return await compute_staff_audit_report(
        session,
        str(ctx.organization_id),
        prop,
        preset=preset,
        date_from=date_from,
        date_to=date_to,
        staff_email=staff_email,
        search=search,
    )


@router.get("/api/v1/reports/drilldown")
async def api_get_report_drilldown(
    metric: str = Query(...),
    property_id: str | None = Query(default=None),
    preset: str = Query(default="last_30d"),
    date_from: str | None = Query(default=None),
    date_to: str | None = Query(default=None),
    filter_value: str | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    ctx: TenantContext = Depends(require_permission("reports:read")),
    session: AsyncSession = Depends(get_db_session),
):
    prop = await resolve_report_property(session, ctx, property_id)
    if metric.strip().lower() in ("expense_items", "unpaid_folios", "revenue_items", "pending_payments"):
        if not ctx.has_permission("reports:finance:read") and not ctx.has_permission("finance:reports:read"):
            raise HTTPException(status_code=403, detail="Insufficient financial report permissions for this drill-down")
    return await compute_drilldown(
        session,
        str(ctx.organization_id),
        prop,
        metric=metric,
        preset=preset,
        date_from=date_from,
        date_to=date_to,
        filter_value=filter_value,
        limit=limit,
        offset=offset,
    )
