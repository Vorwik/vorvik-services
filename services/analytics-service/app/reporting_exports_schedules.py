"""VORWIK PMS Requirement 4.7 — PDF/Excel Exports & Scheduled Daily Owner Summaries."""

from __future__ import annotations

import base64
import json
import os
from datetime import date, datetime, timezone
from typing import Any
from uuid import uuid4

import httpx
from fastapi import APIRouter, BackgroundTasks, Depends, Header, HTTPException, Query, Request, Response, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.database import AsyncSessionLocal, get_db_session, set_tenant_rls_context
from vorvik_shared.email import _shell, send_email
from vorvik_shared.finance_domain import build_csv_bytes, build_xlsx_bytes
from vorvik_shared.media_storage import load_accommodation_image, store_finance_attachment
from vorvik_shared.phase31_reports_schema import ensure_phase31_reports_schema
from vorvik_shared.reporting_domain import q2, render_executive_report_pdf
from vorvik_shared.security import TenantContext, decode_access_token, require_permission

from reporting_engine import (
    compute_activity_receivables_report,
    compute_booking_sources_report,
    compute_expense_report,
    compute_occupancy_report,
    compute_owner_dashboard,
    compute_sales_report,
    compute_staff_audit_report,
    resolve_report_property,
)

router = APIRouter(tags=["reports-exports-schedules"])

REPORT_TYPES = {
    "owner_summary",
    "occupancy",
    "sales",
    "expenses",
    "booking_sources",
    "activity_receivables",
    "staff_audit",
}


def _client_ip(request: Request) -> str:
    fwd = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    return fwd or (request.client.host if request.client else "unknown")


# ---------------------------------------------------------------------------
# Request Models
# ---------------------------------------------------------------------------
class ReportExportRequest(BaseModel):
    propertyId: str | None = None
    reportType: str = Field(pattern="^(owner_summary|occupancy|sales|expenses|booking_sources|activity_receivables|staff_audit)$")
    exportFormat: str = Field(default="pdf", pattern="^(pdf|xlsx|csv)$")
    preset: str = Field(default="last_30d")
    dateFrom: str | None = None
    dateTo: str | None = None
    roomTypeId: str | None = None
    department: str | None = None
    category: str | None = None
    bookingSource: str | None = None
    supplier: str | None = None
    paymentMethod: str | None = None
    staffEmail: str | None = None
    search: str | None = None
    asyncBackground: bool = Field(default=False)


class ScheduleUpsertRequest(BaseModel):
    propertyId: str | None = None
    scheduleName: str = Field(default="Daily Owner Summary", min_length=2, max_length=120)
    enabled: bool = True
    deliveryChannel: str = Field(default="email", pattern="^(email|whatsapp|both)$")
    recipientEmails: list[str] = Field(default_factory=list)
    recipientWhatsapp: str = Field(default="", max_length=64)
    whatsappConsent: bool = True
    deliveryTime: str = Field(default="08:00", pattern="^([01]\\d|2[0-3]):[0-5]\\d$")
    timezone: str | None = None
    includePdf: bool = True
    currencyCode: str | None = None
    sectionsConfig: dict[str, bool] = Field(
        default_factory=lambda: {"operations": True, "financial": True, "sales": True, "reservations": True, "alerts": True}
    )


class SchedulePatchRequest(BaseModel):
    scheduleName: str | None = Field(default=None, min_length=2, max_length=120)
    enabled: bool | None = None
    deliveryChannel: str | None = Field(default=None, pattern="^(email|whatsapp|both)$")
    recipientEmails: list[str] | None = None
    recipientWhatsapp: str | None = Field(default=None, max_length=64)
    whatsappConsent: bool | None = None
    deliveryTime: str | None = Field(default=None, pattern="^([01]\\d|2[0-3]):[0-5]\\d$")
    timezone: str | None = None
    includePdf: bool | None = None
    sectionsConfig: dict[str, bool] | None = None


async def _build_report_export_artifacts(
    session: AsyncSession,
    *,
    org_id: str,
    prop: dict[str, Any],
    req: ReportExportRequest,
) -> tuple[bytes, str, str, str, int, dict[str, Any]]:
    """
    Generate PDF / XLSX / CSV bytes strictly from the authoritative backend reporting engine
    so exports always match on-screen totals and filters.
    """
    prop_name = prop["name"]
    curr = prop["currency_code"] or "USD"
    bdate = prop["business_date"] or date.today()
    filters_desc_parts: list[str] = []
    for lbl, val in (
        ("RoomType", req.roomTypeId),
        ("Dept", req.department),
        ("Category", req.category),
        ("Source", req.bookingSource),
        ("Supplier", req.supplier),
        ("PayMethod", req.paymentMethod),
        ("Staff", req.staffEmail),
        ("Search", req.search),
    ):
        if val:
            filters_desc_parts.append(f"{lbl}={val}")
    filters_label = ", ".join(filters_desc_parts) if filters_desc_parts else "All Records"

    pdf_title = "Executive Report"
    period_label = req.preset
    kpis: list[tuple[str, str]] = []
    pdf_sections: list[dict[str, Any]] = []
    xlsx_sheets: list[dict[str, Any]] = []
    summary_snapshot: dict[str, Any] = {}

    rt = req.reportType
    if rt == "owner_summary":
        d = await compute_owner_dashboard(session, org_id, prop)
        ops = d["operations"]
        rev = d["revenue"]
        col = d["collectionsAndBalances"]
        exp = d["expenses"]
        pdf_title = "Owner Executive Daily Summary"
        period_label = f"Business Date: {d['meta']['businessDate']}"
        kpis = [
            ("Occupancy Today", f"{ops['occupancyPct']}% ({ops['occupiedRooms']}/{ops['eligibleAvailableRooms']})"),
            ("Revenue Today", f"{curr} {rev['revenueToday']:,.2f}"),
            ("Payments Today", f"{curr} {col['paymentsReceivedToday']:,.2f}"),
            ("Guest + Corp AR", f"{curr} {(col['outstandingGuestBalances'] + col['corporateReceivables']):,.2f}"),
        ]
        summary_snapshot = {"revenueToday": rev["revenueToday"], "revenueThisMonth": rev["revenueThisMonth"], "occupancyPct": ops["occupancyPct"]}
        dept_rows = [
            [x["department"], x["transactionCount"], x["grossSales"], x["discounts"], x["voidsAndRefunds"], x["netSales"]]
            for x in rev["departmentsThisMonth"]
        ]
        pdf_sections = [
            {
                "title": "Department Revenue (Month-to-Date)",
                "headers": ["Department", "Txns", "Gross", "Discounts", "Voids/Ref", "Net Sales"],
                "rows": dept_rows,
                "rightAlignCols": {1, 2, 3, 4, 5},
                "totalsRow": ["TOTAL MTD REVENUE", "", "", "", "", rev["revenueThisMonth"]],
            },
            {
                "title": "Financial Position (Revenue vs Cash vs Balances)",
                "headers": ["Metric", "Amount"],
                "rows": [
                    ["Revenue Today (Earned)", rev["revenueToday"]],
                    ["Payments Received Today (Cash/Card/Bank)", col["paymentsReceivedToday"]],
                    ["Advances Received Today", col["advancesReceivedToday"]],
                    ["Unallocated Advances Liability", col["unallocatedAdvancesTotal"]],
                    ["Pending Payment Slips", col["pendingPaymentSlipsAmount"]],
                    ["Outstanding Guest Folio Balances", col["outstandingGuestBalances"]],
                    ["Corporate Receivables", col["corporateReceivables"]],
                    ["Approved Expenses MTD", exp["expensesThisMonth"]],
                ],
                "rightAlignCols": {1},
            },
        ]
        xlsx_sheets = [
            {"name": "Owner Summary", "title": pdf_title, "subtitle": period_label, "headers": ["Metric", "Value"], "rows": pdf_sections[1]["rows"]},
            {"name": "Department MTD", "title": "Department Revenue MTD", "subtitle": period_label, "headers": pdf_sections[0]["headers"], "rows": dept_rows, "totalsRow": pdf_sections[0]["totalsRow"]},
        ]

    elif rt == "occupancy":
        d = await compute_occupancy_report(
            session, org_id, prop, preset=req.preset, date_from=req.dateFrom, date_to=req.dateTo, room_type_id=req.roomTypeId
        )
        s = d["summary"]
        pdf_title = "Occupancy, ADR & RevPAR Report"
        period_label = f"{d['dateFrom']} to {d['dateTo']}"
        kpis = [
            ("Occupancy %", f"{s['occupancyPct']}%"),
            ("Sold / Elig Nights", f"{s['soldRoomNights']} / {s['eligibleAvailableRoomNights']}"),
            ("ADR", f"{curr} {s['adr']:,.2f}"),
            ("RevPAR", f"{curr} {s['revpar']:,.2f}"),
        ]
        summary_snapshot = s
        daily_rows = [
            [x["date"], x["physicalRooms"], x["blockedRooms"], x["eligibleAvailableRooms"], x["soldRooms"], f"{x['occupancyPct']}%", x["roomRevenue"], x["adr"], x["revpar"]]
            for x in d["daily"]
        ]
        rt_rows = [
            [x["roomType"], x["eligibleAvailableRoomNights"], x["soldRoomNights"], f"{x['occupancyPct']}%", x["roomRevenue"], x["adr"], x["revpar"]]
            for x in d["byRoomType"]
        ]
        pdf_sections = [
            {
                "title": "Room Type Performance",
                "headers": ["Room Type", "Elig Nights", "Sold Nights", "Occ %", "Room Rev", "ADR", "RevPAR"],
                "rows": rt_rows,
                "rightAlignCols": {1, 2, 3, 4, 5, 6},
                "totalsRow": ["TOTAL", s["eligibleAvailableRoomNights"], s["soldRoomNights"], f"{s['occupancyPct']}%", s["roomRevenue"], s["adr"], s["revpar"]],
            },
            {
                "title": "Daily Occupancy, ADR & RevPAR",
                "headers": ["Date", "Phys", "Blocked", "Elig", "Sold", "Occ %", "Room Rev", "ADR", "RevPAR"],
                "rows": daily_rows,
                "rightAlignCols": {1, 2, 3, 4, 5, 6, 7, 8},
            },
        ]
        xlsx_sheets = [
            {"name": "Room Type Summary", "title": pdf_title, "subtitle": period_label, "headers": pdf_sections[0]["headers"], "rows": rt_rows, "totalsRow": pdf_sections[0]["totalsRow"]},
            {"name": "Daily Performance", "title": "Daily Occupancy & Yield", "subtitle": period_label, "headers": pdf_sections[1]["headers"], "rows": daily_rows},
        ]

    elif rt == "sales":
        d = await compute_sales_report(
            session, org_id, prop, preset=req.preset, date_from=req.dateFrom, date_to=req.dateTo, department=req.department, category=req.category
        )
        t = d["departmentTotals"]
        pdf_title = "Department & Item Sales Report"
        period_label = f"{d['dateFrom']} to {d['dateTo']}"
        kpis = [
            ("Gross Sales", f"{curr} {t['grossSales']:,.2f}"),
            ("Discounts", f"{curr} {t['discounts']:,.2f}"),
            ("Voids / Refunds", f"{curr} {t['voidsAndRefunds']:,.2f}"),
            ("Net Sales", f"{curr} {t['netSales']:,.2f}"),
        ]
        summary_snapshot = t
        dept_rows = [
            [x["department"], x["transactionCount"], x["grossSales"], x["discounts"], x["voidsAndRefunds"], x["taxAmount"], x["netSales"]]
            for x in d["departments"]
        ]
        item_rows = [
            [x["itemName"], x["category"], x["department"], x["qtySold"], x["grossSales"], x["discounts"], x["netSales"], x["avgSellingPrice"]]
            for x in d["items"]
        ]
        pdf_sections = [
            {
                "title": "Department Sales Breakdown (Excludes Folio F&B Duplicate Transfers)",
                "headers": ["Department", "Txns", "Gross", "Discounts", "Voids/Ref", "Tax", "Net Sales"],
                "rows": dept_rows,
                "rightAlignCols": {1, 2, 3, 4, 5, 6},
                "totalsRow": ["TOTAL", t["transactionCount"], t["grossSales"], t["discounts"], t["voidsAndRefunds"], t["taxAmount"], t["netSales"]],
            },
            {
                "title": "Item-Level Sales",
                "headers": ["Item Name", "Category", "Dept", "Qty Sold", "Gross", "Discounts", "Net Sales", "Avg Price"],
                "rows": item_rows,
                "rightAlignCols": {3, 4, 5, 6, 7},
            },
        ]
        xlsx_sheets = [
            {"name": "Department Sales", "title": pdf_title, "subtitle": period_label, "headers": pdf_sections[0]["headers"], "rows": dept_rows, "totalsRow": pdf_sections[0]["totalsRow"]},
            {"name": "Item Sales", "title": "Menu Item Performance", "subtitle": period_label, "headers": pdf_sections[1]["headers"], "rows": item_rows},
        ]

    elif rt == "expenses":
        d = await compute_expense_report(
            session, org_id, prop, preset=req.preset, date_from=req.dateFrom, date_to=req.dateTo, category=req.category, supplier=req.supplier, payment_method=req.paymentMethod
        )
        s = d["summary"]
        pdf_title = "Expense Analysis & Comparison Report"
        period_label = f"{d['dateFrom']} to {d['dateTo']} (vs {d['compareFrom']} to {d['compareTo']})"
        kpis = [
            ("Approved Expenses", f"{curr} {s['totalApprovedExpenses']:,.2f}"),
            ("Paid Expenses", f"{curr} {s['totalPaidExpenses']:,.2f}"),
            ("Unpaid Approved", f"{curr} {s['outstandingUnpaidExpenses']:,.2f}"),
            ("Pending Approval", f"{curr} {s['pendingApprovalExpenses']:,.2f}"),
        ]
        summary_snapshot = s
        cat_rows = [
            [x["category"], x["current"], x["previous"], x["delta"], f"{x['pctChange']}%" if x["comparable"] and x["pctChange"] is not None else "N/A (0 base)"]
            for x in d["byCategory"]
        ]
        exp_rows = [
            [x["expenseDate"], x["code"], x["category"], x["supplier"], x["paymentMethod"], x["approvalStatus"], x["paymentStatus"], x["amount"]]
            for x in d["items"]
        ]
        pdf_sections = [
            {
                "title": f"Category Breakdown ({d['compareLabel']})",
                "headers": ["Category", "Current", "Comparison", "Difference", "Change %"],
                "rows": cat_rows,
                "rightAlignCols": {1, 2, 3, 4},
                "totalsRow": ["TOTAL APPROVED", s["totalApprovedExpenses"], s["comparison"]["previous"], s["comparison"]["delta"], f"{s['comparison']['pctChange']}%" if s["comparison"]["comparable"] else "N/A"],
            },
            {
                "title": "Expense Records",
                "headers": ["Date", "Code", "Category", "Supplier", "Method", "Approval", "Paid", "Amount"],
                "rows": exp_rows,
                "rightAlignCols": {7},
            },
        ]
        xlsx_sheets = [
            {"name": "By Category", "title": pdf_title, "subtitle": period_label, "headers": pdf_sections[0]["headers"], "rows": cat_rows, "totalsRow": pdf_sections[0]["totalsRow"]},
            {"name": "Expense Ledger", "title": "Detailed Expenses", "subtitle": period_label, "headers": pdf_sections[1]["headers"], "rows": exp_rows},
        ]

    elif rt == "booking_sources":
        d = await compute_booking_sources_report(
            session, org_id, prop, preset=req.preset, date_from=req.dateFrom, date_to=req.dateTo, booking_source=req.bookingSource
        )
        pdf_title = "Booking Source Performance Report"
        period_label = f"{d['dateFrom']} to {d['dateTo']}"
        kpis = [
            ("Total Reservations", str(d["totalReservations"])),
            ("Total Room Revenue", f"{curr} {d['totalRoomRevenue']:,.2f}"),
            ("Active Channels", str(len(d["sources"]))),
        ]
        summary_snapshot = {"totalReservations": d["totalReservations"], "totalRoomRevenue": d["totalRoomRevenue"]}
        src_rows = [
            [x["source"], x["reservationsCount"], x["roomNights"], x["roomRevenue"], x["avgBookingValue"], x["avgLengthOfStay"], x["cancellationCount"], x["noShowCount"], f"{x['contributionPct']}%"]
            for x in d["sources"]
        ]
        hdrs = ["Booking Source", "Bookings", "Nights", "Room Rev", "Avg Value", "Avg LOS", "Cancellations", "No-Shows", "Share %"]
        pdf_sections = [{"title": "Bookings & Revenue by Channel", "headers": hdrs, "rows": src_rows, "rightAlignCols": {1, 2, 3, 4, 5, 6, 7, 8}}]
        xlsx_sheets = [{"name": "Booking Sources", "title": pdf_title, "subtitle": period_label, "headers": hdrs, "rows": src_rows}]

    elif rt == "activity_receivables":
        d = await compute_activity_receivables_report(session, org_id, prop, preset=req.preset, date_from=req.dateFrom, date_to=req.dateTo)
        pdf_title = "Cancellations, No-Shows, Advances & Receivables"
        period_label = f"{d['dateFrom']} to {d['dateTo']}"
        kpis = [
            ("Cancellations", f"{d['cancellations']['count']} ({d['cancellations']['cancelledRoomNights']} nts)"),
            ("No-Shows", str(d["noShows"]["count"])),
            ("Unallocated Adv", f"{curr} {d['advances']['unallocatedBalance']:,.2f}"),
            ("Total Receivables", f"{curr} {d['receivables']['totalOutstanding']:,.2f}"),
        ]
        summary_snapshot = {"totalOutstanding": d["receivables"]["totalOutstanding"], "unallocatedAdvances": d["advances"]["unallocatedBalance"]}
        rec_rows = [
            [x["payerType"], x["payerName"], x["documentNumber"], x["dueDate"], x["originalAmount"], x["paidAmount"], x["outstandingAmount"], x["daysOverdue"], x["ageingBucket"]]
            for x in (d["receivables"]["corporateInvoices"] + d["receivables"]["guestItems"])
        ]
        adv_rows = [
            [x["paymentCode"], x["date"], x["reservationCode"], x["guestName"], x["method"], x["amount"], x["allocatedAmount"], x["refundedAmount"], x["unallocatedBalance"]]
            for x in d["advances"]["items"]
        ]
        canc_rows = [
            [x["reservationCode"], x["guestName"], x["bookingSource"], x["cancellationDate"], x["roomNights"], x["reason"], x["refundAmount"], x["retainedCharge"]]
            for x in d["cancellations"]["items"]
        ]
        pdf_sections = [
            {"title": "Outstanding Receivables (Guest Folios & Corporate)", "headers": ["Type", "Payer", "Ref #", "Due Date", "Original", "Paid", "Outstanding", "Overdue d", "Bucket"], "rows": rec_rows, "rightAlignCols": {4, 5, 6, 7}},
            {"title": "Advance / Deposit Register", "headers": ["Code", "Date", "Res #", "Guest", "Method", "Received", "Allocated", "Refunded", "Unallocated"], "rows": adv_rows, "rightAlignCols": {5, 6, 7, 8}},
            {"title": "Cancellations", "headers": ["Res #", "Guest", "Source", "Cancel Date", "Nights", "Reason", "Refunded", "Retained Fee"], "rows": canc_rows, "rightAlignCols": {4, 6, 7}},
        ]
        xlsx_sheets = [
            {"name": "Receivables", "title": "Guest & Corporate Receivables", "subtitle": period_label, "headers": pdf_sections[0]["headers"], "rows": rec_rows},
            {"name": "Advances", "title": "Advance Payments", "subtitle": period_label, "headers": pdf_sections[1]["headers"], "rows": adv_rows},
            {"name": "Cancellations", "title": "Cancelled Reservations", "subtitle": period_label, "headers": pdf_sections[2]["headers"], "rows": canc_rows},
        ]

    else:  # staff_audit
        d = await compute_staff_audit_report(
            session, org_id, prop, preset=req.preset, date_from=req.dateFrom, date_to=req.dateTo, staff_email=req.staffEmail, search=req.search
        )
        pdf_title = "Staff Attribution, Cashier Shifts & Voids/Discounts Audit"
        period_label = f"{d['dateFrom']} to {d['dateTo']}"
        kpis = [
            ("Staff Members", str(len(d["staffAttributionVsCollections"]))),
            ("Cashier Shifts", str(len(d["cashierShifts"]))),
            ("Voids / Discounts", str(len(d["voidsAndDiscountsAudit"]))),
        ]
        summary_snapshot = {"shifts": len(d["cashierShifts"]), "auditEvents": len(d["voidsAndDiscountsAudit"])}
        st_rows = [
            [x["staffEmail"], x["attributedTxCount"], x["attributedSales"], x["discountsApplied"], x["voidsAmount"], x["cashCollected"], x["cardCollected"], x["totalCollected"]]
            for x in d["staffAttributionVsCollections"]
        ]
        sh_rows = [
            [x["shiftCode"], x["cashierEmail"], x["department"], x["status"], x["openingCash"], x["cashReceived"], x["cashPaidOut"], x["expectedClosingCash"], x["actualClosingCash"] if x["actualClosingCash"] is not None else "", x["variance"]]
            for x in d["cashierShifts"]
        ]
        au_rows = [
            [x["timestamp"][:16], x["eventType"], x["reference"], x["department"], x["staffMember"], x["approver"], x["originalAmount"], x["impactAmount"], x["reason"]]
            for x in d["voidsAndDiscountsAudit"]
        ]
        pdf_sections = [
            {"title": "Staff Sales Attribution vs Collections", "headers": ["Staff", "Orders", "Attr Sales", "Discounts", "Voids", "Cash Col", "Card Col", "Total Col"], "rows": st_rows, "rightAlignCols": {1, 2, 3, 4, 5, 6, 7}},
            {"title": "Cashier Shift Reconciliation", "headers": ["Shift #", "Cashier", "Dept", "Status", "Opening", "Cash In", "Paid Out", "Expected", "Actual", "Variance"], "rows": sh_rows, "rightAlignCols": {4, 5, 6, 7, 8, 9}},
            {"title": "Voids, Discounts & Refunds Audit Trail", "headers": ["Timestamp", "Event", "Ref #", "Dept", "Requested By", "Approved By", "Orig Amt", "Impact", "Reason"], "rows": au_rows, "rightAlignCols": {6, 7}},
        ]
        xlsx_sheets = [
            {"name": "Staff Performance", "title": pdf_title, "subtitle": period_label, "headers": pdf_sections[0]["headers"], "rows": st_rows},
            {"name": "Cashier Shifts", "title": "Cashier Shifts", "subtitle": period_label, "headers": pdf_sections[1]["headers"], "rows": sh_rows},
            {"name": "Voids & Discounts", "title": "Immutable Voids & Discounts Audit", "subtitle": period_label, "headers": pdf_sections[2]["headers"], "rows": au_rows},
        ]

    row_count = sum(len(s.get("rows") or []) for s in pdf_sections[:1]) if pdf_sections else 0
    if req.exportFormat == "pdf":
        raw = render_executive_report_pdf(
            property_name=prop_name,
            report_title=pdf_title,
            period_label=period_label,
            filters_label=filters_label,
            currency=curr,
            kpis=kpis,
            sections=pdf_sections,
            landscape=True,
        )
        mime = "application/pdf"
        ext = "pdf"
    elif req.exportFormat == "xlsx":
        raw = build_xlsx_bytes(sheets=xlsx_sheets, property_name=prop_name)
        mime = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        ext = "xlsx"
    else:
        primary_sheet = xlsx_sheets[0] if xlsx_sheets else {"headers": [], "rows": []}
        raw = build_csv_bytes(primary_sheet.get("headers") or [], primary_sheet.get("rows") or [])
        mime = "text/csv; charset=utf-8"
        ext = "csv"

    fname = f"vorvik_{rt}_{bdate.isoformat()}.{ext}"
    return raw, mime, fname, ext, row_count, summary_snapshot


async def _run_export_job_background(job_id: str, org_id: str, prop: dict[str, Any], req_dict: dict[str, Any]) -> None:
    req = ReportExportRequest(**req_dict)
    async with AsyncSessionLocal() as bg_session:
        await set_tenant_rls_context(bg_session, org_id)
        try:
            raw, mime, fname, ext, row_count, snap = await _build_report_export_artifacts(
                bg_session, org_id=org_id, prop=prop, req=req
            )
            backend, obj_key = await store_finance_attachment(
                attachment_id=job_id,
                organization_id=org_id,
                property_id=str(prop["id"]),
                folder="reports-exports",
                raw_bytes=raw,
                mime_type=mime,
                ext=ext,
            )
            await bg_session.execute(
                text(
                    """
                    UPDATE ana.report_export_jobs
                    SET status = 'COMPLETED', row_count = :rc, file_name = :fn, mime_type = :mt,
                        storage_backend = :sb, object_key = :ok, summary_json = CAST(:sj AS jsonb), completed_at = NOW()
                    WHERE id = CAST(:jid AS uuid) AND organization_id = CAST(:org AS uuid)
                    """
                ),
                {"jid": job_id, "org": org_id, "rc": row_count, "fn": fname, "mt": mime, "sb": backend, "ok": obj_key, "sj": json.dumps(snap, default=str)},
            )
            await bg_session.commit()
        except Exception as exc:
            await bg_session.execute(
                text("UPDATE ana.report_export_jobs SET status = 'FAILED', error_message = :em WHERE id = CAST(:jid AS uuid)"),
                {"jid": job_id, "em": str(exc)[:400]},
            )
            await bg_session.commit()


@router.get("/api/v1/reports/exports")
async def list_report_exports(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("reports:export")),
    session: AsyncSession = Depends(get_db_session),
):
    prop = await resolve_report_property(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT id, export_code, report_type, export_format, status, row_count,
                       file_name, filters_json, summary_json, requested_by, error_message, created_at, completed_at
                FROM ana.report_export_jobs
                WHERE organization_id = :org AND property_id = :pid
                ORDER BY created_at DESC LIMIT 40
                """
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "exportCode": r["export_code"],
            "reportType": r["report_type"],
            "exportFormat": r["export_format"],
            "status": r["status"],
            "rowCount": int(r["row_count"] or 0),
            "fileName": r["file_name"],
            "filters": r["filters_json"] or {},
            "summary": r["summary_json"] or {},
            "requestedBy": r["requested_by"],
            "errorMessage": r["error_message"] or "",
            "downloadUrl": f"/api/v1/reports/exports/{r['id']}/download",
            "createdAt": r["created_at"].isoformat() if r["created_at"] else "",
            "completedAt": r["completed_at"].isoformat() if r["completed_at"] else None,
        }
        for r in rows
    ]


@router.post("/api/v1/reports/exports", status_code=status.HTTP_201_CREATED)
async def create_report_export(
    body: ReportExportRequest,
    background_tasks: BackgroundTasks,
    request: Request,
    ctx: TenantContext = Depends(require_permission("reports:export")),
    session: AsyncSession = Depends(get_db_session),
):
    prop = await resolve_report_property(session, ctx, body.propertyId)
    org_id = str(ctx.organization_id)
    prop_id = str(prop["id"])
    jid = str(uuid4())
    exp_code = f"RPT-{datetime.now(timezone.utc).strftime('%y%m%d')}-{jid[:6].upper()}"
    filters_meta = body.model_dump(exclude={"propertyId", "asyncBackground"}, exclude_none=True)

    if body.asyncBackground:
        await session.execute(
            text(
                """
                INSERT INTO ana.report_export_jobs (
                    id, organization_id, property_id, export_code, report_type, export_format,
                    status, filters_json, requested_by
                )
                VALUES (
                    CAST(:id AS uuid), CAST(:org AS uuid), CAST(:pid AS uuid), :ec, :rt, :ef,
                    'PENDING', CAST(:fj AS jsonb), :by
                )
                """
            ),
            {"id": jid, "org": org_id, "pid": prop_id, "ec": exp_code, "rt": body.reportType, "ef": body.exportFormat, "fj": json.dumps(filters_meta), "by": ctx.email},
        )
        await session.commit()
        background_tasks.add_task(_run_export_job_background, jid, org_id, prop, body.model_dump())
        return {
            "id": jid,
            "exportCode": exp_code,
            "reportType": body.reportType,
            "exportFormat": body.exportFormat,
            "status": "PENDING",
            "downloadUrl": f"/api/v1/reports/exports/{jid}/download",
        }

    raw, mime, fname, ext, row_count, snap = await _build_report_export_artifacts(
        session, org_id=org_id, prop=prop, req=body
    )
    backend, obj_key = await store_finance_attachment(
        attachment_id=jid,
        organization_id=org_id,
        property_id=prop_id,
        folder="reports-exports",
        raw_bytes=raw,
        mime_type=mime,
        ext=ext,
    )
    await session.execute(
        text(
            """
            INSERT INTO ana.report_export_jobs (
                id, organization_id, property_id, export_code, report_type, export_format,
                status, filters_json, summary_json, row_count, file_name, mime_type,
                storage_backend, object_key, requested_by, completed_at
            )
            VALUES (
                CAST(:id AS uuid), CAST(:org AS uuid), CAST(:pid AS uuid), :ec, :rt, :ef,
                'COMPLETED', CAST(:fj AS jsonb), CAST(:sj AS jsonb), :rc, :fn, :mt,
                :sb, :ok, :by, NOW()
            )
            """
        ),
        {
            "id": jid,
            "org": org_id,
            "pid": prop_id,
            "ec": exp_code,
            "rt": body.reportType,
            "ef": body.exportFormat,
            "fj": json.dumps(filters_meta),
            "sj": json.dumps(snap, default=str),
            "rc": row_count,
            "fn": fname,
            "mt": mime,
            "sb": backend,
            "ok": obj_key,
            "by": ctx.email,
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="reports.export_generated",
        entity_ref=exp_code,
        metadata={"reportType": body.reportType, "format": body.exportFormat, "rowCount": row_count},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {
        "id": jid,
        "exportCode": exp_code,
        "reportType": body.reportType,
        "exportFormat": body.exportFormat,
        "status": "COMPLETED",
        "rowCount": row_count,
        "fileName": fname,
        "summary": snap,
        "downloadUrl": f"/api/v1/reports/exports/{jid}/download",
    }


@router.get("/api/v1/reports/exports/{export_id}")
async def get_report_export_status(
    export_id: str,
    ctx: TenantContext = Depends(require_permission("reports:export")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase31_reports_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text("SELECT * FROM ana.report_export_jobs WHERE organization_id = :org AND (CAST(id AS text) = :eid OR export_code = :eid)"),
            {"org": str(ctx.organization_id), "eid": export_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Report export not found")
    ctx.assert_tenant_scope(str(ctx.organization_id), str(row["property_id"]))
    return {
        "id": str(row["id"]),
        "exportCode": row["export_code"],
        "reportType": row["report_type"],
        "exportFormat": row["export_format"],
        "status": row["status"],
        "rowCount": int(row["row_count"] or 0),
        "fileName": row["file_name"],
        "errorMessage": row["error_message"] or "",
        "downloadUrl": f"/api/v1/reports/exports/{row['id']}/download",
    }


@router.get("/api/v1/reports/exports/{export_id}/download")
async def download_report_export_file(
    export_id: str,
    ctx: TenantContext = Depends(require_permission("reports:export")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase31_reports_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text("SELECT * FROM ana.report_export_jobs WHERE organization_id = :org AND (CAST(id AS text) = :eid OR export_code = :eid)"),
            {"org": str(ctx.organization_id), "eid": export_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Report export not found")
    ctx.assert_tenant_scope(str(ctx.organization_id), str(row["property_id"]))
    if row["status"] != "COMPLETED" or not row["object_key"]:
        raise HTTPException(status_code=409, detail=f"Export job is {row['status']} and not ready for download")
    raw = await load_accommodation_image(row["storage_backend"], row["object_key"])
    return Response(
        content=raw,
        media_type=row["mime_type"],
        headers={"Content-Disposition": f'attachment; filename="{row["file_name"]}"', "Cache-Control": "private, no-store"},
    )


# ---------------------------------------------------------------------------
# Scheduled Daily Owner Summaries (Email + WhatsApp Cloud API)
# ---------------------------------------------------------------------------
def _serialize_schedule(r: Any) -> dict[str, Any]:
    return {
        "id": str(r["id"]),
        "propertyId": str(r["property_id"]),
        "scheduleName": r["schedule_name"],
        "enabled": bool(r["enabled"]),
        "deliveryChannel": r["delivery_channel"],
        "recipientEmails": list(r["recipient_emails"] or []),
        "recipientWhatsapp": r["recipient_whatsapp"] or "",
        "whatsappConsent": bool(r["whatsapp_consent"]),
        "deliveryTime": r["delivery_time"],
        "timezone": r["timezone"],
        "includePdf": bool(r["include_pdf"]),
        "currencyCode": r["currency_code"] or "",
        "sectionsConfig": dict(r["sections_config"] or {}),
        "lastDispatchedDate": r["last_dispatched_date"].isoformat() if r["last_dispatched_date"] else None,
        "whatsappConfigured": bool((os.getenv("WHATSAPP_ACCESS_TOKEN") or "").strip() and (os.getenv("WHATSAPP_PHONE_NUMBER_ID") or "").strip()),
        "createdBy": r["created_by"] or "",
        "updatedAt": r["updated_at"].isoformat() if r["updated_at"] else "",
    }


async def _dispatch_schedule_now(
    session: AsyncSession,
    *,
    org_id: str,
    prop: dict[str, Any],
    sched: dict[str, Any],
    triggered_by: str,
    force_resend: bool = False,
) -> list[dict[str, Any]]:
    """
    Build authoritative Daily Owner Summary from `compute_owner_dashboard` + `compute_sales_report`
    and deliver idempotently per (schedule_id, business_date, channel, recipient).
    Never claims SENT unless the provider confirms without error.
    """
    dash = await compute_owner_dashboard(session, org_id, prop)
    sales = await compute_sales_report(
        session, org_id, prop, preset="today", date_from=dash["meta"]["businessDate"], date_to=dash["meta"]["businessDate"]
    )
    curr = sched.get("currency_code") or dash["meta"]["currency"] or "USD"
    bdate_str = dash["meta"]["businessDate"]
    bdate = date.fromisoformat(bdate_str)
    ops = dash["operations"]
    rev = dash["revenue"]
    col = dash["collectionsAndBalances"]
    exp = dash["expenses"]
    bkg = dash["bookings"]
    sec = dict(sched.get("sections_config") or {})

    dept_map = {x["key"]: x["netSales"] for x in sales["departments"]}
    top_items = ", ".join(f"{it['itemName']} ({int(it['qtySold'])})" for it in sales["bestSellersByRevenue"][:3]) or "No F&B items today"

    # Build concise structured text (for WhatsApp / plain summary) and rich HTML (for Email)
    summary_snapshot = {
        "businessDate": bdate_str,
        "propertyName": prop["name"],
        "currency": curr,
        "occupancyPct": ops["occupancyPct"],
        "arrivalsToday": ops["arrivalsToday"],
        "departuresToday": ops["departuresToday"],
        "inHouseGuests": ops["inHouseGuests"],
        "revenueToday": rev["revenueToday"],
        "paymentsReceivedToday": col["paymentsReceivedToday"],
        "outstandingBalances": col["outstandingGuestBalances"] + col["corporateReceivables"],
        "expensesToday": exp["expensesToday"],
    }

    pdf_attachments = None
    if sched.get("include_pdf"):
        pdf_bytes, _, pdf_name, _, _, _ = await _build_report_export_artifacts(
            session,
            org_id=org_id,
            prop=prop,
            req=ReportExportRequest(propertyId=str(prop["id"]), reportType="owner_summary", exportFormat="pdf", preset="today"),
        )
        pdf_attachments = [{"filename": pdf_name, "content": base64.b64encode(pdf_bytes).decode("ascii")}]

    html_blocks: list[str] = [f"<p style='margin:0 0 12px'><strong>{prop['name']}</strong> — Daily Owner Summary for <strong>{bdate_str}</strong></p>"]
    wa_lines: list[str] = [f"{prop['name']} Daily Summary ({bdate_str})"]
    if sec.get("operations", True):
        html_blocks.append(f"<p><strong>Operations:</strong> Occupancy {ops['occupancyPct']}% ({ops['occupiedRooms']}/{ops['eligibleAvailableRooms']} rooms) | Arrivals: {ops['arrivalsToday']} | Departures: {ops['departuresToday']} | In-House Guests: {ops['inHouseGuests']}</p>")
        wa_lines.append(f"Ops: Occ {ops['occupancyPct']}% ({ops['occupiedRooms']}/{ops['eligibleAvailableRooms']}), Arr {ops['arrivalsToday']}, Dep {ops['departuresToday']}, In-House {ops['inHouseGuests']}")
    if sec.get("financial", True):
        html_blocks.append(
            f"<p><strong>Financial:</strong> Revenue Today: {curr} {rev['revenueToday']:,.2f} (Room {curr} {rev['roomRevenueToday']:,.2f}, F&B {curr} {rev['fnbRevenueToday']:,.2f}) | "
            f"Payments Collected: {curr} {col['paymentsReceivedToday']:,.2f} | Advances: {curr} {col['advancesReceivedToday']:,.2f} | "
            f"Expenses Today: {curr} {exp['expensesToday']:,.2f} | Guest+Corp Receivables: {curr} {(col['outstandingGuestBalances'] + col['corporateReceivables']):,.2f}</p>"
        )
        wa_lines.append(f"Fin: Rev {curr} {rev['revenueToday']:,.2f}, Coll {curr} {col['paymentsReceivedToday']:,.2f}, Exp {curr} {exp['expensesToday']:,.2f}, AR {curr} {(col['outstandingGuestBalances'] + col['corporateReceivables']):,.2f}")
    if sec.get("sales", True):
        html_blocks.append(f"<p><strong>F&B Sales Today:</strong> Kitchen {curr} {dept_map.get('kitchen', 0):,.2f} | Bar {curr} {dept_map.get('bar', 0):,.2f} | Top Sellers: {top_items}</p>")
        wa_lines.append(f"F&B: Kitchen {curr} {dept_map.get('kitchen', 0):,.2f}, Bar {curr} {dept_map.get('bar', 0):,.2f}")
    if sec.get("reservations", True):
        html_blocks.append(f"<p><strong>Bookings:</strong> New Today: {bkg['newBookingsToday']} | MTD Cancellations: {bkg['cancellationsThisMonth']} | MTD No-Shows: {bkg['noShowsThisMonth']}</p>")
    if sec.get("alerts", True) and dash["alerts"]:
        html_blocks.append("<p><strong>Alerts:</strong> " + "; ".join(a["message"] for a in dash["alerts"]) + "</p>")
        wa_lines.append("Alerts: " + "; ".join(a["message"] for a in dash["alerts"][:2]))

    body_html = _shell(
        f"Daily Owner Summary — {bdate_str}",
        prop["name"],
        "".join(html_blocks),
        "Automated Executive Briefing — VORWIK PMS",
    )
    wa_text = "\n".join(wa_lines)[:1000]

    deliveries_out: list[dict[str, Any]] = []
    targets: list[tuple[str, str]] = []
    channel = sched["delivery_channel"]
    if channel in ("email", "both"):
        for em in sched.get("recipient_emails") or []:
            if str(em).strip():
                targets.append(("email", str(em).strip()))
    if channel in ("whatsapp", "both") and (sched.get("recipient_whatsapp") or "").strip():
        targets.append(("whatsapp", str(sched["recipient_whatsapp"]).strip()))

    for ch, rec in targets:
        dkey = f"{sched['id']}:{bdate_str}:{ch}:{rec}"
        existing = (
            await session.execute(
                text(
                    """
                    SELECT id, status, attempt_count
                    FROM ana.scheduled_report_deliveries
                    WHERE organization_id = :org AND schedule_id = CAST(:sid AS uuid)
                      AND business_date = :bd AND channel = :ch AND recipient = :rec
                    """
                ),
                {"org": org_id, "sid": str(sched["id"]), "bd": bdate, "ch": ch, "rec": rec},
            )
        ).mappings().first()

        if existing and existing["status"] in ("SENT", "DELIVERED") and not force_resend:
            deliveries_out.append({"channel": ch, "recipient": rec, "status": existing["status"], "idempotentSkipped": True})
            continue

        status_val = "FAILED"
        provider_name = ""
        pmid = ""
        err_msg = ""
        sent_at = None

        if ch == "email":
            provider_name = "smtp_or_resend"
            try:
                res_mail = send_email(
                    to=rec,
                    subject=f"[{prop['name']}] Daily Owner Summary — {bdate_str}",
                    html_body=body_html,
                    attachments=pdf_attachments,
                )
                status_val = "SENT"
                pmid = str(res_mail.get("messageId") or res_mail.get("provider") or "sent")
                sent_at = datetime.now(timezone.utc)
            except Exception as exc:
                err_msg = f"Email delivery error: {exc}"
        else:
            provider_name = "whatsapp_cloud_api"
            token = (os.getenv("WHATSAPP_ACCESS_TOKEN") or "").strip()
            phone_id = (os.getenv("WHATSAPP_PHONE_NUMBER_ID") or "").strip()
            if not sched.get("whatsapp_consent", True):
                err_msg = "Recipient WhatsApp opt-in consent is not confirmed."
            elif not token or not phone_id:
                err_msg = "WhatsApp Business API credentials (WHATSAPP_ACCESS_TOKEN / WHATSAPP_PHONE_NUMBER_ID) are not configured."
            else:
                try:
                    async with httpx.AsyncClient(timeout=12.0) as client:
                        r = await client.post(
                            f"https://graph.facebook.com/v20.0/{phone_id}/messages",
                            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
                            json={"messaging_product": "whatsapp", "to": rec, "type": "text", "text": {"body": wa_text}},
                        )
                    if 200 <= r.status_code < 300:
                        msgs = r.json().get("messages") or []
                        pmid = str(msgs[0].get("id") or "") if msgs else ""
                        if pmid:
                            status_val = "SENT"
                            sent_at = datetime.now(timezone.utc)
                        else:
                            err_msg = "WhatsApp API accepted request without returning message ID."
                    else:
                        err_msg = f"Provider HTTP {r.status_code}: {r.text[:220]}"
                except Exception as exc:
                    err_msg = f"WhatsApp request error: {exc}"

        if existing:
            did = str(existing["id"])
            await session.execute(
                text(
                    """
                    UPDATE ana.scheduled_report_deliveries
                    SET status = :st, attempt_count = attempt_count + 1, provider_name = :pn,
                        provider_message_id = :pmid, error_message = :em, summary_snapshot = CAST(:ss AS jsonb),
                        triggered_by = :tb, sent_at = COALESCE(:sat, sent_at)
                    WHERE id = CAST(:id AS uuid)
                    """
                ),
                {"id": did, "st": status_val, "pn": provider_name, "pmid": pmid, "em": err_msg, "ss": json.dumps(summary_snapshot), "tb": triggered_by, "sat": sent_at},
            )
        else:
            did = str(uuid4())
            await session.execute(
                text(
                    """
                    INSERT INTO ana.scheduled_report_deliveries (
                        id, organization_id, property_id, schedule_id, business_date, delivery_key,
                        channel, recipient, status, attempt_count, provider_name, provider_message_id,
                        error_message, summary_snapshot, triggered_by, sent_at
                    )
                    VALUES (
                        CAST(:id AS uuid), CAST(:org AS uuid), CAST(:pid AS uuid), CAST(:sid AS uuid), :bd, :dkey,
                        :ch, :rec, :st, 1, :pn, :pmid, :em, CAST(:ss AS jsonb), :tb, :sat
                    )
                    """
                ),
                {
                    "id": did,
                    "org": org_id,
                    "pid": str(prop["id"]),
                    "sid": str(sched["id"]),
                    "bd": bdate,
                    "dkey": dkey,
                    "ch": ch,
                    "rec": rec,
                    "st": status_val,
                    "pn": provider_name,
                    "pmid": pmid,
                    "em": err_msg,
                    "ss": json.dumps(summary_snapshot),
                    "tb": triggered_by,
                    "sat": sent_at,
                },
            )
        deliveries_out.append(
            {
                "id": did,
                "channel": ch,
                "recipient": rec,
                "status": status_val,
                "providerMessageId": pmid,
                "errorMessage": err_msg,
            }
        )

    await session.execute(
        text("UPDATE ana.scheduled_report_configs SET last_dispatched_date = :bd, updated_at = NOW() WHERE id = CAST(:sid AS uuid)"),
        {"bd": bdate, "sid": str(sched["id"])},
    )
    return deliveries_out


@router.get("/api/v1/reports/schedules")
async def list_report_schedules(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("reports:schedule:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    prop = await resolve_report_property(session, ctx, property_id)
    rows = (
        await session.execute(
            text("SELECT * FROM ana.scheduled_report_configs WHERE organization_id = :org AND property_id = :pid ORDER BY created_at DESC"),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()
    return [_serialize_schedule(r) for r in rows]


@router.post("/api/v1/reports/schedules", status_code=status.HTTP_201_CREATED)
async def create_report_schedule(
    body: ScheduleUpsertRequest,
    ctx: TenantContext = Depends(require_permission("reports:schedule:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    prop = await resolve_report_property(session, ctx, body.propertyId)
    emails = [e.strip() for e in body.recipientEmails if e and e.strip()]
    if body.deliveryChannel in ("email", "both") and not emails:
        raise HTTPException(status_code=422, detail="At least one recipient email is required for email delivery")
    if body.deliveryChannel in ("whatsapp", "both") and not body.recipientWhatsapp.strip():
        raise HTTPException(status_code=422, detail="Recipient WhatsApp number is required for WhatsApp delivery")

    sid = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO ana.scheduled_report_configs (
                id, organization_id, property_id, schedule_name, enabled, delivery_channel,
                recipient_emails, recipient_whatsapp, whatsapp_consent, delivery_time, timezone,
                include_pdf, currency_code, sections_config, created_by, updated_by
            )
            VALUES (
                CAST(:id AS uuid), CAST(:org AS uuid), CAST(:pid AS uuid), :sn, :en, :dc,
                CAST(:re AS jsonb), :rw, :wc, :dt, :tz, :ipdf, :cc, CAST(:sc AS jsonb), :by, :by
            )
            """
        ),
        {
            "id": sid,
            "org": str(ctx.organization_id),
            "pid": str(prop["id"]),
            "sn": body.scheduleName.strip(),
            "en": body.enabled,
            "dc": body.deliveryChannel,
            "re": json.dumps(emails),
            "rw": body.recipientWhatsapp.strip(),
            "wc": body.whatsappConsent,
            "dt": body.deliveryTime,
            "tz": (body.timezone or prop["timezone"] or "Asia/Colombo").strip(),
            "ipdf": body.includePdf,
            "cc": (body.currencyCode or prop["currency_code"] or "USD")[:8],
            "sc": json.dumps(body.sectionsConfig),
            "by": ctx.email,
        },
    )
    row = (
        await session.execute(text("SELECT * FROM ana.scheduled_report_configs WHERE id = CAST(:id AS uuid)"), {"id": sid})
    ).mappings().first()
    await session.commit()
    return _serialize_schedule(row)


@router.patch("/api/v1/reports/schedules/{schedule_id}")
async def update_report_schedule(
    schedule_id: str,
    body: SchedulePatchRequest,
    ctx: TenantContext = Depends(require_permission("reports:schedule:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase31_reports_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text("SELECT * FROM ana.scheduled_report_configs WHERE organization_id = :org AND CAST(id AS text) = :sid"),
            {"org": str(ctx.organization_id), "sid": schedule_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Schedule not found")
    ctx.assert_tenant_scope(str(ctx.organization_id), str(row["property_id"]))

    await session.execute(
        text(
            """
            UPDATE ana.scheduled_report_configs
            SET schedule_name = COALESCE(:sn, schedule_name),
                enabled = COALESCE(:en, enabled),
                delivery_channel = COALESCE(:dc, delivery_channel),
                recipient_emails = COALESCE(CAST(:re AS jsonb), recipient_emails),
                recipient_whatsapp = COALESCE(:rw, recipient_whatsapp),
                whatsapp_consent = COALESCE(:wc, whatsapp_consent),
                delivery_time = COALESCE(:dt, delivery_time),
                timezone = COALESCE(:tz, timezone),
                include_pdf = COALESCE(:ipdf, include_pdf),
                sections_config = COALESCE(CAST(:sc AS jsonb), sections_config),
                updated_by = :by,
                updated_at = NOW()
            WHERE id = CAST(:id AS uuid)
            """
        ),
        {
            "id": str(row["id"]),
            "sn": body.scheduleName.strip() if body.scheduleName else None,
            "en": body.enabled,
            "dc": body.deliveryChannel,
            "re": json.dumps([e.strip() for e in body.recipientEmails if e.strip()]) if body.recipientEmails is not None else None,
            "rw": body.recipientWhatsapp.strip() if body.recipientWhatsapp is not None else None,
            "wc": body.whatsappConsent,
            "dt": body.deliveryTime,
            "tz": body.timezone,
            "ipdf": body.includePdf,
            "sc": json.dumps(body.sectionsConfig) if body.sectionsConfig is not None else None,
            "by": ctx.email,
        },
    )
    updated = (
        await session.execute(text("SELECT * FROM ana.scheduled_report_configs WHERE id = CAST(:id AS uuid)"), {"id": str(row["id"])})
    ).mappings().first()
    await session.commit()
    return _serialize_schedule(updated)


@router.delete("/api/v1/reports/schedules/{schedule_id}")
async def delete_report_schedule(
    schedule_id: str,
    ctx: TenantContext = Depends(require_permission("reports:schedule:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase31_reports_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text("SELECT property_id FROM ana.scheduled_report_configs WHERE organization_id = :org AND CAST(id AS text) = :sid"),
            {"org": str(ctx.organization_id), "sid": schedule_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Schedule not found")
    ctx.assert_tenant_scope(str(ctx.organization_id), str(row["property_id"]))
    await session.execute(
        text("DELETE FROM ana.scheduled_report_configs WHERE organization_id = :org AND CAST(id AS text) = :sid"),
        {"org": str(ctx.organization_id), "sid": schedule_id},
    )
    await session.commit()
    return {"status": "deleted", "id": schedule_id}


@router.post("/api/v1/reports/schedules/{schedule_id}/send-now")
async def manual_send_report_schedule(
    schedule_id: str,
    force_resend: bool = Query(default=True),
    ctx: TenantContext = Depends(require_permission("reports:schedule:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase31_reports_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    sched = (
        await session.execute(
            text("SELECT * FROM ana.scheduled_report_configs WHERE organization_id = :org AND CAST(id AS text) = :sid"),
            {"org": str(ctx.organization_id), "sid": schedule_id},
        )
    ).mappings().first()
    if not sched:
        raise HTTPException(status_code=404, detail="Schedule not found")
    prop = await resolve_report_property(session, ctx, str(sched["property_id"]))
    deliveries = await _dispatch_schedule_now(
        session, org_id=str(ctx.organization_id), prop=prop, sched=dict(sched), triggered_by=ctx.email, force_resend=force_resend
    )
    await session.commit()
    return {"scheduleId": schedule_id, "deliveries": deliveries}


@router.get("/api/v1/reports/schedules/deliveries")
async def list_schedule_deliveries(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("reports:schedule:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    prop = await resolve_report_property(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT d.*, c.schedule_name
                FROM ana.scheduled_report_deliveries d
                LEFT JOIN ana.scheduled_report_configs c ON c.id = d.schedule_id
                WHERE d.organization_id = :org AND d.property_id = :pid
                ORDER BY d.created_at DESC LIMIT 60
                """
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "scheduleId": str(r["schedule_id"]),
            "scheduleName": r["schedule_name"] or "Daily Owner Summary",
            "businessDate": r["business_date"].isoformat() if r["business_date"] else "",
            "channel": r["channel"],
            "recipient": r["recipient"],
            "status": r["status"],
            "attemptCount": int(r["attempt_count"] or 1),
            "providerName": r["provider_name"] or "",
            "providerMessageId": r["provider_message_id"] or "",
            "errorMessage": r["error_message"] or "",
            "triggeredBy": r["triggered_by"] or "",
            "sentAt": r["sent_at"].isoformat() if r["sent_at"] else None,
            "createdAt": r["created_at"].isoformat() if r["created_at"] else "",
        }
        for r in rows
    ]


@router.post("/api/v1/reports/schedules/cron-run")
async def run_due_report_schedules(
    x_cron_secret: str | None = Header(default=None, alias="X-Cron-Secret"),
    authorization: str | None = Header(default=None),
    session: AsyncSession = Depends(get_db_session),
):
    """Idempotent daily scheduler sweep protected by X-Cron-Secret or Owner/Superadmin JWT."""
    expected_secret = (os.getenv("CRON_SECRET") or "").strip()
    authorized_org: str | None = None
    if expected_secret and x_cron_secret == expected_secret:
        pass
    elif authorization and authorization.lower().startswith("bearer "):
        ctx = decode_access_token(authorization.split(" ", 1)[1].strip())
        if not ctx.has_permission("reports:schedule:manage"):
            raise HTTPException(status_code=403, detail="Insufficient permission to trigger report schedules")
        authorized_org = str(ctx.organization_id)
    else:
        raise HTTPException(status_code=401, detail="Valid cron secret or authorized bearer token required")

    await ensure_phase31_reports_schema(session)
    org_clause = "AND c.organization_id = CAST(:aorg AS uuid)" if authorized_org else ""
    params = {"aorg": authorized_org} if authorized_org else {}
    configs = (
        await session.execute(
            text(
                f"""
                SELECT c.*, p.id AS prop_id, p.slug, p.name, p.legal_name, p.currency_code,
                       p.business_date, COALESCE(p.timezone, 'Asia/Colombo') AS prop_timezone,
                       COALESCE(p.rooms_count, 0) AS rooms_count
                FROM ana.scheduled_report_configs c
                JOIN prop.properties p ON p.id = c.property_id
                WHERE c.enabled = TRUE {org_clause}
                """
            ),
            params,
        )
    ).mappings().all()

    dispatched: list[dict[str, Any]] = []
    for c in configs:
        org_id = str(c["organization_id"])
        await set_tenant_rls_context(session, org_id)
        prop_dict = {
            "id": c["prop_id"],
            "slug": c["slug"],
            "name": c["name"],
            "legal_name": c["legal_name"],
            "currency_code": c["currency_code"],
            "business_date": c["business_date"],
            "timezone": c["prop_timezone"],
            "rooms_count": c["rooms_count"],
        }
        res = await _dispatch_schedule_now(
            session, org_id=org_id, prop=prop_dict, sched=dict(c), triggered_by="cron_scheduler", force_resend=False
        )
        dispatched.append({"scheduleId": str(c["id"]), "property": c["name"], "results": res})
    await session.commit()
    return {"processed": len(dispatched), "dispatched": dispatched}
