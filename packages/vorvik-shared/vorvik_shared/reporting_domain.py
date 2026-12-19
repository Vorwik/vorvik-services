"""Shared Decimal-safe hospitality BI calculations, date window resolvers, source normalization, and executive PDF exports."""

from __future__ import annotations

import calendar
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from typing import Any

from fpdf import FPDF

from vorvik_shared.pdf import _latin_safe

D0 = Decimal("0.00")

BOOKING_SOURCE_CANONICAL = (
    "Website",
    "Phone",
    "Walk-In",
    "OTA / Partner",
    "Corporate / Group",
    "Unknown / Not Recorded",
)

CONFIRMED_PAYMENT_STATUSES = ("Confirmed", "Completed", "Successful", "Paid", "PAID", "PARTIALLY_PAID", "SUCCESSFUL")
PENDING_PAYMENT_STATUSES = ("Pending", "Awaiting Confirmation", "Submitted", "Under Review", "PENDING")

EXCLUDED_ROOM_OPERATIONAL_STATUSES = ("Maintenance", "Blocked", "Out of Order")


def q2(value: Any) -> Decimal:
    if value is None:
        return D0
    return Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def resolve_report_date_range(
    *,
    preset: str = "last_30d",
    date_from: str | None = None,
    date_to: str | None = None,
    business_date: date | None = None,
) -> dict[str, Any]:
    """
    Resolve standardized reporting window + equivalent comparison baseline window.
    Ensures partial-month windows (e.g. This Month MTD) compare fairly against equivalent prior MTD days.
    """
    ref = business_date or date.today()
    key = (preset or "last_30d").strip().lower()

    if date_from or date_to:
        try:
            d_from = date.fromisoformat(date_from) if date_from else ref
            d_to = date.fromisoformat(date_to) if date_to else ref
        except ValueError as exc:
            raise ValueError("Invalid date_from or date_to ISO date (expected YYYY-MM-DD)") from exc
        if d_from > d_to:
            raise ValueError("date_from cannot be after date_to")
        key = "custom"
    elif key == "today":
        d_from = ref
        d_to = ref
    elif key == "yesterday":
        d_from = ref - timedelta(days=1)
        d_to = ref - timedelta(days=1)
    elif key in {"last_7d", "7d"}:
        d_from = ref - timedelta(days=6)
        d_to = ref
        key = "last_7d"
    elif key in {"this_week"}:
        d_from = ref - timedelta(days=ref.weekday())
        d_to = ref
    elif key in {"this_month", "mtd"}:
        d_from = ref.replace(day=1)
        d_to = ref
        key = "this_month"
    elif key in {"previous_month", "prev_month"}:
        first_curr = ref.replace(day=1)
        d_to = first_curr - timedelta(days=1)
        d_from = d_to.replace(day=1)
        key = "previous_month"
    else:
        # Default: last_30d
        d_from = ref - timedelta(days=29)
        d_to = ref
        key = "last_30d"

    span_days = (d_to - d_from).days + 1
    if key == "this_month":
        # Fair partial-month comparison: previous month day 1 .. min(last_day_of_prev_month, d_to.day)
        first_curr = ref.replace(day=1)
        prev_last = first_curr - timedelta(days=1)
        prev_end_day = min(d_to.day, calendar.monthrange(prev_last.year, prev_last.month)[1])
        comp_from = prev_last.replace(day=1)
        comp_to = prev_last.replace(day=prev_end_day)
        comp_label = "Previous Month-to-Date"
        is_partial_month = d_to.day < calendar.monthrange(d_to.year, d_to.month)[1]
    elif key == "previous_month":
        prev_end = d_from - timedelta(days=1)
        comp_from = prev_end.replace(day=1)
        comp_to = prev_end
        comp_label = "Prior Month"
        is_partial_month = False
    elif key == "today":
        comp_from = ref - timedelta(days=1)
        comp_to = ref - timedelta(days=1)
        comp_label = "Previous Day"
        is_partial_month = False
    else:
        comp_to = d_from - timedelta(days=1)
        comp_from = comp_to - timedelta(days=span_days - 1)
        comp_label = f"Previous {span_days}d Period"
        is_partial_month = False

    return {
        "preset": key,
        "dateFrom": d_from,
        "dateTo": d_to,
        "spanDays": span_days,
        "compareFrom": comp_from,
        "compareTo": comp_to,
        "compareLabel": comp_label,
        "isPartialMonth": is_partial_month,
    }


def compute_comparison(current: Decimal | float | int, previous: Decimal | float | int) -> dict[str, Any]:
    """Return comparison delta without emitting Infinity or misleading % when baseline is zero."""
    cur = q2(current)
    prev = q2(previous)
    delta = q2(cur - prev)
    if prev == D0:
        return {
            "current": float(cur),
            "previous": float(prev),
            "delta": float(delta),
            "pctChange": None,
            "comparable": False,
        }
    pct = ((cur - prev) / abs(prev) * Decimal("100")).quantize(Decimal("0.1"), rounding=ROUND_HALF_UP)
    return {
        "current": float(cur),
        "previous": float(prev),
        "delta": float(delta),
        "pctChange": float(pct),
        "comparable": True,
    }


def normalize_booking_source(raw_channel: str | None) -> str:
    """Map stored res.reservations.channel values explicitly without guessing from guest details."""
    val = (raw_channel or "").strip()
    if not val:
        return "Unknown / Not Recorded"
    low = val.lower()
    if any(k in low for k in ("direct website", "website", "booking engine", "web", "online", "direct")):
        if "walk" not in low and "phone" not in low:
            return "Website"
    if any(k in low for k in ("phone", "telephone", "call", "voice", "whatsapp")):
        return "Phone"
    if any(k in low for k in ("walk-in", "walk in", "walkin", "front desk")):
        return "Walk-In"
    if any(k in low for k in ("corporate", "group", "b2b", "agency")):
        return "Corporate / Group"
    if any(k in low for k in ("booking.com", "expedia", "airbnb", "agoda", "ota", "ical", "hostelworld", "trip")):
        return "OTA / Partner"
    return val[:40]


def compute_room_kpis(
    *,
    room_revenue: Decimal | float | int,
    sold_room_nights: int,
    eligible_available_room_nights: int,
) -> dict[str, Any]:
    """Compute Occupancy %, ADR, and RevPAR safely using room-night denominators."""
    rev = q2(room_revenue)
    sold = max(0, int(sold_room_nights))
    avail = max(0, int(eligible_available_room_nights))
    occ_pct = (
        float((Decimal(sold) / Decimal(avail) * Decimal("100")).quantize(Decimal("0.1"), rounding=ROUND_HALF_UP))
        if avail > 0
        else 0.0
    )
    adr = float((rev / Decimal(sold)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)) if sold > 0 else 0.0
    revpar = float((rev / Decimal(avail)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)) if avail > 0 else 0.0
    return {
        "roomRevenue": float(rev),
        "soldRoomNights": sold,
        "eligibleAvailableRoomNights": avail,
        "occupancyPct": occ_pct,
        "adr": adr,
        "revpar": revpar,
    }


def classify_ageing_bucket(days_overdue: int) -> str:
    if days_overdue <= 0:
        return "Current (Not Due)"
    if days_overdue <= 30:
        return "1-30 Days"
    if days_overdue <= 60:
        return "31-60 Days"
    if days_overdue <= 90:
        return "61-90 Days"
    return "90+ Days"


class _ExecutiveReportPDF(FPDF):
    def __init__(
        self,
        *,
        property_name: str,
        report_title: str,
        period_label: str,
        filters_label: str,
        currency: str,
        orientation: str = "L",
    ) -> None:
        super().__init__(orientation=orientation, unit="mm", format="A4")
        self.property_name = property_name
        self.report_title = report_title
        self.period_label = period_label
        self.filters_label = filters_label
        self.currency = currency
        self.set_auto_page_break(auto=True, margin=14)
        self.alias_nb_pages()

    def header(self) -> None:
        self.set_fill_color(6, 104, 57)  # VORWIK Forest Emerald #066839
        width = self.w
        self.rect(0, 0, width, 24, "F")
        self.set_text_color(255, 255, 255)
        self.set_font("Helvetica", "B", 13)
        self.set_xy(10, 5)
        self.cell(width - 90, 6, _latin_safe(f"{self.property_name} — {self.report_title}"))
        self.set_font("Helvetica", "", 8.5)
        self.set_xy(10, 12)
        self.cell(width - 20, 5, _latin_safe(f"Period: {self.period_label} | Currency: {self.currency} | Filters: {self.filters_label}"))
        self.set_xy(width - 75, 5)
        self.cell(65, 6, _latin_safe("VORWIK Hospitality BI"), align="R")
        self.set_text_color(15, 23, 42)
        self.set_y(28)

    def footer(self) -> None:
        self.set_y(-11)
        self.set_font("Helvetica", "I", 8)
        self.set_text_color(100, 116, 139)
        self.cell(0, 6, _latin_safe(f"Generated {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')} — Page {self.page_no()} of {{nb}}"), align="C")


def render_executive_report_pdf(
    *,
    property_name: str,
    report_title: str,
    period_label: str,
    filters_label: str,
    currency: str,
    kpis: list[tuple[str, str]],
    sections: list[dict[str, Any]],
    landscape: bool = True,
) -> bytes:
    """
    Generate multi-section printable PDF report from backend authoritative report payloads.
    Each section accepts {title, headers, rows, rightAlignCols?: set[int], totalsRow?: list}.
    """
    pdf = _ExecutiveReportPDF(
        property_name=property_name,
        report_title=report_title,
        period_label=period_label,
        filters_label=filters_label or "None",
        currency=currency,
        orientation="L" if landscape else "P",
    )
    pdf.add_page()
    usable_w = pdf.w - 20

    # Summary KPI Strip (max 4 per row)
    if kpis:
        cols_per_row = min(4, len(kpis))
        box_w = (usable_w - (cols_per_row - 1) * 3) / cols_per_row
        for idx, (lbl, val) in enumerate(kpis):
            col_pos = idx % cols_per_row
            if col_pos == 0 and idx > 0:
                pdf.ln(16)
            x = 10 + col_pos * (box_w + 3)
            y = pdf.get_y()
            pdf.set_fill_color(241, 245, 249)
            pdf.set_draw_color(203, 213, 225)
            pdf.rect(x, y, box_w, 13.5, "DF")
            pdf.set_xy(x + 2, y + 1.5)
            pdf.set_font("Helvetica", "", 7.5)
            pdf.set_text_color(71, 85, 105)
            pdf.cell(box_w - 4, 4, _latin_safe(lbl[:36]))
            pdf.set_xy(x + 2, y + 6)
            pdf.set_font("Helvetica", "B", 10)
            pdf.set_text_color(15, 23, 42)
            pdf.cell(box_w - 4, 5.5, _latin_safe(str(val)[:32]))
        pdf.set_y(pdf.get_y() + 18)

    for sec in sections:
        headers: list[str] = [str(h) for h in (sec.get("headers") or [])]
        rows: list[list[Any]] = list(sec.get("rows") or [])
        right_cols: set[int] = set(sec.get("rightAlignCols") or set())
        totals_row = sec.get("totalsRow")

        if pdf.get_y() > pdf.h - 42:
            pdf.add_page()

        pdf.set_font("Helvetica", "B", 10.5)
        pdf.set_text_color(6, 104, 57)
        pdf.cell(usable_w, 7, _latin_safe(str(sec.get("title") or "Report Table")), new_x="LMARGIN", new_y="NEXT")

        if not headers:
            continue

        # Distribute widths evenly unless explicit weights supplied
        weights = sec.get("colWeights")
        if weights and len(weights) == len(headers):
            tot_w = sum(weights) or len(headers)
            col_widths = [usable_w * (w / tot_w) for w in weights]
        else:
            col_widths = [usable_w / len(headers)] * len(headers)

        def _draw_table_header() -> None:
            pdf.set_fill_color(15, 81, 50)
            pdf.set_text_color(255, 255, 255)
            pdf.set_font("Helvetica", "B", 8)
            for ci, h_txt in enumerate(headers):
                align = "R" if ci in right_cols else "L"
                pdf.cell(col_widths[ci], 6.5, _latin_safe(h_txt[:28]), border=1, align=align, fill=True)
            pdf.ln()

        _draw_table_header()
        pdf.set_font("Helvetica", "", 7.8)
        pdf.set_text_color(15, 23, 42)

        for r_idx, row in enumerate(rows[:1500]):  # Guard extreme runaway PDFs while handling large multi-page tables
            if pdf.get_y() > pdf.h - 22:
                pdf.add_page()
                _draw_table_header()
                pdf.set_font("Helvetica", "", 7.8)
                pdf.set_text_color(15, 23, 42)
            fill = (r_idx % 2) == 1
            pdf.set_fill_color(248, 250, 252) if fill else pdf.set_fill_color(255, 255, 255)
            for ci in range(len(headers)):
                raw_val = row[ci] if ci < len(row) else ""
                if isinstance(raw_val, (Decimal, float)):
                    txt = f"{float(raw_val):,.2f}"
                elif isinstance(raw_val, int):
                    txt = f"{raw_val:,}"
                else:
                    txt = str(raw_val if raw_val is not None else "")
                max_chars = max(6, int(col_widths[ci] * 0.56))
                if len(txt) > max_chars:
                    txt = txt[: max_chars - 1] + "."
                align = "R" if ci in right_cols else "L"
                pdf.cell(col_widths[ci], 5.8, _latin_safe(txt), border=1, align=align, fill=fill)
            pdf.ln()

        if len(rows) > 1500:
            pdf.set_font("Helvetica", "I", 7.5)
            pdf.cell(usable_w, 5, _latin_safe(f"Showing first 1,500 of {len(rows):,} rows. Use Excel (.xlsx) export for full dataset."), new_x="LMARGIN", new_y="NEXT")

        if totals_row:
            if pdf.get_y() > pdf.h - 20:
                pdf.add_page()
            pdf.set_fill_color(220, 252, 231)
            pdf.set_font("Helvetica", "B", 8)
            for ci in range(len(headers)):
                raw_val = totals_row[ci] if ci < len(totals_row) else ""
                if isinstance(raw_val, (Decimal, float)):
                    txt = f"{float(raw_val):,.2f}"
                elif isinstance(raw_val, int):
                    txt = f"{raw_val:,}"
                else:
                    txt = str(raw_val if raw_val is not None else "")
                align = "R" if ci in right_cols else "L"
                pdf.cell(col_widths[ci], 6.5, _latin_safe(txt[:28]), border=1, align=align, fill=True)
            pdf.ln()
        pdf.ln(4)

    out = pdf.output()
    return bytes(out) if isinstance(out, (bytes, bytearray)) else out.encode("latin1")
