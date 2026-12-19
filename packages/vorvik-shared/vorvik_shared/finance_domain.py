"""VORWIK Finance & Accounts pure domain logic: E1-E5 state machines, reconciliation math, budgets, CSV/XLSX builders."""

from __future__ import annotations

import csv
import io
from datetime import date, datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Iterable

from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill

CENT = Decimal("0.01")
QTY_PREC = Decimal("0.0001")

DEFAULT_EXPENSE_CATEGORIES: tuple[dict[str, str], ...] = (
    {"code": "FOOD_SUP", "name": "Food Supplies", "department": "Kitchen & F&B"},
    {"code": "BEV_SUP", "name": "Beverage Supplies", "department": "Kitchen & F&B"},
    {"code": "UTILITIES", "name": "Utilities", "department": "Engineering & Maintenance"},
    {"code": "ELECTRICITY", "name": "Electricity", "department": "Engineering & Maintenance"},
    {"code": "WATER", "name": "Water", "department": "Engineering & Maintenance"},
    {"code": "INTERNET_TEL", "name": "Internet and Telecommunications", "department": "Administration"},
    {"code": "SALARIES", "name": "Salaries and Wages", "department": "Administration"},
    {"code": "HOUSEKEEPING", "name": "Housekeeping", "department": "Housekeeping"},
    {"code": "LAUNDRY", "name": "Laundry", "department": "Housekeeping"},
    {"code": "MAINT_REP", "name": "Maintenance and Repairs", "department": "Engineering & Maintenance"},
    {"code": "TRANSPORT", "name": "Transportation", "department": "Front Desk"},
    {"code": "MARKETING", "name": "Marketing", "department": "Sales & Marketing"},
    {"code": "OFFICE_SUP", "name": "Office Supplies", "department": "Administration"},
    {"code": "GUEST_AMEN", "name": "Guest Amenities", "department": "Housekeeping"},
    {"code": "EQUIPMENT", "name": "Equipment", "department": "Operations"},
    {"code": "ADMIN_EXP", "name": "Administrative Expenses", "department": "Administration"},
    {"code": "OTHER_EXP", "name": "Other Expenses", "department": "General"},
)

EXPENSE_PAYMENT_METHODS: tuple[str, ...] = (
    "Cash",
    "Bank Transfer",
    "Card",
    "Company Account",
    "Petty Cash",
    "Other",
)

EXPENSE_APPROVAL_TRANSITIONS: dict[str, set[str]] = {
    "DRAFT": {"PENDING_APPROVAL", "CANCELLED"},
    "PENDING_APPROVAL": {"APPROVED", "REJECTED", "CLARIFICATION_REQUESTED", "CANCELLED"},
    "CLARIFICATION_REQUESTED": {"PENDING_APPROVAL", "APPROVED", "REJECTED", "CANCELLED"},
    "APPROVED": {"CANCELLED"},
    "REJECTED": set(),
    "CANCELLED": set(),
}

PO_TRANSITIONS: dict[str, set[str]] = {
    "DRAFT": {"PENDING_APPROVAL", "APPROVED", "CANCELLED"},
    "PENDING_APPROVAL": {"APPROVED", "REJECTED", "CANCELLED"},
    "APPROVED": {"SENT", "PARTIALLY_RECEIVED", "RECEIVED", "CANCELLED"},
    "SENT": {"PARTIALLY_RECEIVED", "RECEIVED", "CANCELLED"},
    "PARTIALLY_RECEIVED": {"PARTIALLY_RECEIVED", "RECEIVED", "CLOSED"},
    "RECEIVED": {"CLOSED"},
    "REJECTED": set(),
    "CLOSED": set(),
    "CANCELLED": set(),
    # Legacy phase28 aliases preserved cleanly
    "ordered": {"PARTIALLY_RECEIVED", "RECEIVED", "received", "CANCELLED"},
    "received": {"CLOSED"},
}

STOCK_STORAGE_LOCATIONS: tuple[str, ...] = (
    "Main Kitchen",
    "Bar",
    "Housekeeping Store",
    "Maintenance Store",
    "General Store",
    "Main Store",
)


def d2(val: Decimal | float | int | str | None) -> Decimal:
    if val is None or val == "":
        return Decimal("0.00")
    return Decimal(str(val)).quantize(CENT, rounding=ROUND_HALF_UP)


def d4(val: Decimal | float | int | str | None) -> Decimal:
    if val is None or val == "":
        return Decimal("0.0000")
    return Decimal(str(val)).quantize(QTY_PREC, rounding=ROUND_HALF_UP)


def validate_expense_transition(current_status: str, target_status: str) -> str:
    cur = (current_status or "DRAFT").strip().upper()
    tgt = (target_status or "").strip().upper()
    allowed = EXPENSE_APPROVAL_TRANSITIONS.get(cur)
    if allowed is None:
        raise ValueError(f"Unknown current expense approval status: {cur}")
    if cur == tgt:
        return cur
    if tgt not in allowed:
        raise ValueError(f"Invalid expense transition from {cur} to {tgt}")
    return tgt


def check_expense_self_approval(
    *,
    submitter_email: str,
    approver_email: str,
    allow_self_approval: bool,
    high_value_threshold: Decimal | None = None,
    amount: Decimal = Decimal("0.00"),
) -> bool:
    """
    Enforce default separation-of-duties rule: an employee cannot approve their own expense
    unless the property explicitly enabled allow_self_approval. Returns True if a policy exception was used.
    """
    same_user = bool(
        submitter_email
        and approver_email
        and submitter_email.strip().lower() == approver_email.strip().lower()
    )
    if same_user and not allow_self_approval:
        raise PermissionError("Self-approval blocked: employees cannot approve their own submitted expenses")
    if same_user and allow_self_approval:
        if high_value_threshold is not None and d2(amount) > d2(high_value_threshold):
            raise PermissionError("High-value expense exceeds self-approval exception ceiling")
        return True
    return False


def compute_budget_utilization(
    *,
    budget_amount: Decimal,
    approved_amount: Decimal,
    pending_amount: Decimal = Decimal("0.00"),
    warn_thresholds: tuple[int, ...] = (75, 90, 100),
) -> dict[str, Any]:
    b = d2(budget_amount)
    app = d2(approved_amount)
    pend = d2(pending_amount)
    remaining = d2(b - app)
    pct = float((app / b * Decimal("100.0")).quantize(Decimal("0.1"), rounding=ROUND_HALF_UP)) if b > Decimal("0.00") else 0.0
    crossed = [t for t in sorted(warn_thresholds) if b > Decimal("0.00") and pct >= float(t)]
    highest_alert = max(crossed) if crossed else None
    return {
        "budgetAmount": float(b),
        "approvedAmount": float(app),
        "pendingAmount": float(pend),
        "remainingAmount": float(remaining),
        "utilizationPct": pct,
        "exceeded": app > b if b > Decimal("0.00") else False,
        "highestThresholdCrossed": highest_alert,
        "crossedThresholds": crossed,
    }


def compute_cash_reconciliation(
    *,
    opening_balance: Decimal,
    cash_in: Decimal,
    cash_out: Decimal,
    cash_refunds: Decimal,
    cash_adjustments: Decimal,
    actual_cash: Decimal | None = None,
) -> dict[str, Any]:
    """
    Expected closing cash = Opening + Cash In - Cash Out - Cash Refunds + Adjustments.
    Variance = Actual Counted Closing Cash - Expected Closing Cash.
    """
    expected = d2(
        d2(opening_balance)
        + d2(cash_in)
        - d2(cash_out)
        - d2(cash_refunds)
        + d2(cash_adjustments)
    )
    if actual_cash is None:
        return {
            "expectedCash": expected,
            "actualCash": None,
            "variance": None,
            "reconciliationState": "UNRECONCILED",
        }
    actual = d2(actual_cash)
    var = d2(actual - expected)
    if var == Decimal("0.00"):
        state = "BALANCED"
    elif var < Decimal("0.00"):
        state = "SHORTAGE"
    else:
        state = "OVERAGE"
    return {
        "expectedCash": expected,
        "actualCash": actual,
        "variance": var,
        "reconciliationState": state,
    }


def validate_po_transition(current_status: str, target_status: str) -> str:
    cur = (current_status or "DRAFT").strip()
    cur_norm = cur if cur in PO_TRANSITIONS else cur.upper()
    tgt = (target_status or "").strip().upper()
    allowed = PO_TRANSITIONS.get(cur_norm)
    if allowed is None:
        raise ValueError(f"Unknown PO status: {current_status}")
    if tgt not in {a.upper() for a in allowed}:
        raise ValueError(f"Invalid PO status transition from {current_status} to {tgt}")
    return tgt


def validate_grn_quantities(
    *,
    ordered_qty: Decimal,
    previously_received_qty: Decimal,
    received_qty: Decimal,
    accepted_qty: Decimal,
    rejected_qty: Decimal = Decimal("0.0000"),
    damaged_qty: Decimal = Decimal("0.0000"),
    allow_over_delivery: bool = False,
) -> dict[str, Decimal]:
    ord_q = d4(ordered_qty)
    prev_q = d4(previously_received_qty)
    rec_q = d4(received_qty)
    acc_q = d4(accepted_qty)
    rej_q = d4(rejected_qty)
    dmg_q = d4(damaged_qty)

    if rec_q < Decimal("0") or acc_q < Decimal("0") or rej_q < Decimal("0") or dmg_q < Decimal("0"):
        raise ValueError("GRN quantities cannot be negative")
    if acc_q + rej_q + dmg_q > rec_q:
        raise ValueError("Accepted + rejected + damaged quantities cannot exceed actual received quantity")
    if not allow_over_delivery and (prev_q + rec_q) > ord_q:
        raise ValueError(
            f"Received quantity ({prev_q + rec_q}) exceeds ordered quantity ({ord_q})"
        )
    missing_q = d4(max(Decimal("0"), ord_q - (prev_q + rec_q)))
    return {
        "receivedQty": rec_q,
        "acceptedQty": acc_q,
        "rejectedQty": rej_q,
        "damagedQty": dmg_q,
        "missingQty": missing_q,
    }


def sanitize_csv_cell(value: Any) -> Any:
    """Neutralize spreadsheet formula injection (=, +, -, @, tab, CR) on untrusted strings."""
    if value is None:
        return ""
    if isinstance(value, Decimal):
        return f"{value}"
    if isinstance(value, (int, float)):
        return value
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    s = str(value)
    if s and s[0] in ("=", "+", "-", "@", "\t", "\r"):
        return "'" + s
    return s


def build_csv_bytes(headers: Iterable[str], rows: Iterable[Iterable[Any]]) -> bytes:
    buf = io.StringIO()
    writer = csv.writer(buf, quoting=csv.QUOTE_MINIMAL, lineterminator="\r\n")
    writer.writerow([sanitize_csv_cell(h) for h in headers])
    for r in rows:
        writer.writerow([sanitize_csv_cell(c) for c in r])
    return buf.getvalue().encode("utf-8-sig")


def _safe_excel_cell(value: Any) -> Any:
    if value is None:
        return ""
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (int, float)):
        return value
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    s = str(value)
    if s and s[0] in ("=", "+", "-", "@", "\t", "\r"):
        return "'" + s
    return s


def build_xlsx_bytes(
    *,
    sheets: list[dict[str, Any]],
    property_name: str = "VORWIK Property",
    generated_at: datetime | None = None,
) -> bytes:
    """
    Generate a genuine multi-sheet Excel (.xlsx) workbook with numeric spreadsheet cells,
    property & period metadata, and emerald VORWIK header styling.
    """
    wb = Workbook()
    # Remove default sheet safely
    wb.remove(wb.active)

    hdr_fill = PatternFill(start_color="0F5132", end_color="0F5132", fill_type="solid")
    hdr_font = Font(bold=True, color="FFFFFF", size=11)
    title_font = Font(bold=True, color="0F5132", size=13)
    meta_font = Font(italic=True, color="475569", size=10)
    ts = (generated_at or datetime.now()).strftime("%Y-%m-%d %H:%M UTC")

    for idx, sh in enumerate(sheets):
        raw_title = str(sh.get("name") or f"Sheet{idx + 1}")[:31]
        safe_title = "".join(ch if ch not in r"[]:*?/\\" else "_" for ch in raw_title) or f"Sheet{idx + 1}"
        ws = wb.create_sheet(title=safe_title)
        ws.append([sh.get("title") or safe_title])
        ws["A1"].font = title_font
        ws.append([f"Property: {property_name}", f"Generated: {ts}", str(sh.get("subtitle") or "")])
        ws["A2"].font = meta_font
        ws["B2"].font = meta_font
        ws.append([])

        headers = list(sh.get("headers") or [])
        if headers:
            ws.append([str(h) for h in headers])
            hdr_row_idx = ws.max_row
            for col_i in range(1, len(headers) + 1):
                c = ws.cell(row=hdr_row_idx, column=col_i)
                c.fill = hdr_fill
                c.font = hdr_font
            ws.freeze_panes = f"A{hdr_row_idx + 1}"

        for r in sh.get("rows") or []:
            ws.append([_safe_excel_cell(v) for v in r])

        last_data_row = ws.max_row
        if headers and last_data_row >= hdr_row_idx:
            from openpyxl.utils import get_column_letter

            ws.auto_filter.ref = f"A{hdr_row_idx}:{get_column_letter(len(headers))}{last_data_row}"

        totals_row = sh.get("totalsRow")
        if totals_row:
            ws.append([_safe_excel_cell(v) for v in totals_row])
            t_idx = ws.max_row
            for col_i in range(1, len(totals_row) + 1):
                ws.cell(row=t_idx, column=col_i).font = Font(bold=True)

        # Auto-fit column widths sensibly
        for col in ws.columns:
            max_len = 0
            col_letter = col[0].column_letter
            for cell in col:
                val_str = str(cell.value or "")
                if len(val_str) > max_len:
                    max_len = len(val_str)
            ws.column_dimensions[col_letter].width = min(max(max_len + 3, 12), 48)

    out = io.BytesIO()
    wb.save(out)
    return out.getvalue()
