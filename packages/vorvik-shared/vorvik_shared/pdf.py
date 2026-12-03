from __future__ import annotations

from datetime import datetime, timezone
from typing import Sequence

from fpdf import FPDF


def _latin_safe(value: str) -> str:
    """Normalize Unicode punctuation (en-dash, bullets, middle dot) for built-in PDF Helvetica."""
    replacements = {
        "\u2013": "-",
        "\u2014": "-",
        "\u00b7": "|",
        "\u2022": "*",
        "\u00d7": "x",
        "\u2019": "'",
        "\u201c": '"',
        "\u201d": '"',
    }
    out = value
    for src, dst in replacements.items():
        out = out.replace(src, dst)
    return out.encode("latin-1", "replace").decode("latin-1")


def render_folio_invoice_pdf(
    *,
    folio_code: str,
    reservation_id: str,
    guest_name: str,
    room_label: str,
    stay_dates: str,
    status: str,
    total_amount: float,
    balance_amount: float,
    charges: Sequence[dict],
    property_name: str = "The Alder House · Zurich",
) -> bytes:
    """Render a branded VORWIK hospitality guest folio invoice PDF (returns raw PDF bytes)."""
    pdf = FPDF(orientation="P", unit="mm", format="A4")
    pdf.set_auto_page_break(auto=True, margin=18)
    pdf.add_page()

    # Brand header bar (VORWIK olive #575F45)
    pdf.set_fill_color(87, 95, 69)
    pdf.rect(0, 0, 210, 34, style="F")
    pdf.set_text_color(255, 255, 255)
    pdf.set_xy(16, 9)
    pdf.set_font("Helvetica", "B", 18)
    pdf.cell(100, 9, "VORWIK PMS", ln=0)
    pdf.set_font("Helvetica", "", 10)
    pdf.cell(0, 9, _latin_safe(property_name), align="R", ln=1)
    pdf.set_x(16)
    pdf.set_font("Helvetica", "", 9)
    pdf.cell(0, 6, "OFFICIAL GUEST FOLIO INVOICE", ln=1)

    # Folio metadata card (warm stone #F8F7F3)
    pdf.set_y(42)
    pdf.set_fill_color(248, 247, 243)
    pdf.set_draw_color(226, 228, 220)
    pdf.rect(16, 42, 178, 34, style="FD")

    pdf.set_text_color(32, 37, 34)
    pdf.set_xy(21, 46)
    pdf.set_font("Helvetica", "B", 11)
    pdf.cell(90, 6, _latin_safe(f"Guest: {guest_name}"), ln=0)
    pdf.cell(0, 6, _latin_safe(f"Folio: {folio_code}"), align="R", ln=1)

    pdf.set_x(21)
    pdf.set_font("Helvetica", "", 9.5)
    pdf.set_text_color(96, 102, 97)
    pdf.cell(90, 6, _latin_safe(f"Room: {room_label}"), ln=0)
    pdf.cell(0, 6, _latin_safe(f"Reservation: {reservation_id}"), align="R", ln=1)

    pdf.set_x(21)
    pdf.cell(90, 6, _latin_safe(f"Stay Dates: {stay_dates}"), ln=0)
    pdf.cell(0, 6, _latin_safe(f"Status: {status}"), align="R", ln=1)

    issued = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    pdf.set_x(21)
    pdf.cell(0, 6, _latin_safe(f"Issued: {issued}"), ln=1)

    # Itemized charges table header
    pdf.set_y(84)
    pdf.set_x(16)
    pdf.set_fill_color(236, 240, 228)
    pdf.set_text_color(41, 49, 29)
    pdf.set_font("Helvetica", "B", 9.5)
    pdf.cell(132, 8, "  Description", border=1, fill=True)
    pdf.cell(46, 8, "Amount (USD)  ", border=1, align="R", fill=True, ln=1)

    # Line items
    pdf.set_font("Helvetica", "", 9.5)
    pdf.set_text_color(32, 37, 34)
    for item in charges:
        label = _latin_safe(str(item.get("label", "Charge")))
        amount = float(item.get("amount", 0.0))
        is_credit = bool(item.get("isCredit", False)) or amount < 0
        amt_str = f"-${abs(amount):,.2f}" if is_credit else f"${amount:,.2f}"
        pdf.set_x(16)
        pdf.cell(132, 8, f"  {label}", border="LRB")
        pdf.cell(46, 8, f"{amt_str}  ", border="LRB", align="R", ln=1)

    # Totals summary
    pdf.ln(6)
    pdf.set_x(118)
    pdf.set_font("Helvetica", "", 10)
    pdf.set_text_color(96, 102, 97)
    pdf.cell(38, 7, "Total Charges:", align="R")
    pdf.set_text_color(32, 37, 34)
    pdf.cell(38, 7, f"${total_amount:,.2f}  ", align="R", ln=1)

    pdf.set_x(118)
    pdf.set_font("Helvetica", "B", 11)
    pdf.set_fill_color(236, 240, 228)
    pdf.cell(38, 9, "Balance Due:", align="R", fill=True)
    pdf.cell(38, 9, f"${balance_amount:,.2f}  ", align="R", fill=True, ln=1)

    # Footer
    pdf.set_y(-28)
    pdf.set_font("Helvetica", "", 8)
    pdf.set_text_color(120, 126, 120)
    pdf.cell(
        0,
        5,
        "VORWIK Multi-Tenant Property Management System | Encrypted Private S3 Invoice Archive",
        align="C",
        ln=1,
    )
    pdf.cell(0, 5, "Thank you for staying with us. No raw payment card data is stored on this ledger.", align="C")

    raw = pdf.output()
    return bytes(raw) if isinstance(raw, (bytes, bytearray)) else str(raw).encode("latin-1")
