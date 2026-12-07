from __future__ import annotations

from datetime import datetime, timezone
from typing import Sequence

from fpdf import FPDF


def _latin_safe(value: str) -> str:
    """Normalize Unicode punctuation for built-in PDF Helvetica."""
    replacements = {
        "\u2013": "-",
        "\u2014": "-",
        "\u00b7": "|",
        "\u2022": "*",
        "\u00d7": "x",
        "\u2019": "'",
        "\u201c": '"',
        "\u201d": '"',
        "\u20ac": "EUR ",
        "\u00a3": "GBP ",
        "\u20b9": "INR ",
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
    property_name: str = "VORWIK Property",
    legal_name: str = "",
    tax_id: str = "",
    property_address: str = "",
    currency_code: str = "USD",
    window_label: str = "Full Folio",
) -> bytes:
    """Render a commercial multi-currency Legal Tax Invoice PDF in VORWIK Forest Emerald branding."""
    curr = (currency_code or "USD").upper()
    pdf = FPDF(orientation="P", unit="mm", format="A4")
    pdf.set_auto_page_break(auto=True, margin=18)
    pdf.add_page()

    # Brand header bar (Dartmouth Green #066839)
    pdf.set_fill_color(6, 104, 57)
    pdf.rect(0, 0, 210, 38, style="F")
    pdf.set_text_color(255, 255, 255)
    pdf.set_xy(16, 8)
    pdf.set_font("Helvetica", "B", 16)
    pdf.cell(110, 8, _latin_safe(legal_name or property_name), ln=0)
    pdf.set_font("Helvetica", "B", 10)
    pdf.cell(0, 8, _latin_safe(f"TAX INVOICE #{folio_code.replace('FOL', 'INV')}"), align="R", ln=1)

    pdf.set_x(16)
    pdf.set_font("Helvetica", "", 8.5)
    sub_left = property_address or property_name
    if tax_id:
        sub_left = f"{sub_left} | Tax/VAT ID: {tax_id}"
    pdf.cell(125, 5.5, _latin_safe(sub_left), ln=0)
    pdf.cell(0, 5.5, _latin_safe(window_label), align="R", ln=1)

    pdf.set_x(16)
    pdf.set_font("Helvetica", "", 8)
    pdf.cell(0, 5, "OFFICIAL COMMERCIAL HOSPITALITY TAX INVOICE", ln=1)

    # Folio metadata card (Soft Emerald #EFF4F1)
    pdf.set_y(44)
    pdf.set_fill_color(239, 244, 241)
    pdf.set_draw_color(216, 227, 221)
    pdf.rect(16, 44, 178, 32, style="FD")

    pdf.set_text_color(33, 34, 36)  # Eerie Black #212224
    pdf.set_xy(21, 48)
    pdf.set_font("Helvetica", "B", 10.5)
    pdf.cell(95, 6, _latin_safe(f"Bill To: {guest_name}"), ln=0)
    pdf.cell(0, 6, _latin_safe(f"Folio: {folio_code}"), align="R", ln=1)

    pdf.set_x(21)
    pdf.set_font("Helvetica", "", 9)
    pdf.set_text_color(76, 88, 82)
    pdf.cell(95, 5.5, _latin_safe(f"Room: {room_label}"), ln=0)
    pdf.cell(0, 5.5, _latin_safe(f"Reservation: {reservation_id}"), align="R", ln=1)

    pdf.set_x(21)
    pdf.cell(95, 5.5, _latin_safe(f"Stay Dates: {stay_dates}"), ln=0)
    pdf.cell(0, 5.5, _latin_safe(f"Status: {status}"), align="R", ln=1)

    issued = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    pdf.set_x(21)
    pdf.cell(95, 5.5, _latin_safe(f"Issued: {issued}"), ln=0)
    pdf.cell(0, 5.5, _latin_safe(f"Currency: {curr}"), align="R", ln=1)

    # Itemized table header (Light Emerald #E4F4EC / Castleton Green #0F5132)
    pdf.set_y(84)
    pdf.set_x(16)
    pdf.set_fill_color(228, 244, 236)
    pdf.set_text_color(15, 81, 50)
    pdf.set_font("Helvetica", "B", 9)
    pdf.cell(24, 8, "  Date", border=1, fill=True)
    pdf.cell(108, 8, "  Description", border=1, fill=True)
    pdf.cell(46, 8, f"Amount ({curr})  ", border=1, align="R", fill=True, ln=1)

    pdf.set_font("Helvetica", "", 9)
    pdf.set_text_color(33, 34, 36)
    tax_sum = 0.0
    for item in charges:
        if item.get("isVoided"):
            continue
        cdate = _latin_safe(str(item.get("chargeDate") or "")[:10])
        label = _latin_safe(str(item.get("label", "Charge")))
        amount = float(item.get("amount", 0.0))
        tax_sum += float(item.get("taxAmount", 0.0) or 0.0)
        is_credit = bool(item.get("isCredit", False)) or amount < 0
        amt_str = f"-{curr} {abs(amount):,.2f}" if is_credit else f"{curr} {amount:,.2f}"
        pdf.set_x(16)
        pdf.cell(24, 7.5, f"  {cdate}", border="LRB")
        pdf.cell(108, 7.5, f"  {label[:56]}", border="LRB")
        pdf.cell(46, 7.5, f"{amt_str}  ", border="LRB", align="R", ln=1)

    # Totals summary
    pdf.ln(6)
    if tax_sum > 0:
        pdf.set_x(112)
        pdf.set_font("Helvetica", "", 9.5)
        pdf.set_text_color(76, 88, 82)
        pdf.cell(42, 6.5, "Included / Line Tax:", align="R")
        pdf.set_text_color(33, 34, 36)
        pdf.cell(40, 6.5, f"{curr} {tax_sum:,.2f}  ", align="R", ln=1)

    pdf.set_x(112)
    pdf.set_font("Helvetica", "", 10)
    pdf.set_text_color(76, 88, 82)
    pdf.cell(42, 7, "Total Charges:", align="R")
    pdf.set_text_color(33, 34, 36)
    pdf.cell(40, 7, f"{curr} {total_amount:,.2f}  ", align="R", ln=1)

    pdf.set_x(112)
    pdf.set_font("Helvetica", "B", 10.5)
    pdf.set_fill_color(228, 244, 236)
    pdf.set_text_color(15, 81, 50)
    pdf.cell(42, 9, "Balance Due:", align="R", fill=True)
    pdf.cell(40, 9, f"{curr} {balance_amount:,.2f}  ", align="R", fill=True, ln=1)

    # Footer
    pdf.set_y(-26)
    pdf.set_font("Helvetica", "", 8)
    pdf.set_text_color(110, 123, 116)
    pdf.cell(
        0,
        5,
        _latin_safe(f"Issued by {legal_name or property_name} via VORWIK Commercial PMS | Append-Only Audited Ledger"),
        align="C",
        ln=1,
    )
    pdf.cell(0, 5, "Thank you for your stay. No raw payment card numbers are stored on this ledger.", align="C")

    raw = pdf.output()
    return bytes(raw) if isinstance(raw, (bytes, bytearray)) else str(raw).encode("latin-1")
