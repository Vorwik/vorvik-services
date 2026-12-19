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


class _FiscalDocPDF(FPDF):
    def __init__(self, footer_org: str, doc_number: str):
        super().__init__(orientation="P", unit="mm", format="A4")
        self._footer_org = _latin_safe(footer_org)
        self._doc_number = _latin_safe(doc_number)
        self.alias_nb_pages()

    def footer(self):
        self.set_y(-16)
        self.set_font("Helvetica", "", 8)
        self.set_text_color(110, 123, 116)
        self.cell(
            135,
            5,
            f"{self._footer_org} | {self._doc_number} | Audited Server Snapshot",
            align="L",
        )
        self.cell(0, 5, f"Page {self.page_no()} of {{nb}}", align="R")


def render_fiscal_document_pdf(snapshot: dict) -> bytes:
    """
    Render a printable A4 PDF strictly from an immutable server-side fiscal snapshot
    (Pro Forma Invoice, Final Tax Invoice, Corporate Invoice, Official Receipt, or Credit Note).
    """
    curr = str(snapshot.get("currency") or "USD").upper()[:3]
    doc_type = str(snapshot.get("docType") or "invoice").lower()
    doc_number = str(snapshot.get("docNumber") or "DOC-0000")
    prop_name = str(snapshot.get("propertyName") or "VORWIK Property")
    legal_name = str(snapshot.get("legalName") or prop_name)
    tax_id = str(snapshot.get("propertyTaxId") or "")
    prop_addr = str(snapshot.get("propertyAddress") or "")
    prop_contact = str(snapshot.get("propertyContact") or "")

    title_map = {
        "proforma": "PRO FORMA INVOICE / ESTIMATE",
        "invoice": "FINAL TAX INVOICE",
        "corporate_invoice": "CORPORATE ACCOUNT INVOICE",
        "receipt": "OFFICIAL PAYMENT RECEIPT",
        "credit_note": "CREDIT NOTE / REVERSAL",
        "refund_receipt": "OFFICIAL REFUND RECEIPT",
    }
    heading = title_map.get(doc_type, "OFFICIAL BILLING DOCUMENT")

    pdf = _FiscalDocPDF(legal_name, doc_number)
    pdf.set_auto_page_break(auto=True, margin=22)
    pdf.add_page()

    # Header bar
    is_proforma = doc_type == "proforma"
    is_cn = doc_type in ("credit_note", "refund_receipt")
    if is_cn:
        pdf.set_fill_color(153, 27, 27)
    elif is_proforma:
        pdf.set_fill_color(30, 64, 175)
    else:
        pdf.set_fill_color(6, 104, 57)

    pdf.rect(0, 0, 210, 38, style="F")
    pdf.set_text_color(255, 255, 255)
    pdf.set_xy(14, 7)
    pdf.set_font("Helvetica", "B", 15)
    pdf.cell(112, 7, _latin_safe(legal_name[:52]), ln=0)
    pdf.set_font("Helvetica", "B", 11)
    pdf.cell(0, 7, _latin_safe(f"{heading}"), align="R", ln=1)

    pdf.set_x(14)
    pdf.set_font("Helvetica", "", 8.5)
    sub_parts = [p for p in (prop_addr, f"Tax/Reg ID: {tax_id}" if tax_id else "", prop_contact) if p]
    pdf.cell(125, 5.5, _latin_safe(" | ".join(sub_parts)[:88]), ln=0)
    pdf.set_font("Helvetica", "B", 10)
    pdf.cell(0, 5.5, _latin_safe(f"No: {doc_number}"), align="R", ln=1)

    pdf.set_x(14)
    pdf.set_font("Helvetica", "", 8)
    bill_lbl = str(snapshot.get("billLabel") or "Consolidated Master Folio")
    status_str = str(snapshot.get("status") or "ISSUED").upper()
    pdf.cell(125, 5, _latin_safe(f"{bill_lbl} · Status: {status_str}"), ln=0)
    pdf.cell(0, 5, _latin_safe(f"Currency: {curr}"), align="R", ln=1)

    # Payer & Stay metadata box
    pdf.set_y(43)
    payer_name = str(snapshot.get("payerName") or snapshot.get("guestName") or "Guest")
    payer_addr = str(snapshot.get("payerAddress") or "")
    payer_tax = str(snapshot.get("payerTaxId") or "")
    folio_code = str(snapshot.get("folioCode") or "")
    res_code = str(snapshot.get("reservationId") or "")
    stay_dates = str(snapshot.get("stayDates") or "")
    issue_date = str(snapshot.get("issueDate") or "")
    business_date = str(snapshot.get("businessDate") or issue_date)

    pdf.set_fill_color(239, 244, 241)
    pdf.set_draw_color(216, 227, 221)
    pdf.rect(14, 43, 182, 34, style="FD")
    pdf.set_text_color(33, 34, 36)
    pdf.set_xy(18, 46)
    pdf.set_font("Helvetica", "B", 9.5)
    pdf.cell(104, 5.5, _latin_safe(f"Bill To: {payer_name[:56]}"), ln=0)
    pdf.set_font("Helvetica", "", 9)
    pdf.cell(0, 5.5, _latin_safe(f"Folio: {folio_code or 'Corporate'} | Ref: {res_code or '-'}"), align="R", ln=1)

    pdf.set_x(18)
    pdf.set_text_color(76, 88, 82)
    extra_payer = payer_addr[:56] if payer_addr else f"Stay Dates: {stay_dates or '-'}"
    if payer_tax:
        extra_payer = f"{extra_payer} (Tax ID: {payer_tax})"
    pdf.cell(110, 5, _latin_safe(extra_payer[:70]), ln=0)
    pdf.cell(0, 5, _latin_safe(f"Issue Date: {issue_date}"), align="R", ln=1)

    pdf.set_x(18)
    pdf.cell(110, 5, _latin_safe(f"Room(s): {snapshot.get('roomLabel') or '-'}"), ln=0)
    pdf.cell(0, 5, _latin_safe(f"Business Date: {business_date}"), align="R", ln=1)

    if snapshot.get("referenceDocNumber"):
        pdf.set_x(18)
        pdf.set_text_color(153, 27, 27)
        pdf.set_font("Helvetica", "B", 8.5)
        pdf.cell(
            0,
            5,
            _latin_safe(f"References Original Document: {snapshot['referenceDocNumber']} | Reason: {str(snapshot.get('reason') or '')[:60]}"),
            ln=1,
        )

    # Line items table
    pdf.set_y(82)
    pdf.set_x(14)
    pdf.set_fill_color(228, 244, 236)
    pdf.set_text_color(15, 81, 50)
    pdf.set_font("Helvetica", "B", 8.5)
    pdf.cell(22, 7.5, " Date", border=1, fill=True)
    pdf.cell(94, 7.5, " Description / Category", border=1, fill=True)
    pdf.cell(16, 7.5, "Qty ", border=1, align="R", fill=True)
    pdf.cell(22, 7.5, "Tax ", border=1, align="R", fill=True)
    pdf.cell(28, 7.5, f"Total ({curr}) ", border=1, align="R", fill=True, ln=1)

    pdf.set_font("Helvetica", "", 8.5)
    pdf.set_text_color(33, 34, 36)
    for item in snapshot.get("items") or []:
        cdate = _latin_safe(str(item.get("serviceDate") or item.get("chargeDate") or "")[:10])
        desc = _latin_safe(str(item.get("label") or item.get("description") or "Charge"))
        qty_str = f"{float(item.get('quantity') or 1):g}"
        tax_amt = float(item.get("taxAmount") or 0)
        tot_amt = float(item.get("amount") or 0)
        is_cr = bool(item.get("isCredit")) or tot_amt < 0
        amt_str = f"-{abs(tot_amt):,.2f}" if is_cr else f"{tot_amt:,.2f}"
        if pdf.get_y() > 258:
            pdf.add_page()
            pdf.set_x(14)
        pdf.set_x(14)
        pdf.cell(22, 7, f" {cdate}", border="LRB")
        pdf.cell(94, 7, f" {desc[:52]}", border="LRB")
        pdf.cell(16, 7, f"{qty_str} ", border="LRB", align="R")
        pdf.cell(22, 7, f"{tax_amt:,.2f} ", border="LRB", align="R")
        pdf.cell(28, 7, f"{amt_str} ", border="LRB", align="R", ln=1)

    # Tax Breakdown section (from immutable component snapshots)
    tax_breakdown = snapshot.get("taxBreakdown") or []
    if tax_breakdown:
        pdf.ln(4)
        pdf.set_x(14)
        pdf.set_font("Helvetica", "B", 8.5)
        pdf.set_text_color(15, 81, 50)
        pdf.cell(0, 6, "Tax & Service Charge Breakdown", ln=1)
        pdf.set_font("Helvetica", "", 8)
        pdf.set_text_color(55, 65, 81)
        for tb in tax_breakdown:
            pdf.set_x(14)
            t_lbl = f"  {tb.get('code', 'TAX')} - {tb.get('name', 'Tax')} ({tb.get('rateValue', 0)}% {tb.get('taxMode', '')})"
            pdf.cell(132, 5.5, _latin_safe(t_lbl[:72]))
            pdf.cell(50, 5.5, f"{curr} {float(tb.get('amount') or 0):,.2f}", align="R", ln=1)

    # Totals summary
    pdf.ln(5)
    summary_rows = [
        ("Subtotal (Excl. Tax):", float(snapshot.get("subtotalAmount") or 0)),
        ("Discounts Applied:", -abs(float(snapshot.get("discountAmount") or 0))),
        ("Service Charge:", float(snapshot.get("serviceChargeAmount") or 0)),
        ("Taxes Total:", float(snapshot.get("taxAmount") or 0)),
        ("Document Total:", float(snapshot.get("totalAmount") or 0)),
        ("Advances Allocated:", float(snapshot.get("advancesApplied") or 0)),
        ("Payments Received:", float(snapshot.get("paidAmount") or 0)),
    ]
    for label, val in summary_rows:
        if label == "Discounts Applied:" and val == 0:
            continue
        if label == "Advances Allocated:" and val == 0:
            continue
        pdf.set_x(108)
        pdf.set_font("Helvetica", "B" if "Document Total" in label else "", 9)
        pdf.set_text_color(33, 34, 36)
        pdf.cell(48, 6, label, align="R")
        pdf.cell(40, 6, f"{curr} {val:,.2f} ", align="R", ln=1)

    pdf.set_x(108)
    pdf.set_fill_color(228, 244, 236)
    pdf.set_text_color(15, 81, 50)
    pdf.set_font("Helvetica", "B", 10)
    pdf.cell(48, 8, "Balance Due:", align="R", fill=True)
    pdf.cell(40, 8, f"{curr} {float(snapshot.get('balanceAmount') or 0):,.2f} ", align="R", fill=True, ln=1)

    notes = str(snapshot.get("notes") or "").strip()
    if notes:
        pdf.ln(5)
        pdf.set_x(14)
        pdf.set_font("Helvetica", "I", 8)
        pdf.set_text_color(76, 88, 82)
        pdf.multi_cell(182, 4.5, _latin_safe(f"Terms & Notes: {notes}"))

    raw = pdf.output()
    return bytes(raw) if isinstance(raw, (bytes, bytearray)) else str(raw).encode("latin-1")
