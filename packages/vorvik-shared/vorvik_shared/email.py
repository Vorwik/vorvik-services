"""Transactional email sender via Gmail SMTP (vorwiktechnical@gmail.com) with Resend fallback & safe dry-run."""

from __future__ import annotations

import asyncio
import base64
import html
import logging
import os
import smtplib
from email.message import EmailMessage
from typing import Any

import httpx

from .config import get_settings

logger = logging.getLogger("vorvik.email")

RESEND_ENDPOINT = "https://api.resend.com/emails"


def _send_via_smtp_sync(
    *,
    host: str,
    port: int,
    user: str,
    password: str,
    from_email: str,
    recipients: list[str],
    subject: str,
    html_body: str,
    reply_to: str | None,
    attachments: list[dict[str, str]] | None,
) -> dict[str, Any]:
    msg = EmailMessage()
    msg["From"] = from_email
    msg["To"] = ", ".join(recipients)
    msg["Subject"] = subject
    if reply_to:
        msg["Reply-To"] = reply_to
    msg.set_content("View this message in an HTML-compatible email client.")
    msg.add_alternative(html_body, subtype="html")

    if attachments:
        for att in attachments:
            fname = att.get("filename") or "attachment.pdf"
            b64 = att.get("content") or ""
            try:
                raw = base64.b64decode(b64)
                msg.add_attachment(raw, maintype="application", subtype="pdf", filename=fname)
            except Exception as att_exc:
                logger.warning("Skipping malformed email attachment %s: %s", fname, att_exc)

    if port == 465:
        with smtplib.SMTP_SSL(host, port, timeout=12) as server:
            server.login(user, password)
            server.send_message(msg)
    else:
        with smtplib.SMTP(host, port, timeout=12) as server:
            server.ehlo()
            server.starttls()
            server.ehlo()
            server.login(user, password)
            server.send_message(msg)

    return {
        "sent": True,
        "provider": "gmail_smtp",
        "mode": "live",
        "from": user,
        "to": recipients,
    }


async def send_email(
    *,
    to: str | list[str],
    subject: str,
    html_body: str,
    reply_to: str | None = None,
    attachments: list[dict[str, str]] | None = None,
) -> dict[str, Any]:
    """Send a transactional email via Gmail SMTP (vorwiktechnical@gmail.com) or Resend fallback."""
    settings = get_settings()
    recipients = [to] if isinstance(to, str) else [r for r in to if r]
    recipients = [r.strip() for r in recipients if r and "@" in r]
    if not recipients:
        return {"sent": False, "mode": "skipped", "reason": "No valid recipient email"}

    smtp_user = (settings.smtp_user or os.getenv("SMTP_USER") or "vorwiktechnical@gmail.com").strip()
    smtp_password = (
        settings.smtp_password
        or settings.gmail_app_password
        or os.getenv("SMTP_PASSWORD")
        or os.getenv("GMAIL_APP_PASSWORD")
        or ""
    ).replace(" ", "").strip()
    smtp_host = (settings.smtp_host or os.getenv("SMTP_HOST") or "smtp.gmail.com").strip()
    smtp_port = int(settings.smtp_port or os.getenv("SMTP_PORT") or 587)
    smtp_from = (settings.smtp_from_email or f"VORWIK Hospitality <{smtp_user}>").strip()

    if smtp_password:
        try:
            return await asyncio.to_thread(
                _send_via_smtp_sync,
                host=smtp_host,
                port=smtp_port,
                user=smtp_user,
                password=smtp_password,
                from_email=smtp_from,
                recipients=recipients,
                subject=subject,
                html_body=html_body,
                reply_to=reply_to,
                attachments=attachments,
            )
        except Exception as exc:
            logger.warning("Gmail SMTP delivery failed for %s: %s", smtp_user, exc)
            return {
                "sent": False,
                "provider": "gmail_smtp",
                "mode": "error",
                "reason": str(exc)[:240],
            }

    api_key = (settings.resend_api_key or "").strip()
    if not api_key:
        logger.info(
            "[EMAIL DRY-RUN] from=%s to=%s subject=%r (set SMTP_PASSWORD / GMAIL_APP_PASSWORD for Gmail SMTP)",
            smtp_user,
            recipients,
            subject,
        )
        return {
            "sent": False,
            "provider": "gmail_smtp",
            "mode": "dry-run",
            "from": smtp_user,
            "to": recipients,
            "reason": "SMTP_PASSWORD / GMAIL_APP_PASSWORD not configured",
        }

    payload: dict[str, Any] = {
        "from": settings.resend_from_email,
        "to": recipients,
        "subject": subject,
        "html": html_body,
    }
    if reply_to:
        payload["reply_to"] = reply_to
    if attachments:
        payload["attachments"] = attachments

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(
                RESEND_ENDPOINT,
                headers={
                    "Authorization": f"Bearer {api_key}",
                    "Content-Type": "application/json",
                },
                json=payload,
            )
            if 200 <= resp.status_code < 300:
                data = resp.json()
                return {
                    "sent": True,
                    "provider": "resend",
                    "mode": "live",
                    "id": data.get("id"),
                    "to": recipients,
                }
            logger.warning("Resend returned %s: %s", resp.status_code, resp.text[:300])
            return {
                "sent": False,
                "provider": "resend",
                "mode": "error",
                "status": resp.status_code,
                "reason": resp.text[:240],
            }
    except Exception as exc:
        logger.warning("Resend delivery exception: %s", exc)
        return {"sent": False, "provider": "resend", "mode": "error", "reason": str(exc)[:240]}


def _shell(title: str, subtitle: str, body_html: str, footer_note: str) -> str:
    return f"""<!DOCTYPE html>
<html>
<head><meta charset="utf-8" /></head>
<body style="margin:0;padding:24px;background:#f4f7f5;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;color:#18392b;">
  <div style="max-width:600px;margin:0 auto;background:#ffffff;border:1px solid #d7e2dc;border-radius:10px;overflow:hidden;">
    <div style="background:#066839;color:#ffffff;padding:24px 28px;">
      <div style="font-size:11px;letter-spacing:0.14em;text-transform:uppercase;opacity:0.85;">VORWIK Hospitality</div>
      <h1 style="margin:6px 0 0;font-size:22px;font-weight:700;">{html.escape(title)}</h1>
      <div style="margin-top:4px;font-size:13px;opacity:0.9;">{html.escape(subtitle)}</div>
    </div>
    <div style="padding:24px 28px;font-size:14px;line-height:1.6;">
      {body_html}
    </div>
    <div style="background:#f7faf8;border-top:1px solid #e3ece7;padding:16px 28px;font-size:12px;color:#5a6b62;">
      {html.escape(footer_note)}
    </div>
  </div>
</body>
</html>"""


async def send_booking_confirmation_email(
    *,
    to_email: str,
    guest_name: str,
    confirmation_code: str,
    hotel_name: str,
    hotel_address: str,
    check_in_date: str,
    check_out_date: str,
    check_in_time: str,
    check_out_time: str,
    room_type: str,
    room_number: str,
    nights: int,
    currency: str,
    subtotal: float,
    discount_amount: float,
    tax_amount: float,
    total_amount: float,
    special_requests: str = "",
) -> dict[str, Any]:
    e = html.escape
    discount_row = (
        f"<tr><td style='padding:6px 0;color:#1b7d4f;'>Promo Discount</td>"
        f"<td style='padding:6px 0;text-align:right;font-family:monospace;color:#1b7d4f;'>-{e(currency)} {discount_amount:,.2f}</td></tr>"
        if discount_amount > 0
        else ""
    )
    req_block = (
        f"<p style='margin:14px 0 0;padding:10px 12px;background:#f4f7f5;border-radius:6px;font-size:13px;'>"
        f"<strong>Special Requests:</strong> {e(special_requests)}</p>"
        if special_requests.strip()
        else ""
    )
    body = f"""
      <p style="margin:0 0 14px;">Dear <strong>{e(guest_name)}</strong>,</p>
      <p style="margin:0 0 18px;">Your reservation at <strong>{e(hotel_name)}</strong> is confirmed. Present your confirmation code at reception on arrival.</p>
      <div style="background:#eef6f1;border:1px solid #c4dfd0;border-radius:8px;padding:14px 18px;margin-bottom:18px;">
        <div style="font-size:11px;text-transform:uppercase;letter-spacing:0.08em;color:#0f5132;">Confirmation Reference</div>
        <div style="font-size:22px;font-weight:700;font-family:monospace;color:#066839;margin-top:2px;">{e(confirmation_code)}</div>
      </div>
      <table style="width:100%;border-collapse:collapse;font-size:13px;margin-bottom:16px;">
        <tr><td style="padding:6px 0;color:#5a6b62;">Room Category</td><td style="padding:6px 0;text-align:right;font-weight:600;">{e(room_type)} ({e(room_number)})</td></tr>
        <tr><td style="padding:6px 0;color:#5a6b62;">Check-In</td><td style="padding:6px 0;text-align:right;font-weight:600;">{e(check_in_date)} (from {e(check_in_time)})</td></tr>
        <tr><td style="padding:6px 0;color:#5a6b62;">Check-Out</td><td style="padding:6px 0;text-align:right;font-weight:600;">{e(check_out_date)} (by {e(check_out_time)})</td></tr>
        <tr><td style="padding:6px 0;color:#5a6b62;">Stay Duration</td><td style="padding:6px 0;text-align:right;">{nights} night(s)</td></tr>
        <tr style="border-top:1px solid #e3ece7;"><td style="padding:8px 0 6px;color:#5a6b62;">Room Subtotal</td><td style="padding:8px 0 6px;text-align:right;font-family:monospace;">{e(currency)} {subtotal:,.2f}</td></tr>
        {discount_row}
        <tr><td style="padding:6px 0;color:#5a6b62;">Taxes &amp; Charges</td><td style="padding:6px 0;text-align:right;font-family:monospace;">{e(currency)} {tax_amount:,.2f}</td></tr>
        <tr style="border-top:2px solid #066839;"><td style="padding:10px 0;font-weight:700;font-size:15px;">Total Stay Amount</td><td style="padding:10px 0;text-align:right;font-weight:700;font-size:15px;font-family:monospace;color:#066839;">{e(currency)} {total_amount:,.2f}</td></tr>
      </table>
      {req_block}
    """
    return await send_email(
        to=to_email,
        subject=f"Booking Confirmed: {confirmation_code} — {hotel_name}",
        html_body=_shell(
            f"Reservation Confirmed · {confirmation_code}",
            f"{hotel_name} · {hotel_address}" if hotel_address else hotel_name,
            body,
            f"Powered by VORWIK PMS · Direct Commission-Free Reservation for {hotel_name}",
        ),
    )


async def send_folio_invoice_email(
    *,
    to_email: str,
    guest_name: str,
    folio_code: str,
    hotel_name: str,
    currency: str,
    total_amount: float,
    balance_amount: float,
    window_label: str,
    pdf_bytes: bytes,
) -> dict[str, Any]:
    e = html.escape
    body = f"""
      <p style="margin:0 0 14px;">Dear <strong>{e(guest_name)}</strong>,</p>
      <p style="margin:0 0 16px;">Please find attached your official Legal Tax Invoice PDF for <strong>{e(folio_code)}</strong> ({e(window_label)}) from <strong>{e(hotel_name)}</strong>.</p>
      <table style="width:100%;border-collapse:collapse;font-size:13px;background:#f7faf8;border:1px solid #dce7e1;border-radius:8px;">
        <tr><td style="padding:10px 14px;color:#5a6b62;">Invoice / Folio</td><td style="padding:10px 14px;text-align:right;font-family:monospace;font-weight:600;">{e(folio_code)}</td></tr>
        <tr><td style="padding:10px 14px;color:#5a6b62;">Total Charges</td><td style="padding:10px 14px;text-align:right;font-family:monospace;">{e(currency)} {total_amount:,.2f}</td></tr>
        <tr><td style="padding:10px 14px;color:#5a6b62;">Remaining Balance</td><td style="padding:10px 14px;text-align:right;font-family:monospace;font-weight:700;color:#066839;">{e(currency)} {balance_amount:,.2f}</td></tr>
      </table>
    """
    encoded_pdf = base64.b64encode(pdf_bytes).decode("ascii")
    return await send_email(
        to=to_email,
        subject=f"Tax Invoice {folio_code} — {hotel_name}",
        html_body=_shell(
            f"Tax Invoice · {folio_code}",
            hotel_name,
            body,
            f"Official itemized tax statement generated by {hotel_name} via VORWIK PMS.",
        ),
        attachments=[{"filename": f"{folio_code}-tax-invoice.pdf", "content": encoded_pdf}],
    )


async def send_staff_invitation_email(
    *,
    to_email: str,
    full_name: str,
    role: str,
    organization_name: str,
    invited_by_email: str,
    invite_url: str,
) -> dict[str, Any]:
    e = html.escape
    body = f"""
      <p style="margin:0 0 14px;">Hi <strong>{e(full_name)}</strong>,</p>
      <p style="margin:0 0 16px;">You have been invited by <strong>{e(invited_by_email)}</strong> to join <strong>{e(organization_name)}</strong> on VORWIK PMS as <strong>{e(role)}</strong>.</p>
      <div style="margin:22px 0;text-align:center;">
        <a href="{e(invite_url)}" style="display:inline-block;background:#066839;color:#ffffff;text-decoration:none;font-weight:600;padding:12px 26px;border-radius:6px;font-size:14px;">
          Accept Invitation &amp; Set Password
        </a>
      </div>
      <p style="margin:0;font-size:12px;color:#5a6b62;">This one-time secure link expires in 7 days. If the button does not open, paste this URL into your browser:<br />
      <span style="font-family:monospace;word-break:break-all;">{e(invite_url)}</span></p>
    """
    return await send_email(
        to=to_email,
        subject=f"You're invited to {organization_name} on VORWIK PMS",
        html_body=_shell(
            "Staff Workspace Invitation",
            f"{organization_name} · Role: {role}",
            body,
            "If you did not expect this invitation, you can safely ignore this email.",
        ),
    )


async def send_sales_inquiry_notification_email(
    *,
    full_name: str,
    lead_email: str,
    phone: str,
    hotel_name: str,
    country: str,
    rooms_count: int,
    requested_package: str,
    message: str,
    source_page: str,
) -> dict[str, Any]:
    """Notify VORWIK sales team immediately when a hotel submits the Talk to Us / Upgrade form."""
    settings = get_settings()
    target = (settings.sales_notify_email or "sachinigunasekara2004@gmail.com").strip()
    e = html.escape
    superadmin_url = f"{settings.public_app_url.rstrip('/')}/superadmin"
    body = f"""
      <p style="margin:0 0 14px;">A new hotel lead just requested to talk with VORWIK Sales!</p>
      <table style="width:100%;border-collapse:collapse;font-size:13px;background:#f7faf8;border:1px solid #dce7e1;border-radius:8px;margin-bottom:16px;">
        <tr><td style="padding:8px 14px;color:#5a6b62;">Contact Name</td><td style="padding:8px 14px;text-align:right;font-weight:600;">{e(full_name)}</td></tr>
        <tr><td style="padding:8px 14px;color:#5a6b62;">Email</td><td style="padding:8px 14px;text-align:right;font-family:monospace;">{e(lead_email)}</td></tr>
        <tr><td style="padding:8px 14px;color:#5a6b62;">Phone / WhatsApp</td><td style="padding:8px 14px;text-align:right;">{e(phone or "Not provided")}</td></tr>
        <tr><td style="padding:8px 14px;color:#5a6b62;">Hotel / Group</td><td style="padding:8px 14px;text-align:right;font-weight:600;">{e(hotel_name or "Not specified")}</td></tr>
        <tr><td style="padding:8px 14px;color:#5a6b62;">Country</td><td style="padding:8px 14px;text-align:right;font-weight:700;color:#066839;">{e(country or "Not specified")}</td></tr>
        <tr><td style="padding:8px 14px;color:#5a6b62;">Room Count</td><td style="padding:8px 14px;text-align:right;font-family:monospace;">{rooms_count} rooms</td></tr>
        <tr><td style="padding:8px 14px;color:#5a6b62;">Requested Package</td><td style="padding:8px 14px;text-align:right;text-transform:uppercase;font-weight:700;color:#066839;">{e(requested_package)}</td></tr>
        <tr><td style="padding:8px 14px;color:#5a6b62;">Source Page</td><td style="padding:8px 14px;text-align:right;font-family:monospace;">{e(source_page)}</td></tr>
      </table>
      {f"<div style='padding:12px 14px;background:#eef6f1;border-radius:6px;font-size:13px;margin-bottom:18px;'><strong>Message:</strong><br/>{e(message)}</div>" if message.strip() else ""}
      <div style="text-align:center;margin-top:18px;">
        <a href="{e(superadmin_url)}" style="display:inline-block;background:#066839;color:#ffffff;text-decoration:none;font-weight:600;padding:11px 22px;border-radius:6px;font-size:14px;">
          Open Superadmin Leads Inbox →
        </a>
      </div>
    """
    return await send_email(
        to=target,
        reply_to=lead_email,
        subject=f"New VORWIK Lead ({country or 'Global'} · {rooms_count} rooms): {hotel_name or full_name}",
        html_body=_shell(
            f"New Sales Inquiry · {requested_package.upper()}",
            f"{hotel_name or full_name} ({country or 'Global'})",
            body,
            "Reply directly to this email to respond to the hotel contact.",
        ),
    )


async def send_auth_pin_email(
    *,
    to_email: str,
    full_name: str,
    pin_code: str,
    purpose: str,
) -> dict[str, Any]:
    """Send a 6-digit security PIN for signup email verification or password reset."""
    e = html.escape
    if purpose == "password_reset":
        title = "Reset Your VORWIK Password"
        subtitle = "6-Digit Password Reset Code"
        intro = "Use the 6-digit verification PIN below to reset your VORWIK account password:"
        subj = f"{pin_code} is your VORWIK password reset PIN"
    else:
        title = "Verify Your VORWIK Email"
        subtitle = "6-Digit Account Verification PIN"
        intro = "Welcome to VORWIK! Enter this 6-digit PIN to verify your email and continue setting up your hotel:"
        subj = f"{pin_code} — Verify your VORWIK account"

    body = f"""
      <p style="margin:0 0 12px;">Hi <strong>{e(full_name or "there")}</strong>,</p>
      <p style="margin:0 0 18px;">{e(intro)}</p>
      <div style="margin:20px 0;padding:18px;text-align:center;background:#eef6f1;border:1px solid #cce3d5;border-radius:10px;">
        <div style="font-size:11px;text-transform:uppercase;letter-spacing:0.14em;color:#5a6b62;margin-bottom:6px;">6-Digit Security PIN</div>
        <div style="font-family:monospace;font-size:32px;font-weight:700;letter-spacing:0.28em;color:#066839;">{e(pin_code)}</div>
      </div>
      <p style="margin:0;font-size:12px;color:#5a6b62;">This code expires in 15 minutes. If you did not request this, you can safely ignore this email.</p>
    """
    return await send_email(
        to=to_email,
        subject=subj,
        html_body=_shell(
            title,
            subtitle,
            body,
            "VORWIK Security · Never share this 6-digit PIN with anyone.",
        ),
    )


async def send_hotel_signin_link_email(
    *,
    to_email: str,
    full_name: str,
    hotel_label: str,
    package_name: str,
    max_rooms: int,
    signin_url: str,
    include_password: bool = False,
    temporary_password: str = "",
) -> dict[str, Any]:
    """Send hotel onboarding sign-in link to Superadmin-approved hotel owners."""
    e = html.escape
    room_limit_label = "Unlimited rooms" if max_rooms >= 9999 else f"Up to {max_rooms} rooms"
    pw_block = (
        f"""
        <div style="margin:14px 0;padding:12px 14px;background:#f7faf8;border:1px solid #d7e2dc;border-radius:8px;font-size:13px;">
          <div style="color:#5a6b62;font-size:11px;text-transform:uppercase;letter-spacing:0.08em;">Temporary Initial Password</div>
          <div style="font-family:monospace;font-size:16px;font-weight:700;color:#18392b;margin-top:4px;">{e(temporary_password)}</div>
        </div>
        """
        if include_password and temporary_password
        else """
        <p style="margin:12px 0;padding:12px 14px;background:#fffbeb;border:1px solid #fde68a;border-radius:8px;font-size:13px;color:#92400e;">
          <strong>Password Security:</strong> Your temporary password is kept private by your VORWIK administrator and will be shared directly with you when activating your hotel.
        </p>
        """
    )

    body = f"""
      <p style="margin:0 0 14px;">Hi <strong>{e(full_name or "Partner")}</strong>,</p>
      <p style="margin:0 0 14px;">Your VORWIK PMS account for <strong>{e(hotel_label or "your hotel")}</strong> has been approved and provisioned.</p>
      <table style="width:100%;border-collapse:collapse;font-size:13px;background:#f7faf8;border:1px solid #dce7e1;border-radius:8px;margin-bottom:16px;">
        <tr><td style="padding:8px 14px;color:#5a6b62;">Login Email</td><td style="padding:8px 14px;text-align:right;font-family:monospace;font-weight:600;">{e(to_email)}</td></tr>
        <tr><td style="padding:8px 14px;color:#5a6b62;">Assigned Plan</td><td style="padding:8px 14px;text-align:right;font-weight:700;color:#066839;">{e(package_name)}</td></tr>
        <tr><td style="padding:8px 14px;color:#5a6b62;">Plan Room Limit</td><td style="padding:8px 14px;text-align:right;font-family:monospace;">{e(room_limit_label)}</td></tr>
      </table>
      {pw_block}
      <p style="margin:0 0 16px;font-size:13px;color:#3d4d44;">
        On your first sign-in, VORWIK will automatically launch your <strong>Hotel Setup Wizard</strong> so you can configure your hotel profile, add rooms within your plan limit, and invite your team.
      </p>
      <div style="text-align:center;margin:20px 0 8px;">
        <a href="{e(signin_url)}" style="display:inline-block;background:#066839;color:#ffffff;text-decoration:none;font-weight:600;padding:12px 24px;border-radius:6px;font-size:14px;">
          Sign In &amp; Set Up Your Hotel →
        </a>
      </div>
      <p style="margin:10px 0 0;font-size:11px;color:#5a6b62;word-break:break-all;">Direct Sign-In Link: {e(signin_url)}</p>
    """
    return await send_email(
        to=to_email,
        subject=f"Your VORWIK PMS Sign-In & Hotel Setup Link ({hotel_label or package_name})",
        html_body=_shell(
            "Your Hotel Workspace Is Ready",
            f"{package_name} · First-Login Hotel Setup",
            body,
            "VORWIK PMS · After signing in with the email & password given by our team, you can configure your hotel and add rooms up to your plan limit.",
        ),
    )
