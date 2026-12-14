"""Pure-Python RFC 5545 iCalendar (.ics) serializer, parser, and SSRF URL validator."""

from __future__ import annotations

import ipaddress
import re
import socket
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from urllib.parse import urlparse


@dataclass(frozen=True)
class ICalBlockEvent:
    uid: str
    start_date: date
    end_date: date
    summary: str


def _escape_ics_text(value: str) -> str:
    return (
        value.replace("\\", "\\\\")
        .replace(";", "\\;")
        .replace(",", "\\,")
        .replace("\r\n", "\\n")
        .replace("\n", "\\n")
    )


def build_room_ical_feed(
    *,
    hotel_name: str,
    room_number: str,
    events: list[ICalBlockEvent],
) -> str:
    """Serialize active stays and OOO blocks to RFC 5545 VCALENDAR with ZERO guest PII."""
    now_stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    cal_name = _escape_ics_text(f"{hotel_name} - {room_number}")
    lines = [
        "BEGIN:VCALENDAR",
        "VERSION:2.0",
        "PRODID:-//VORWIK PMS//Hospitality Calendar 2.0//EN",
        "CALSCALE:GREGORIAN",
        "METHOD:PUBLISH",
        f"X-WR-CALNAME:{cal_name}",
    ]
    for ev in events:
        if ev.end_date <= ev.start_date:
            continue
        uid = re.sub(r"[^A-Za-z0-9@._-]", "-", ev.uid)[:120]
        summary = _escape_ics_text(ev.summary or "Reserved - VORWIK")
        lines.extend(
            [
                "BEGIN:VEVENT",
                f"UID:{uid}@vorwik.com",
                f"DTSTAMP:{now_stamp}",
                f"DTSTART;VALUE=DATE:{ev.start_date.strftime('%Y%m%d')}",
                f"DTEND;VALUE=DATE:{ev.end_date.strftime('%Y%m%d')}",
                f"SUMMARY:{summary}",
                "STATUS:CONFIRMED",
                "TRANSP:OPAQUE",
                "END:VEVENT",
            ]
        )
    lines.append("END:VCALENDAR")
    return "\r\n".join(lines) + "\r\n"


def _parse_ics_date(raw_value: str) -> date | None:
    """Parse RFC 5545 DATE (YYYYMMDD) or DATETIME (YYYYMMDDTHHMMSS[Z]) to calendar date."""
    val = raw_value.strip()
    m = re.match(r"^(\d{4})(\d{2})(\d{2})", val)
    if not m:
        return None
    try:
        return date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
    except ValueError:
        return None


def parse_ical_events(ics_text: str) -> list[ICalBlockEvent]:
    """Parse VEVENT blocks from Booking.com, Airbnb, Vrbo, Expedia, or Google Calendar .ics feeds."""
    if not ics_text or "BEGIN:VCALENDAR" not in ics_text.upper():
        raise ValueError("Invalid iCalendar feed: missing BEGIN:VCALENDAR header")

    # RFC 5545 §3.1 line unfolding (CRLF or LF followed by single space or tab)
    unfolded = re.sub(r"\r?\n[ \t]", "", ics_text)
    raw_lines = unfolded.splitlines()

    events: list[ICalBlockEvent] = []
    in_event = False
    cur_uid = ""
    cur_start: date | None = None
    cur_end: date | None = None
    cur_summary = ""
    cur_status = ""
    cur_transp = ""
    seq_idx = 0

    for raw in raw_lines:
        line = raw.strip()
        if not line:
            continue
        upper = line.upper()
        if upper == "BEGIN:VEVENT":
            in_event = True
            cur_uid = ""
            cur_start = None
            cur_end = None
            cur_summary = ""
            cur_status = ""
            cur_transp = ""
            continue
        if upper == "END:VEVENT":
            is_transparent = cur_transp.upper() == "TRANSPARENT"
            if in_event and cur_start is not None and cur_status.upper() != "CANCELLED" and not is_transparent:
                end_d = cur_end if (cur_end and cur_end > cur_start) else (cur_start + timedelta(days=1))
                seq_idx += 1
                uid = cur_uid or f"ical-{cur_start.isoformat()}-{end_d.isoformat()}-{seq_idx}"
                events.append(
                    ICalBlockEvent(
                        uid=uid[:240],
                        start_date=cur_start,
                        end_date=end_d,
                        summary=(cur_summary or "External OTA Reservation")[:180],
                    )
                )
            in_event = False
            continue
        if not in_event or ":" not in line:
            continue

        key_part, val_part = line.split(":", 1)
        prop_name = key_part.split(";", 1)[0].strip().upper()
        val = val_part.strip()
        if prop_name == "UID":
            cur_uid = val
        elif prop_name == "DTSTART":
            cur_start = _parse_ics_date(val)
        elif prop_name == "DTEND":
            cur_end = _parse_ics_date(val)
        elif prop_name == "SUMMARY":
            cur_summary = val.replace("\\n", " ").replace("\\,", ",").replace("\\;", ";").replace("\\\\", "\\")
        elif prop_name == "STATUS":
            cur_status = val
        elif prop_name == "TRANSP":
            cur_transp = val

    return events


def validate_ical_import_url(url: str) -> str:
    """Validate an external .ics URL and reject SSRF targets (localhost, link-local, RFC1918 private IPs)."""
    cleaned = url.strip()
    if not cleaned:
        return ""
    parsed = urlparse(cleaned)
    if parsed.scheme not in ("http", "https"):
        raise ValueError("iCal import URL must start with https:// or http://")
    host = (parsed.hostname or "").strip().lower()
    if not host:
        raise ValueError("iCal import URL is missing a valid hostname")
    if host in ("localhost", "localhost.localdomain") or host.endswith(".local") or host.endswith(".internal"):
        raise ValueError("Private or localhost URLs are not allowed for iCal import")

    # Direct IP literal check
    try:
        ip = ipaddress.ip_address(host)
        if ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_multicast or ip.is_reserved:
            raise ValueError("Private or internal IP addresses are not allowed for iCal import")
        return cleaned
    except ValueError as exc:
        if "not allowed" in str(exc):
            raise

    # DNS resolution check (fail closed if resolves to private/metadata IP)
    try:
        infos = socket.getaddrinfo(host, parsed.port or (443 if parsed.scheme == "https" else 80), type=socket.SOCK_STREAM)
        for info in infos:
            ip_str = info[4][0]
            ip = ipaddress.ip_address(ip_str)
            if ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_multicast or ip.is_reserved:
                raise ValueError("iCal URL resolves to a blocked internal network address")
    except socket.gaierror:
        raise ValueError(f"Could not resolve iCal host: {host}")

    return cleaned
