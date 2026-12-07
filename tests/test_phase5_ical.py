"""Unit tests for Phase 5 RFC 5545 iCal serializer, folded-line parser, and SSRF protection."""

from __future__ import annotations

from datetime import date

import pytest

from vorvik_shared.ical import (
    ICalBlockEvent,
    build_room_ical_feed,
    parse_ical_events,
    validate_ical_import_url,
)


def test_ical_round_trip_and_zero_pii():
    events = [
        ICalBlockEvent(uid="res-VRV-9001", start_date=date(2026, 12, 20), end_date=date(2026, 12, 23), summary="Reserved - VORWIK"),
        ICalBlockEvent(uid="ooo-123", start_date=date(2026, 12, 25), end_date=date(2026, 12, 27), summary="Not Available (Maintenance) - VORWIK"),
    ]
    ics = build_room_ical_feed(hotel_name="Emerald Resort", room_number="RM 101", events=events)
    assert "BEGIN:VCALENDAR" in ics
    assert "END:VCALENDAR" in ics
    assert "DTSTART;VALUE=DATE:20261220" in ics
    assert "DTEND;VALUE=DATE:20261223" in ics

    parsed = parse_ical_events(ics)
    assert len(parsed) == 2
    assert parsed[0].start_date == date(2026, 12, 20)
    assert parsed[0].end_date == date(2026, 12, 23)
    assert parsed[1].start_date == date(2026, 12, 25)
    assert parsed[1].end_date == date(2026, 12, 27)


def test_ical_parser_handles_folded_lines_datetime_and_cancelled():
    raw = (
        "BEGIN:VCALENDAR\r\n"
        "VERSION:2.0\r\n"
        "BEGIN:VEVENT\r\n"
        "UID:airbnb-folded-\r\n"
        " 998877\r\n"
        "DTSTART;TZID=UTC:20261215T150000Z\r\n"
        "DTEND;TZID=UTC:20261218T110000Z\r\n"
        "SUMMARY:Airbnb (Not available)\r\n"
        "END:VEVENT\r\n"
        "BEGIN:VEVENT\r\n"
        "UID:cancelled-1\r\n"
        "DTSTART;VALUE=DATE:20261219\r\n"
        "DTEND;VALUE=DATE:20261221\r\n"
        "STATUS:CANCELLED\r\n"
        "END:VEVENT\r\n"
        "END:VCALENDAR\r\n"
    )
    events = parse_ical_events(raw)
    assert len(events) == 1
    assert events[0].uid == "airbnb-folded-998877"
    assert events[0].start_date == date(2026, 12, 15)
    assert events[0].end_date == date(2026, 12, 18)


def test_ical_ssrf_blocks_internal_targets():
    for bad in (
        "http://127.0.0.1/cal.ics",
        "http://localhost:8000/cal.ics",
        "http://169.254.169.254/latest/meta-data/",
        "http://10.0.0.5/internal.ics",
        "http://192.168.1.1/cal.ics",
        "ftp://example.com/cal.ics",
    ):
        with pytest.raises(ValueError):
            validate_ical_import_url(bad)
