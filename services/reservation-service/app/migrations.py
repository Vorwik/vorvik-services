"""Phase 12D Router (hosted in reservation-service): CSV / Cloudbeds / eZee Migration Importer."""

from __future__ import annotations

import csv
import io
import json
from datetime import date, datetime
from decimal import Decimal
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.database import get_db_session, set_tenant_rls_context
from vorvik_shared.security import TenantContext, require_permission

router = APIRouter(tags=["migrations"])


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    return forwarded or (request.client.host if request.client else "unknown")


PRESETS: dict[str, dict[str, dict[str, str]]] = {
    "guests": {
        "ezee": {"name": "Guest Name", "email": "Email", "phone": "Mobile", "city": "City", "idNumber": "ID No"},
        "cloudbeds": {"name": "Guest", "email": "Email", "phone": "Phone", "city": "Country", "idNumber": "Document Number"},
        "booking": {"name": "Booker name", "email": "Email", "phone": "Telephone", "city": "Country", "idNumber": ""},
    },
    "reservations": {
        "ezee": {
            "guestName": "Guest Name",
            "email": "Email",
            "phone": "Mobile",
            "roomNumber": "Room No",
            "checkInDate": "Arrival",
            "checkOutDate": "Departure",
            "nightlyRate": "Tariff",
            "channel": "Source",
        },
        "cloudbeds": {
            "guestName": "Guest Name",
            "email": "Email",
            "phone": "Phone",
            "roomNumber": "Room Number",
            "checkInDate": "Check-in Date",
            "checkOutDate": "Check-out Date",
            "nightlyRate": "Total",
            "channel": "Source",
        },
        "booking": {
            "guestName": "Guest name",
            "email": "Email",
            "phone": "Phone",
            "roomNumber": "Unit",
            "checkInDate": "Arrival",
            "checkOutDate": "Departure",
            "nightlyRate": "Price",
            "channel": "Booking.com",
        },
    },
}


class MigrationPreviewRequest(BaseModel):
    propertyId: str | None = None
    kind: str = Field(pattern="^(guests|reservations)$")
    preset: str = Field(default="custom", max_length=24)
    csvText: str = Field(min_length=5, max_length=1_500_000)
    mapping: dict[str, str] | None = None


class MigrationCommitRequest(BaseModel):
    propertyId: str | None = None
    kind: str = Field(pattern="^(guests|reservations)$")
    csvText: str = Field(min_length=5, max_length=1_500_000)
    mapping: dict[str, str]


def _auto_suggest(headers: list[str], kind: str, preset: str) -> dict[str, str]:
    lower_map = {h.strip().lower(): h.strip() for h in headers}
    p_def = PRESETS.get(kind, {}).get(preset.lower(), {})
    out: dict[str, str] = {}
    targets = (
        ["name", "email", "phone", "city", "idNumber"]
        if kind == "guests"
        else ["guestName", "email", "phone", "roomNumber", "checkInDate", "checkOutDate", "nightlyRate", "channel"]
    )
    synonyms: dict[str, list[str]] = {
        "name": ["guest name", "full name", "name", "guest", "booker name"],
        "guestName": ["guest name", "full name", "name", "guest"],
        "email": ["email", "e-mail", "email address"],
        "phone": ["phone", "mobile", "telephone", "whatsapp", "tel"],
        "city": ["city", "country", "location", "address"],
        "idNumber": ["id no", "id number", "passport", "document number", "nic"],
        "roomNumber": ["room", "room number", "room no", "unit"],
        "checkInDate": ["check-in", "check in", "checkin", "check-in date", "arrival"],
        "checkOutDate": ["check-out", "check out", "checkout", "check-out date", "departure"],
        "nightlyRate": ["rate", "nightly rate", "tariff", "price", "total"],
        "channel": ["channel", "source", "ota"],
    }
    for t in targets:
        preset_col = p_def.get(t, "")
        if preset_col and preset_col.lower() in lower_map:
            out[t] = lower_map[preset_col.lower()]
            continue
        for syn in synonyms.get(t, []):
            if syn in lower_map:
                out[t] = lower_map[syn]
                break
        if t not in out:
            out[t] = ""
    return out


def _parse_date(val: str) -> date | None:
    s = (val or "").strip()
    if not s:
        return None
    for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%m/%d/%Y", "%Y/%m/%d", "%d-%m-%Y"):
        try:
            return datetime.strptime(s[:10], fmt).date()
        except ValueError:
            continue
    return None


@router.post("/api/v1/migrations/preview")
async def preview_csv_migration(
    body: MigrationPreviewRequest,
    ctx: TenantContext = Depends(require_permission("reservations:write")),
):
    reader = csv.DictReader(io.StringIO(body.csvText.strip()))
    headers = [h.strip() for h in (reader.fieldnames or []) if h]
    if not headers:
        raise HTTPException(status_code=422, detail="CSV appears empty or missing header row")

    mapping = body.mapping or _auto_suggest(headers, body.kind, body.preset)
    raw_rows = list(reader)[:500]
    valid_rows = []
    errors = []

    for idx, raw in enumerate(raw_rows, start=2):
        row = {k.strip(): (v or "").strip() for k, v in raw.items() if k}
        if body.kind == "guests":
            nm = row.get(mapping.get("name", ""), "")
            if len(nm) < 2:
                errors.append({"line": idx, "error": "Missing guest name"})
                continue
            valid_rows.append(
                {
                    "name": nm,
                    "email": row.get(mapping.get("email", ""), "") or "guest@example.com",
                    "phone": row.get(mapping.get("phone", ""), ""),
                    "city": row.get(mapping.get("city", ""), "") or "Migrated",
                    "idNumber": row.get(mapping.get("idNumber", ""), ""),
                }
            )
        else:
            gn = row.get(mapping.get("guestName", ""), "")
            rn = row.get(mapping.get("roomNumber", ""), "")
            ci = _parse_date(row.get(mapping.get("checkInDate", ""), ""))
            co = _parse_date(row.get(mapping.get("checkOutDate", ""), ""))
            if len(gn) < 2 or not rn or not ci or not co or co <= ci:
                errors.append({"line": idx, "error": f"Invalid guest/room/dates on row {idx}"})
                continue
            rate_str = row.get(mapping.get("nightlyRate", ""), "").replace(",", "").replace("$", "").strip()
            try:
                rate = max(0.0, float(rate_str)) if rate_str else 120.0
            except ValueError:
                rate = 120.0
            valid_rows.append(
                {
                    "guestName": gn,
                    "email": row.get(mapping.get("email", ""), "") or "guest@example.com",
                    "phone": row.get(mapping.get("phone", ""), ""),
                    "roomNumber": rn,
                    "checkInDate": ci.isoformat(),
                    "checkOutDate": co.isoformat(),
                    "nights": (co - ci).days,
                    "nightlyRate": round(rate, 2),
                    "channel": row.get(mapping.get("channel", ""), "") or "Direct",
                }
            )

    return {
        "kind": body.kind,
        "headers": headers,
        "suggestedMapping": mapping,
        "totalRows": len(raw_rows),
        "validCount": len(valid_rows),
        "errorCount": len(errors),
        "errors": errors[:20],
        "preview": valid_rows[:12],
    }


@router.post("/api/v1/migrations/commit")
async def commit_csv_migration(
    body: MigrationCommitRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    cand = body.propertyId or ctx.active_property_id
    prop = (
        await session.execute(
            text(
                "SELECT id, name, currency_code FROM prop.properties "
                "WHERE organization_id = :org "
                + ("AND (CAST(id AS text) = :cand OR slug = :cand)" if cand else "ORDER BY created_at ASC LIMIT 1")
            ),
            {"org": org_id, **({"cand": cand} if cand else {})},
        )
    ).mappings().first()
    if not prop:
        raise HTTPException(status_code=404, detail="Property not found")
    prop_id = str(prop["id"])
    curr = (prop["currency_code"] or "USD")[:3]

    reader = csv.DictReader(io.StringIO(body.csvText.strip()))
    rows = list(reader)[:500]
    m = body.mapping
    imported = 0
    skipped = 0

    if body.kind == "guests":
        base_count = int((await session.execute(text("SELECT COUNT(*) FROM gst.guests"))).scalar() or 0)
        for idx, raw in enumerate(rows):
            r = {k.strip(): (v or "").strip() for k, v in raw.items() if k}
            nm = r.get(m.get("name", ""), "")
            if len(nm) < 2:
                skipped += 1
                continue
            em = r.get(m.get("email", ""), "") or "guest@example.com"
            ph = r.get(m.get("phone", ""), "")
            city = r.get(m.get("city", ""), "") or "Imported"
            idn = r.get(m.get("idNumber", ""), "")
            initials = "".join(w[0].upper() for w in nm.split()[:2]) or "GU"
            code = f"G-{base_count + idx + 201:04d}-{uuid4().hex[:3].upper()}"
            await session.execute(
                text(
                    """
                    INSERT INTO gst.guests (
                        id, organization_id, code, initials, full_name, tier, location, status,
                        email, phone, stays, lifetime_spend, preferences, staff_note, recent_stays,
                        id_type, id_number
                    )
                    VALUES (
                        :id, :org, :code, :ini, :fn, 'Returning', :loc, 'Imported',
                        :em, :ph, 1, 0, '[]'::jsonb, 'CSV Migration Import', '[]'::jsonb,
                        CASE WHEN :idn <> '' THEN 'Passport' ELSE '' END, :idn
                    )
                    """
                ),
                {
                    "id": str(uuid4()),
                    "org": org_id,
                    "code": code,
                    "ini": initials[:8],
                    "fn": nm[:160],
                    "loc": city[:160],
                    "em": em[:255],
                    "ph": ph[:64],
                    "idn": idn[:80],
                },
            )
            imported += 1
    else:
        for raw in rows:
            r = {k.strip(): (v or "").strip() for k, v in raw.items() if k}
            gn = r.get(m.get("guestName", ""), "")
            rn = r.get(m.get("roomNumber", ""), "")
            ci = _parse_date(r.get(m.get("checkInDate", ""), ""))
            co = _parse_date(r.get(m.get("checkOutDate", ""), ""))
            if len(gn) < 2 or not rn or not ci or not co or co <= ci:
                skipped += 1
                continue
            conflict = (
                await session.execute(
                    text(
                        """
                        SELECT 1 FROM res.reservations
                        WHERE property_id = :pid AND room_number = :rn
                          AND booking_status NOT IN ('Cancelled', 'Checked Out', 'No-Show')
                          AND stay_range && daterange(:ci, :co, '[)')
                        LIMIT 1
                        """
                    ),
                    {"pid": prop_id, "rn": rn, "ci": ci, "co": co},
                )
            ).first()
            if conflict:
                skipped += 1
                continue
            rate_str = r.get(m.get("nightlyRate", ""), "").replace(",", "").replace("$", "").strip()
            try:
                nr = Decimal(str(max(0.0, float(rate_str) if rate_str else 120.0))).quantize(Decimal("0.01"))
            except Exception:
                nr = Decimal("120.00")
            nights = (co - ci).days
            tot = (nr * Decimal(nights)).quantize(Decimal("0.01"))
            seq_val = (await session.execute(text("SELECT nextval('res.reservation_code_seq')"))).scalar()
            code = f"VRV-{seq_val}"
            ds = f"{ci.strftime('%b %d')} – {co.strftime('%d')}"
            df = f"{ci.strftime('%b %d')} – {co.strftime('%b %d')}"
            await session.execute(
                text(
                    """
                    INSERT INTO res.reservations (
                        id, organization_id, property_id, code, guest_name, guests_label,
                        email, phone, room_number, room_type, check_in_date, check_out_date,
                        dates_short, dates_full, nights, nightly_rate, subtotal_amount,
                        discount_amount, service_charge_amount, tax_amount, total_amount,
                        paid_amount, currency, nightly_breakdown, special_requests, channel,
                        payment_status, booking_status, overview_status
                    )
                    VALUES (
                        :id, :org, :pid, :code, :gn, '2 Adults',
                        :em, :ph, :rn, 'Standard Room', :ci, :co,
                        :ds, :df, :n, :nr, :tot,
                        0, 0, 0, :tot,
                        0, :cur, '[]'::jsonb, 'CSV Migration Import', :ch,
                        'Pending', 'Confirmed', 'Confirmed'
                    )
                    """
                ),
                {
                    "id": str(uuid4()),
                    "org": org_id,
                    "pid": prop_id,
                    "code": code,
                    "gn": gn[:160],
                    "em": (r.get(m.get("email", ""), "") or "guest@example.com")[:255],
                    "ph": r.get(m.get("phone", ""), "")[:64],
                    "rn": rn[:32],
                    "ci": ci,
                    "co": co,
                    "ds": ds,
                    "df": df,
                    "n": nights,
                    "nr": nr,
                    "tot": tot,
                    "cur": curr,
                    "ch": (r.get(m.get("channel", ""), "") or "Direct")[:32],
                },
            )
            imported += 1

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="migration.committed",
        entity_ref=body.kind,
        metadata={"imported": imported, "skipped": skipped},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"kind": body.kind, "imported": imported, "skipped": skipped}
