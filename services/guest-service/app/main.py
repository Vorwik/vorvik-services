from __future__ import annotations

import json
from contextlib import asynccontextmanager
from uuid import UUID, uuid4

from fastapi import Depends, FastAPI, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.database import AsyncSessionLocal, get_db_session, set_tenant_rls_context
from vorvik_shared.domain import write_outbox_event
from vorvik_shared.observability import setup_observability
from vorvik_shared.security import TenantContext, require_auth, require_permission

DEFAULT_ORG_ID = "11111111-1111-1111-1111-111111111111"


async def init_guest_schema() -> None:
    async with AsyncSessionLocal() as session:
        await session.execute(
            text(
                """
                CREATE TABLE IF NOT EXISTS gst.guests (
                    id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                    organization_id UUID NOT NULL,
                    code            VARCHAR(32) NOT NULL UNIQUE,
                    initials        VARCHAR(8) NOT NULL,
                    full_name       VARCHAR(160) NOT NULL,
                    tier            VARCHAR(32) NOT NULL DEFAULT 'First-Time',
                    location        VARCHAR(160) NOT NULL,
                    status          VARCHAR(32) NOT NULL DEFAULT 'Upcoming',
                    email           VARCHAR(255) NOT NULL,
                    phone           VARCHAR(64) NOT NULL,
                    stays           INT NOT NULL DEFAULT 1,
                    last_visit      VARCHAR(64) NOT NULL DEFAULT 'Dec 01, 2026',
                    lifetime_spend  NUMERIC(12, 2) NOT NULL DEFAULT 0,
                    preferences     JSONB NOT NULL DEFAULT '[]'::jsonb,
                    staff_note      TEXT NOT NULL DEFAULT '',
                    recent_stays    JSONB NOT NULL DEFAULT '[]'::jsonb,
                    consent_source  VARCHAR(64),
                    consent_at      TIMESTAMPTZ,
                    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                """
            )
        )
        cnt = (await session.execute(text("SELECT COUNT(*) FROM gst.guests"))).scalar() or 0
        if cnt == 0:
            seeds = [
                ("G-001", "CB", "Claire Beaumont", "VIP", "Zurich, Switzerland · VIP Tier", "In-House", "claire.beaumont@atelier.ch", "+41 79 412 88 10", 7, "Dec 01, 2026", 8940, ["High Floor", "Hypoallergenic Pillows", "Quiet Wing"], "Prefers Suite 401 when available; early espresso service at 07:30.", [{"ref": "VRV-8842", "date": "Dec 01", "amount": "$1,240.00 Paid", "paid": True}, {"ref": "VRV-8104", "date": "Sep 12", "amount": "$1,520.00 Paid", "paid": True}]),
                ("G-002", "HL", "Henrik Lindqvist", "Corporate", "Stockholm, Sweden · Corporate", "In-House", "h.lindqvist@nordicbio.se", "+46 70 318 44 02", 4, "Nov 29, 2026", 3620, ["Workspace Desk", "Late Checkout", "Express Billing"], "Direct invoice to NordicBio AB when requested; prefers quiet courtyard.", [{"ref": "VRV-8839", "date": "Nov 29", "amount": "$614.50 Open", "paid": False}, {"ref": "VRV-7920", "date": "Aug 18", "amount": "$980.00 Paid", "paid": True}]),
                ("G-003", "NA", "Nadia Al-Mansoor", "VIP", "Dubai, UAE · VIP Tier", "Upcoming", "nadia@almansoor.ae", "+971 50 882 19 40", 3, "Oct 14, 2026", 4180, ["Adjoining Room", "Airport Transfer", "Still Water"], "Travelling with family on Dec 02 arrival; prepare extra crib in RM 405.", [{"ref": "VRV-8836", "date": "Dec 02", "amount": "$1,520.00 Paid", "paid": True}, {"ref": "VRV-8291", "date": "Oct 14", "amount": "$1,340.00 Paid", "paid": True}]),
                ("G-004", "MV", "Marcus Vance", "First-Time", "London, UK · First-Time", "Upcoming", "m.vance@kestrel.io", "+44 7700 900412", 1, "Dec 01, 2026", 540, ["King Bed", "Early Check-In"], "Arriving from Zurich Airport at 14:00; 50% deposit received via Booking.com.", [{"ref": "VRV-8841", "date": "Dec 01", "amount": "$270.00 Deposit", "paid": False}]),
            ]
            for s in seeds:
                await session.execute(
                    text(
                        """
                        INSERT INTO gst.guests (
                            organization_id, code, initials, full_name, tier, location,
                            status, email, phone, stays, last_visit, lifetime_spend,
                            preferences, staff_note, recent_stays
                        )
                        VALUES (
                            :org, :code, :init, :fn, :tier, :loc, :st, :em, :ph, :stays,
                            :lv, :ls, CAST(:prefs AS jsonb), :note, CAST(:rs AS jsonb)
                        )
                        """
                    ),
                    {
                        "org": DEFAULT_ORG_ID,
                        "code": s[0],
                        "init": s[1],
                        "fn": s[2],
                        "tier": s[3],
                        "loc": s[4],
                        "st": s[5],
                        "em": s[6],
                        "ph": s[7],
                        "stays": s[8],
                        "lv": s[9],
                        "ls": s[10],
                        "prefs": json.dumps(s[11]),
                        "note": s[12],
                        "rs": json.dumps(s[13]),
                    },
                )
        await session.commit()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    try:
        await init_guest_schema()
    except Exception:
        pass
    yield


app = FastAPI(title="VORWIK Guest CRM Service", version="1.0.0", lifespan=lifespan)
setup_observability(app, "guest-service")


class CreateGuestRequest(BaseModel):
    name: str = Field(min_length=2, max_length=160)
    email: str = "guest@example.com"
    phone: str = "+41 79 000 00 00"
    city: str = "Zurich, Switzerland"
    tier: str = "First-Time"


@app.get("/health")
async def health():
    return {"service": "guest-service", "status": "ok"}


@app.get("/api/v1/guests")
async def list_guests(
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT code, initials, full_name, tier, location, status, email, phone,
                       stays, last_visit, lifetime_spend, preferences, staff_note, recent_stays
                FROM gst.guests
                WHERE organization_id = :org_id
                ORDER BY created_at DESC
                """
            ),
            {"org_id": ctx.organization_id},
        )
    ).mappings().all()
    return [
        {
            "id": r["code"],
            "initials": r["initials"],
            "name": r["full_name"],
            "tier": r["tier"],
            "location": r["location"],
            "status": r["status"],
            "email": r["email"],
            "phone": r["phone"],
            "stays": r["stays"],
            "lastVisit": r["last_visit"],
            "lifetimeSpend": float(r["lifetime_spend"]),
            "preferences": r["preferences"],
            "staffNote": r["staff_note"],
            "recentStays": r["recent_stays"],
        }
        for r in rows
    ]


@app.post("/api/v1/guests", status_code=status.HTTP_201_CREATED)
async def create_guest(
    body: CreateGuestRequest,
    ctx: TenantContext = Depends(require_permission("guests:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    count = (await session.execute(text("SELECT COUNT(*) FROM gst.guests"))).scalar() or 0
    code = f"G-{count + 1:03d}"
    guest_id = str(uuid4())
    initials = "".join(p[0].upper() for p in body.name.strip().split()[:2]) or "GS"
    loc = f"{body.city} · {body.tier}"

    await session.execute(
        text(
            """
            INSERT INTO gst.guests (
                id, organization_id, code, initials, full_name, tier, location,
                status, email, phone, preferences, staff_note, recent_stays
            )
            VALUES (
                :id, :org, :code, :init, :fn, :tier, :loc, 'Upcoming', :em, :ph,
                '["Standard Pillows"]'::jsonb, 'Newly created guest profile.', '[]'::jsonb
            )
            """
        ),
        {
            "id": guest_id,
            "org": ctx.organization_id,
            "code": code,
            "init": initials,
            "fn": body.name.strip(),
            "tier": body.tier,
            "loc": loc,
            "em": body.email,
            "ph": body.phone,
        },
    )
    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=ctx.active_property_id,
        aggregate_type="guest",
        aggregate_id=UUID(guest_id),
        event_type="guest.created",
        payload={"code": code, "tier": body.tier},
    )
    await session.commit()
    return {
        "id": code,
        "initials": initials,
        "name": body.name.strip(),
        "tier": body.tier,
        "location": loc,
        "status": "Upcoming",
        "email": body.email,
        "phone": body.phone,
        "stays": 1,
        "lastVisit": "Dec 01, 2026",
        "lifetimeSpend": 0.0,
        "preferences": ["Standard Pillows"],
        "staffNote": "Newly created guest profile.",
        "recentStays": [],
    }
