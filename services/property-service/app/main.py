from __future__ import annotations

from contextlib import asynccontextmanager
from uuid import UUID

from fastapi import Depends, FastAPI, HTTPException, Response
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.cache import cache_delete, cache_get_json, cache_set_json
from vorvik_shared.database import AsyncSessionLocal, get_db_session, set_tenant_rls_context
from vorvik_shared.observability import setup_observability
from vorvik_shared.domain import write_outbox_event
from vorvik_shared.security import TenantContext, require_auth, require_permission

DEFAULT_ORG_ID = "11111111-1111-1111-1111-111111111111"
ALDER_PROP_ID = "22222222-2222-2222-2222-222222222221"


async def init_property_schema() -> None:
    async with AsyncSessionLocal() as session:
        for ddl in [
            """
            CREATE TABLE IF NOT EXISTS prop.properties (
                id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                organization_id UUID NOT NULL,
                slug            VARCHAR(64) NOT NULL,
                name            VARCHAR(160) NOT NULL,
                rooms_count     INT NOT NULL,
                city            VARCHAR(120) NOT NULL,
                timezone        VARCHAR(64) NOT NULL DEFAULT 'Europe/Zurich',
                check_in_time   VARCHAR(10) NOT NULL DEFAULT '15:00',
                check_out_time  VARCHAR(10) NOT NULL DEFAULT '11:00',
                currency        VARCHAR(20) NOT NULL DEFAULT 'USD ($)',
                vat_rate        VARCHAR(10) NOT NULL DEFAULT '3.8',
                city_tax        VARCHAR(10) NOT NULL DEFAULT '3.50',
                channel_sync    BOOLEAN NOT NULL DEFAULT TRUE,
                auto_assign_hk  BOOLEAN NOT NULL DEFAULT TRUE,
                UNIQUE (organization_id, slug)
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS prop.rooms (
                id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                organization_id     UUID NOT NULL,
                property_id         UUID NOT NULL REFERENCES prop.properties(id),
                room_key            VARCHAR(16) NOT NULL,
                room_number         VARCHAR(32) NOT NULL,
                room_type           VARCHAR(80) NOT NULL,
                floor               INT NOT NULL,
                details             VARCHAR(255) NOT NULL,
                occupancy           VARCHAR(32) NOT NULL,
                housekeeping        VARCHAR(32) NOT NULL,
                occupant_or_note    VARCHAR(160) NOT NULL DEFAULT '',
                current_reservation JSONB,
                UNIQUE (property_id, room_number)
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS prop.room_status_history (
                id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                organization_id UUID NOT NULL,
                room_id         UUID NOT NULL REFERENCES prop.rooms(id),
                actor_id        UUID,
                previous_state  VARCHAR(64) NOT NULL,
                new_state       VARCHAR(64) NOT NULL,
                changed_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """,
        ]:
            await session.execute(text(ddl))
        cnt = (await session.execute(text("SELECT COUNT(*) FROM prop.properties"))).scalar() or 0
        if cnt == 0:
            await session.execute(
                text(
                    """
                    INSERT INTO prop.properties (id, organization_id, slug, name, rooms_count, city)
                    VALUES
                      (:alder, :org, 'alder-house', 'The Alder House', 130, 'Zurich'),
                      (uuid_generate_v4(), :org, 'maison-solis', 'Maison Solis', 64, 'Geneva'),
                      (uuid_generate_v4(), :org, 'chalet-bernina', 'Chalet Bernina', 42, 'St. Moritz')
                    """
                ),
                {"alder": ALDER_PROP_ID, "org": DEFAULT_ORG_ID},
            )
            seed_rooms = [
                ("401", "RM 401", "Harbor Suite", 4, "King Bed · Balcony · 54 m²", "Occupied", "Inspected", "C. Beaumont", '{"id":"VRV-8842","guest":"Claire Beaumont","dates":"Dec 01 – Dec 04, 2026"}'),
                ("208", "RM 208", "Deluxe King", 2, "King Bed · Courtyard View · 34 m²", "Reserved", "Inspected", "M. Vance", '{"id":"VRV-8841","guest":"Marcus Vance","dates":"Dec 01 – Dec 03, 2026"}'),
                ("114", "RM 114", "Standard Queen", 1, "Queen Bed · Garden Level · 26 m²", "Available", "Cleaning", "Elena R.", None),
                ("304", "RM 304", "Deluxe King", 3, "King Bed · City View · 34 m²", "Available", "Dirty", "Unassigned", None),
                ("215", "RM 215", "Superior Twin", 2, "Twin Beds · Quiet Wing · 30 m²", "Out of Order", "Maintenance", "HVAC Repair", None),
                ("312", "RM 312", "Superior Twin", 3, "Twin Beds · Terrace · 30 m²", "Occupied", "Inspected", "H. Lindqvist", '{"id":"VRV-8839","guest":"Henrik Lindqvist","dates":"Nov 29 – Dec 01, 2026"}'),
            ]
            for rk, num, rtype, fl, det, occ, hk, note, cur in seed_rooms:
                await session.execute(
                    text(
                        """
                        INSERT INTO prop.rooms (
                            organization_id, property_id, room_key, room_number,
                            room_type, floor, details, occupancy, housekeeping,
                            occupant_or_note, current_reservation
                        )
                        VALUES (
                            :org, :prop, :rk, :num, :rtype, :fl, :det, :occ, :hk, :note,
                            CAST(:cur AS jsonb)
                        )
                        """
                    ),
                    {
                        "org": DEFAULT_ORG_ID,
                        "prop": ALDER_PROP_ID,
                        "rk": rk,
                        "num": num,
                        "rtype": rtype,
                        "fl": fl,
                        "det": det,
                        "occ": occ,
                        "hk": hk,
                        "note": note,
                        "cur": cur,
                    },
                )
        await session.commit()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    try:
        await init_property_schema()
    except Exception:
        pass
    yield


app = FastAPI(title="VORWIK Property & Room Inventory Service", version="1.0.0", lifespan=lifespan)
setup_observability(app, "property-service")


class UpdateSettingsRequest(BaseModel):
    checkInTime: str
    checkOutTime: str
    currency: str
    vatRate: str
    cityTax: str
    channelSync: bool
    autoAssignHk: bool


class UpdateHousekeepingRequest(BaseModel):
    housekeeping: str


@app.get("/health")
async def health():
    return {"service": "property-service", "status": "ok"}


@app.get("/api/v1/properties")
async def list_properties(
    response: Response,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    cache_key = f"properties:{ctx.organization_id}"
    cached = await cache_get_json(cache_key)
    if cached is not None:
        response.headers["X-Cache"] = "HIT"
        return cached

    await set_tenant_rls_context(session, ctx.organization_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT slug, name, rooms_count, city, check_in_time, check_out_time,
                       currency, vat_rate, city_tax, channel_sync, auto_assign_hk
                FROM prop.properties
                WHERE organization_id = :org_id
                ORDER BY rooms_count DESC
                """
            ),
            {"org_id": ctx.organization_id},
        )
    ).mappings().all()
    payload = [
        {
            "id": r["slug"],
            "name": r["name"],
            "roomsCount": r["rooms_count"],
            "city": r["city"],
            "checkInTime": r["check_in_time"],
            "checkOutTime": r["check_out_time"],
            "currency": r["currency"],
            "vatRate": r["vat_rate"],
            "cityTax": r["city_tax"],
            "channelSync": r["channel_sync"],
            "autoAssignHk": r["auto_assign_hk"],
        }
        for r in rows
    ]
    await cache_set_json(cache_key, payload, ttl_seconds=60)
    response.headers["X-Cache"] = "MISS"
    return payload


@app.put("/api/v1/properties/{slug}/settings")
async def update_property_settings(
    slug: str,
    body: UpdateSettingsRequest,
    ctx: TenantContext = Depends(require_permission("property:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    res = (
        await session.execute(
            text(
                """
                UPDATE prop.properties
                SET check_in_time = :ci, check_out_time = :co, currency = :cur,
                    vat_rate = :vat, city_tax = :tax, channel_sync = :sync, auto_assign_hk = :hk
                WHERE organization_id = :org_id AND slug = :slug
                RETURNING slug
                """
            ),
            {
                "ci": body.checkInTime,
                "co": body.checkOutTime,
                "cur": body.currency,
                "vat": body.vatRate,
                "tax": body.cityTax,
                "sync": body.channelSync,
                "hk": body.autoAssignHk,
                "org_id": ctx.organization_id,
                "slug": slug,
            },
        )
    ).first()
    if not res:
        raise HTTPException(status_code=404, detail="Property not found")
    await session.commit()
    await cache_delete(f"properties:{ctx.organization_id}")
    return {"status": "updated", "slug": slug}


@app.get("/api/v1/rooms")
async def list_rooms(
    response: Response,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    cache_key = f"rooms:{ctx.organization_id}"
    cached = await cache_get_json(cache_key)
    if cached is not None:
        response.headers["X-Cache"] = "HIT"
        return cached

    await set_tenant_rls_context(session, ctx.organization_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT room_key, room_number, room_type, floor, details,
                       occupancy, housekeeping, occupant_or_note, current_reservation
                FROM prop.rooms
                WHERE organization_id = :org_id
                ORDER BY room_key ASC
                """
            ),
            {"org_id": ctx.organization_id},
        )
    ).mappings().all()
    payload = [
        {
            "id": r["room_key"],
            "number": r["room_number"],
            "type": r["room_type"],
            "floor": r["floor"],
            "details": r["details"],
            "occupancy": r["occupancy"],
            "housekeeping": r["housekeeping"],
            "occupantOrNote": r["occupant_or_note"],
            "currentReservation": r["current_reservation"],
        }
        for r in rows
    ]
    await cache_set_json(cache_key, payload, ttl_seconds=60)
    response.headers["X-Cache"] = "MISS"
    return payload


@app.patch("/api/v1/rooms/{room_key}/housekeeping")
async def update_room_housekeeping(
    room_key: str,
    body: UpdateHousekeepingRequest,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    prev = (
        await session.execute(
            text(
                """
                SELECT id, property_id, housekeeping FROM prop.rooms
                WHERE organization_id = :org_id AND room_key = :rk
                FOR UPDATE
                """
            ),
            {"org_id": ctx.organization_id, "rk": room_key},
        )
    ).mappings().first()
    if not prev:
        raise HTTPException(status_code=404, detail="Room not found")

    await session.execute(
        text("UPDATE prop.rooms SET housekeeping = :hk WHERE id = :id"),
        {"hk": body.housekeeping, "id": str(prev["id"])},
    )
    await session.execute(
        text(
            """
            INSERT INTO prop.room_status_history (organization_id, room_id, actor_id, previous_state, new_state)
            VALUES (:org_id, :room_id, :actor_id, :prev_s, :new_s)
            """
        ),
        {
            "org_id": ctx.organization_id,
            "room_id": str(prev["id"]),
            "actor_id": ctx.user_id,
            "prev_s": prev["housekeeping"],
            "new_s": body.housekeeping,
        },
    )
    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=prev["property_id"],
        aggregate_type="room",
        aggregate_id=UUID(str(prev["id"])),
        event_type="room.status_changed",
        payload={"room_key": room_key, "housekeeping": body.housekeeping},
    )
    await session.commit()
    await cache_delete(f"rooms:{ctx.organization_id}")
    return {"id": room_key, "housekeeping": body.housekeeping}


@app.post("/api/v1/rooms/{room_key}/toggle-ooo")
async def toggle_room_ooo(
    room_key: str,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    prev = (
        await session.execute(
            text(
                """
                SELECT id, property_id, occupancy FROM prop.rooms
                WHERE organization_id = :org_id AND room_key = :rk
                FOR UPDATE
                """
            ),
            {"org_id": ctx.organization_id, "rk": room_key},
        )
    ).mappings().first()
    if not prev:
        raise HTTPException(status_code=404, detail="Room not found")

    is_ooo = prev["occupancy"] == "Out of Order"
    next_occ = "Available" if is_ooo else "Out of Order"
    next_hk = "Inspected" if is_ooo else "Maintenance"
    await session.execute(
        text("UPDATE prop.rooms SET occupancy = :occ, housekeeping = :hk WHERE id = :id"),
        {"occ": next_occ, "hk": next_hk, "id": str(prev["id"])},
    )
    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=prev["property_id"],
        aggregate_type="room",
        aggregate_id=UUID(str(prev["id"])),
        event_type="room.status_changed",
        payload={"room_key": room_key, "occupancy": next_occ, "housekeeping": next_hk},
    )
    await session.commit()
    await cache_delete(f"rooms:{ctx.organization_id}")
    return {"id": room_key, "occupancy": next_occ, "housekeeping": next_hk}
