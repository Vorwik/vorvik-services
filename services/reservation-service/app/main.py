from __future__ import annotations

import json
from contextlib import asynccontextmanager
from datetime import date, timedelta
from decimal import Decimal
from uuid import UUID, uuid4

from fastapi import Depends, FastAPI, Header, HTTPException, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.database import AsyncSessionLocal, get_db_session, set_tenant_rls_context
from vorvik_shared.domain import (
    calculate_stay_price,
    validate_reservation_transition,
    write_outbox_event,
)
from vorvik_shared.events import trigger_outbox_relay
from vorvik_shared.observability import setup_observability
from vorvik_shared.security import TenantContext, require_auth, require_permission

DEFAULT_ORG_ID = "11111111-1111-1111-1111-111111111111"
ALDER_PROP_ID = "22222222-2222-2222-2222-222222222221"


async def init_reservation_schema() -> None:
    async with AsyncSessionLocal() as session:
        for ddl in [
            """
            CREATE TABLE IF NOT EXISTS res.reservations (
                id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                organization_id     UUID NOT NULL,
                property_id         UUID NOT NULL,
                code                VARCHAR(32) NOT NULL UNIQUE,
                guest_name          VARCHAR(160) NOT NULL,
                guests_label        VARCHAR(64) NOT NULL DEFAULT '2 Adults',
                email               VARCHAR(255) NOT NULL,
                phone               VARCHAR(64) NOT NULL DEFAULT '+41 79 000 00 00',
                room_number         VARCHAR(32) NOT NULL,
                room_type           VARCHAR(80) NOT NULL,
                check_in_date       DATE NOT NULL,
                check_out_date      DATE NOT NULL,
                dates_short         VARCHAR(32) NOT NULL,
                dates_full          VARCHAR(32) NOT NULL,
                nights              INT NOT NULL CHECK (nights > 0),
                nightly_rate        NUMERIC(12, 2) NOT NULL CHECK (nightly_rate >= 0),
                tax_amount          NUMERIC(12, 2) NOT NULL DEFAULT 0,
                paid_amount         NUMERIC(12, 2) NOT NULL DEFAULT 0,
                currency            CHAR(3) NOT NULL DEFAULT 'USD',
                channel             VARCHAR(32) NOT NULL,
                payment_status      VARCHAR(32) NOT NULL,
                booking_status      VARCHAR(32) NOT NULL,
                overview_status     VARCHAR(32) NOT NULL,
                cancellation_reason TEXT,
                created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                CONSTRAINT chk_valid_stay_dates CHECK (check_out_date > check_in_date)
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS res.inventory_daily (
                organization_id UUID NOT NULL,
                property_id     UUID NOT NULL,
                room_type       VARCHAR(80) NOT NULL,
                stay_date       DATE NOT NULL,
                total_rooms     INT NOT NULL,
                booked_rooms    INT NOT NULL DEFAULT 0,
                PRIMARY KEY (property_id, room_type, stay_date),
                CONSTRAINT chk_no_oversell CHECK (booked_rooms <= total_rooms AND booked_rooms >= 0)
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS res.booking_holds (
                id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                organization_id UUID NOT NULL,
                property_id     UUID NOT NULL,
                room_type       VARCHAR(80) NOT NULL,
                check_in_date   DATE NOT NULL,
                check_out_date  DATE NOT NULL,
                status          VARCHAR(24) NOT NULL DEFAULT 'active',
                expires_at      TIMESTAMPTZ NOT NULL,
                created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """,
            """
            CREATE SEQUENCE IF NOT EXISTS res.reservation_code_seq START WITH 8860
            """,
            """
            ALTER TABLE res.reservations
            ADD COLUMN IF NOT EXISTS stay_range DATERANGE
            GENERATED ALWAYS AS (daterange(check_in_date, check_out_date, '[)')) STORED
            """,
            """
            DO $$
            BEGIN
                IF NOT EXISTS (
                    SELECT 1 FROM pg_constraint WHERE conname = 'excl_res_no_double_booking'
                ) THEN
                    ALTER TABLE res.reservations
                    ADD CONSTRAINT excl_res_no_double_booking
                    EXCLUDE USING gist (
                        property_id WITH =,
                        room_number WITH =,
                        stay_range WITH &&
                    ) WHERE (booking_status NOT IN ('Cancelled', 'Checked Out'));
                END IF;
            END$$
            """,
        ]:
            await session.execute(text(ddl))
        cnt = (await session.execute(text("SELECT COUNT(*) FROM res.reservations"))).scalar() or 0
        if cnt == 0:
            seeds = [
                ("VRV-8842", "Claire Beaumont", "2 Adults", "claire.beaumont@atelier.ch", "+41 79 412 88 10", "Suite 401", "Harbor Suite", date(2026, 12, 1), date(2026, 12, 4), "Dec 01 – 04", "Dec 01 – Dec 04", 3, Decimal("380.00"), Decimal("100.00"), Decimal("1240.00"), "Direct", "Paid", "Checked In", "Checked In"),
                ("VRV-8841", "Marcus Vance", "1 Adult", "m.vance@kestrel.io", "+44 7700 900412", "RM 208", "Deluxe King", date(2026, 12, 1), date(2026, 12, 3), "Dec 01 – 03", "Dec 01 – Dec 03", 2, Decimal("250.00"), Decimal("40.00"), Decimal("270.00"), "Booking.com", "Deposit", "Confirmed", "Arriving Today"),
                ("VRV-8839", "Henrik Lindqvist", "2 Adults", "h.lindqvist@nordicbio.se", "+46 70 318 44 02", "RM 312", "Superior Twin", date(2026, 11, 29), date(2026, 12, 1), "Nov 29 – 01", "Nov 29 – Dec 01", 2, Decimal("220.00"), Decimal("40.00"), Decimal("0.00"), "Corporate", "Pending", "Checked In", "Due Out"),
                ("VRV-8836", "Nadia Al-Mansoor", "2 Adults, 1 Child", "nadia@almansoor.ae", "+971 50 882 19 40", "RM 405", "Junior Suite", date(2026, 12, 2), date(2026, 12, 6), "Dec 02 – 06", "Dec 02 – Dec 06", 4, Decimal("350.00"), Decimal("120.00"), Decimal("1520.00"), "Direct", "Paid", "Confirmed", "Confirmed"),
                ("VRV-8831", "Soren Kierk", "1 Adult", "s.kierk@danishdesign.dk", "+45 20 91 44 10", "RM 104", "Standard Queen", date(2026, 12, 3), date(2026, 12, 5), "Dec 03 – 05", "Dec 03 – Dec 05", 2, Decimal("195.00"), Decimal("30.00"), Decimal("0.00"), "Expedia", "Refunded", "Cancelled", "Confirmed"),
            ]
            for s in seeds:
                await session.execute(
                    text(
                        """
                        INSERT INTO res.reservations (
                            organization_id, property_id, code, guest_name, guests_label,
                            email, phone, room_number, room_type, check_in_date, check_out_date,
                            dates_short, dates_full, nights, nightly_rate, tax_amount,
                            paid_amount, channel, payment_status, booking_status, overview_status
                        )
                        VALUES (
                            :org, :prop, :code, :gn, :gl, :em, :ph, :rn, :rt, :ci, :co,
                            :ds, :df, :n, :nr, :tx, :pa, :ch, :ps, :bs, :os
                        )
                        """
                    ),
                    {
                        "org": DEFAULT_ORG_ID,
                        "prop": ALDER_PROP_ID,
                        "code": s[0],
                        "gn": s[1],
                        "gl": s[2],
                        "em": s[3],
                        "ph": s[4],
                        "rn": s[5],
                        "rt": s[6],
                        "ci": s[7],
                        "co": s[8],
                        "ds": s[9],
                        "df": s[10],
                        "n": s[11],
                        "nr": s[12],
                        "tx": s[13],
                        "pa": s[14],
                        "ch": s[15],
                        "ps": s[16],
                        "bs": s[17],
                        "os": s[18],
                    },
                )
        await session.commit()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    try:
        await init_reservation_schema()
    except Exception:
        pass
    yield


app = FastAPI(title="VORWIK Reservation & Rates Service", version="1.0.0", lifespan=lifespan)
setup_observability(app, "reservation-service")


class CreateReservationRequest(BaseModel):
    guestName: str = Field(min_length=2, max_length=160)
    email: str = "guest@example.com"
    roomNumber: str = "RM 304"
    roomType: str = "Deluxe King"
    nights: int = Field(ge=1, le=60, default=2)
    channel: str = "Direct"
    checkInDate: date = date(2026, 12, 2)


class ModifyNightsRequest(BaseModel):
    delta: int


class CancelReservationRequest(BaseModel):
    reason: str = Field(min_length=2, max_length=500)


@app.get("/health")
async def health():
    return {"service": "reservation-service", "status": "ok"}


@app.get("/api/v1/reservations")
async def list_reservations(
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT code, guest_name, guests_label, email, phone, room_number, room_type,
                       dates_short, dates_full, nights, nightly_rate, tax_amount, paid_amount,
                       channel, payment_status, booking_status, overview_status
                FROM res.reservations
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
            "guestName": r["guest_name"],
            "guestsLabel": r["guests_label"],
            "email": r["email"],
            "phone": r["phone"],
            "roomNumber": r["room_number"],
            "roomType": r["room_type"],
            "datesShort": r["dates_short"],
            "datesFull": r["dates_full"],
            "nights": r["nights"],
            "nightlyRate": float(r["nightly_rate"]),
            "taxAmount": float(r["tax_amount"]),
            "paidAmount": float(r["paid_amount"]),
            "channel": r["channel"],
            "paymentStatus": r["payment_status"],
            "bookingStatus": r["booking_status"],
            "overviewStatus": r["overview_status"],
        }
        for r in rows
    ]


@app.post("/api/v1/reservations", status_code=status.HTTP_201_CREATED)
async def create_reservation(
    body: CreateReservationRequest,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)

    # Idempotency check (QA §3.1: duplicate booking submission -> no duplicate reservation)
    if idempotency_key:
        cached = (
            await session.execute(
                text(
                    """
                    SELECT response_body FROM public.idempotency_keys
                    WHERE organization_id = :org_id AND endpoint = 'POST:/api/v1/reservations'
                      AND idempotency_key = :ikey
                    """
                ),
                {"org_id": ctx.organization_id, "ikey": idempotency_key},
            )
        ).first()
        if cached:
            return cached[0]

    check_in = body.checkInDate
    check_out = check_in + timedelta(days=body.nights)
    price = calculate_stay_price(
        check_in=check_in,
        check_out=check_out,
        nightly_rate=Decimal("260.00"),
    )

    seq_val = (await session.execute(text("SELECT nextval('res.reservation_code_seq')"))).scalar()
    code = f"VRV-{seq_val}"
    res_id = str(uuid4())
    dates_short = f"{check_in.strftime('%b %d')} – {check_out.strftime('%d')}"
    dates_full = f"{check_in.strftime('%b %d')} – {check_out.strftime('%b %d')}"

    try:
        await session.execute(
            text(
                """
                INSERT INTO res.reservations (
                    id, organization_id, property_id, code, guest_name, email,
                    room_number, room_type, check_in_date, check_out_date,
                    dates_short, dates_full, nights, nightly_rate, tax_amount,
                    paid_amount, channel, payment_status, booking_status, overview_status
                )
                VALUES (
                    :id, :org, :prop, :code, :gn, :em, :rn, :rt, :ci, :co,
                    :ds, :df, :n, :nr, :tx, 0, :ch, 'Pending', 'Confirmed', 'Confirmed'
                )
                """
            ),
            {
                "id": res_id,
                "org": ctx.organization_id,
                "prop": ctx.active_property_id or ALDER_PROP_ID,
                "code": code,
                "gn": body.guestName.strip(),
                "em": body.email,
                "rn": body.roomNumber,
                "rt": body.roomType,
                "ci": check_in,
                "co": check_out,
                "ds": dates_short,
                "df": dates_full,
                "n": price.nights,
                "nr": price.nightly_rate,
                "tx": price.vat_amount + price.city_tax_amount,
                "ch": body.channel,
            },
        )
    except IntegrityError as exc:
        await session.rollback()
        err_msg = str(exc)
        if "excl_res_no_double_booking" in err_msg or "23P01" in err_msg:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Room {body.roomNumber} is already booked for overlapping stay dates ({dates_full})",
            ) from exc
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Reservation conflict detected",
        ) from exc

    response_payload = {
        "id": code,
        "guestName": body.guestName.strip(),
        "guestsLabel": "2 Adults",
        "email": body.email,
        "phone": "+41 79 000 00 00",
        "roomNumber": body.roomNumber,
        "roomType": body.roomType,
        "datesShort": dates_short,
        "datesFull": dates_full,
        "nights": price.nights,
        "nightlyRate": float(price.nightly_rate),
        "taxAmount": float(price.vat_amount + price.city_tax_amount),
        "paidAmount": 0.0,
        "channel": body.channel,
        "paymentStatus": "Pending",
        "bookingStatus": "Confirmed",
        "overviewStatus": "Confirmed",
    }

    if idempotency_key:
        await session.execute(
            text(
                """
                INSERT INTO public.idempotency_keys (organization_id, endpoint, idempotency_key, response_status, response_body)
                VALUES (:org, 'POST:/api/v1/reservations', :ikey, 201, CAST(:body AS jsonb))
                ON CONFLICT DO NOTHING
                """
            ),
            {"org": ctx.organization_id, "ikey": idempotency_key, "body": json.dumps(response_payload)},
        )

    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=ctx.active_property_id or ALDER_PROP_ID,
        aggregate_type="reservation",
        aggregate_id=UUID(res_id),
        event_type="reservation.created",
        payload={
            "code": code,
            "guest_name": body.guestName.strip(),
            "room_number": body.roomNumber,
            "room_type": body.roomType,
            "dates_short": dates_short,
            "dates_full": dates_full,
            "nights": price.nights,
            "nightly_rate": str(price.nightly_rate),
            "tax_amount": str(price.vat_amount + price.city_tax_amount),
            "total_amount": str(price.total_amount),
            "channel": body.channel,
        },
    )
    await session.commit()
    trigger_outbox_relay()
    return response_payload


@app.patch("/api/v1/reservations/{code}/nights")
async def update_reservation_nights(
    code: str,
    body: ModifyNightsRequest,
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text(
                """
                SELECT id, check_in_date, nights, property_id FROM res.reservations
                WHERE organization_id = :org_id AND code = :code
                FOR UPDATE
                """
            ),
            {"org_id": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Reservation not found")

    new_nights = max(1, row["nights"] + body.delta)
    new_co = row["check_in_date"] + timedelta(days=new_nights)
    try:
        await session.execute(
            text(
                """
                UPDATE res.reservations
                SET nights = :n, check_out_date = :co
                WHERE id = :id
                """
            ),
            {"n": new_nights, "co": new_co, "id": str(row["id"])},
        )
    except IntegrityError as exc:
        await session.rollback()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Cannot extend stay: room is booked for overlapping dates",
        ) from exc
    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=row["property_id"],
        aggregate_type="reservation",
        aggregate_id=UUID(str(row["id"])),
        event_type="reservation.modified",
        payload={"code": code, "nights": new_nights},
    )
    await session.commit()
    trigger_outbox_relay()
    return {"id": code, "nights": new_nights}


@app.post("/api/v1/reservations/{code}/cancel")
async def cancel_reservation(
    code: str,
    body: CancelReservationRequest,
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text(
                """
                SELECT id, booking_status, property_id FROM res.reservations
                WHERE organization_id = :org_id AND code = :code
                FOR UPDATE
                """
            ),
            {"org_id": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Reservation not found")

    # Idempotent cancel: cancelling an already-cancelled reservation produces no duplicate effect
    if row["booking_status"] == "Cancelled":
        return {"id": code, "bookingStatus": "Cancelled", "idempotent": True}

    try:
        validate_reservation_transition(row["booking_status"], "Cancelled")
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc

    await session.execute(
        text(
            """
            UPDATE res.reservations
            SET booking_status = 'Cancelled', cancellation_reason = :reason
            WHERE id = :id
            """
        ),
        {"reason": body.reason, "id": str(row["id"])},
    )
    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=row["property_id"],
        aggregate_type="reservation",
        aggregate_id=UUID(str(row["id"])),
        event_type="reservation.cancelled",
        payload={"code": code, "reason": body.reason},
    )
    await session.commit()
    trigger_outbox_relay()
    return {"id": code, "bookingStatus": "Cancelled"}
