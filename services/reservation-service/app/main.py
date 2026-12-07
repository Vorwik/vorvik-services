from __future__ import annotations

import json
from contextlib import asynccontextmanager
from datetime import date, timedelta
from decimal import Decimal
from uuid import UUID, uuid4

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.database import AsyncSessionLocal, get_db_session, set_tenant_rls_context
from vorvik_shared.domain import validate_reservation_transition, write_outbox_event
from vorvik_shared.events import trigger_outbox_relay
from vorvik_shared.observability import setup_observability
from vorvik_shared.phase2_schema import ensure_phase2_schema
from vorvik_shared.pricing import PromoRule, RatePlanRule, calculate_stay_quote
from vorvik_shared.security import TenantContext, require_auth, require_permission

DEFAULT_ORG_ID = "11111111-1111-1111-1111-111111111111"
ALDER_PROP_ID = "22222222-2222-2222-2222-222222222221"


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    return forwarded or (request.client.host if request.client else "unknown")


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
                phone               VARCHAR(64) NOT NULL DEFAULT '',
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
            "CREATE SEQUENCE IF NOT EXISTS res.reservation_code_seq START WITH 8860",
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
        await ensure_phase2_schema(session)
        await session.commit()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    try:
        await init_reservation_schema()
    except Exception:
        pass
    yield


app = FastAPI(title="VORWIK Reservation, Availability & Tape Chart Service", version="2.0.0", lifespan=lifespan)
setup_observability(app, "reservation-service")

_res_schema_ready = False


@app.middleware("http")
async def _ensure_res_schema_once(request: Request, call_next):
    global _res_schema_ready
    if not _res_schema_ready and request.url.path != "/health":
        try:
            await init_reservation_schema()
            _res_schema_ready = True
        except Exception:
            pass
    return await call_next(request)


async def _resolve_property(
    session: AsyncSession,
    ctx: TenantContext,
    requested_property_id: str | None = None,
) -> dict:
    candidate = requested_property_id or ctx.active_property_id
    if candidate:
        row = (
            await session.execute(
                text(
                    """
                    SELECT id, slug, name, currency_code, tax_mode, tax_rate_pct,
                           service_charge_pct, business_date
                    FROM prop.properties
                    WHERE organization_id = :org AND (CAST(id AS text) = :cand OR slug = :cand)
                    """
                ),
                {"org": ctx.organization_id, "cand": candidate},
            )
        ).mappings().first()
        if not row:
            raise HTTPException(status_code=404, detail="Property not found in organization")
        ctx.assert_tenant_scope(ctx.organization_id, str(row["id"]))
        return dict(row)

    row = (
        await session.execute(
            text(
                """
                SELECT id, slug, name, currency_code, tax_mode, tax_rate_pct,
                       service_charge_pct, business_date
                FROM prop.properties
                WHERE organization_id = :org
                ORDER BY created_at ASC, rooms_count DESC
                LIMIT 1
                """
            ),
            {"org": ctx.organization_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="No properties configured for organization")
    ctx.assert_tenant_scope(ctx.organization_id, str(row["id"]))
    return dict(row)


async def _load_rate_plans_and_promo(
    session: AsyncSession,
    org_id: str,
    prop_id: str,
    promo_code: str | None,
) -> tuple[list[RatePlanRule], PromoRule | None]:
    plan_rows = (
        await session.execute(
            text(
                """
                SELECT id, name, room_type_id, start_date, end_date, days_of_week,
                       modifier_type, modifier_value, min_nights, priority, is_active
                FROM prop.rate_plans
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()

    rules = [
        RatePlanRule(
            id=str(p["id"]),
            name=p["name"],
            room_type_id=str(p["room_type_id"]) if p["room_type_id"] else None,
            start_date=p["start_date"],
            end_date=p["end_date"],
            days_of_week=tuple(int(d) for d in (p["days_of_week"] or [0, 1, 2, 3, 4, 5, 6])),
            modifier_type=p["modifier_type"],
            modifier_value=Decimal(str(p["modifier_value"])),
            min_nights=int(p["min_nights"]),
            priority=int(p["priority"]),
            is_active=bool(p["is_active"]),
        )
        for p in plan_rows
    ]

    promo_rule: PromoRule | None = None
    if promo_code and promo_code.strip():
        pr = (
            await session.execute(
                text(
                    """
                    SELECT code, discount_type, discount_value, valid_from, valid_to,
                           max_uses, current_uses, is_active
                    FROM prop.promo_codes
                    WHERE organization_id = :org AND property_id = :pid
                      AND code = :code AND is_active = TRUE
                    """
                ),
                {"org": org_id, "pid": prop_id, "code": promo_code.strip().upper()},
            )
        ).mappings().first()
        if pr:
            promo_rule = PromoRule(
                code=pr["code"],
                discount_type=pr["discount_type"],
                discount_value=Decimal(str(pr["discount_value"])),
                valid_from=pr["valid_from"],
                valid_to=pr["valid_to"],
                max_uses=pr["max_uses"],
                current_uses=int(pr["current_uses"] or 0),
                is_active=bool(pr["is_active"]),
            )
    return rules, promo_rule


class CreateReservationRequest(BaseModel):
    guestName: str = Field(min_length=2, max_length=160)
    email: str = "guest@example.com"
    phone: str = ""
    guestsLabel: str = "2 Adults"
    roomNumber: str
    roomType: str = ""
    roomTypeId: str | None = None
    nights: int | None = Field(default=None, ge=1, le=90)
    checkInDate: date = Field(default_factory=date.today)
    checkOutDate: date | None = None
    channel: str = "Direct"
    promoCode: str | None = None
    specialRequests: str = ""
    propertyId: str | None = None


class ModifyNightsRequest(BaseModel):
    delta: int


class MoveRoomRequest(BaseModel):
    newRoomNumber: str = Field(min_length=1, max_length=32)
    reason: str = Field(default="Guest request / room move", min_length=2, max_length=300)


class CancelReservationRequest(BaseModel):
    reason: str = Field(min_length=2, max_length=500)


@app.get("/health")
async def health():
    return {"service": "reservation-service", "status": "ok"}


@app.get("/api/v1/availability/quote")
async def get_availability_quote(
    check_in: date = Query(...),
    check_out: date = Query(...),
    promo_code: str | None = Query(default=None),
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Real date-range availability engine excluding active stays AND OOO/Maintenance/iCal room blocks."""
    if check_out <= check_in:
        raise HTTPException(status_code=422, detail="check_out must be strictly after check_in")

    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_property(session, ctx, property_id)
    prop_id = str(prop["id"])

    # Find rooms occupied by overlapping active reservations or active room blocks
    blocked_rows = (
        await session.execute(
            text(
                """
                SELECT DISTINCT room_number FROM res.reservations
                WHERE property_id = :pid
                  AND booking_status NOT IN ('Cancelled', 'Checked Out')
                  AND stay_range && daterange(:ci, :co, '[)')
                UNION
                SELECT DISTINCT room_number FROM prop.room_blocks
                WHERE property_id = :pid
                  AND is_active = TRUE
                  AND block_range && daterange(:ci, :co, '[)')
                """
            ),
            {"pid": prop_id, "ci": check_in, "co": check_out},
        )
    ).all()
    unavailable_nums = {r[0] for r in blocked_rows}

    room_rows = (
        await session.execute(
            text(
                """
                SELECT r.id, r.room_key, r.room_number, r.room_type, r.room_type_id,
                       r.floor, r.housekeeping, r.occupancy,
                       COALESCE(r.base_rate_override, rt.base_rate, 0) AS effective_rate
                FROM prop.rooms r
                LEFT JOIN prop.room_types rt ON rt.id = r.room_type_id
                WHERE r.organization_id = :org AND r.property_id = :pid AND r.is_active = TRUE
                ORDER BY r.floor ASC, r.room_key ASC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()

    rt_rows = (
        await session.execute(
            text(
                """
                SELECT id, code, name, description, base_rate, max_adults, max_children, bed_config, size_sqm
                FROM prop.room_types
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                ORDER BY base_rate ASC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()

    rate_plans, promo_rule = await _load_rate_plans_and_promo(session, ctx.organization_id, prop_id, promo_code)

    available_rooms_by_type: dict[str, list[dict]] = {}
    all_available_rooms: list[dict] = []
    for rm in room_rows:
        if rm["room_number"] in unavailable_nums or rm["occupancy"] == "Out of Order":
            continue
        item = {
            "uuid": str(rm["id"]),
            "id": rm["room_key"],
            "number": rm["room_number"],
            "type": rm["room_type"],
            "roomTypeId": str(rm["room_type_id"]) if rm["room_type_id"] else None,
            "floor": rm["floor"],
            "housekeeping": rm["housekeeping"],
            "baseRate": float(rm["effective_rate"] or 0),
        }
        all_available_rooms.append(item)
        key = str(rm["room_type_id"]) if rm["room_type_id"] else rm["room_type"]
        available_rooms_by_type.setdefault(key, []).append(item)

    room_type_quotes = []
    for rt in rt_rows:
        rt_id = str(rt["id"])
        avail_list = available_rooms_by_type.get(rt_id, [])
        quote = calculate_stay_quote(
            base_rate=Decimal(str(rt["base_rate"])),
            check_in=check_in,
            check_out=check_out,
            room_type_id=rt_id,
            rate_plans=rate_plans,
            promo=promo_rule,
            tax_rate_pct=Decimal(str(prop["tax_rate_pct"] or 0)),
            service_charge_pct=Decimal(str(prop["service_charge_pct"] or 0)),
            tax_mode=prop["tax_mode"] or "exclusive",
        )
        room_type_quotes.append(
            {
                "id": rt_id,
                "code": rt["code"],
                "name": rt["name"],
                "description": rt["description"],
                "bedConfig": rt["bed_config"],
                "maxAdults": rt["max_adults"],
                "maxChildren": rt["max_children"],
                "sizeSqm": rt["size_sqm"],
                "baseRate": float(rt["base_rate"]),
                "availableCount": len(avail_list),
                "availableRooms": avail_list,
                "quote": {
                    "nights": quote.nights,
                    "roomSubtotal": float(quote.room_subtotal),
                    "discountAmount": float(quote.discount_amount),
                    "promoApplied": quote.promo_applied,
                    "serviceChargeAmount": float(quote.service_charge_amount),
                    "taxAmount": float(quote.tax_amount),
                    "totalAmount": float(quote.total_amount),
                    "taxMode": quote.tax_mode,
                    "nightlyBreakdown": [
                        {
                            "date": n.stay_date.isoformat(),
                            "effectiveRate": float(n.effective_rate),
                            "appliedPlan": n.applied_plan,
                        }
                        for n in quote.nightly_breakdown
                    ],
                },
            }
        )

    return {
        "propertyId": prop_id,
        "currencyCode": prop["currency_code"],
        "taxMode": prop["tax_mode"],
        "checkIn": check_in.isoformat(),
        "checkOut": check_out.isoformat(),
        "nights": (check_out - check_in).days,
        "availableRoomCount": len(all_available_rooms),
        "availableRooms": all_available_rooms,
        "roomTypes": room_type_quotes,
    }


@app.get("/api/v1/tape-chart")
async def get_tape_chart(
    start: date | None = Query(default=None),
    days: int = Query(default=14, ge=7, le=31),
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Visual Room Tape Chart calendar matrix: rooms × dates + active stays + OOO/Maintenance/iCal blocks."""
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_property(session, ctx, property_id)
    prop_id = str(prop["id"])

    start_date = start or prop["business_date"] or date.today()
    end_date = start_date + timedelta(days=days)
    dates_list = [(start_date + timedelta(days=i)).isoformat() for i in range(days)]

    room_rows = (
        await session.execute(
            text(
                """
                SELECT r.id, r.room_key, r.room_number, r.room_type, r.room_type_id,
                       r.floor, r.occupancy, r.housekeeping,
                       COALESCE(r.base_rate_override, rt.base_rate, 0) AS base_rate
                FROM prop.rooms r
                LEFT JOIN prop.room_types rt ON rt.id = r.room_type_id
                WHERE r.organization_id = :org AND r.property_id = :pid AND r.is_active = TRUE
                ORDER BY r.floor ASC, r.room_key ASC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()

    stay_rows = (
        await session.execute(
            text(
                """
                SELECT code, guest_name, email, phone, room_number, room_type,
                       check_in_date, check_out_date, nights, nightly_rate, tax_amount,
                       paid_amount, total_amount, channel, payment_status, booking_status,
                       special_requests, guest_id_type, guest_id_number
                FROM res.reservations
                WHERE organization_id = :org
                  AND property_id = :pid
                  AND booking_status <> 'Cancelled'
                  AND stay_range && daterange(:sd, :ed, '[)')
                ORDER BY check_in_date ASC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "sd": start_date, "ed": end_date},
        )
    ).mappings().all()

    block_rows = (
        await session.execute(
            text(
                """
                SELECT id, room_number, block_type, start_date, end_date, reason, maintenance_ticket_id
                FROM prop.room_blocks
                WHERE organization_id = :org
                  AND property_id = :pid
                  AND is_active = TRUE
                  AND block_range && daterange(:sd, :ed, '[)')
                ORDER BY start_date ASC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "sd": start_date, "ed": end_date},
        )
    ).mappings().all()

    return {
        "property": {
            "uuid": prop_id,
            "slug": prop["slug"],
            "name": prop["name"],
            "currencyCode": prop["currency_code"],
            "businessDate": prop["business_date"].isoformat() if prop["business_date"] else date.today().isoformat(),
        },
        "startDate": start_date.isoformat(),
        "endDate": end_date.isoformat(),
        "days": days,
        "dates": dates_list,
        "rooms": [
            {
                "uuid": str(r["id"]),
                "id": r["room_key"],
                "number": r["room_number"],
                "type": r["room_type"],
                "roomTypeId": str(r["room_type_id"]) if r["room_type_id"] else None,
                "floor": r["floor"],
                "occupancy": r["occupancy"],
                "housekeeping": r["housekeeping"],
                "baseRate": float(r["base_rate"] or 0),
            }
            for r in room_rows
        ],
        "reservations": [
            {
                "id": s["code"],
                "guestName": s["guest_name"],
                "email": s["email"],
                "phone": s["phone"],
                "roomNumber": s["room_number"],
                "roomType": s["room_type"],
                "checkInDate": s["check_in_date"].isoformat(),
                "checkOutDate": s["check_out_date"].isoformat(),
                "nights": s["nights"],
                "nightlyRate": float(s["nightly_rate"]),
                "taxAmount": float(s["tax_amount"]),
                "paidAmount": float(s["paid_amount"]),
                "totalAmount": float(s["total_amount"] or (Decimal(str(s["nightly_rate"])) * s["nights"] + Decimal(str(s["tax_amount"])))),
                "channel": s["channel"],
                "paymentStatus": s["payment_status"],
                "bookingStatus": s["booking_status"],
                "specialRequests": s["special_requests"] or "",
                "hasGuestId": bool(s["guest_id_number"]),
            }
            for s in stay_rows
        ],
        "blocks": [
            {
                "id": str(b["id"]),
                "roomNumber": b["room_number"],
                "blockType": b["block_type"],
                "startDate": b["start_date"].isoformat(),
                "endDate": b["end_date"].isoformat(),
                "reason": b["reason"],
                "maintenanceTicketId": str(b["maintenance_ticket_id"]) if b["maintenance_ticket_id"] else None,
            }
            for b in block_rows
        ],
    }


@app.get("/api/v1/reservations")
async def list_reservations(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_property(session, ctx, property_id)
    prop_id = str(prop["id"])

    rows = (
        await session.execute(
            text(
                """
                SELECT code, guest_name, guests_label, email, phone, room_number, room_type,
                       check_in_date, check_out_date, dates_short, dates_full, nights,
                       nightly_rate, tax_amount, paid_amount, total_amount, discount_amount,
                       promo_code, channel, payment_status, booking_status, overview_status,
                       special_requests, guest_id_type, guest_id_number, guest_nationality
                FROM res.reservations
                WHERE organization_id = :org_id AND property_id = :pid
                ORDER BY created_at DESC
                """
            ),
            {"org_id": ctx.organization_id, "pid": prop_id},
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
            "checkInDate": r["check_in_date"].isoformat() if r["check_in_date"] else None,
            "checkOutDate": r["check_out_date"].isoformat() if r["check_out_date"] else None,
            "datesShort": r["dates_short"],
            "datesFull": r["dates_full"],
            "nights": r["nights"],
            "nightlyRate": float(r["nightly_rate"]),
            "taxAmount": float(r["tax_amount"]),
            "paidAmount": float(r["paid_amount"]),
            "totalAmount": float(r["total_amount"] or (Decimal(str(r["nightly_rate"])) * r["nights"] + Decimal(str(r["tax_amount"])))),
            "discountAmount": float(r["discount_amount"] or 0),
            "promoCode": r["promo_code"],
            "channel": r["channel"],
            "paymentStatus": r["payment_status"],
            "bookingStatus": r["booking_status"],
            "overviewStatus": r["overview_status"],
            "specialRequests": r["special_requests"] or "",
            "guestIdType": r["guest_id_type"] or "",
            "guestIdNumber": r["guest_id_number"] or "",
            "guestNationality": r["guest_nationality"] or "",
        }
        for r in rows
    ]


@app.post("/api/v1/reservations", status_code=status.HTTP_201_CREATED)
async def create_reservation(
    body: CreateReservationRequest,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_property(session, ctx, body.propertyId)
    prop_id = str(prop["id"])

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
    if body.checkOutDate:
        if body.checkOutDate <= check_in:
            raise HTTPException(status_code=422, detail="checkOutDate must be strictly after checkInDate")
        check_out = body.checkOutDate
    else:
        nights_val = body.nights or 2
        check_out = check_in + timedelta(days=nights_val)

    # 1. Enforce OOO / Maintenance / iCal room block collision check
    ooo_hit = (
        await session.execute(
            text(
                """
                SELECT block_type, start_date, end_date, reason
                FROM prop.room_blocks
                WHERE property_id = :pid
                  AND room_number = :rn
                  AND is_active = TRUE
                  AND block_range && daterange(:ci, :co, '[)')
                LIMIT 1
                """
            ),
            {"pid": prop_id, "rn": body.roomNumber, "ci": check_in, "co": check_out},
        )
    ).mappings().first()
    if ooo_hit:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=(
                f"Room {body.roomNumber} is blocked ({ooo_hit['block_type']}) from "
                f"{ooo_hit['start_date']} to {ooo_hit['end_date']}: {ooo_hit['reason']}"
            ),
        )

    # 2. Look up real room + room type rate from DB
    rm_row = (
        await session.execute(
            text(
                """
                SELECT r.id, r.room_number, r.room_type, r.room_type_id, r.housekeeping, r.occupancy,
                       COALESCE(r.base_rate_override, rt.base_rate, 150.00) AS base_rate
                FROM prop.rooms r
                LEFT JOIN prop.room_types rt ON rt.id = r.room_type_id
                WHERE r.organization_id = :org AND r.property_id = :pid
                  AND (r.room_number = :rn OR r.room_key = :rn) AND r.is_active = TRUE
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "rn": body.roomNumber},
        )
    ).mappings().first()

    resolved_room_num = rm_row["room_number"] if rm_row else body.roomNumber
    resolved_room_type = rm_row["room_type"] if rm_row else (body.roomType or "Standard Room")
    resolved_rt_id = str(rm_row["room_type_id"]) if (rm_row and rm_row["room_type_id"]) else body.roomTypeId
    resolved_hk = rm_row["housekeeping"] if rm_row else "Inspected"
    base_rate = Decimal(str(rm_row["base_rate"])) if rm_row else Decimal("200.00")

    # 3. Run real commercial Decimal dynamic pricing + seasonal rules + promo + taxes
    rate_plans, promo_rule = await _load_rate_plans_and_promo(session, ctx.organization_id, prop_id, body.promoCode)
    quote = calculate_stay_quote(
        base_rate=base_rate,
        check_in=check_in,
        check_out=check_out,
        room_type_id=resolved_rt_id,
        rate_plans=rate_plans,
        promo=promo_rule,
        tax_rate_pct=Decimal(str(prop["tax_rate_pct"] or 0)),
        service_charge_pct=Decimal(str(prop["service_charge_pct"] or 0)),
        tax_mode=prop["tax_mode"] or "exclusive",
    )

    avg_nightly = (quote.room_subtotal / Decimal(quote.nights)).quantize(Decimal("0.01"))
    seq_val = (await session.execute(text("SELECT nextval('res.reservation_code_seq')"))).scalar()
    code = f"VRV-{seq_val}"
    res_id = str(uuid4())
    dates_short = f"{check_in.strftime('%b %d')} – {check_out.strftime('%d')}"
    dates_full = f"{check_in.strftime('%b %d')} – {check_out.strftime('%b %d')}"
    breakdown_json = json.dumps(
        [
            {
                "date": n.stay_date.isoformat(),
                "baseRate": float(n.base_rate),
                "effectiveRate": float(n.effective_rate),
                "appliedPlan": n.applied_plan,
            }
            for n in quote.nightly_breakdown
        ]
    )

    try:
        await session.execute(
            text(
                """
                INSERT INTO res.reservations (
                    id, organization_id, property_id, room_type_id, code, guest_name, guests_label,
                    email, phone, room_number, room_type, check_in_date, check_out_date,
                    dates_short, dates_full, nights, nightly_rate, subtotal_amount,
                    discount_amount, promo_code, service_charge_amount, tax_amount,
                    total_amount, paid_amount, currency, nightly_breakdown, special_requests,
                    channel, payment_status, booking_status, overview_status
                )
                VALUES (
                    :id, :org, :prop, :rt_id, :code, :gn, :gl,
                    :em, :ph, :rn, :rt, :ci, :co,
                    :ds, :df, :n, :nr, :sub,
                    :disc, :promo, :svc, :tx,
                    :tot, 0, :cur, CAST(:brk AS jsonb), :req,
                    :ch, 'Pending', 'Confirmed', 'Confirmed'
                )
                """
            ),
            {
                "id": res_id,
                "org": ctx.organization_id,
                "prop": prop_id,
                "rt_id": resolved_rt_id,
                "code": code,
                "gn": body.guestName.strip(),
                "gl": body.guestsLabel,
                "em": body.email.strip(),
                "ph": body.phone.strip(),
                "rn": resolved_room_num,
                "rt": resolved_room_type,
                "ci": check_in,
                "co": check_out,
                "ds": dates_short,
                "df": dates_full,
                "n": quote.nights,
                "nr": avg_nightly,
                "sub": quote.room_subtotal,
                "disc": quote.discount_amount,
                "promo": quote.promo_applied,
                "svc": quote.service_charge_amount,
                "tx": quote.tax_amount,
                "tot": quote.total_amount,
                "cur": (prop["currency_code"] or "USD")[:3],
                "brk": breakdown_json,
                "req": body.specialRequests.strip(),
                "ch": body.channel,
            },
        )
    except IntegrityError as exc:
        await session.rollback()
        err_msg = str(exc)
        if "excl_res_no_double_booking" in err_msg or "23P01" in err_msg:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Room {resolved_room_num} is already booked for overlapping stay dates ({dates_full})",
            ) from exc
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Reservation conflict detected") from exc

    # 4. Increment promo usage if applied
    if quote.promo_applied:
        await session.execute(
            text(
                """
                UPDATE prop.promo_codes SET current_uses = current_uses + 1
                WHERE property_id = :pid AND code = :c
                """
            ),
            {"pid": prop_id, "c": quote.promo_applied},
        )

    # 5. Check Guest CRM for DNR warning & auto-create Guest profile if new
    guest_row = (
        await session.execute(
            text(
                """
                SELECT id, vip_flag, do_not_rent, dnr_reason FROM gst.guests
                WHERE organization_id = :org AND LOWER(email) = LOWER(:em)
                LIMIT 1
                """
            ),
            {"org": ctx.organization_id, "em": body.email.strip()},
        )
    ).mappings().first()
    dnr_warning = None
    if guest_row:
        if guest_row["do_not_rent"]:
            dnr_warning = guest_row["dnr_reason"] or "Guest is flagged Do-Not-Rent (DNR)"
    else:
        g_cnt = (await session.execute(text("SELECT COUNT(*) FROM gst.guests"))).scalar() or 0
        initials = "".join(p[0].upper() for p in body.guestName.strip().split()[:2]) or "GS"
        await session.execute(
            text(
                """
                INSERT INTO gst.guests (
                    organization_id, code, initials, full_name, tier, location,
                    status, email, phone, stays, last_visit, lifetime_spend,
                    preferences, staff_note, recent_stays
                )
                VALUES (
                    :org, :gcode, :init, :gn, 'First-Time', 'Direct Booking',
                    'Upcoming', :em, :ph, 1, :lv, 0,
                    '[]'::jsonb, '', '[]'::jsonb
                )
                ON CONFLICT (code) DO NOTHING
                """
            ),
            {
                "org": ctx.organization_id,
                "gcode": f"G-{g_cnt + 101:04d}",
                "init": initials,
                "gn": body.guestName.strip(),
                "em": body.email.strip(),
                "ph": body.phone.strip(),
                "lv": check_in.strftime("%b %d, %Y"),
            },
        )

    # 6. Synchronous ACID sync to Front Desk arrivals queue (serverless-safe, no Kafka needed)
    await session.execute(
        text(
            """
            INSERT INTO ops.front_desk_items (
                organization_id, property_id, code, guest_name, meta,
                room, room_type, readiness, eta_or_time, balance, queue
            )
            VALUES (
                :org, :prop, :code, :gn, :meta,
                :rm, :rt, :rd, :eta, :bal, 'arrivals'
            )
            ON CONFLICT (code) DO NOTHING
            """
        ),
        {
            "org": ctx.organization_id,
            "prop": prop_id,
            "code": code,
            "gn": body.guestName.strip(),
            "meta": f"{body.channel} · {quote.nights} Nights",
            "rm": resolved_room_num,
            "rt": resolved_room_type,
            "rd": resolved_hk,
            "eta": check_in.strftime("%b %d"),
            "bal": quote.total_amount,
        },
    )

    # 7. Synchronous ACID auto-open Folio + itemized charges in Billing (serverless-safe, no Kafka needed)
    fol_seq = (await session.execute(text("SELECT nextval('bil.folio_code_seq')"))).scalar()
    folio_uuid = str(uuid4())
    curr3 = (prop["currency_code"] or "USD")[:3]
    folio_items = [
        (f"Room Charges ({quote.nights} nights · {resolved_room_type})", quote.room_subtotal, False)
    ]
    if quote.discount_amount > 0:
        folio_items.append((f"Promo Discount ({quote.promo_applied})", -quote.discount_amount, True))
    if quote.service_charge_amount > 0:
        folio_items.append(("Service Charge", quote.service_charge_amount, False))
    if quote.tax_amount > 0:
        folio_items.append((f"Tax ({quote.tax_mode})", quote.tax_amount, False))

    try:
        async with session.begin_nested():
            await session.execute(
                text(
                    """
                    INSERT INTO bil.folios (
                        id, organization_id, property_id, code, reservation_id, guest_name,
                        room_label, stay_dates, currency, total_amount, balance_amount, status
                    )
                    VALUES (
                        :fid, :org, :prop, :fcode, :rcode, :gn,
                        :rm, :dates, :cur, :tot, :bal, 'Open'
                    )
                    ON CONFLICT (code) DO NOTHING
                    """
                ),
                {
                    "fid": folio_uuid,
                    "org": ctx.organization_id,
                    "prop": prop_id,
                    "fcode": f"FOL-{fol_seq}",
                    "rcode": code,
                    "gn": body.guestName.strip(),
                    "rm": resolved_room_num,
                    "dates": dates_full,
                    "cur": curr3,
                    "tot": quote.total_amount,
                    "bal": quote.total_amount,
                },
            )
            for lbl, amt, is_cred in folio_items:
                await session.execute(
                    text(
                        """
                        INSERT INTO bil.folio_items (
                            organization_id, folio_id, label, amount, currency, is_credit
                        )
                        VALUES (:org, :fid, :lbl, :amt, :cur, :cred)
                        """
                    ),
                    {
                        "org": ctx.organization_id,
                        "fid": folio_uuid,
                        "lbl": lbl,
                        "amt": amt,
                        "cur": curr3,
                        "cred": is_cred,
                    },
                )
    except Exception:
        pass

    response_payload = {
        "id": code,
        "guestName": body.guestName.strip(),
        "guestsLabel": body.guestsLabel,
        "email": body.email.strip(),
        "phone": body.phone.strip(),
        "roomNumber": resolved_room_num,
        "roomType": resolved_room_type,
        "checkInDate": check_in.isoformat(),
        "checkOutDate": check_out.isoformat(),
        "datesShort": dates_short,
        "datesFull": dates_full,
        "nights": quote.nights,
        "nightlyRate": float(avg_nightly),
        "taxAmount": float(quote.tax_amount),
        "totalAmount": float(quote.total_amount),
        "discountAmount": float(quote.discount_amount),
        "promoCode": quote.promo_applied,
        "paidAmount": 0.0,
        "channel": body.channel,
        "paymentStatus": "Pending",
        "bookingStatus": "Confirmed",
        "overviewStatus": "Confirmed",
        "dnrWarning": dnr_warning,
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

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="reservation.created",
        entity_ref=code,
        metadata={"room": resolved_room_num, "dates": dates_full, "total": float(quote.total_amount)},
        ip_address=_client_ip(request),
    )

    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=prop_id,
        aggregate_type="reservation",
        aggregate_id=UUID(res_id),
        event_type="reservation.created",
        payload={
            "code": code,
            "guest_name": body.guestName.strip(),
            "room_number": resolved_room_num,
            "room_type": resolved_room_type,
            "dates_short": dates_short,
            "dates_full": dates_full,
            "nights": quote.nights,
            "total_amount": str(quote.total_amount),
            "channel": body.channel,
        },
    )
    await session.commit()
    trigger_outbox_relay()
    return response_payload


@app.post("/api/v1/reservations/{code}/move-room")
async def move_reservation_room(
    code: str,
    body: MoveRoomRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("reservations:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Atomic pre-arrival or mid-stay room move (protected by btree_gist + OOO check + auto-turnover)."""
    await set_tenant_rls_context(session, ctx.organization_id)
    res = (
        await session.execute(
            text(
                """
                SELECT id, property_id, room_number, room_type, check_in_date, check_out_date, booking_status
                FROM res.reservations
                WHERE organization_id = :org AND code = :code
                FOR UPDATE
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not res:
        raise HTTPException(status_code=404, detail="Reservation not found")
    if res["booking_status"] in ("Cancelled", "Checked Out"):
        raise HTTPException(status_code=409, detail=f"Cannot move room for {res['booking_status']} reservation")

    prop_id = str(res["property_id"])
    old_room = res["room_number"]

    target = (
        await session.execute(
            text(
                """
                SELECT room_number, room_type, room_type_id, occupancy, housekeeping
                FROM prop.rooms
                WHERE organization_id = :org AND property_id = :pid
                  AND (room_number = :rn OR room_key = :rn) AND is_active = TRUE
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "rn": body.newRoomNumber.strip()},
        )
    ).mappings().first()
    if not target:
        raise HTTPException(status_code=404, detail=f"Target room '{body.newRoomNumber}' not found in property")
    if target["occupancy"] == "Out of Order":
        raise HTTPException(status_code=409, detail=f"Target room {target['room_number']} is Out of Order")

    ooo_hit = (
        await session.execute(
            text(
                """
                SELECT reason FROM prop.room_blocks
                WHERE property_id = :pid AND room_number = :rn AND is_active = TRUE
                  AND block_range && daterange(:ci, :co, '[)')
                LIMIT 1
                """
            ),
            {"pid": prop_id, "rn": target["room_number"], "ci": res["check_in_date"], "co": res["check_out_date"]},
        )
    ).first()
    if ooo_hit:
        raise HTTPException(status_code=409, detail=f"Target room {target['room_number']} is blocked for those dates: {ooo_hit[0]}")

    try:
        await session.execute(
            text(
                """
                UPDATE res.reservations
                SET room_number = :new_rm, room_type = :new_rt, room_type_id = :new_rt_id
                WHERE id = :id
                """
            ),
            {
                "new_rm": target["room_number"],
                "new_rt": target["room_type"],
                "new_rt_id": str(target["room_type_id"]) if target["room_type_id"] else None,
                "id": str(res["id"]),
            },
        )
    except IntegrityError as exc:
        await session.rollback()
        raise HTTPException(
            status_code=409,
            detail=f"Cannot move to {target['room_number']}: overlapping reservation exists",
        ) from exc

    # Sync Front Desk & Room statuses
    await session.execute(
        text(
            """
            UPDATE ops.front_desk_items
            SET room = :new_rm, room_type = :new_rt,
                readiness = CASE WHEN queue = 'in-house' THEN 'Occupied' ELSE :hk END
            WHERE organization_id = :org AND code = :code
            """
        ),
        {
            "new_rm": target["room_number"],
            "new_rt": target["room_type"],
            "hk": target["housekeeping"],
            "org": ctx.organization_id,
            "code": code,
        },
    )

    if res["booking_status"] == "Checked In":
        # Old room becomes Dirty + Available and gets an auto Housekeeping task; new room becomes Occupied
        await session.execute(
            text(
                """
                UPDATE prop.rooms SET occupancy = 'Available', housekeeping = 'Dirty', occupant_or_note = ''
                WHERE property_id = :pid AND room_number = :old_rm
                """
            ),
            {"pid": prop_id, "old_rm": old_room},
        )
        await session.execute(
            text(
                """
                UPDATE prop.rooms SET occupancy = 'Occupied'
                WHERE property_id = :pid AND room_number = :new_rm
                """
            ),
            {"pid": prop_id, "new_rm": target["room_number"]},
        )
        hk_seq = (await session.execute(text("SELECT nextval('ops.housekeeping_code_seq')"))).scalar()
        await session.execute(
            text(
                """
                INSERT INTO ops.housekeeping_tasks (
                    organization_id, property_id, code, room, room_type,
                    task_type, subtitle, priority, assigned_staff, status, category
                )
                VALUES (
                    :org, :pid, :hk_code, :old_rm, :old_rt,
                    'Room Move Turnover', :sub, 'High', NULL, 'Dirty', 'cleaning'
                )
                """
            ),
            {
                "org": ctx.organization_id,
                "pid": prop_id,
                "hk_code": f"HK-{hk_seq}",
                "old_rm": old_room,
                "old_rt": res["room_type"],
                "sub": f"Guest moved from {old_room} to {target['room_number']} ({code})",
            },
        )

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="reservation.room_moved",
        entity_ref=code,
        metadata={"oldRoom": old_room, "newRoom": target["room_number"]},
        reason=body.reason,
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {
        "id": code,
        "oldRoom": old_room,
        "newRoom": target["room_number"],
        "newRoomType": target["room_type"],
    }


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
                SELECT id, check_in_date, nights, property_id, room_number FROM res.reservations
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

    ooo_hit = (
        await session.execute(
            text(
                """
                SELECT reason FROM prop.room_blocks
                WHERE property_id = :pid AND room_number = :rn AND is_active = TRUE
                  AND block_range && daterange(:ci, :co, '[)')
                LIMIT 1
                """
            ),
            {"pid": str(row["property_id"]), "rn": row["room_number"], "ci": row["check_in_date"], "co": new_co},
        )
    ).first()
    if ooo_hit:
        raise HTTPException(status_code=409, detail=f"Cannot extend stay: room is blocked ({ooo_hit[0]})")

    dates_short = f"{row['check_in_date'].strftime('%b %d')} – {new_co.strftime('%d')}"
    dates_full = f"{row['check_in_date'].strftime('%b %d')} – {new_co.strftime('%b %d')}"
    try:
        await session.execute(
            text(
                """
                UPDATE res.reservations
                SET nights = :n, check_out_date = :co, dates_short = :ds, dates_full = :df
                WHERE id = :id
                """
            ),
            {"n": new_nights, "co": new_co, "ds": dates_short, "df": dates_full, "id": str(row["id"])},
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
    return {"id": code, "nights": new_nights, "checkOutDate": new_co.isoformat()}


@app.post("/api/v1/reservations/{code}/cancel")
async def cancel_reservation(
    code: str,
    body: CancelReservationRequest,
    request: Request,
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
    await session.execute(
        text("DELETE FROM ops.front_desk_items WHERE organization_id = :org AND code = :code"),
        {"org": ctx.organization_id, "code": code},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(row["property_id"]),
        action="reservation.cancelled",
        entity_ref=code,
        reason=body.reason,
        ip_address=_client_ip(request),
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
