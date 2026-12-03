from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, ROUND_HALF_UP
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

CENT = Decimal("0.01")


def to_money(value: Decimal | str | int | float) -> Decimal:
    """Convert numeric input to fixed-precision Decimal(2) without float drift (SRS §6.4)."""
    if isinstance(value, float):
        value = str(value)
    return Decimal(value).quantize(CENT, rounding=ROUND_HALF_UP)


@dataclass(frozen=True)
class PriceBreakdown:
    nights: int
    nightly_rate: Decimal
    room_subtotal: Decimal
    vat_amount: Decimal
    city_tax_amount: Decimal
    total_amount: Decimal
    currency: str


def calculate_stay_price(
    *,
    check_in: date,
    check_out: date,
    nightly_rate: Decimal | str,
    vat_percent: Decimal | str = Decimal("3.8"),
    city_tax_per_night: Decimal | str = Decimal("3.50"),
    currency: str = "USD",
) -> PriceBreakdown:
    """Calculate exact stay price breakdown for half-open interval [check_in, check_out)."""
    if check_out <= check_in:
        raise ValueError("check_out must be strictly after check_in")

    nights = (check_out - check_in).days
    rate = to_money(nightly_rate)
    subtotal = to_money(rate * nights)
    vat = to_money(subtotal * (Decimal(str(vat_percent)) / Decimal("100")))
    city_tax = to_money(to_money(city_tax_per_night) * nights)
    total = to_money(subtotal + vat + city_tax)

    return PriceBreakdown(
        nights=nights,
        nightly_rate=rate,
        room_subtotal=subtotal,
        vat_amount=vat,
        city_tax_amount=city_tax,
        total_amount=total,
        currency=currency,
    )


def stays_overlap(a_check_in: date, a_check_out: date, b_check_in: date, b_check_out: date) -> bool:
    """
    Half-open date interval overlap check: [check_in, check_out).
    A guest checking out on June 10 does NOT overlap a guest checking in on June 10 (QA §3.1).
    """
    if a_check_out <= a_check_in or b_check_out <= b_check_in:
        raise ValueError("check_out must be strictly after check_in")
    return a_check_in < b_check_out and b_check_in < a_check_out


# Allowed reservation state machine transitions (RES-04, SRS §6.2)
ALLOWED_RESERVATION_TRANSITIONS: dict[str, set[str]] = {
    "Held": {"Confirmed", "Cancelled", "Expired"},
    "Confirmed": {"Checked In", "Cancelled", "No-Show"},
    "Checked In": {"Checked Out"},
    "Checked Out": set(),
    "Cancelled": set(),
    "No-Show": set(),
    "Expired": set(),
}


def validate_reservation_transition(current_status: str, target_status: str) -> None:
    allowed = ALLOWED_RESERVATION_TRANSITIONS.get(current_status, set())
    if target_status not in allowed:
        raise ValueError(
            f"Invalid reservation transition from '{current_status}' to '{target_status}'"
        )


async def write_outbox_event(
    session: AsyncSession,
    *,
    organization_id: UUID | str,
    property_id: UUID | str | None,
    aggregate_type: str,
    aggregate_id: UUID | str,
    event_type: str,
    payload: dict,
    correlation_id: str | None = None,
    schema_version: int = 1,
) -> None:
    """Persist domain event atomically inside the active business transaction (SRS §6.2)."""
    await session.execute(
        text(
            """
            INSERT INTO public.outbox_events (
                organization_id, property_id, aggregate_type, aggregate_id,
                event_type, schema_version, payload, correlation_id
            )
            VALUES (
                :organization_id, :property_id, :aggregate_type, :aggregate_id,
                :event_type, :schema_version, CAST(:payload AS jsonb), :correlation_id
            )
            """
        ),
        {
            "organization_id": str(organization_id),
            "property_id": str(property_id) if property_id else None,
            "aggregate_type": aggregate_type,
            "aggregate_id": str(aggregate_id),
            "event_type": event_type,
            "schema_version": schema_version,
            "payload": json.dumps(payload),
            "correlation_id": correlation_id,
        },
    )
