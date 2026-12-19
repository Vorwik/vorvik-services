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


# B7 Canonical Booking Statuses (Cloudbeds / Mews / Opera State Machine)
BOOKING_STATUSES: tuple[str, ...] = (
    "Pending",
    "Awaiting payment",
    "Confirmed",
    "Checked In",
    "Checked Out",
    "Cancelled",
    "No-Show",
)

BOOKING_STATUS_ALIASES: dict[str, str] = {
    "pending": "Pending",
    "inquiry": "Pending",
    "tentative": "Pending",
    "awaiting payment": "Awaiting payment",
    "awaiting_payment": "Awaiting payment",
    "awaiting-payment": "Awaiting payment",
    "held": "Awaiting payment",
    "confirmed": "Confirmed",
    "checked in": "Checked In",
    "checked-in": "Checked In",
    "checked_in": "Checked In",
    "checked out": "Checked Out",
    "checked-out": "Checked Out",
    "checked_out": "Checked Out",
    "cancelled": "Cancelled",
    "canceled": "Cancelled",
    "no-show": "No-Show",
    "no_show": "No-Show",
    "no show": "No-Show",
}

BOOKING_STATUS_SPEC: dict[str, dict[str, object]] = {
    "Pending": {
        "label": "Pending",
        "color": "#D97706",
        "bgColor": "#FEF3C7",
        "textColor": "#92400E",
        "holdsInventory": True,
        "description": "Unconfirmed inquiry or tentative hold awaiting staff review.",
    },
    "Awaiting payment": {
        "label": "Awaiting payment",
        "color": "#EA580C",
        "bgColor": "#FFEDD5",
        "textColor": "#9A3412",
        "holdsInventory": True,
        "description": "Booked and awaiting deposit, bank slip, or online payment settlement.",
    },
    "Confirmed": {
        "label": "Confirmed",
        "color": "#2563EB",
        "bgColor": "#DBEAFE",
        "textColor": "#1E40AF",
        "holdsInventory": True,
        "description": "Guaranteed reservation ready for arrival check-in.",
    },
    "Checked In": {
        "label": "Checked In",
        "color": "#7C3AED",
        "bgColor": "#EDE9FE",
        "textColor": "#5B21B6",
        "holdsInventory": True,
        "description": "Guest is currently In-House occupying the assigned unit.",
    },
    "Checked Out": {
        "label": "Checked Out",
        "color": "#475569",
        "bgColor": "#E2E8F0",
        "textColor": "#334155",
        "holdsInventory": False,
        "description": "Stay completed and unit released to housekeeping turnover.",
    },
    "Cancelled": {
        "label": "Cancelled",
        "color": "#DC2626",
        "bgColor": "#FEE2E2",
        "textColor": "#991B1B",
        "holdsInventory": False,
        "description": "Cancelled prior to check-in with mandatory reason; inventory released.",
    },
    "No-Show": {
        "label": "No-Show",
        "color": "#78716C",
        "bgColor": "#F5F5F4",
        "textColor": "#44403C",
        "holdsInventory": False,
        "description": "Guest did not arrive on check-in date; inventory released & optional fee.",
    },
}


def normalize_booking_status(raw: str) -> str:
    cleaned = " ".join((raw or "").strip().split())
    if cleaned in BOOKING_STATUSES:
        return cleaned
    canonical = BOOKING_STATUS_ALIASES.get(cleaned.lower())
    if canonical:
        return canonical
    raise ValueError(
        f"Unsupported booking status '{raw}'. Allowed: {', '.join(BOOKING_STATUSES)}"
    )


# Allowed reservation state machine transitions (B7 Enterprise Lifecycle)
ALLOWED_RESERVATION_TRANSITIONS: dict[str, set[str]] = {
    "Pending": {"Awaiting payment", "Confirmed", "Cancelled", "No-Show", "Expired"},
    "Awaiting payment": {"Confirmed", "Pending", "Checked In", "Cancelled", "No-Show", "Expired"},
    "Held": {"Awaiting payment", "Confirmed", "Pending", "Cancelled", "Expired"},
    "Confirmed": {"Checked In", "Awaiting payment", "Pending", "Cancelled", "No-Show"},
    "Checked In": {"Checked Out", "Confirmed"},
    "Checked Out": {"Confirmed"},
    "Cancelled": {"Confirmed", "Pending"},
    "No-Show": {"Confirmed", "Pending"},
    "Expired": {"Pending", "Confirmed"},
}


def validate_reservation_transition(current_status: str, target_status: str) -> None:
    cur = BOOKING_STATUS_ALIASES.get((current_status or "").strip().lower(), current_status)
    tgt = normalize_booking_status(target_status) if target_status != "Expired" else "Expired"
    allowed = ALLOWED_RESERVATION_TRANSITIONS.get(cur, set())
    if tgt not in allowed:
        raise ValueError(
            f"Invalid reservation transition from '{cur}' to '{tgt}'"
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
