"""Pure domain logic, state machines, station routing & Decimal calculators for VORWIK F&B Suite."""

from __future__ import annotations

from decimal import Decimal, ROUND_HALF_UP
from typing import Any

OUTLET_TYPES: tuple[str, ...] = (
    "restaurant",
    "bar",
    "pool_bar",
    "cafe",
    "room_service",
    "banquet",
    "buffet",
    "takeaway",
)

STATION_TYPES: tuple[str, ...] = (
    "kitchen",
    "bar",
    "cold_kitchen",
    "dessert",
    "coffee",
    "bakery",
    "grill",
    "pass",
    "custom",
)

TABLE_STATUSES: tuple[str, ...] = (
    "AVAILABLE",
    "OCCUPIED",
    "RESERVED",
    "BILL_REQUESTED",
    "CLEANING",
    "OUT_OF_SERVICE",
)

ORDER_STATUSES: tuple[str, ...] = (
    "OPEN",
    "SUBMITTED",
    "IN_PROGRESS",
    "PARTIALLY_READY",
    "READY",
    "SERVED",
    "COMPLETED",
    "CANCELLED",
)

TICKET_STATUSES: tuple[str, ...] = (
    "NEW",
    "ACKNOWLEDGED",
    "PREPARING",
    "PARTIALLY_READY",
    "READY",
    "SERVED",
    "CANCELLED",
)

PAYMENT_STATES: tuple[str, ...] = (
    "UNPAID",
    "PARTIALLY_PAID",
    "PAID",
    "PARTIALLY_REFUNDED",
    "REFUNDED",
)

ALLOWED_TICKET_TRANSITIONS: dict[str, set[str]] = {
    "NEW": {"ACKNOWLEDGED", "PREPARING", "READY", "CANCELLED"},
    "ACKNOWLEDGED": {"PREPARING", "READY", "CANCELLED"},
    "PREPARING": {"PARTIALLY_READY", "READY", "PREPARING", "CANCELLED"},
    "PARTIALLY_READY": {"PREPARING", "READY", "SERVED", "CANCELLED"},
    "READY": {"SERVED", "PREPARING"},  # PREPARING supports Ticket Recall!
    "SERVED": {"READY"},  # Recall served ticket back if needed
    "CANCELLED": set(),
}

ALLOWED_ORDER_TRANSITIONS: dict[str, set[str]] = {
    "OPEN": {"SUBMITTED", "IN_PROGRESS", "CANCELLED"},
    "SUBMITTED": {"IN_PROGRESS", "PARTIALLY_READY", "READY", "SERVED", "COMPLETED", "CANCELLED"},
    "IN_PROGRESS": {"PARTIALLY_READY", "READY", "SERVED", "COMPLETED", "CANCELLED"},
    "PARTIALLY_READY": {"IN_PROGRESS", "READY", "SERVED", "COMPLETED", "CANCELLED"},
    "READY": {"SERVED", "COMPLETED", "IN_PROGRESS", "CANCELLED"},
    "SERVED": {"COMPLETED", "IN_PROGRESS"},
    "COMPLETED": set(),
    "CANCELLED": set(),
}

# Exact unit conversion multipliers to base SI/kitchen units
UNIT_BASE_MAP: dict[str, tuple[str, Decimal]] = {
    "g": ("mass_g", Decimal("1")),
    "gram": ("mass_g", Decimal("1")),
    "grams": ("mass_g", Decimal("1")),
    "kg": ("mass_g", Decimal("1000")),
    "ml": ("vol_ml", Decimal("1")),
    "l": ("vol_ml", Decimal("1000")),
    "liter": ("vol_ml", Decimal("1000")),
    "ltr": ("vol_ml", Decimal("1000")),
    "unit": ("count", Decimal("1")),
    "pcs": ("count", Decimal("1")),
    "pc": ("count", Decimal("1")),
    "piece": ("count", Decimal("1")),
    "slice": ("count", Decimal("1")),
    "bottle": ("count", Decimal("1")),
    "can": ("count", Decimal("1")),
}


def q2(val: Any) -> Decimal:
    return Decimal(str(val or 0)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def q4(val: Any) -> Decimal:
    return Decimal(str(val or 0)).quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)


def convert_recipe_qty_to_stock_unit(qty: Any, recipe_unit: str, stock_unit: str) -> Decimal:
    """Convert recipe ingredient unit (e.g. 150 g) accurately to inventory unit (e.g. 0.1500 kg)."""
    d_qty = q4(qty)
    ru = (recipe_unit or "").strip().lower()
    su = (stock_unit or "").strip().lower()
    if not ru or not su or ru == su:
        return d_qty
    r_info = UNIT_BASE_MAP.get(ru)
    s_info = UNIT_BASE_MAP.get(su)
    if r_info and s_info and r_info[0] == s_info[0] and s_info[1] > 0:
        return q4((d_qty * r_info[1]) / s_info[1])
    return d_qty


def validate_ticket_transition(current: str, target: str) -> str:
    cur = (current or "NEW").strip().upper()
    tgt = (target or "").strip().upper()
    if tgt not in TICKET_STATUSES:
        raise ValueError(f"Unsupported ticket status '{target}'")
    if cur == tgt:
        return tgt
    allowed = ALLOWED_TICKET_TRANSITIONS.get(cur, set())
    if tgt not in allowed:
        raise ValueError(f"Invalid ticket transition from {cur} to {tgt}")
    return tgt


def derive_ticket_status_from_items(item_statuses: list[str], current_ticket_status: str = "NEW") -> str:
    """Derive preparation ticket status strictly from all item statuses."""
    active = [s.upper() for s in item_statuses if s.upper() != "CANCELLED"]
    if not active:
        return "CANCELLED"
    if all(s == "SERVED" for s in active):
        return "SERVED"
    if all(s in {"READY", "SERVED"} for s in active):
        return "READY"
    if any(s in {"READY", "SERVED"} for s in active):
        return "PARTIALLY_READY"
    if any(s == "PREPARING" for s in active):
        return "PREPARING"
    if any(s == "ACKNOWLEDGED" for s in active):
        return "ACKNOWLEDGED"
    return current_ticket_status if current_ticket_status in {"ACKNOWLEDGED", "PREPARING"} else "NEW"


def derive_order_status_from_tickets(
    ticket_statuses: list[str],
    current_order_status: str = "SUBMITTED",
) -> str:
    """Compute parent customer order status from combined KOT + BOT + Station ticket progress."""
    if current_order_status in {"COMPLETED", "CANCELLED"}:
        return current_order_status
    active = [s.upper() for s in ticket_statuses if s.upper() != "CANCELLED"]
    if not active:
        return current_order_status
    if all(s == "SERVED" for s in active):
        return "SERVED"
    if all(s in {"READY", "SERVED"} for s in active):
        return "READY"
    if any(s in {"PARTIALLY_READY", "READY", "SERVED"} for s in active):
        return "PARTIALLY_READY"
    if any(s in {"ACKNOWLEDGED", "PREPARING"} for s in active):
        return "IN_PROGRESS"
    return "SUBMITTED"


def compute_payment_status(total_amount: Decimal, paid_amount: Decimal, refunded_amount: Decimal) -> str:
    tot = q2(total_amount)
    paid = q2(paid_amount)
    ref = q2(refunded_amount)
    net_paid = max(Decimal("0.00"), paid - ref)
    if ref > Decimal("0.00"):
        return "REFUNDED" if net_paid <= Decimal("0.00") else "PARTIALLY_REFUNDED"
    if tot > Decimal("0.00") and paid >= tot:
        return "PAID"
    if paid > Decimal("0.00"):
        return "PARTIALLY_PAID"
    return "UNPAID"


def resolve_station_for_menu_item(
    *,
    item_station_id: str | None,
    category_station_id: str | None,
    outlet_default_station_id: str | None,
    property_fallback_station_id: str | None,
    stations_by_id: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """
    Deterministic 4-level preparation station router:
      1. Explicit menu item station
      2. Category default station
      3. Outlet default station
      4. Property fallback station
    Raises ValueError if no active station exists (prevents silent ticket loss).
    """
    for cand in (
        item_station_id,
        category_station_id,
        outlet_default_station_id,
        property_fallback_station_id,
    ):
        if cand and str(cand) in stations_by_id:
            st = stations_by_id[str(cand)]
            if st.get("is_active", True):
                return st
    raise ValueError(
        "No active preparation station configured for menu item routing. Configure an item, category, outlet, or fallback station."
    )


def determine_ticket_kind(station: dict[str, Any]) -> str:
    st_type = str(station.get("station_type") or "kitchen").lower()
    prefix = str(station.get("ticket_prefix") or "").upper()
    if prefix == "BOT" or st_type in {"bar", "coffee"}:
        return "BOT"
    return "KOT"
