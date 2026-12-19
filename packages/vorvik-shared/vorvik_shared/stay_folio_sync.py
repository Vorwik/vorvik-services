"""Shared R3 Stay Lifecycle Calculation, Atomic Folio Posting & Audit Trail Helpers."""

from __future__ import annotations

import json
from datetime import date, datetime, timezone
from decimal import ROUND_HALF_UP, Decimal
from typing import Any
from uuid import uuid4
from zoneinfo import ZoneInfo

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

MONEY_Q = Decimal("0.01")


def to_money(value: Any) -> Decimal:
    return Decimal(str(value or 0)).quantize(MONEY_Q, rounding=ROUND_HALF_UP)


def compute_tax_breakdown(
    base_amount: Decimal,
    tax_rate_pct: Decimal | float | int,
    tax_mode: str = "exclusive",
) -> tuple[Decimal, Decimal, Decimal]:
    """Return (net_amount, tax_amount, gross_total) matching VORWIK inclusive/exclusive policy."""
    amt = to_money(base_amount)
    pct = Decimal(str(tax_rate_pct or 0))
    if amt == Decimal("0.00") or pct <= Decimal("0.00"):
        return amt, Decimal("0.00"), amt

    sign = Decimal("-1") if amt < Decimal("0.00") else Decimal("1")
    abs_amt = abs(amt)
    mode = (tax_mode or "exclusive").lower()
    if mode == "inclusive":
        divisor = Decimal("1") + (pct / Decimal("100"))
        net_abs = to_money(abs_amt / divisor)
        tax_abs = to_money(abs_amt - net_abs)
        gross_abs = abs_amt
    else:
        net_abs = abs_amt
        tax_abs = to_money(abs_amt * pct / Decimal("100"))
        gross_abs = to_money(net_abs + tax_abs)
    return sign * net_abs, sign * tax_abs, sign * gross_abs


def _parse_hhmm(val: str | None, fallback: str) -> tuple[int, int]:
    raw = (val or fallback).strip()
    try:
        parts = raw.split(":")
        h = max(0, min(23, int(parts[0])))
        m = max(0, min(59, int(parts[1]) if len(parts) > 1 else 0))
        return h, m
    except Exception:
        parts = fallback.split(":")
        return int(parts[0]), int(parts[1])


def local_hhmm_now(tz_name: str | None = None) -> str:
    try:
        tz = ZoneInfo((tz_name or "UTC").strip() or "UTC")
        return datetime.now(tz).strftime("%H:%M")
    except Exception:
        return datetime.now(timezone.utc).strftime("%H:%M")


def compute_early_checkin_quote(
    *,
    standard_checkin_time: str = "15:00",
    fee_type: str = "percent_nightly",
    fee_value: Decimal | float = 50,
    nightly_rate: Decimal | float = 0,
    check_in_date: date | None = None,
    today_date: date | None = None,
    arrival_hhmm: str | None = None,
    tax_rate_pct: Decimal | float = 0,
    tax_mode: str = "exclusive",
) -> dict[str, Any]:
    """Compute whether check-in qualifies as early and return pre-tax/tax/gross fee quote."""
    today = today_date or date.today()
    ci = check_in_date or today
    std_hhmm = (standard_checkin_time or "15:00")[:5]
    cur_hhmm = (arrival_hhmm or std_hhmm)[:5]

    is_early_date = ci > today
    is_early_time = (ci == today) and (_parse_hhmm(cur_hhmm, std_hhmm) < _parse_hhmm(std_hhmm, "15:00"))
    is_early = bool(is_early_date or is_early_time)

    ftype = (fee_type or "percent_nightly").lower()
    fval = Decimal(str(fee_value or 0))
    rate = Decimal(str(nightly_rate or 0))

    raw_fee = Decimal("0.00")
    if ftype == "percent_nightly" and rate > 0 and fval > 0:
        raw_fee = to_money(rate * fval / Decimal("100"))
    elif ftype == "flat" and fval > 0:
        raw_fee = to_money(fval)

    net, tax, gross = compute_tax_breakdown(raw_fee, tax_rate_pct, tax_mode)
    if is_early_date:
        reason = f"Arriving {((ci - today).days)} day(s) before booked check-in ({ci.isoformat()})"
    elif is_early_time:
        reason = f"Arriving at {cur_hhmm} before standard check-in ({std_hhmm})"
    else:
        reason = f"Within standard check-in window (from {std_hhmm})"

    return {
        "isEarly": is_early,
        "standardCheckInTime": std_hhmm,
        "evaluatedTime": cur_hhmm,
        "feeType": ftype,
        "feeValue": float(fval),
        "suggestedNetAmount": float(net),
        "suggestedTaxAmount": float(tax),
        "suggestedGrossAmount": float(gross),
        "reason": reason,
    }


def compute_late_checkout_quote(
    *,
    standard_checkout_time: str = "11:00",
    cutoff_time: str = "14:00",
    fee_type: str = "percent_nightly",
    fee_value: Decimal | float = 50,
    nightly_rate: Decimal | float = 0,
    check_out_date: date | None = None,
    today_date: date | None = None,
    departure_hhmm: str | None = None,
    tax_rate_pct: Decimal | float = 0,
    tax_mode: str = "exclusive",
) -> dict[str, Any]:
    """Tiered Mews/OPERA late checkout fee: On-Time -> Half-Day/Policy Fee -> Full Extra Night past cutoff."""
    today = today_date or date.today()
    co = check_out_date or today
    std_hhmm = (standard_checkout_time or "11:00")[:5]
    cut_hhmm = (cutoff_time or "14:00")[:5]
    cur_hhmm = (departure_hhmm or std_hhmm)[:5]

    cur_tuple = _parse_hhmm(cur_hhmm, std_hhmm)
    std_tuple = _parse_hhmm(std_hhmm, "11:00")
    cut_tuple = _parse_hhmm(cut_hhmm, "14:00")

    ftype = (fee_type or "percent_nightly").lower()
    fval = Decimal(str(fee_value or 0))
    rate = Decimal(str(nightly_rate or 0))

    tier = "on_time"
    raw_fee = Decimal("0.00")
    reason = f"Departure within standard check-out ({std_hhmm})"

    overstay_days = max(0, (today - co).days)
    if overstay_days > 0:
        tier = "full_night"
        raw_fee = to_money(rate * Decimal(overstay_days)) if rate > 0 else to_money(fval)
        reason = f"Checking out {overstay_days} day(s) after booked check-out ({co.isoformat()})"
    elif today == co and cur_tuple > std_tuple:
        if cur_tuple > cut_tuple and rate > 0:
            tier = "full_night"
            raw_fee = to_money(rate)
            reason = f"Departure at {cur_hhmm} exceeds cutoff ({cut_hhmm}) — 1 full night fee"
        else:
            tier = "half_day"
            if ftype == "percent_nightly" and rate > 0 and fval > 0:
                raw_fee = to_money(rate * fval / Decimal("100"))
            elif ftype == "flat" and fval > 0:
                raw_fee = to_money(fval)
            reason = f"Late departure at {cur_hhmm} after standard check-out ({std_hhmm})"
    elif departure_hhmm and cur_tuple > std_tuple:
        # Pre-evaluating a requested late checkout time prior to departure day
        if cur_tuple > cut_tuple and rate > 0:
            tier = "full_night"
            raw_fee = to_money(rate)
            reason = f"Requested check-out {cur_hhmm} exceeds cutoff ({cut_hhmm}) — 1 full night fee"
        else:
            tier = "half_day"
            if ftype == "percent_nightly" and rate > 0 and fval > 0:
                raw_fee = to_money(rate * fval / Decimal("100"))
            elif ftype == "flat" and fval > 0:
                raw_fee = to_money(fval)
            reason = f"Requested late check-out at {cur_hhmm} (after {std_hhmm})"

    net, tax, gross = compute_tax_breakdown(raw_fee, tax_rate_pct, tax_mode)
    return {
        "isLate": tier != "on_time",
        "tier": tier,
        "standardCheckOutTime": std_hhmm,
        "cutoffTime": cut_hhmm,
        "evaluatedTime": cur_hhmm,
        "feeType": ftype,
        "feeValue": float(fval),
        "suggestedNetAmount": float(net),
        "suggestedTaxAmount": float(tax),
        "suggestedGrossAmount": float(gross),
        "reason": reason,
    }


def compute_room_move_financials(
    *,
    old_nightly_rate: Decimal | float,
    target_room_rate: Decimal | float,
    check_in_date: date,
    check_out_date: date,
    today_date: date | None = None,
    strategy: str = "keep_original",
    custom_nightly_rate: Decimal | float | None = None,
    tax_rate_pct: Decimal | float = 0,
    tax_mode: str = "exclusive",
) -> dict[str, Any]:
    """Compute remaining-night room rate upgrade/downgrade folio delta cleanly."""
    today = today_date or date.today()
    effective_from = max(today, check_in_date)
    remaining_nights = max(1, (check_out_date - effective_from).days)

    old_rate = to_money(old_nightly_rate)
    tgt_rate = to_money(target_room_rate)
    strat = (strategy or "keep_original").lower()

    if strat == "use_target_rate":
        new_rate = tgt_rate
    elif strat == "custom_rate" and custom_nightly_rate is not None:
        new_rate = to_money(max(Decimal("0.00"), Decimal(str(custom_nightly_rate))))
    else:
        strat = "keep_original"
        new_rate = old_rate

    rate_diff = to_money(new_rate - old_rate)
    subtotal_delta = to_money(rate_diff * Decimal(remaining_nights))
    net_delta, tax_delta, gross_delta = compute_tax_breakdown(subtotal_delta, tax_rate_pct, tax_mode)

    return {
        "strategy": strat,
        "remainingNights": remaining_nights,
        "oldNightlyRate": float(old_rate),
        "targetRoomRate": float(tgt_rate),
        "newNightlyRate": float(new_rate),
        "netDelta": float(net_delta),
        "taxDelta": float(tax_delta),
        "grossDelta": float(gross_delta),
    }


def compute_extension_financials(
    *,
    old_nights: int,
    new_nights: int,
    effective_rate: Decimal | float,
    early_departure_fee: Decimal | float = 0,
    tax_rate_pct: Decimal | float = 0,
    tax_mode: str = "exclusive",
) -> dict[str, Any]:
    """Compute exact Stay Extension charge or Early Departure credit + optional penalty."""
    delta_nights = new_nights - old_nights
    rate = to_money(effective_rate)
    room_subtotal_delta = to_money(rate * Decimal(delta_nights))
    net_room, tax_room, gross_room = compute_tax_breakdown(room_subtotal_delta, tax_rate_pct, tax_mode)

    ed_fee_raw = to_money(max(Decimal("0.00"), Decimal(str(early_departure_fee or 0))))
    net_ed, tax_ed, gross_ed = compute_tax_breakdown(ed_fee_raw, tax_rate_pct, tax_mode)

    return {
        "deltaNights": delta_nights,
        "effectiveRate": float(rate),
        "roomNetDelta": float(net_room),
        "roomTaxDelta": float(tax_room),
        "roomGrossDelta": float(gross_room),
        "earlyDepartureNet": float(net_ed),
        "earlyDepartureTax": float(tax_ed),
        "earlyDepartureGross": float(gross_ed),
        "netTotalDelta": float(to_money(gross_room + gross_ed)),
    }


async def load_property_stay_policy(
    session: AsyncSession,
    org_id: str,
    prop_id: str,
) -> dict[str, Any]:
    row = (
        await session.execute(
            text(
                """
                SELECT id, name, slug, timezone, currency_code, tax_mode,
                       COALESCE(tax_rate_pct, 0) AS tax_rate_pct,
                       COALESCE(check_in_time, '15:00') AS check_in_time,
                       COALESCE(check_out_time, '11:00') AS check_out_time,
                       COALESCE(early_checkin_fee_type, 'percent_nightly') AS early_checkin_fee_type,
                       COALESCE(early_checkin_fee_value, 50) AS early_checkin_fee_value,
                       COALESCE(late_checkout_fee_type, 'percent_nightly') AS late_checkout_fee_type,
                       COALESCE(late_checkout_fee_value, 50) AS late_checkout_fee_value,
                       COALESCE(late_checkout_cutoff_time, '14:00') AS late_checkout_cutoff_time
                FROM prop.properties
                WHERE organization_id = :org AND id = :pid
                LIMIT 1
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().first()
    if not row:
        return {
            "currencyCode": "USD",
            "taxMode": "exclusive",
            "taxRatePct": 0.0,
            "timezone": "UTC",
            "checkInTime": "15:00",
            "checkOutTime": "11:00",
            "earlyCheckinFeeType": "percent_nightly",
            "earlyCheckinFeeValue": 50.0,
            "lateCheckoutFeeType": "percent_nightly",
            "lateCheckoutFeeValue": 50.0,
            "lateCheckoutCutoffTime": "14:00",
        }
    return {
        "currencyCode": row["currency_code"] or "USD",
        "taxMode": (row["tax_mode"] or "exclusive").lower(),
        "taxRatePct": float(row["tax_rate_pct"] or 0),
        "timezone": row["timezone"] or "UTC",
        "checkInTime": row["check_in_time"] or "15:00",
        "checkOutTime": row["check_out_time"] or "11:00",
        "earlyCheckinFeeType": row["early_checkin_fee_type"] or "percent_nightly",
        "earlyCheckinFeeValue": float(row["early_checkin_fee_value"] or 0),
        "lateCheckoutFeeType": row["late_checkout_fee_type"] or "percent_nightly",
        "lateCheckoutFeeValue": float(row["late_checkout_fee_value"] or 0),
        "lateCheckoutCutoffTime": row["late_checkout_cutoff_time"] or "14:00",
    }


async def _ensure_or_get_folio(
    session: AsyncSession,
    *,
    org_id: str,
    prop_id: str,
    reservation_code: str,
    guest_name: str,
    room_label: str,
    stay_dates: str,
    currency: str,
) -> dict[str, Any]:
    folio = (
        await session.execute(
            text(
                """
                SELECT id, code, currency, total_amount, balance_amount
                FROM bil.folios
                WHERE organization_id = :org AND reservation_id = :rcode
                FOR UPDATE
                """
            ),
            {"org": org_id, "rcode": reservation_code},
        )
    ).mappings().first()
    if folio:
        return dict(folio)

    fol_seq = (await session.execute(text("SELECT nextval('bil.folio_code_seq')"))).scalar() or 9001
    fid = str(uuid4())
    fcode = f"FOL-{fol_seq}"
    await session.execute(
        text(
            """
            INSERT INTO bil.folios (
                id, organization_id, property_id, code, reservation_id, guest_name,
                room_label, stay_dates, currency, total_amount, balance_amount, status
            )
            VALUES (
                :fid, :org, :pid, :fcode, :rcode, :gn,
                :rm, :dates, :cur, 0, 0, 'Open'
            )
            ON CONFLICT (code) DO NOTHING
            """
        ),
        {
            "fid": fid,
            "org": org_id,
            "pid": prop_id,
            "fcode": fcode,
            "rcode": reservation_code,
            "gn": guest_name,
            "rm": room_label,
            "dates": stay_dates,
            "cur": (currency or "USD")[:3],
        },
    )
    return {
        "id": fid,
        "code": fcode,
        "currency": (currency or "USD")[:3],
        "total_amount": Decimal("0.00"),
        "balance_amount": Decimal("0.00"),
    }


async def recalculate_and_sync_stay_folio(
    session: AsyncSession,
    *,
    org_id: str,
    folio_id: str,
    reservation_code: str,
    fallback_total: Decimal | None = None,
) -> dict[str, Any]:
    """Recompute exact folio total, paid credits, balance & sync res.reservations + ops.front_desk_items."""
    items = (
        await session.execute(
            text(
                """
                SELECT label, category, amount, is_credit, tax_amount, is_voided
                FROM bil.folio_items
                WHERE folio_id = :fid AND organization_id = :org
                """
            ),
            {"fid": folio_id, "org": org_id},
        )
    ).mappings().all()

    gross_charges = Decimal("0.00")
    charge_reductions = Decimal("0.00")
    total_payments = Decimal("0.00")

    for r in items:
        if r.get("is_voided"):
            continue
        amt = to_money(r["amount"])
        cat = str(r.get("category") or "").lower()
        lbl = str(r.get("label") or "").lower()
        is_payment = cat == "payment" or lbl.startswith("payment")
        if is_payment:
            total_payments += abs(amt)
        elif r.get("is_credit") or amt < Decimal("0.00"):
            charge_reductions += abs(amt)
        else:
            gross_charges += amt

    gross_charges = to_money(gross_charges)
    if gross_charges == Decimal("0.00") and fallback_total is not None and to_money(fallback_total) > Decimal("0.00"):
        gross_charges = to_money(fallback_total)

    net_charges = to_money(max(Decimal("0.00"), gross_charges - charge_reductions))
    total_payments = to_money(total_payments)
    balance = to_money(max(Decimal("0.00"), net_charges - total_payments))
    is_fully_paid = balance == Decimal("0.00") and (net_charges > Decimal("0.00") or total_payments > Decimal("0.00"))
    folio_status = "Settled" if is_fully_paid else ("Partial" if total_payments > Decimal("0.00") else "Open")
    pay_status = "Paid" if is_fully_paid else ("Deposit" if total_payments > Decimal("0.00") else "Pending")

    await session.execute(
        text(
            """
            UPDATE bil.folios
            SET total_amount = :tot, balance_amount = :bal, status = :st
            WHERE id = :fid AND organization_id = :org
            """
        ),
        {"tot": net_charges, "bal": balance, "st": folio_status, "fid": folio_id, "org": org_id},
    )
    await session.execute(
        text(
            """
            UPDATE ops.front_desk_items
            SET balance = :bal
            WHERE organization_id = :org AND code = :rcode
            """
        ),
        {"bal": balance, "org": org_id, "rcode": reservation_code},
    )
    await session.execute(
        text(
            """
            UPDATE res.reservations
            SET total_amount = :tot, paid_amount = :paid, payment_status = :pst
            WHERE organization_id = :org AND code = :rcode
            """
        ),
        {
            "tot": net_charges,
            "paid": total_payments,
            "pst": pay_status,
            "org": org_id,
            "rcode": reservation_code,
        },
    )
    return {
        "total": float(net_charges),
        "paid": float(total_payments),
        "balance": float(balance),
        "folioStatus": folio_status,
        "paymentStatus": pay_status,
    }


async def post_stay_folio_adjustment(
    session: AsyncSession,
    *,
    org_id: str,
    prop_id: str,
    reservation_code: str,
    guest_name: str,
    room_label: str,
    stay_dates: str,
    currency: str,
    label: str,
    category: str,
    gross_amount: Decimal | float,
    tax_amount: Decimal | float = 0,
    posted_by: str = "system",
    window_no: int = 1,
) -> dict[str, Any]:
    """Post a positive charge OR negative adjustment credit into the reservation's folio & sync all totals."""
    folio = await _ensure_or_get_folio(
        session,
        org_id=org_id,
        prop_id=prop_id,
        reservation_code=reservation_code,
        guest_name=guest_name,
        room_label=room_label,
        stay_dates=stay_dates,
        currency=currency,
    )
    amt = to_money(gross_amount)
    tax = to_money(tax_amount)
    is_credit = amt < Decimal("0.00")
    item_id = str(uuid4())

    await session.execute(
        text(
            """
            INSERT INTO bil.folio_items (
                id, organization_id, folio_id, label, amount, currency,
                is_credit, window_no, category, charge_date, tax_amount, posted_by
            )
            VALUES (
                :id, :org, :fid, :lbl, :amt, :cur,
                :cred, :win, :cat, CURRENT_DATE, :tax, :by
            )
            """
        ),
        {
            "id": item_id,
            "org": org_id,
            "fid": str(folio["id"]),
            "lbl": label[:240],
            "amt": amt,
            "cur": (folio.get("currency") or currency or "USD")[:3],
            "cred": is_credit,
            "win": window_no,
            "cat": category[:32],
            "tax": abs(tax),
            "by": posted_by[:160],
        },
    )

    totals = await recalculate_and_sync_stay_folio(
        session,
        org_id=org_id,
        folio_id=str(folio["id"]),
        reservation_code=reservation_code,
    )
    return {"itemId": item_id, "folioCode": folio["code"], "postedAmount": float(amt), **totals}


async def record_stay_payment_atomic(
    session: AsyncSession,
    *,
    org_id: str,
    prop_id: str,
    reservation_code: str,
    guest_name: str,
    room_label: str,
    stay_dates: str,
    currency: str,
    amount: Decimal | float,
    method: str = "Card",
    reference_no: str = "",
    received_by: str = "frontdesk",
) -> dict[str, Any]:
    """Capture an instant front-desk/checkout payment inside the active transaction."""
    paid_amt = to_money(amount)
    if paid_amt <= Decimal("0.00"):
        return {"appliedAmount": 0.0}

    folio = await _ensure_or_get_folio(
        session,
        org_id=org_id,
        prop_id=prop_id,
        reservation_code=reservation_code,
        guest_name=guest_name,
        room_label=room_label,
        stay_dates=stay_dates,
        currency=currency,
    )
    pay_id = str(uuid4())
    curr = (folio.get("currency") or currency or "USD")[:3]
    ref = (reference_no or "").strip()
    lbl = f"Payment — {method}" + (f" ({ref})" if ref else "")

    await session.execute(
        text(
            """
            INSERT INTO bil.payments (
                id, organization_id, folio_id, amount, currency, method,
                idempotency_key, window_no, reference_no, shift_id, received_by
            )
            VALUES (
                :id, :org, :fid, :amt, :cur, :method,
                NULL, 1, :ref, NULL, :by
            )
            """
        ),
        {
            "id": pay_id,
            "org": org_id,
            "fid": str(folio["id"]),
            "amt": paid_amt,
            "cur": curr,
            "method": method,
            "ref": ref,
            "by": received_by,
        },
    )
    await session.execute(
        text(
            """
            INSERT INTO bil.folio_items (
                id, organization_id, folio_id, label, amount, currency,
                is_credit, window_no, category, charge_date, tax_amount, posted_by
            )
            VALUES (
                :id, :org, :fid, :lbl, :amt, :cur,
                TRUE, 1, 'payment', CURRENT_DATE, 0, :by
            )
            """
        ),
        {
            "id": str(uuid4()),
            "org": org_id,
            "fid": str(folio["id"]),
            "lbl": lbl[:240],
            "amt": -paid_amt,
            "cur": curr,
            "by": received_by,
        },
    )

    totals = await recalculate_and_sync_stay_folio(
        session,
        org_id=org_id,
        folio_id=str(folio["id"]),
        reservation_code=reservation_code,
    )
    return {"paymentId": pay_id, "appliedAmount": float(paid_amt), "method": method, **totals}


async def record_stay_event(
    session: AsyncSession,
    *,
    org_id: str,
    prop_id: str,
    reservation_code: str,
    event_type: str,
    room_number: str = "",
    previous_room: str = "",
    previous_co_date: date | None = None,
    new_co_date: date | None = None,
    fee_amount: float = 0.0,
    rate_delta: float = 0.0,
    actor_id: str | None = None,
    actor_email: str = "",
    actor_name: str = "",
    actor_role: str = "",
    notes: str = "",
    metadata: dict[str, Any] | None = None,
) -> None:
    await session.execute(
        text(
            """
            INSERT INTO ops.stay_events (
                id, organization_id, property_id, reservation_code, event_type,
                room_number, previous_room, previous_co_date, new_co_date,
                fee_amount, rate_delta, actor_id, actor_email, actor_name, actor_role,
                notes, metadata
            )
            VALUES (
                :id, :org, :pid, :rcode, :evt,
                :rm, :prm, :pco, :nco,
                :fee, :rdelta, :aid, :aemail, :aname, :arole,
                :notes, CAST(:meta AS jsonb)
            )
            """
        ),
        {
            "id": str(uuid4()),
            "org": org_id,
            "pid": prop_id,
            "rcode": reservation_code,
            "evt": event_type[:48],
            "rm": room_number[:32],
            "prm": previous_room[:32],
            "pco": previous_co_date,
            "nco": new_co_date,
            "fee": to_money(fee_amount),
            "rdelta": to_money(rate_delta),
            "aid": actor_id,
            "aemail": actor_email[:160],
            "aname": (actor_name or actor_email)[:160],
            "arole": actor_role[:64],
            "notes": notes[:1000],
            "meta": json.dumps(metadata or {}),
        },
    )
