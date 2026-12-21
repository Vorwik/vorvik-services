from __future__ import annotations

import asyncio
import hashlib
import hmac
import importlib.util
import json
import logging
import os
import sys
from contextlib import asynccontextmanager
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from uuid import UUID, uuid4

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response, status
from pydantic import BaseModel, EmailStr, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.database import AsyncSessionLocal, get_db_session, set_tenant_rls_context
from vorvik_shared.domain import to_money, write_outbox_event
from vorvik_shared.email import send_folio_invoice_email
from vorvik_shared.entitlements import require_feature
from vorvik_shared.events import claim_event_once, run_event_consumer, trigger_outbox_relay
from vorvik_shared.observability import setup_observability
from vorvik_shared.pdf import render_folio_invoice_pdf
from vorvik_shared.phase3_schema import ensure_phase3_schema
from vorvik_shared.phase7_schema import ensure_phase7_schema
from vorvik_shared.phase24_b5_schema import ensure_phase24_b5_schema
from vorvik_shared.phase26_b7_schema import ensure_phase26_b7_schema
from vorvik_shared.phase30_billing_invoicing_schema import ensure_phase30_billing_schema
from vorvik_shared.security import TenantContext, require_auth, require_permission
from vorvik_shared.storage import download_bytes, generate_presigned_url, upload_bytes

logger = logging.getLogger("vorvik.billing")

DEFAULT_ORG_ID = "11111111-1111-1111-1111-111111111111"
ALDER_PROP_ID = "22222222-2222-2222-2222-222222222221"


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    return forwarded or (request.client.host if request.client else "unknown")


async def init_billing_schema() -> None:
    async with AsyncSessionLocal() as session:
        for ddl in [
            """
            CREATE TABLE IF NOT EXISTS bil.folios (
                id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                organization_id UUID NOT NULL,
                property_id     UUID NOT NULL,
                code            VARCHAR(32) NOT NULL UNIQUE,
                reservation_id  VARCHAR(32) NOT NULL,
                guest_name      VARCHAR(160) NOT NULL,
                room_label      VARCHAR(64) NOT NULL,
                stay_dates      VARCHAR(64) NOT NULL,
                currency        CHAR(3) NOT NULL DEFAULT 'USD',
                total_amount    NUMERIC(12, 2) NOT NULL,
                balance_amount  NUMERIC(12, 2) NOT NULL,
                status          VARCHAR(32) NOT NULL,
                created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS bil.folio_items (
                id               UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                organization_id  UUID NOT NULL,
                folio_id         UUID NOT NULL REFERENCES bil.folios(id),
                label            VARCHAR(255) NOT NULL,
                amount           NUMERIC(12, 2) NOT NULL,
                currency         CHAR(3) NOT NULL DEFAULT 'USD',
                is_credit        BOOLEAN NOT NULL DEFAULT FALSE,
                created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS bil.payments (
                id               UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                organization_id  UUID NOT NULL,
                folio_id         UUID NOT NULL REFERENCES bil.folios(id),
                amount           NUMERIC(12, 2) NOT NULL,
                currency         CHAR(3) NOT NULL DEFAULT 'USD',
                method           VARCHAR(64) NOT NULL,
                status           VARCHAR(32) NOT NULL DEFAULT 'Captured',
                idempotency_key  VARCHAR(255),
                provider_ref     VARCHAR(128),
                created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS bil.folio_documents (
                id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                organization_id UUID NOT NULL,
                folio_id        UUID NOT NULL REFERENCES bil.folios(id) ON DELETE CASCADE,
                folio_code      VARCHAR(32) NOT NULL,
                s3_bucket       VARCHAR(128) NOT NULL,
                s3_key          VARCHAR(512) NOT NULL,
                content_type    VARCHAR(128) NOT NULL DEFAULT 'application/pdf',
                size_bytes      INT NOT NULL,
                sha256          VARCHAR(64) NOT NULL,
                created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """,
        ]:
            await session.execute(text(ddl))
        await ensure_phase3_schema(session)
        await ensure_phase30_billing_schema(session)
        await session.commit()


async def _handle_billing_event(event: dict) -> None:
    if event.get("event_type") != "reservation.created":
        return
    payload = event.get("payload") or {}
    res_code = str(payload.get("code") or "")
    if not res_code:
        return
    org_id = str(event.get("organization_id") or DEFAULT_ORG_ID)
    prop_id = str(event.get("property_id") or ALDER_PROP_ID)
    async with AsyncSessionLocal() as session:
        event_id = str(event.get("event_id") or "")
        if event_id and not await claim_event_once(session, event_id, "vorvik-billing-consumer"):
            return
        existing = (
            await session.execute(
                text("SELECT id FROM bil.folios WHERE organization_id = :org AND reservation_id = :res"),
                {"org": org_id, "res": res_code},
            )
        ).first()
        if existing:
            return
        fid = str(uuid4())
        total_amount = to_money(payload.get("total_amount") or "0.00")
        await session.execute(
            text(
                """
                INSERT INTO bil.folios (
                    id, organization_id, property_id, code, reservation_id,
                    guest_name, room_label, stay_dates, total_amount, balance_amount, status
                )
                VALUES (:id, :org, :prop, :code, :res, :gn, :rl, :sd, :tot, :bal, 'Open')
                ON CONFLICT (code) DO NOTHING
                """
            ),
            {
                "id": fid,
                "org": org_id,
                "prop": prop_id,
                "code": f"FOL-{res_code.replace('VRV-', '')}",
                "res": res_code,
                "gn": str(payload.get("guest_name") or "Hotel Guest"),
                "rl": str(payload.get("room_number") or "TBD"),
                "sd": str(payload.get("dates_full") or ""),
                "tot": total_amount,
                "bal": total_amount,
            },
        )
        await session.commit()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    try:
        await init_billing_schema()
    except Exception:
        pass
    stop_event = asyncio.Event()
    consumer_task = asyncio.create_task(
        run_event_consumer(
            group_id="vorvik-billing-consumer",
            handler=_handle_billing_event,
            stop_event=stop_event,
        )
    )
    try:
        yield
    finally:
        stop_event.set()
        consumer_task.cancel()
        try:
            await consumer_task
        except asyncio.CancelledError:
            pass


app = FastAPI(title="VORWIK Commercial Billing, Split Folios & Tax Invoice Service", version="2.1.0", lifespan=lifespan)
setup_observability(app, "billing-service")

_kit_spec = importlib.util.spec_from_file_location(
    "vorvik_billing_kitchen", Path(__file__).resolve().parent / "kitchen.py"
)
assert _kit_spec is not None and _kit_spec.loader is not None
_kit_mod = importlib.util.module_from_spec(_kit_spec)
sys.modules["vorvik_billing_kitchen"] = _kit_mod
_kit_spec.loader.exec_module(_kit_mod)
app.include_router(_kit_mod.router)

_fc_spec = importlib.util.spec_from_file_location(
    "vorvik_billing_folio_corrections", Path(__file__).resolve().parent / "folio_corrections.py"
)
assert _fc_spec is not None and _fc_spec.loader is not None
_fc_mod = importlib.util.module_from_spec(_fc_spec)
sys.modules["vorvik_billing_folio_corrections"] = _fc_mod
_fc_spec.loader.exec_module(_fc_mod)
app.include_router(_fc_mod.router)

_pos_spec = importlib.util.spec_from_file_location(
    "vorvik_billing_pos", Path(__file__).resolve().parent / "pos.py"
)
assert _pos_spec is not None and _pos_spec.loader is not None
_pos_mod = importlib.util.module_from_spec(_pos_spec)
sys.modules["vorvik_billing_pos"] = _pos_mod
_pos_spec.loader.exec_module(_pos_mod)
app.include_router(_pos_mod.router)

_fnb_dir = str(Path(__file__).resolve().parent)
if _fnb_dir not in sys.path:
    sys.path.insert(0, _fnb_dir)

_fnb_f_spec = importlib.util.spec_from_file_location(
    "fnb_foundation", Path(__file__).resolve().parent / "fnb_foundation.py"
)
assert _fnb_f_spec is not None and _fnb_f_spec.loader is not None
_fnb_f_mod = importlib.util.module_from_spec(_fnb_f_spec)
sys.modules["fnb_foundation"] = _fnb_f_mod
sys.modules["vorvik_billing_fnb_foundation"] = _fnb_f_mod
_fnb_f_spec.loader.exec_module(_fnb_f_mod)
app.include_router(_fnb_f_mod.router)

_fnb_o_spec = importlib.util.spec_from_file_location(
    "vorvik_billing_fnb_orders", Path(__file__).resolve().parent / "fnb_orders_engine.py"
)
assert _fnb_o_spec is not None and _fnb_o_spec.loader is not None
_fnb_o_mod = importlib.util.module_from_spec(_fnb_o_spec)
sys.modules["vorvik_billing_fnb_orders"] = _fnb_o_mod
_fnb_o_spec.loader.exec_module(_fnb_o_mod)
app.include_router(_fnb_o_mod.router)

_fnb_b_spec = importlib.util.spec_from_file_location(
    "vorvik_billing_fnb_billing", Path(__file__).resolve().parent / "fnb_billing_inventory_reports.py"
)
assert _fnb_b_spec is not None and _fnb_b_spec.loader is not None
_fnb_b_mod = importlib.util.module_from_spec(_fnb_b_spec)
sys.modules["vorvik_billing_fnb_billing"] = _fnb_b_mod
_fnb_b_spec.loader.exec_module(_fnb_b_mod)
app.include_router(_fnb_b_mod.router)

_fin_exp_spec = importlib.util.spec_from_file_location(
    "finance_expenses_budgets", Path(__file__).resolve().parent / "finance_expenses_budgets.py"
)
assert _fin_exp_spec is not None and _fin_exp_spec.loader is not None
_fin_exp_mod = importlib.util.module_from_spec(_fin_exp_spec)
sys.modules["finance_expenses_budgets"] = _fin_exp_mod
_fin_exp_spec.loader.exec_module(_fin_exp_mod)
app.include_router(_fin_exp_mod.router)

_fin_proc_spec = importlib.util.spec_from_file_location(
    "finance_cash_procurement_reports", Path(__file__).resolve().parent / "finance_cash_procurement_reports.py"
)
assert _fin_proc_spec is not None and _fin_proc_spec.loader is not None
_fin_proc_mod = importlib.util.module_from_spec(_fin_proc_spec)
sys.modules["finance_cash_procurement_reports"] = _fin_proc_mod
_fin_proc_spec.loader.exec_module(_fin_proc_mod)
app.include_router(_fin_proc_mod.router)

for _bil_mod_name in (
    "billing_foundation",
    "billing_taxes_discounts",
    "billing_folios_bills_splits",
    "billing_documents_refunds",
    "billing_corporate_audit",
):
    _b_spec = importlib.util.spec_from_file_location(
        _bil_mod_name, Path(__file__).resolve().parent / f"{_bil_mod_name}.py"
    )
    assert _b_spec is not None and _b_spec.loader is not None
    _b_mod = importlib.util.module_from_spec(_b_spec)
    sys.modules[_bil_mod_name] = _b_mod
    _b_spec.loader.exec_module(_b_mod)
    if hasattr(_b_mod, "router"):
        app.include_router(_b_mod.router)

_bil_schema_ready = False


@app.middleware("http")
async def _ensure_bil_schema_once(request: Request, call_next):
    global _bil_schema_ready
    if not _bil_schema_ready and request.url.path != "/health":
        try:
            await init_billing_schema()
            _bil_schema_ready = True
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
                    SELECT id, slug, name, legal_name, tax_id, address, currency_code,
                           tax_mode, tax_rate_pct, service_charge_pct
                    FROM prop.properties
                    WHERE organization_id = :org AND (CAST(id AS text) = :cand OR slug = :cand)
                    """
                ),
                {"org": ctx.organization_id, "cand": candidate},
            )
        ).mappings().first()
        if not row:
            raise HTTPException(status_code=404, detail="Property not found")
        ctx.assert_tenant_scope(ctx.organization_id, str(row["id"]))
        return dict(row)

    row = (
        await session.execute(
            text(
                """
                SELECT id, slug, name, legal_name, tax_id, address, currency_code,
                       tax_mode, tax_rate_pct, service_charge_pct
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
        raise HTTPException(status_code=404, detail="No properties configured")
    ctx.assert_tenant_scope(ctx.organization_id, str(row["id"]))
    return dict(row)


async def _recalculate_folio_totals(session: AsyncSession, org_id: str, folio_id: str, reservation_id: str) -> dict:
    """Recompute exact Decimal folio total & balance from non-voided append-only items and sync Front Desk."""
    rows = (
        await session.execute(
            text(
                """
                SELECT amount, is_credit, window_no, is_voided
                FROM bil.folio_items
                WHERE folio_id = :fid AND organization_id = :org
                """
            ),
            {"fid": folio_id, "org": org_id},
        )
    ).mappings().all()

    total_charges = Decimal("0.00")
    total_credits = Decimal("0.00")
    w1_charges = Decimal("0.00")
    w1_credits = Decimal("0.00")
    w2_charges = Decimal("0.00")
    w2_credits = Decimal("0.00")

    for r in rows:
        if r["is_voided"]:
            continue
        amt = to_money(r["amount"])
        win = int(r["window_no"] or 1)
        if r["is_credit"] or amt < Decimal("0.00"):
            credit_abs = abs(amt)
            total_credits += credit_abs
            if win == 2:
                w2_credits += credit_abs
            else:
                w1_credits += credit_abs
        else:
            total_charges += amt
            if win == 2:
                w2_charges += amt
            else:
                w1_charges += amt

    total_charges = to_money(total_charges)
    if total_charges == Decimal("0.00"):
        hdr_row = (
            await session.execute(
                text("SELECT total_amount FROM bil.folios WHERE id = :fid"),
                {"fid": folio_id},
            )
        ).first()
        if hdr_row and hdr_row[0]:
            total_charges = to_money(hdr_row[0])
    balance = to_money(max(Decimal("0.00"), total_charges - total_credits))
    w1_bal = to_money(max(Decimal("0.00"), w1_charges - w1_credits))
    w2_bal = to_money(max(Decimal("0.00"), w2_charges - w2_credits))

    is_fully_paid = balance == Decimal("0.00") and (total_charges > Decimal("0.00") or total_credits > Decimal("0.00"))
    if is_fully_paid:
        new_status = "Settled"
    elif total_credits > Decimal("0.00"):
        new_status = "Partial"
    else:
        new_status = "Open"

    await session.execute(
        text(
            """
            UPDATE bil.folios
            SET total_amount = :tot, balance_amount = :bal, status = :st
            WHERE id = :fid
            """
        ),
        {"tot": total_charges, "bal": balance, "st": new_status, "fid": folio_id},
    )

    # Keep Front Desk & Reservation payment status in sync
    try:
        async with session.begin_nested():
            await session.execute(
                text(
                    "UPDATE ops.front_desk_items SET balance = :bal "
                    "WHERE organization_id = :org AND code = :rcode"
                ),
                {"bal": balance, "org": org_id, "rcode": reservation_id},
            )
            pay_st = "Paid" if is_fully_paid else ("Deposit" if total_credits > Decimal("0.00") else "Pending")
            await session.execute(
                text(
                    "UPDATE res.reservations SET paid_amount = :paid, payment_status = :pst "
                    "WHERE organization_id = :org AND code = :rcode"
                ),
                {"paid": to_money(total_credits), "pst": pay_st, "org": org_id, "rcode": reservation_id},
            )
    except Exception:
        pass

    return {
        "total": float(total_charges),
        "balance": float(balance),
        "status": new_status,
        "window1Total": float(to_money(w1_charges)),
        "window1Balance": float(w1_bal),
        "window2Total": float(to_money(w2_charges)),
        "window2Balance": float(w2_bal),
    }


class PostChargeRequest(BaseModel):
    category: str = Field(default="fnb")  # room | fnb | minibar | spa | laundry | transport | fee | discount
    description: str = Field(min_length=2, max_length=200)
    quantity: int = Field(default=1, ge=1, le=500)
    unitPrice: Decimal = Field(gt=0)
    windowNo: int = Field(default=1, ge=1, le=2)
    applyTax: bool = True
    chargeDate: date | None = None


class VoidChargeRequest(BaseModel):
    reason: str = Field(min_length=3, max_length=300)


class TransferChargeRequest(BaseModel):
    windowNo: int = Field(ge=1, le=2)
    reason: str = Field(default="", max_length=300)
    confirmed: bool = False


_CONTROLLED_TRANSFER_ROLES = {
    "Owner",
    "Administrator",
    "General Manager",
    "Manager",
    "Finance Manager",
    "Accountant",
    "Superadmin",
}


async def _get_folio_transfer_policy(
    session: AsyncSession,
    org_id: str,
    folio_id: str,
    folio_status: str,
) -> tuple[str, bool, bool]:
    """Return (policy, has_tax_invoice, has_finalized_bill) -> policy in ('allowed', 'controlled', 'restricted')."""
    has_tax_invoice = False
    has_finalized_bill = False
    try:
        async with session.begin_nested():
            inv = (
                await session.execute(
                    text(
                        """
                        SELECT 1 FROM bil.fiscal_documents
                        WHERE organization_id = :org AND folio_id = :fid
                          AND doc_type IN ('invoice', 'corporate_invoice')
                          AND UPPER(COALESCE(status, '')) NOT IN ('DRAFT', 'VOID', 'CANCELLED')
                        LIMIT 1
                        """
                    ),
                    {"org": org_id, "fid": folio_id},
                )
            ).first()
            has_tax_invoice = inv is not None
            fb = (
                await session.execute(
                    text(
                        """
                        SELECT 1 FROM bil.bills
                        WHERE organization_id = :org AND folio_id = :fid
                          AND (finalized_at IS NOT NULL OR UPPER(COALESCE(status, '')) IN ('FINALIZED', 'CLOSED'))
                        LIMIT 1
                        """
                    ),
                    {"org": org_id, "fid": folio_id},
                )
            ).first()
            has_finalized_bill = fb is not None
    except Exception:
        pass

    st_low = str(folio_status or "").strip().lower()
    if has_tax_invoice or has_finalized_bill or st_low == "closed":
        return "restricted", has_tax_invoice, has_finalized_bill
    if st_low == "settled":
        return "controlled", False, False
    return "allowed", False, False


class RecordPaymentRequest(BaseModel):
    amount: Decimal = Field(gt=0)
    method: str = "Cash"  # Cash | Card POS Terminal | Bank Transfer | City Ledger
    referenceNo: str = ""
    windowNo: int = Field(default=1, ge=1, le=2)


class RefundRequest(BaseModel):
    amount: Decimal = Field(gt=0)
    reason: str = Field(min_length=3, max_length=255)
    windowNo: int = Field(default=1, ge=1, le=2)


@app.get("/health")
async def health():
    return {"service": "billing-service", "status": "ok"}


@app.get("/api/v1/folios")
async def list_folios(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    await ensure_phase24_b5_schema(session)
    prop = await _resolve_property(session, ctx, property_id)
    prop_id = str(prop["id"])
    curr = prop["currency_code"] or "USD"

    folios = (
        await session.execute(
            text(
                """
                SELECT id, code, reservation_id, guest_name, room_label, stay_dates,
                       currency, total_amount, balance_amount, status,
                       COALESCE(group_code, '') AS group_code,
                       COALESCE(is_master_folio, FALSE) AS is_master_folio
                FROM bil.folios
                WHERE organization_id = :org_id AND property_id = :pid
                ORDER BY created_at DESC, code DESC
                """
            ),
            {"org_id": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()

    result = []
    for f in folios:
        items = (
            await session.execute(
                text(
                    """
                    SELECT id, label, amount, is_credit, window_no, category,
                           charge_date, tax_amount, is_voided, void_reason, posted_by
                    FROM bil.folio_items
                    WHERE folio_id = :fid AND organization_id = :org_id
                    ORDER BY created_at ASC
                    """
                ),
                {"fid": str(f["id"]), "org_id": ctx.organization_id},
            )
        ).mappings().all()

        w1_ch = Decimal("0.00")
        w1_cr = Decimal("0.00")
        w2_ch = Decimal("0.00")
        w2_cr = Decimal("0.00")
        charges_out = []
        for it in items:
            amt = to_money(it["amount"])
            win = int(it["window_no"] or 1)
            voided = bool(it["is_voided"])
            if not voided:
                if it["is_credit"] or amt < 0:
                    if win == 2:
                        w2_cr += abs(amt)
                    else:
                        w1_cr += abs(amt)
                else:
                    if win == 2:
                        w2_ch += amt
                    else:
                        w1_ch += amt
            charges_out.append(
                {
                    "id": str(it["id"]),
                    "label": it["label"],
                    "amount": float(amt),
                    "isCredit": bool(it["is_credit"]),
                    "windowNo": win,
                    "category": it["category"] or "room",
                    "chargeDate": it["charge_date"].isoformat() if it["charge_date"] else date.today().isoformat(),
                    "taxAmount": float(it["tax_amount"] or 0),
                    "isVoided": voided,
                    "voidReason": it["void_reason"] or "",
                    "postedBy": it["posted_by"] or "",
                }
            )

        policy, has_tax_inv, has_fin_bill = await _get_folio_transfer_policy(
            session, ctx.organization_id, str(f["id"]), str(f["status"] or "")
        )
        result.append(
            {
                "id": f["code"],
                "reservationId": f["reservation_id"],
                "guestName": f["guest_name"],
                "roomLabel": f["room_label"],
                "stayDates": f["stay_dates"],
                "currencyCode": curr,
                "total": float(f["total_amount"]),
                "balance": float(f["balance_amount"]),
                "status": f["status"],
                "windowTransferPolicy": policy,
                "hasTaxInvoice": has_tax_inv,
                "isFinalized": has_fin_bill or has_tax_inv,
                "window1Total": float(to_money(w1_ch)),
                "window1Balance": float(to_money(max(Decimal("0.00"), w1_ch - w1_cr))),
                "window2Total": float(to_money(w2_ch)),
                "window2Balance": float(to_money(max(Decimal("0.00"), w2_ch - w2_cr))),
                "groupCode": f.get("group_code") or "",
                "isMasterFolio": bool(f.get("is_master_folio", False)),
                "charges": charges_out,
            }
        )
    return result


@app.post("/api/v1/folios/{code}/charges", status_code=status.HTTP_201_CREATED)
async def post_folio_charge(
    code: str,
    body: PostChargeRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Post an itemized incidental charge (F&B, Minibar, Spa, Laundry, Discount, etc.) to Window 1 or Window 2."""
    await set_tenant_rls_context(session, ctx.organization_id)
    if body.windowNo == 2:
        await require_feature(session, ctx.organization_id, "split_folios")
    folio = (
        await session.execute(
            text(
                """
                SELECT f.id, f.property_id, f.reservation_id, p.currency_code, p.tax_rate_pct, p.tax_mode
                FROM bil.folios f
                JOIN prop.properties p ON p.id = f.property_id
                WHERE f.organization_id = :org AND f.code = :code
                FOR UPDATE OF f
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not folio:
        raise HTTPException(status_code=404, detail="Folio not found")

    is_discount = body.category.lower() == "discount"
    net_amt = to_money(Decimal(body.quantity) * body.unitPrice)
    tax_pct = Decimal(str(folio["tax_rate_pct"] or 0))
    tax_amt = Decimal("0.00")
    posted_amt = net_amt

    if is_discount:
        posted_amt = -net_amt
    elif body.applyTax and tax_pct > 0:
        if (folio["tax_mode"] or "exclusive") == "inclusive":
            divisor = Decimal("1") + tax_pct / Decimal("100")
            net_base = to_money(net_amt / divisor)
            tax_amt = to_money(net_amt - net_base)
            posted_amt = net_amt
        else:
            tax_amt = to_money(net_amt * tax_pct / Decimal("100"))
            posted_amt = to_money(net_amt + tax_amt)

    item_id = str(uuid4())
    label = (
        f"{body.description.strip()} (x{body.quantity})" if body.quantity > 1 else body.description.strip()
    )
    if tax_amt > 0 and not is_discount:
        label = f"{label} [incl. tax {tax_amt:.2f}]"

    await session.execute(
        text(
            """
            INSERT INTO bil.folio_items (
                id, organization_id, folio_id, label, amount, currency,
                is_credit, window_no, category, charge_date, tax_amount, posted_by
            )
            VALUES (
                :id, :org, :fid, :lbl, :amt, :cur,
                :cred, :win, :cat, :cdate, :tax, :by
            )
            """
        ),
        {
            "id": item_id,
            "org": ctx.organization_id,
            "fid": str(folio["id"]),
            "lbl": label,
            "amt": posted_amt,
            "cur": (folio["currency_code"] or "USD")[:3],
            "cred": is_discount,
            "win": body.windowNo,
            "cat": body.category.lower(),
            "cdate": body.chargeDate or date.today(),
            "tax": tax_amt,
            "by": ctx.email,
        },
    )

    totals = await _recalculate_folio_totals(session, ctx.organization_id, str(folio["id"]), folio["reservation_id"])
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(folio["property_id"]),
        action="folio.charge_posted",
        entity_ref=code,
        metadata={"itemId": item_id, "category": body.category, "amount": float(posted_amt), "windowNo": body.windowNo},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"itemId": item_id, "folioId": code, "amount": float(posted_amt), "taxAmount": float(tax_amt), **totals}


@app.post("/api/v1/folios/{code}/charges/{item_id}/void")
async def void_folio_charge(
    code: str,
    item_id: str,
    body: VoidChargeRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Append-only void: marks line item voided with mandatory audit reason and recalculates balance."""
    await set_tenant_rls_context(session, ctx.organization_id)
    folio = (
        await session.execute(
            text(
                "SELECT id, property_id, reservation_id FROM bil.folios "
                "WHERE organization_id = :org AND code = :code FOR UPDATE"
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not folio:
        raise HTTPException(status_code=404, detail="Folio not found")

    item = (
        await session.execute(
            text(
                """
                UPDATE bil.folio_items
                SET is_voided = TRUE, void_reason = :reason
                WHERE id = :iid AND folio_id = :fid AND organization_id = :org AND is_voided = FALSE
                RETURNING label, amount
                """
            ),
            {"reason": body.reason.strip(), "iid": item_id, "fid": str(folio["id"]), "org": ctx.organization_id},
        )
    ).mappings().first()
    if not item:
        raise HTTPException(status_code=404, detail="Active charge item not found")

    prev_balance = float(folio["balance_amount"]) if "balance_amount" in folio else None
    totals = await _recalculate_folio_totals(session, ctx.organization_id, str(folio["id"]), folio["reservation_id"])
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(folio["property_id"]),
        action="folio.charge_voided",
        entity_ref=code,
        old_values={"itemStatus": "active", "itemAmount": float(item["amount"]), "folioBalance": prev_balance},
        new_values={"itemStatus": "voided", "itemAmount": 0.0, "folioBalance": float(totals.get("balanceAmount", 0))},
        metadata={"itemId": item_id, "label": item["label"], "amount": float(item["amount"])},
        reason=body.reason.strip(),
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"status": "voided", "itemId": item_id, **totals}


@app.post("/api/v1/folios/{code}/charges/{item_id}/transfer")
async def transfer_charge_window(
    code: str,
    item_id: str,
    body: TransferChargeRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Split Folio: move a charge between Window 1 (Guest) and Window 2 (Corporate / Company)."""
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "split_folios")
    folio = (
        await session.execute(
            text(
                "SELECT id, property_id, reservation_id, status FROM bil.folios "
                "WHERE organization_id = :org AND code = :code FOR UPDATE"
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not folio:
        raise HTTPException(status_code=404, detail="Folio not found")

    policy, has_tax_inv, has_fin_bill = await _get_folio_transfer_policy(
        session, ctx.organization_id, str(folio["id"]), str(folio.get("status") or "")
    )
    if policy == "restricted":
        raise HTTPException(
            status_code=409,
            detail="Folio is finalized or has a tax invoice issued. Ordinary W1/W2 transfers are restricted; use the audited Credit Note or Reopen Folio correction workflow.",
        )

    clean_reason = body.reason.strip()
    if policy == "controlled":
        if not (ctx.has_permission("billing:refund") or ctx.role in _CONTROLLED_TRANSFER_ROLES):
            raise HTTPException(
                status_code=403,
                detail="Settled folio transfers require an authorized Manager, Accountant, or Owner role.",
            )
        if not body.confirmed or len(clean_reason) < 3:
            raise HTTPException(
                status_code=422,
                detail="Moving charges on a settled folio requires explicit confirmation and a reason (minimum 3 characters).",
            )

    existing_item = (
        await session.execute(
            text(
                "SELECT window_no, label FROM bil.folio_items "
                "WHERE id = :iid AND folio_id = :fid AND organization_id = :org AND is_voided = FALSE"
            ),
            {"iid": item_id, "fid": str(folio["id"]), "org": ctx.organization_id},
        )
    ).mappings().first()
    if not existing_item:
        raise HTTPException(status_code=404, detail="Charge item not found")

    updated = (
        await session.execute(
            text(
                """
                UPDATE bil.folio_items
                SET window_no = :win
                WHERE id = :iid AND folio_id = :fid AND organization_id = :org AND is_voided = FALSE
                RETURNING label
                """
            ),
            {"win": body.windowNo, "iid": item_id, "fid": str(folio["id"]), "org": ctx.organization_id},
        )
    ).mappings().first()
    if not updated:
        raise HTTPException(status_code=404, detail="Charge item not found")

    totals = await _recalculate_folio_totals(session, ctx.organization_id, str(folio["id"]), folio["reservation_id"])
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(folio["property_id"]),
        action="folio.charge_split_transferred",
        entity_ref=code,
        old_values={"windowNo": int(existing_item["window_no"] or 1), "label": updated["label"]},
        new_values={"windowNo": body.windowNo, "label": updated["label"]},
        reason=clean_reason or ("Controlled settled-folio transfer" if policy == "controlled" else "Split folio window transfer"),
        metadata={
            "itemId": item_id,
            "label": updated["label"],
            "targetWindow": body.windowNo,
            "transferPolicy": policy,
            "controlledSettledTransfer": policy == "controlled",
        },
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"status": "transferred", "itemId": item_id, "windowNo": body.windowNo, **totals}


@app.post("/api/v1/folios/{code}/payments")
async def record_payment(
    code: str,
    body: RecordPaymentRequest,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    endpoint_tag = f"POST:/api/v1/folios/{code}/payments"
    if idempotency_key:
        try:
            async with session.begin_nested():
                cached = (
                    await session.execute(
                        text(
                            """
                            SELECT response_body FROM public.idempotency_keys
                            WHERE organization_id = :org AND endpoint = :ep AND idempotency_key = :ikey
                            """
                        ),
                        {"org": ctx.organization_id, "ep": endpoint_tag, "ikey": idempotency_key},
                    )
                ).first()
                if cached:
                    return cached[0]
        except Exception:
            pass

    folio = (
        await session.execute(
            text(
                """
                SELECT id, property_id, reservation_id, currency, balance_amount, status
                FROM bil.folios
                WHERE organization_id = :org AND code = :code
                FOR UPDATE
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not folio:
        raise HTTPException(status_code=404, detail="Folio not found")

    paid_amt = to_money(body.amount)
    pay_id = str(uuid4())
    ref_suffix = f" · Ref: {body.referenceNo.strip()}" if body.referenceNo.strip() else ""
    label = f"Payment ({body.method}{ref_suffix})"

    # Link to staff's currently open cash shift if one exists
    shift_id = None
    try:
        async with session.begin_nested():
            shift = (
                await session.execute(
                    text(
                        """
                        SELECT id FROM ops.cash_shifts
                        WHERE organization_id = :org AND property_id = :pid AND status = 'Open'
                        ORDER BY opened_at DESC LIMIT 1
                        """
                    ),
                    {"org": ctx.organization_id, "pid": str(folio["property_id"])},
                )
            ).first()
            if shift:
                shift_id = str(shift[0])
                m_low = body.method.lower()
                if "cash" in m_low:
                    await session.execute(
                        text(
                            "UPDATE ops.cash_shifts SET cash_collected = cash_collected + :amt, "
                            "expected_cash = expected_cash + :amt WHERE id = :sid"
                        ),
                        {"amt": paid_amt, "sid": shift_id},
                    )
                elif "bank" in m_low or "wire" in m_low or "transfer" in m_low:
                    await session.execute(
                        text("UPDATE ops.cash_shifts SET bank_transfer_collected = bank_transfer_collected + :amt WHERE id = :sid"),
                        {"amt": paid_amt, "sid": shift_id},
                    )
                else:
                    await session.execute(
                        text("UPDATE ops.cash_shifts SET card_pos_collected = card_pos_collected + :amt WHERE id = :sid"),
                        {"amt": paid_amt, "sid": shift_id},
                    )
    except Exception:
        shift_id = None

    await session.execute(
        text(
            """
            INSERT INTO bil.payments (
                id, organization_id, folio_id, amount, currency, method,
                idempotency_key, window_no, reference_no, shift_id, received_by
            )
            VALUES (
                :id, :org, :fid, :amt, :cur, :method,
                :ikey, :win, :ref, :sid, :by
            )
            """
        ),
        {
            "id": pay_id,
            "org": ctx.organization_id,
            "fid": str(folio["id"]),
            "amt": paid_amt,
            "cur": folio["currency"] or "USD",
            "method": body.method,
            "ikey": idempotency_key,
            "win": body.windowNo,
            "ref": body.referenceNo.strip(),
            "sid": shift_id,
            "by": ctx.email,
        },
    )
    await session.execute(
        text(
            """
            INSERT INTO bil.folio_items (
                organization_id, folio_id, label, amount, currency,
                is_credit, window_no, category, charge_date, posted_by
            )
            VALUES (
                :org, :fid, :label, :amt, :cur,
                TRUE, :win, 'payment', CURRENT_DATE, :by
            )
            """
        ),
        {
            "org": ctx.organization_id,
            "fid": str(folio["id"]),
            "label": label,
            "amt": -paid_amt,
            "cur": folio["currency"] or "USD",
            "win": body.windowNo,
            "by": ctx.email,
        },
    )

    totals = await _recalculate_folio_totals(session, ctx.organization_id, str(folio["id"]), folio["reservation_id"])
    auto_confirmed = False
    if paid_amt > Decimal("0.00") and folio.get("reservation_id"):
        try:
            async with session.begin_nested():
                await ensure_phase26_b7_schema(session)
                promoted = (
                    await session.execute(
                        text(
                            """
                            UPDATE res.reservations
                            SET booking_status = 'Confirmed',
                                overview_status = 'Confirmed',
                                status_updated_at = NOW(),
                                status_updated_by = :by
                            WHERE organization_id = :org AND code = :rcode
                              AND booking_status IN ('Awaiting payment', 'Pending')
                            RETURNING code
                            """
                        ),
                        {"by": ctx.email, "org": ctx.organization_id, "rcode": folio["reservation_id"]},
                    )
                ).first()
                auto_confirmed = promoted is not None
        except Exception:
            try:
                async with session.begin_nested():
                    promoted = (
                        await session.execute(
                            text(
                                """
                                UPDATE res.reservations
                                SET booking_status = 'Confirmed',
                                    overview_status = 'Confirmed'
                                WHERE organization_id = :org AND code = :rcode
                                  AND booking_status IN ('Awaiting payment', 'Pending')
                                RETURNING code
                                """
                            ),
                            {"org": ctx.organization_id, "rcode": folio["reservation_id"]},
                        )
                    ).first()
                    auto_confirmed = promoted is not None
            except Exception:
                auto_confirmed = False

    resp = {
        "paymentId": pay_id,
        "folioId": code,
        "appliedAmount": float(paid_amt),
        "method": body.method,
        "referenceNo": body.referenceNo.strip(),
        "windowNo": body.windowNo,
        "autoConfirmedReservation": auto_confirmed,
        **totals,
    }

    if idempotency_key:
        try:
            async with session.begin_nested():
                await session.execute(
                    text(
                        """
                        INSERT INTO public.idempotency_keys (organization_id, endpoint, idempotency_key, response_status, response_body)
                        VALUES (:org, :ep, :ikey, 200, CAST(:body AS jsonb))
                        ON CONFLICT DO NOTHING
                        """
                    ),
                    {"org": ctx.organization_id, "ep": endpoint_tag, "ikey": idempotency_key, "body": json.dumps(resp)},
                )
        except Exception:
            pass

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(folio["property_id"]),
        action="payment.recorded",
        entity_ref=code,
        old_values={"folioBalance": float(folio["balance_amount"]) if "balance_amount" in folio else None},
        new_values={"folioBalance": float(resp.get("balance", resp.get("balanceAmount", 0))), "paymentAmount": float(paid_amt), "method": body.method},
        metadata={"amount": float(paid_amt), "method": body.method, "referenceNo": body.referenceNo.strip(), "windowNo": body.windowNo},
        ip_address=_client_ip(request),
    )
    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=folio["property_id"],
        aggregate_type="folio",
        aggregate_id=UUID(str(folio["id"])),
        event_type="payment.recorded",
        payload={"folio_code": code, "amount": str(paid_amt), "method": body.method},
    )
    await session.commit()
    trigger_outbox_relay()
    return resp


@app.post("/api/v1/folios/{code}/refunds")
async def record_refund(
    code: str,
    body: RefundRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:refund")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    folio = (
        await session.execute(
            text(
                "SELECT id, property_id, reservation_id, currency FROM bil.folios "
                "WHERE organization_id = :org AND code = :code FOR UPDATE"
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not folio:
        raise HTTPException(status_code=404, detail="Folio not found")

    refund_amt = to_money(body.amount)
    await session.execute(
        text(
            """
            INSERT INTO bil.folio_items (
                organization_id, folio_id, label, amount, currency,
                is_credit, window_no, category, charge_date, posted_by
            )
            VALUES (
                :org, :fid, :label, :amt, :cur,
                FALSE, :win, 'refund', CURRENT_DATE, :by
            )
            """
        ),
        {
            "org": ctx.organization_id,
            "fid": str(folio["id"]),
            "label": f"Refund Issued ({body.reason.strip()})",
            "amt": refund_amt,
            "cur": folio["currency"] or "USD",
            "win": body.windowNo,
            "by": ctx.email,
        },
    )
    totals = await _recalculate_folio_totals(session, ctx.organization_id, str(folio["id"]), folio["reservation_id"])
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(folio["property_id"]),
        action="payment.refunded",
        entity_ref=code,
        metadata={"refundedAmount": float(refund_amt), "windowNo": body.windowNo},
        reason=body.reason.strip(),
        ip_address=_client_ip(request),
    )
    await session.commit()
    trigger_outbox_relay()
    return {"folioId": code, "refundedAmount": float(refund_amt), "reason": body.reason, **totals}


@app.post("/api/v1/webhooks/payments")
async def payment_webhook(
    request: Request,
    x_vorvik_signature: str | None = Header(default=None, alias="X-Vorvik-Signature"),
):
    from vorvik_shared.security import resolve_webhook_secret

    raw_body = await request.body()
    secret = resolve_webhook_secret("PAYMENT_WEBHOOK_SECRET", "vorvik-webhook-secret-local")
    expected = hmac.new(secret, raw_body, hashlib.sha256).hexdigest()
    if not x_vorvik_signature or not hmac.compare_digest(x_vorvik_signature, expected):
        raise HTTPException(status_code=401, detail="Invalid payment webhook signature")
    return {"received": True, "verified": True}


@app.post("/api/v1/folios/{code}/invoice")
async def generate_folio_invoice(
    code: str,
    window: str = Query(default="all", pattern="^(all|1|2)$"),
    ctx: TenantContext = Depends(require_permission("billing:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    folio = (
        await session.execute(
            text(
                """
                SELECT f.id, f.code, f.reservation_id, f.guest_name, f.room_label,
                       f.stay_dates, f.total_amount, f.balance_amount, f.status,
                       p.name AS prop_name, p.legal_name, p.tax_id, p.address, p.currency_code
                FROM bil.folios f
                JOIN prop.properties p ON p.id = f.property_id
                WHERE f.organization_id = :org AND f.code = :code
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not folio:
        raise HTTPException(status_code=404, detail="Folio not found")

    items = (
        await session.execute(
            text(
                """
                SELECT label, amount, is_credit, window_no, charge_date, tax_amount, is_voided
                FROM bil.folio_items
                WHERE folio_id = :fid AND organization_id = :org AND is_voided = FALSE
                ORDER BY created_at ASC
                """
            ),
            {"fid": str(folio["id"]), "org": ctx.organization_id},
        )
    ).mappings().all()

    filtered = [it for it in items if window == "all" or str(it["window_no"] or 1) == window]
    charges = [
        {
            "label": it["label"],
            "amount": float(it["amount"]),
            "isCredit": bool(it["is_credit"]),
            "chargeDate": it["charge_date"].isoformat() if it["charge_date"] else "",
            "taxAmount": float(it["tax_amount"] or 0),
        }
        for it in filtered
    ]
    ch_sum = sum(float(it["amount"]) for it in filtered if not it["is_credit"] and float(it["amount"]) > 0)
    cr_sum = sum(abs(float(it["amount"])) for it in filtered if it["is_credit"] or float(it["amount"]) < 0)
    win_lbl = "Full Folio" if window == "all" else ("Window 1 — Guest Account" if window == "1" else "Window 2 — Corporate / Company")

    pdf_bytes = render_folio_invoice_pdf(
        folio_code=folio["code"],
        reservation_id=folio["reservation_id"],
        guest_name=folio["guest_name"],
        room_label=folio["room_label"],
        stay_dates=folio["stay_dates"],
        status=folio["status"],
        total_amount=ch_sum if window != "all" else float(folio["total_amount"]),
        balance_amount=max(0.0, ch_sum - cr_sum) if window != "all" else float(folio["balance_amount"]),
        charges=charges,
        property_name=folio["prop_name"],
        legal_name=folio["legal_name"] or folio["prop_name"],
        tax_id=folio["tax_id"] or "",
        property_address=folio["address"] or "",
        currency_code=folio["currency_code"] or "USD",
        window_label=win_lbl,
    )
    sha256_hex = hashlib.sha256(pdf_bytes).hexdigest()
    return {
        "folioCode": code,
        "window": window,
        "sizeBytes": len(pdf_bytes),
        "sha256": sha256_hex,
        "downloadPath": f"/api/v1/folios/{code}/invoice/download?window={window}",
    }


@app.get("/api/v1/folios/{code}/invoice/download")
async def download_folio_invoice(
    code: str,
    window: str = Query(default="all", pattern="^(all|1|2)$"),
    ctx: TenantContext = Depends(require_permission("billing:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    folio = (
        await session.execute(
            text(
                """
                SELECT f.id, f.code, f.reservation_id, f.guest_name, f.room_label,
                       f.stay_dates, f.total_amount, f.balance_amount, f.status,
                       p.name AS prop_name, p.legal_name, p.tax_id, p.address, p.currency_code
                FROM bil.folios f
                JOIN prop.properties p ON p.id = f.property_id
                WHERE f.organization_id = :org AND f.code = :code
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not folio:
        raise HTTPException(status_code=404, detail="Folio not found")

    items = (
        await session.execute(
            text(
                """
                SELECT label, amount, is_credit, window_no, charge_date, tax_amount, is_voided
                FROM bil.folio_items
                WHERE folio_id = :fid AND organization_id = :org AND is_voided = FALSE
                ORDER BY created_at ASC
                """
            ),
            {"fid": str(folio["id"]), "org": ctx.organization_id},
        )
    ).mappings().all()

    filtered = [it for it in items if window == "all" or str(it["window_no"] or 1) == window]
    charges = [
        {
            "label": it["label"],
            "amount": float(it["amount"]),
            "isCredit": bool(it["is_credit"]),
            "chargeDate": it["charge_date"].isoformat() if it["charge_date"] else "",
            "taxAmount": float(it["tax_amount"] or 0),
        }
        for it in filtered
    ]
    ch_sum = sum(float(it["amount"]) for it in filtered if not it["is_credit"] and float(it["amount"]) > 0)
    cr_sum = sum(abs(float(it["amount"])) for it in filtered if it["is_credit"] or float(it["amount"]) < 0)
    win_lbl = "Full Folio" if window == "all" else ("Window 1 — Guest Account" if window == "1" else "Window 2 — Corporate / Company")

    pdf_bytes = render_folio_invoice_pdf(
        folio_code=folio["code"],
        reservation_id=folio["reservation_id"],
        guest_name=folio["guest_name"],
        room_label=folio["room_label"],
        stay_dates=folio["stay_dates"],
        status=folio["status"],
        total_amount=ch_sum if window != "all" else float(folio["total_amount"]),
        balance_amount=max(0.0, ch_sum - cr_sum) if window != "all" else float(folio["balance_amount"]),
        charges=charges,
        property_name=folio["prop_name"],
        legal_name=folio["legal_name"] or folio["prop_name"],
        tax_id=folio["tax_id"] or "",
        property_address=folio["address"] or "",
        currency_code=folio["currency_code"] or "USD",
        window_label=win_lbl,
    )
    suffix = f"-w{window}" if window != "all" else ""
    return Response(
        content=pdf_bytes,
        media_type="application/pdf",
        headers={
            "Content-Disposition": f'attachment; filename="{code}{suffix}-tax-invoice.pdf"',
            "X-Storage-Backend": "inline-pdf",
        },
    )


class EmailInvoiceRequest(BaseModel):
    toEmail: EmailStr | None = None
    window: str = Field(default="all", pattern="^(all|1|2)$")


@app.post("/api/v1/folios/{code}/invoice/email")
async def email_folio_invoice(
    code: str,
    body: EmailInvoiceRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """Email the Legal Multi-Currency Tax Invoice PDF to the guest or corporate billing email via Resend."""
    await set_tenant_rls_context(session, ctx.organization_id)
    folio = (
        await session.execute(
            text(
                """
                SELECT f.id, f.property_id, f.code, f.reservation_id, f.guest_name, f.room_label,
                       f.stay_dates, f.total_amount, f.balance_amount, f.status,
                       p.name AS prop_name, p.legal_name, p.tax_id, p.address, p.currency_code
                FROM bil.folios f
                JOIN prop.properties p ON p.id = f.property_id
                WHERE f.organization_id = :org AND f.code = :code
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not folio:
        raise HTTPException(status_code=404, detail="Folio not found")

    target_email = str(body.toEmail).strip() if body.toEmail else ""
    if not target_email:
        res_row = (
            await session.execute(
                text(
                    "SELECT email FROM res.reservations WHERE organization_id = :org AND code = :rc LIMIT 1"
                ),
                {"org": ctx.organization_id, "rc": folio["reservation_id"]},
            )
        ).first()
        target_email = str(res_row[0]).strip() if res_row and res_row[0] else ""
    if not target_email or "@" not in target_email:
        raise HTTPException(status_code=422, detail="No recipient email found on reservation; please provide toEmail")

    items = (
        await session.execute(
            text(
                """
                SELECT label, amount, is_credit, window_no, charge_date, tax_amount, is_voided
                FROM bil.folio_items
                WHERE folio_id = :fid AND organization_id = :org AND is_voided = FALSE
                ORDER BY created_at ASC
                """
            ),
            {"fid": str(folio["id"]), "org": ctx.organization_id},
        )
    ).mappings().all()

    window = body.window
    filtered = [it for it in items if window == "all" or str(it["window_no"] or 1) == window]
    charges = [
        {
            "label": it["label"],
            "amount": float(it["amount"]),
            "isCredit": bool(it["is_credit"]),
            "chargeDate": it["charge_date"].isoformat() if it["charge_date"] else "",
            "taxAmount": float(it["tax_amount"] or 0),
        }
        for it in filtered
    ]
    ch_sum = sum(float(it["amount"]) for it in filtered if not it["is_credit"] and float(it["amount"]) > 0)
    cr_sum = sum(abs(float(it["amount"])) for it in filtered if it["is_credit"] or float(it["amount"]) < 0)
    win_lbl = "Full Folio" if window == "all" else ("Window 1 — Guest Account" if window == "1" else "Window 2 — Corporate / Company")
    tot_val = ch_sum if window != "all" else float(folio["total_amount"])
    bal_val = max(0.0, ch_sum - cr_sum) if window != "all" else float(folio["balance_amount"])
    curr = folio["currency_code"] or "USD"

    pdf_bytes = render_folio_invoice_pdf(
        folio_code=folio["code"],
        reservation_id=folio["reservation_id"],
        guest_name=folio["guest_name"],
        room_label=folio["room_label"],
        stay_dates=folio["stay_dates"],
        status=folio["status"],
        total_amount=tot_val,
        balance_amount=bal_val,
        charges=charges,
        property_name=folio["prop_name"],
        legal_name=folio["legal_name"] or folio["prop_name"],
        tax_id=folio["tax_id"] or "",
        property_address=folio["address"] or "",
        currency_code=curr,
        window_label=win_lbl,
    )

    delivery = await send_folio_invoice_email(
        to_email=target_email,
        guest_name=folio["guest_name"],
        folio_code=folio["code"],
        hotel_name=folio["prop_name"],
        currency=curr,
        total_amount=tot_val,
        balance_amount=bal_val,
        window_label=win_lbl,
        pdf_bytes=pdf_bytes,
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(folio["property_id"]),
        action="folio.invoice_emailed",
        entity_ref=code,
        metadata={"toEmail": target_email, "window": window, "mode": delivery.get("mode")},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {
        "folioCode": code,
        "toEmail": target_email,
        "window": window,
        "pdfBytes": len(pdf_bytes),
        "emailDelivery": delivery,
    }


# ---------------------------------------------------------------------------
# Operating Expenses, Utility Bills, Staff Payroll & Live Hotel P&L
# (Structured for Future VORWIK Intelligence Layer)
# ---------------------------------------------------------------------------
EXPENSE_CATEGORIES: tuple[str, ...] = (
    "Electricity",
    "Water",
    "Internet & Telecom",
    "Gas & Fuel",
    "Laundry & Linen",
    "F&B Supplies",
    "Housekeeping Supplies",
    "Maintenance & Repairs",
    "Marketing & OTA",
    "Partner Payouts",
    "Rent & Lease",
    "Taxes & Licenses",
    "Other",
)


class CreateExpenseRequest(BaseModel):
    category: str = Field(min_length=2, max_length=48)
    vendor: str = Field(default="", max_length=160)
    description: str = Field(default="", max_length=500)
    billMonth: str | None = Field(default=None, pattern=r"^\d{4}-\d{2}$")
    billDate: date | None = None
    dueDate: date | None = None
    amount: Decimal = Field(gt=Decimal("0"))
    meterUnits: Decimal | None = Field(default=None, ge=Decimal("0"))
    unitLabel: str = Field(default="", max_length=16)
    status: str = Field(default="Unpaid")  # Unpaid | Paid
    paymentMethod: str = Field(default="", max_length=48)
    referenceNo: str = Field(default="", max_length=120)


class PayItemRequest(BaseModel):
    paymentMethod: str = Field(default="Bank Transfer", max_length=48)
    referenceNo: str = Field(default="", max_length=120)


class CreatePayrollProfileRequest(BaseModel):
    employeeName: str = Field(min_length=2, max_length=160)
    roleTitle: str = Field(default="Staff", max_length=80)
    department: str = Field(default="Operations", max_length=64)
    baseSalary: Decimal = Field(ge=Decimal("0"))
    defaultAllowance: Decimal = Field(default=Decimal("0.00"), ge=Decimal("0"))
    bankDetails: str = Field(default="", max_length=200)
    staffUserId: str | None = None


class GeneratePayrollRequest(BaseModel):
    payMonth: str = Field(pattern=r"^\d{4}-\d{2}$")
    serviceChargePool: Decimal = Field(default=Decimal("0.00"), ge=Decimal("0"))


class CreatePayrollRunRequest(BaseModel):
    profileId: str | None = None
    employeeName: str = Field(min_length=2, max_length=160)
    roleTitle: str = Field(default="Staff", max_length=80)
    department: str = Field(default="Operations", max_length=64)
    payMonth: str = Field(pattern=r"^\d{4}-\d{2}$")
    baseSalary: Decimal = Field(ge=Decimal("0"))
    overtimeBonus: Decimal = Field(default=Decimal("0.00"), ge=Decimal("0"))
    serviceChargeShare: Decimal = Field(default=Decimal("0.00"), ge=Decimal("0"))
    deductions: Decimal = Field(default=Decimal("0.00"), ge=Decimal("0"))
    notes: str = Field(default="", max_length=400)


def _default_month() -> str:
    return date.today().strftime("%Y-%m")


def _month_bounds(ym: str) -> tuple[date, date]:
    y, m = int(ym[:4]), int(ym[5:7])
    start = date(y, m, 1)
    if m == 12:
        end = date(y + 1, 1, 1)
    else:
        end = date(y, m + 1, 1)
    return start, end


@app.get("/api/v1/expenses")
async def list_expenses(
    month: str | None = Query(default=None, pattern=r"^\d{4}-\d{2}$"),
    category: str | None = Query(default=None),
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("audit:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """List utility & operating bills for a property (restricted to Owner/Admin/Manager/Accountant)."""
    await ensure_phase7_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "expenses_payroll")
    prop = await _resolve_property(session, ctx, property_id)
    prop_id = str(prop["id"])
    curr = prop["currency_code"] or "USD"

    clauses = ["organization_id = :org", "property_id = :pid"]
    params: dict = {"org": ctx.organization_id, "pid": prop_id}
    if month:
        clauses.append("bill_month = :m")
        params["m"] = month
    if category and category != "All":
        clauses.append("category = :cat")
        params["cat"] = category

    rows = (
        await session.execute(
            text(
                f"""
                SELECT id, code, category, vendor, description, bill_month, bill_date, due_date,
                       amount, currency, meter_units, unit_label, status, payment_method,
                       reference_no, paid_at, recorded_by, created_at
                FROM bil.expenses
                WHERE {' AND '.join(clauses)}
                ORDER BY bill_month DESC, bill_date DESC, created_at DESC
                LIMIT 200
                """
            ),
            params,
        )
    ).mappings().all()

    today = date.today()
    items = []
    by_cat: dict[str, float] = {}
    total_amt = 0.0
    unpaid_amt = 0.0
    overdue_cnt = 0
    for r in rows:
        amt = float(r["amount"] or 0)
        total_amt += amt
        by_cat[r["category"]] = round(by_cat.get(r["category"], 0.0) + amt, 2)
        st = r["status"] or "Unpaid"
        is_overdue = bool(st != "Paid" and r["due_date"] and r["due_date"] < today)
        if st != "Paid":
            unpaid_amt += amt
        if is_overdue:
            overdue_cnt += 1
        items.append(
            {
                "id": str(r["id"]),
                "code": r["code"],
                "category": r["category"],
                "vendor": r["vendor"] or "",
                "description": r["description"] or "",
                "billMonth": r["bill_month"],
                "billDate": r["bill_date"].isoformat() if r["bill_date"] else "",
                "dueDate": r["due_date"].isoformat() if r["due_date"] else None,
                "amount": round(amt, 2),
                "currency": r["currency"] or curr,
                "meterUnits": float(r["meter_units"]) if r["meter_units"] is not None else None,
                "unitLabel": r["unit_label"] or "",
                "status": "Overdue" if is_overdue else st,
                "paymentMethod": r["payment_method"] or "",
                "referenceNo": r["reference_no"] or "",
                "paidAt": r["paid_at"].isoformat() if r["paid_at"] else None,
                "recordedBy": r["recorded_by"] or "",
            }
        )

    return {
        "currencyCode": curr,
        "month": month or "all",
        "categories": list(EXPENSE_CATEGORIES),
        "totalAmount": round(total_amt, 2),
        "unpaidAmount": round(unpaid_amt, 2),
        "overdueCount": overdue_cnt,
        "byCategory": [
            {"category": k, "amount": v}
            for k, v in sorted(by_cat.items(), key=lambda x: x[1], reverse=True)
        ],
        "items": items,
    }


@app.post("/api/v1/expenses", status_code=status.HTTP_201_CREATED)
async def create_expense(
    body: CreateExpenseRequest,
    request: Request,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("billing:refund")),
    session: AsyncSession = Depends(get_db_session),
):
    """Log an electricity, water, internet, supplies, or operating bill."""
    await ensure_phase7_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "expenses_payroll")
    prop = await _resolve_property(session, ctx, property_id)
    prop_id = str(prop["id"])
    curr = prop["currency_code"] or "USD"

    bdate = body.billDate or date.today()
    bmonth = body.billMonth or bdate.strftime("%Y-%m")
    amt = to_money(body.amount)
    exp_id = str(uuid4())
    code = f"EXP-{bmonth.replace('-', '')}-{exp_id[:4].upper()}"
    st_val = "Paid" if body.status.lower() == "paid" else "Unpaid"
    unit_lbl = body.unitLabel.strip()
    if not unit_lbl and body.meterUnits is not None:
        if body.category.lower() == "electricity":
            unit_lbl = "kWh"
        elif body.category.lower() == "water":
            unit_lbl = "m3"

    paid_at_val = datetime.now(timezone.utc) if st_val == "Paid" else None
    await session.execute(
        text(
            """
            INSERT INTO bil.expenses (
                id, organization_id, property_id, code, category, vendor, description,
                bill_month, bill_date, due_date, amount, currency, meter_units, unit_label,
                status, payment_method, reference_no, paid_at, recorded_by
            )
            VALUES (
                :id, :org, :pid, :code, :cat, :ven, :desc,
                :bm, :bd, :dd, :amt, :cur, :mu, :ul,
                :st, :pm, :ref, :paid_at, :by
            )
            """
        ),
        {
            "id": exp_id,
            "org": ctx.organization_id,
            "pid": prop_id,
            "code": code,
            "cat": body.category.strip(),
            "ven": body.vendor.strip(),
            "desc": body.description.strip(),
            "bm": bmonth,
            "bd": bdate,
            "dd": body.dueDate,
            "amt": amt,
            "cur": curr,
            "mu": body.meterUnits,
            "ul": unit_lbl,
            "st": st_val,
            "pm": body.paymentMethod.strip(),
            "ref": body.referenceNo.strip(),
            "paid_at": paid_at_val,
            "by": ctx.email,
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="expense.recorded",
        entity_ref=code,
        metadata={"category": body.category.strip(), "amount": float(amt), "month": bmonth, "status": st_val},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"id": exp_id, "code": code, "status": st_val, "amount": float(amt), "billMonth": bmonth}


@app.post("/api/v1/expenses/{expense_id}/pay")
async def mark_expense_paid(
    expense_id: str,
    body: PayItemRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:refund")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase7_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text(
                """
                UPDATE bil.expenses
                SET status = 'Paid',
                    payment_method = :pm,
                    reference_no = :ref,
                    paid_at = NOW()
                WHERE id = :id AND organization_id = :org
                RETURNING id, code, property_id, amount
                """
            ),
            {"pm": body.paymentMethod.strip(), "ref": body.referenceNo.strip(), "id": expense_id, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Expense bill not found")

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(row["property_id"]),
        action="expense.paid",
        entity_ref=row["code"],
        metadata={"amount": float(row["amount"]), "paymentMethod": body.paymentMethod.strip()},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"id": str(row["id"]), "code": row["code"], "status": "Paid"}


@app.delete("/api/v1/expenses/{expense_id}")
async def delete_expense(
    expense_id: str,
    request: Request,
    reason: str = Query(default="", max_length=300),
    ctx: TenantContext = Depends(require_permission("billing:refund")),
    session: AsyncSession = Depends(get_db_session),
):
    """Financial records are never hard-deleted; cancels unpaid expenses with reason & full audit diff."""
    await ensure_phase7_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text("SELECT id, property_id, code, amount, status, vendor FROM bil.expenses WHERE id = :id AND organization_id = :org"),
            {"id": expense_id, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Expense not found")
    if str(row["status"] or "").lower() == "paid":
        raise HTTPException(status_code=409, detail="Paid financial expenses cannot be deleted or cancelled. Record a reversal entry instead.")
    clean_reason = reason.strip()
    if len(clean_reason) < 3:
        raise HTTPException(status_code=422, detail="A cancellation reason (minimum 3 characters) is required; financial records cannot be hard-deleted.")

    await session.execute(
        text(
            "UPDATE bil.expenses SET status = 'Cancelled', approval_status = 'CANCELLED', "
            "cancellation_reason = :rsn, rejection_reason = :rsn WHERE id = :id AND organization_id = :org"
        ),
        {"id": expense_id, "org": ctx.organization_id, "rsn": clean_reason},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(row["property_id"]),
        action="expense.cancelled",
        entity_ref=str(row["code"]),
        old_values={"status": row["status"], "amount": float(row["amount"]), "vendor": row["vendor"]},
        new_values={"status": "Cancelled", "amount": float(row["amount"]), "cancellationReason": clean_reason},
        reason=clean_reason,
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"deleted": False, "cancelled": True, "id": expense_id, "status": "Cancelled", "reason": clean_reason}


@app.get("/api/v1/payroll/profiles")
async def list_payroll_profiles(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("audit:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase7_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "expenses_payroll")
    prop = await _resolve_property(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT id, employee_name, role_title, department, base_salary,
                       default_allowance, bank_details, is_active, created_at
                FROM bil.staff_payroll_profiles
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                ORDER BY department ASC, employee_name ASC
                """
            ),
            {"org": ctx.organization_id, "pid": str(prop["id"])},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "employeeName": r["employee_name"],
            "roleTitle": r["role_title"],
            "department": r["department"],
            "baseSalary": float(r["base_salary"] or 0),
            "defaultAllowance": float(r["default_allowance"] or 0),
            "bankDetails": r["bank_details"] or "",
            "isActive": bool(r["is_active"]),
        }
        for r in rows
    ]


@app.post("/api/v1/payroll/profiles", status_code=status.HTTP_201_CREATED)
async def create_payroll_profile(
    body: CreatePayrollProfileRequest,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("billing:refund")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase7_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "expenses_payroll")
    prop = await _resolve_property(session, ctx, property_id)
    pid = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO bil.staff_payroll_profiles (
                id, organization_id, property_id, staff_user_id, employee_name,
                role_title, department, base_salary, default_allowance, bank_details, is_active
            )
            VALUES (:id, :org, :prop, :suid, :nm, :rt, :dept, :sal, :allw, :bank, TRUE)
            """
        ),
        {
            "id": pid,
            "org": ctx.organization_id,
            "prop": str(prop["id"]),
            "suid": body.staffUserId,
            "nm": body.employeeName.strip(),
            "rt": body.roleTitle.strip(),
            "dept": body.department.strip(),
            "sal": to_money(body.baseSalary),
            "allw": to_money(body.defaultAllowance),
            "bank": body.bankDetails.strip(),
        },
    )
    await session.commit()
    return {
        "id": pid,
        "employeeName": body.employeeName.strip(),
        "roleTitle": body.roleTitle.strip(),
        "department": body.department.strip(),
        "baseSalary": float(to_money(body.baseSalary)),
        "defaultAllowance": float(to_money(body.defaultAllowance)),
    }


@app.patch("/api/v1/payroll/profiles/{profile_id}")
async def update_payroll_profile(
    profile_id: str,
    body: CreatePayrollProfileRequest,
    ctx: TenantContext = Depends(require_permission("billing:refund")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase7_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "expenses_payroll")
    row = (
        await session.execute(
            text(
                """
                UPDATE bil.staff_payroll_profiles
                SET employee_name = :nm,
                    role_title = :rt,
                    department = :dept,
                    base_salary = :sal,
                    default_allowance = :allw,
                    bank_details = :bank
                WHERE id = :id AND organization_id = :org AND is_active = TRUE
                RETURNING id, employee_name, role_title, department, base_salary, default_allowance, bank_details
                """
            ),
            {
                "id": profile_id,
                "org": ctx.organization_id,
                "nm": body.employeeName.strip(),
                "rt": body.roleTitle.strip(),
                "dept": body.department.strip(),
                "sal": to_money(body.baseSalary),
                "allw": to_money(body.defaultAllowance),
                "bank": body.bankDetails.strip(),
            },
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Staff payroll profile not found")
    await session.commit()
    return {
        "id": str(row["id"]),
        "employeeName": row["employee_name"],
        "roleTitle": row["role_title"],
        "department": row["department"],
        "baseSalary": float(row["base_salary"] or 0),
        "defaultAllowance": float(row["default_allowance"] or 0),
        "bankDetails": row["bank_details"] or "",
    }


@app.delete("/api/v1/payroll/profiles/{profile_id}")
async def delete_payroll_profile(
    profile_id: str,
    ctx: TenantContext = Depends(require_permission("billing:refund")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase7_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await session.execute(
        text("UPDATE bil.staff_payroll_profiles SET is_active = FALSE WHERE id = :id AND organization_id = :org"),
        {"id": profile_id, "org": ctx.organization_id},
    )
    await session.commit()
    return {"deleted": True, "id": profile_id}


@app.get("/api/v1/payroll/runs")
async def list_payroll_runs(
    month: str | None = Query(default=None, pattern=r"^\d{4}-\d{2}$"),
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("audit:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase7_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "expenses_payroll")
    prop = await _resolve_property(session, ctx, property_id)
    curr = prop["currency_code"] or "USD"
    ym = month or _default_month()
    rows = (
        await session.execute(
            text(
                """
                SELECT id, code, profile_id, employee_name, role_title, department, pay_month,
                       base_salary, overtime_bonus, service_charge_share, deductions, net_pay,
                       currency, status, payment_method, reference_no, notes, paid_at, processed_by
                FROM bil.payroll_runs
                WHERE organization_id = :org AND property_id = :pid AND pay_month = :ym
                ORDER BY department ASC, employee_name ASC
                """
            ),
            {"org": ctx.organization_id, "pid": str(prop["id"]), "ym": ym},
        )
    ).mappings().all()

    total_net = sum(float(r["net_pay"] or 0) for r in rows)
    paid_net = sum(float(r["net_pay"] or 0) for r in rows if r["status"] == "Paid")
    return {
        "currencyCode": curr,
        "payMonth": ym,
        "totalNetPay": round(total_net, 2),
        "paidNetPay": round(paid_net, 2),
        "pendingNetPay": round(max(0.0, total_net - paid_net), 2),
        "items": [
            {
                "id": str(r["id"]),
                "code": r["code"],
                "profileId": str(r["profile_id"]) if r["profile_id"] else None,
                "employeeName": r["employee_name"],
                "roleTitle": r["role_title"],
                "department": r["department"],
                "payMonth": r["pay_month"],
                "baseSalary": float(r["base_salary"] or 0),
                "overtimeBonus": float(r["overtime_bonus"] or 0),
                "serviceChargeShare": float(r["service_charge_share"] or 0),
                "deductions": float(r["deductions"] or 0),
                "netPay": float(r["net_pay"] or 0),
                "currency": r["currency"] or curr,
                "status": r["status"],
                "paymentMethod": r["payment_method"] or "",
                "referenceNo": r["reference_no"] or "",
                "notes": r["notes"] or "",
                "paidAt": r["paid_at"].isoformat() if r["paid_at"] else None,
            }
            for r in rows
        ],
    }


@app.post("/api/v1/payroll/runs/generate", status_code=status.HTTP_201_CREATED)
async def generate_monthly_payroll(
    body: GeneratePayrollRequest,
    request: Request,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("billing:refund")),
    session: AsyncSession = Depends(get_db_session),
):
    """Idempotently generate monthly payroll slips for all active employees (splits optional service charge pool)."""
    await ensure_phase7_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "expenses_payroll")
    prop = await _resolve_property(session, ctx, property_id)
    prop_id = str(prop["id"])
    curr = prop["currency_code"] or "USD"

    profiles = (
        await session.execute(
            text(
                """
                SELECT id, employee_name, role_title, department, base_salary, default_allowance
                FROM bil.staff_payroll_profiles
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                ORDER BY employee_name ASC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()
    if not profiles:
        raise HTTPException(status_code=400, detail="Add at least one staff payroll profile first.")

    existing_ids = {
        str(r[0])
        for r in (
            await session.execute(
                text(
                    """
                    SELECT profile_id FROM bil.payroll_runs
                    WHERE organization_id = :org AND property_id = :pid
                      AND pay_month = :ym AND profile_id IS NOT NULL
                    """
                ),
                {"org": ctx.organization_id, "pid": prop_id, "ym": body.payMonth},
            )
        ).all()
    }

    per_head_sc = to_money(body.serviceChargePool / Decimal(len(profiles))) if body.serviceChargePool > 0 else Decimal("0.00")
    created = 0
    for p in profiles:
        if str(p["id"]) in existing_ids:
            continue
        run_id = str(uuid4())
        code = f"PAY-{body.payMonth.replace('-', '')}-{run_id[:4].upper()}"
        base = to_money(p["base_salary"] or 0)
        bonus = to_money(p["default_allowance"] or 0)
        net = to_money(base + bonus + per_head_sc)
        await session.execute(
            text(
                """
                INSERT INTO bil.payroll_runs (
                    id, organization_id, property_id, code, profile_id,
                    employee_name, role_title, department, pay_month,
                    base_salary, overtime_bonus, service_charge_share, deductions,
                    net_pay, currency, status, processed_by
                )
                VALUES (
                    :id, :org, :pid, :code, :prof,
                    :nm, :rt, :dept, :ym,
                    :base, :bonus, :sc, 0,
                    :net, :cur, 'Pending', :by
                )
                """
            ),
            {
                "id": run_id,
                "org": ctx.organization_id,
                "pid": prop_id,
                "code": code,
                "prof": str(p["id"]),
                "nm": p["employee_name"],
                "rt": p["role_title"],
                "dept": p["department"],
                "ym": body.payMonth,
                "base": base,
                "bonus": bonus,
                "sc": per_head_sc,
                "net": net,
                "cur": curr,
                "by": ctx.email,
            },
        )
        created += 1

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="payroll.generated",
        entity_ref=body.payMonth,
        metadata={"createdSlips": created, "serviceChargePool": float(body.serviceChargePool)},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"payMonth": body.payMonth, "createdSlips": created, "perEmployeeServiceCharge": float(per_head_sc)}


@app.post("/api/v1/payroll/runs", status_code=status.HTTP_201_CREATED)
async def create_payroll_run(
    body: CreatePayrollRunRequest,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("billing:refund")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase7_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "expenses_payroll")
    prop = await _resolve_property(session, ctx, property_id)
    curr = prop["currency_code"] or "USD"
    run_id = str(uuid4())
    code = f"PAY-{body.payMonth.replace('-', '')}-{run_id[:4].upper()}"
    net = max(
        Decimal("0.00"),
        to_money(body.baseSalary + body.overtimeBonus + body.serviceChargeShare - body.deductions),
    )
    await session.execute(
        text(
            """
            INSERT INTO bil.payroll_runs (
                id, organization_id, property_id, code, profile_id,
                employee_name, role_title, department, pay_month,
                base_salary, overtime_bonus, service_charge_share, deductions,
                net_pay, currency, status, notes, processed_by
            )
            VALUES (
                :id, :org, :pid, :code, :prof,
                :nm, :rt, :dept, :ym,
                :base, :bonus, :sc, :ded,
                :net, :cur, 'Pending', :notes, :by
            )
            """
        ),
        {
            "id": run_id,
            "org": ctx.organization_id,
            "pid": str(prop["id"]),
            "code": code,
            "prof": body.profileId,
            "nm": body.employeeName.strip(),
            "rt": body.roleTitle.strip(),
            "dept": body.department.strip(),
            "ym": body.payMonth,
            "base": to_money(body.baseSalary),
            "bonus": to_money(body.overtimeBonus),
            "sc": to_money(body.serviceChargeShare),
            "ded": to_money(body.deductions),
            "net": net,
            "cur": curr,
            "notes": body.notes.strip(),
            "by": ctx.email,
        },
    )
    await session.commit()
    return {"id": run_id, "code": code, "netPay": float(net), "status": "Pending"}


@app.post("/api/v1/payroll/runs/{run_id}/pay")
async def mark_payroll_paid(
    run_id: str,
    body: PayItemRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("billing:refund")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase7_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text(
                """
                UPDATE bil.payroll_runs
                SET status = 'Paid',
                    payment_method = :pm,
                    reference_no = :ref,
                    paid_at = NOW(),
                    processed_by = :by
                WHERE id = :id AND organization_id = :org
                RETURNING id, code, property_id, employee_name, net_pay
                """
            ),
            {
                "pm": body.paymentMethod.strip(),
                "ref": body.referenceNo.strip(),
                "by": ctx.email,
                "id": run_id,
                "org": ctx.organization_id,
            },
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Payroll slip not found")

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(row["property_id"]),
        action="payroll.paid",
        entity_ref=row["code"],
        metadata={"employee": row["employee_name"], "netPay": float(row["net_pay"]), "method": body.paymentMethod.strip()},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"id": str(row["id"]), "code": row["code"], "status": "Paid"}


@app.delete("/api/v1/payroll/runs/{run_id}")
async def delete_payroll_run(
    run_id: str,
    request: Request,
    reason: str = Query(default="", max_length=300),
    ctx: TenantContext = Depends(require_permission("billing:refund")),
    session: AsyncSession = Depends(get_db_session),
):
    """Payroll runs are never hard-deleted; cancels unpaid runs with reason & full audit diff."""
    await ensure_phase7_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text("SELECT id, property_id, code, employee_name, net_pay, status FROM bil.payroll_runs WHERE id = :id AND organization_id = :org"),
            {"id": run_id, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Payroll run not found")
    if str(row["status"] or "").lower() == "paid":
        raise HTTPException(status_code=409, detail="Paid payroll runs cannot be deleted or cancelled. Issue an adjustment instead.")
    clean_reason = reason.strip()
    if len(clean_reason) < 3:
        raise HTTPException(status_code=422, detail="A cancellation reason (minimum 3 characters) is required; payroll records cannot be hard-deleted.")

    await session.execute(
        text("UPDATE bil.payroll_runs SET status = 'Cancelled', cancellation_reason = :rsn WHERE id = :id AND organization_id = :org"),
        {"id": run_id, "org": ctx.organization_id, "rsn": clean_reason},
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=str(row["property_id"]),
        action="payroll.cancelled",
        entity_ref=str(row["code"]),
        old_values={"status": row["status"], "employeeName": row["employee_name"], "netPay": float(row["net_pay"])},
        new_values={"status": "Cancelled", "netPay": float(row["net_pay"]), "cancellationReason": clean_reason},
        reason=clean_reason,
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {"deleted": False, "cancelled": True, "id": run_id, "status": "Cancelled", "reason": clean_reason}


@app.get("/api/v1/finance/pnl")
async def get_hotel_pnl_intelligence(
    month: str | None = Query(default=None, pattern=r"^\d{4}-\d{2}$"),
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("audit:read")),
    session: AsyncSession = Depends(get_db_session),
):
    """Live Monthly Hotel P&L + Utility Cost Intelligence (Revenue - Payroll - Utility/Operating Bills = Net Profit)."""
    await ensure_phase7_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    await require_feature(session, ctx.organization_id, "expenses_payroll")
    prop = await _resolve_property(session, ctx, property_id)
    prop_id = str(prop["id"])
    curr = prop["currency_code"] or "USD"
    ym = month or _default_month()
    m_start, m_end = _month_bounds(ym)

    # 1. Monthly Gross Revenue & Occupied Room-Nights
    rev_row = (
        await session.execute(
            text(
                """
                SELECT
                    COALESCE(SUM(COALESCE(NULLIF(total_amount, 0), nightly_rate * nights + tax_amount)), 0) AS gross_rev,
                    COALESCE(SUM(nights), 0) AS room_nights,
                    COUNT(*) AS bookings
                FROM res.reservations
                WHERE organization_id = :org AND property_id = :pid
                  AND booking_status NOT IN ('Cancelled', 'No-Show')
                  AND check_in_date >= :ms AND check_in_date < :me
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "ms": m_start, "me": m_end},
        )
    ).mappings().first()
    gross_rev = round(float(rev_row["gross_rev"] or 0), 2) if rev_row else 0.0
    room_nights = int(rev_row["room_nights"] or 0) if rev_row else 0

    # 2. Monthly Payroll Total
    pay_row = (
        await session.execute(
            text(
                """
                SELECT
                    COALESCE(SUM(net_pay), 0) AS total_payroll,
                    COALESCE(SUM(net_pay) FILTER (WHERE status = 'Paid'), 0) AS paid_payroll,
                    COUNT(*) AS slip_count
                FROM bil.payroll_runs
                WHERE organization_id = :org AND property_id = :pid AND pay_month = :ym
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "ym": ym},
        )
    ).mappings().first()
    total_payroll = round(float(pay_row["total_payroll"] or 0), 2) if pay_row else 0.0
    paid_payroll = round(float(pay_row["paid_payroll"] or 0), 2) if pay_row else 0.0

    # 3. Monthly Expenses & Utilities Breakdown (Electricity, Water, Meter Units, Other)
    exp_rows = (
        await session.execute(
            text(
                """
                SELECT category,
                       COALESCE(SUM(amount), 0) AS total_amt,
                       COALESCE(SUM(meter_units), 0) AS total_units
                FROM bil.expenses
                WHERE organization_id = :org AND property_id = :pid AND bill_month = :ym
                GROUP BY category
                ORDER BY total_amt DESC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "ym": ym},
        )
    ).mappings().all()

    electricity_cost = 0.0
    electricity_kwh = 0.0
    water_cost = 0.0
    water_m3 = 0.0
    utility_cost = 0.0
    other_ops_cost = 0.0
    expense_breakdown = []
    for r in exp_rows:
        cat = r["category"]
        amt = round(float(r["total_amt"] or 0), 2)
        units = round(float(r["total_units"] or 0), 2)
        expense_breakdown.append({"category": cat, "amount": amt, "meterUnits": units})
        if cat == "Electricity":
            electricity_cost += amt
            electricity_kwh += units
            utility_cost += amt
        elif cat == "Water":
            water_cost += amt
            water_m3 += units
            utility_cost += amt
        elif cat in ("Internet & Telecom", "Gas & Fuel"):
            utility_cost += amt
        else:
            other_ops_cost += amt

    total_expenses = round(total_payroll + utility_cost + other_ops_cost, 2)
    net_profit = round(gross_rev - total_expenses, 2)
    profit_margin_pct = round((net_profit / gross_rev) * 100.0, 1) if gross_rev > 0 else 0.0
    payroll_ratio_pct = round((total_payroll / gross_rev) * 100.0, 1) if gross_rev > 0 else 0.0
    cpor = round(total_expenses / room_nights, 2) if room_nights > 0 else 0.0
    utility_per_room_night = round(utility_cost / room_nights, 2) if room_nights > 0 else 0.0

    # Lightweight deterministic Intelligence Signals (ready to feed VORWIK Intelligence AI later)
    insights: list[str] = []
    if gross_rev > 0 and payroll_ratio_pct > 35:
        insights.append(f"Payroll is {payroll_ratio_pct}% of monthly revenue (boutique benchmark is 20–30%).")
    elif gross_rev > 0 and total_payroll > 0:
        insights.append(f"Payroll ratio is healthy at {payroll_ratio_pct}% of monthly revenue.")
    if electricity_kwh > 0 and room_nights > 0:
        kwh_per_rn = round(electricity_kwh / room_nights, 1)
        insights.append(f"Electricity efficiency: {kwh_per_rn} kWh per occupied room-night ({curr} {round(electricity_cost / room_nights, 2):,.2f}/rn).")
    if total_expenses > 0 and gross_rev > 0:
        insights.append(f"Net operating margin is {profit_margin_pct}% (CPOR: {curr} {cpor:,.2f} per occupied room-night).")

    return {
        "propertyName": prop["name"],
        "currencyCode": curr,
        "month": ym,
        "grossRevenue": gross_rev,
        "occupiedRoomNights": room_nights,
        "totalPayroll": total_payroll,
        "paidPayroll": paid_payroll,
        "electricityCost": round(electricity_cost, 2),
        "electricityKwh": round(electricity_kwh, 2),
        "waterCost": round(water_cost, 2),
        "waterM3": round(water_m3, 2),
        "totalUtilities": round(utility_cost, 2),
        "otherOperatingExpenses": round(other_ops_cost, 2),
        "totalExpenses": total_expenses,
        "netProfit": net_profit,
        "profitMarginPct": profit_margin_pct,
        "payrollToRevenuePct": payroll_ratio_pct,
        "costPerOccupiedRoom": cpor,
        "utilityPerRoomNight": utility_per_room_night,
        "expenseBreakdown": expense_breakdown,
        "intelligenceInsights": insights,
    }
