from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import os
from contextlib import asynccontextmanager
from decimal import Decimal
from uuid import UUID, uuid4

from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.database import AsyncSessionLocal, get_db_session, set_tenant_rls_context
from vorvik_shared.domain import to_money, write_outbox_event
from vorvik_shared.events import claim_event_once, run_event_consumer, trigger_outbox_relay
from vorvik_shared.observability import setup_observability
from vorvik_shared.pdf import render_folio_invoice_pdf
from vorvik_shared.security import TenantContext, require_auth, require_permission
from vorvik_shared.storage import download_bytes, generate_presigned_url, upload_bytes

logger = logging.getLogger("vorvik.billing")

DEFAULT_ORG_ID = "11111111-1111-1111-1111-111111111111"
ALDER_PROP_ID = "22222222-2222-2222-2222-222222222221"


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
                reverses_item_id UUID REFERENCES bil.folio_items(id),
                posted_by        UUID,
                created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS bil.payment_provider_events (
                provider_event_id VARCHAR(128) PRIMARY KEY,
                provider          VARCHAR(64) NOT NULL,
                payload           JSONB NOT NULL,
                received_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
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
                created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE (organization_id, folio_code)
            )
            """,
        ]:
            await session.execute(text(ddl))
        cnt = (await session.execute(text("SELECT COUNT(*) FROM bil.folios"))).scalar() or 0
        if cnt == 0:
            seeds = [
                (
                    "FOL-4012", "VRV-8839", "Henrik Lindqvist", "RM 312", "Nov 29 – Dec 01, 2026",
                    Decimal("614.50"), Decimal("364.50"), "Open",
                    [
                        ("Room Rate (2 × $240.00)", Decimal("480.00"), False),
                        ("F&B — Dining & Espresso Bar", Decimal("76.00"), False),
                        ("Laundry & Pressing Service", Decimal("24.00"), False),
                        ("VAT & City Hospitality Tax", Decimal("34.50"), False),
                        ("Deposit Applied (Visa ••4812)", Decimal("-250.00"), True),
                    ],
                ),
                (
                    "FOL-4011", "VRV-8842", "Claire Beaumont", "Suite 401", "Dec 01 – Dec 04, 2026",
                    Decimal("1240.00"), Decimal("0.00"), "Settled",
                    [
                        ("Room Rate (3 × $380.00)", Decimal("1140.00"), False),
                        ("VAT & City Hospitality Tax", Decimal("100.00"), False),
                        ("Card Payment (Amex ••9021)", Decimal("-1240.00"), True),
                    ],
                ),
                (
                    "FOL-4009", "VRV-8841", "Marcus Vance", "RM 208", "Dec 01 – Dec 03, 2026",
                    Decimal("540.00"), Decimal("270.00"), "Deposit",
                    [
                        ("Room Rate (2 × $250.00)", Decimal("500.00"), False),
                        ("VAT & City Hospitality Tax", Decimal("40.00"), False),
                        ("Deposit Applied (MC ••3319)", Decimal("-270.00"), True),
                    ],
                ),
            ]
            for f in seeds:
                fid = str(uuid4())
                await session.execute(
                    text(
                        """
                        INSERT INTO bil.folios (
                            id, organization_id, property_id, code, reservation_id,
                            guest_name, room_label, stay_dates, total_amount, balance_amount, status
                        )
                        VALUES (:id, :org, :prop, :code, :res, :gn, :rl, :sd, :tot, :bal, :st)
                        """
                    ),
                    {
                        "id": fid, "org": DEFAULT_ORG_ID, "prop": ALDER_PROP_ID,
                        "code": f[0], "res": f[1], "gn": f[2], "rl": f[3],
                        "sd": f[4], "tot": f[5], "bal": f[6], "st": f[7],
                    },
                )
                for label, amt, is_credit in f[8]:
                    await session.execute(
                        text(
                            """
                            INSERT INTO bil.folio_items (organization_id, folio_id, label, amount, is_credit)
                            VALUES (:org, :fid, :label, :amt, :cr)
                            """
                        ),
                        {"org": DEFAULT_ORG_ID, "fid": fid, "label": label, "amt": amt, "cr": is_credit},
                    )
        await session.commit()


async def _handle_billing_event(event: dict) -> None:
    """Kafka consumer: auto-open an itemized guest folio on reservation.created (idempotent)."""
    if event.get("event_type") != "reservation.created":
        return

    payload = event.get("payload") or {}
    res_code = str(payload.get("code") or "")
    if not res_code:
        return

    org_id = str(event.get("organization_id") or DEFAULT_ORG_ID)
    prop_id = str(event.get("property_id") or ALDER_PROP_ID)
    guest_name = str(payload.get("guest_name") or "Hotel Guest")
    room_label = str(payload.get("room_number") or "RM 304")
    stay_dates = str(payload.get("dates_full") or "Upcoming Stay")
    nights = int(payload.get("nights") or 1)
    nightly_rate = to_money(payload.get("nightly_rate") or "260.00")
    tax_amount = to_money(payload.get("tax_amount") or "0.00")
    room_subtotal = to_money(nightly_rate * nights)
    total_amount = to_money(payload.get("total_amount") or (room_subtotal + tax_amount))
    folio_code = f"FOL-{res_code.replace('VRV-', '')}"

    async with AsyncSessionLocal() as session:
        event_id = str(event.get("event_id") or "")
        if event_id and not await claim_event_once(session, event_id, "vorvik-billing-consumer"):
            return

        existing = (
            await session.execute(
                text(
                    "SELECT id FROM bil.folios WHERE organization_id = :org AND reservation_id = :res"
                ),
                {"org": org_id, "res": res_code},
            )
        ).first()
        if existing:
            return

        fid = str(uuid4())
        inserted = (
            await session.execute(
                text(
                    """
                    INSERT INTO bil.folios (
                        id, organization_id, property_id, code, reservation_id,
                        guest_name, room_label, stay_dates, total_amount, balance_amount, status
                    )
                    VALUES (:id, :org, :prop, :code, :res, :gn, :rl, :sd, :tot, :bal, 'Open')
                    ON CONFLICT (code) DO NOTHING
                    RETURNING id
                    """
                ),
                {
                    "id": fid,
                    "org": org_id,
                    "prop": prop_id,
                    "code": folio_code,
                    "res": res_code,
                    "gn": guest_name,
                    "rl": room_label,
                    "sd": stay_dates,
                    "tot": total_amount,
                    "bal": total_amount,
                },
            )
        ).first()
        if not inserted:
            return

        await session.execute(
            text(
                """
                INSERT INTO bil.folio_items (organization_id, folio_id, label, amount, is_credit)
                VALUES (:org, :fid, :label, :amt, FALSE)
                """
            ),
            {
                "org": org_id,
                "fid": fid,
                "label": f"Room Rate ({nights} × ${nightly_rate:.2f})",
                "amt": room_subtotal,
            },
        )
        if tax_amount > Decimal("0.00"):
            await session.execute(
                text(
                    """
                    INSERT INTO bil.folio_items (organization_id, folio_id, label, amount, is_credit)
                    VALUES (:org, :fid, :label, :amt, FALSE)
                    """
                ),
                {
                    "org": org_id,
                    "fid": fid,
                    "label": "VAT & City Hospitality Tax",
                    "amt": tax_amount,
                },
            )
        await session.commit()
        logger.info("Auto-created folio %s for reservation %s via Kafka", folio_code, res_code)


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


app = FastAPI(title="VORWIK Billing & Payments Service", version="1.0.0", lifespan=lifespan)
setup_observability(app, "billing-service")


class RecordPaymentRequest(BaseModel):
    amount: Decimal = Field(gt=0)
    method: str = "Visa ••4812"


class RefundRequest(BaseModel):
    amount: Decimal = Field(gt=0)
    reason: str = Field(min_length=3, max_length=255)


@app.get("/health")
async def health():
    return {"service": "billing-service", "status": "ok"}


@app.get("/api/v1/folios")
async def list_folios(
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)
    folios = (
        await session.execute(
            text(
                """
                SELECT id, code, reservation_id, guest_name, room_label, stay_dates,
                       total_amount, balance_amount, status
                FROM bil.folios
                WHERE organization_id = :org_id
                ORDER BY code DESC
                """
            ),
            {"org_id": ctx.organization_id},
        )
    ).mappings().all()

    result = []
    for f in folios:
        items = (
            await session.execute(
                text(
                    """
                    SELECT label, amount, is_credit FROM bil.folio_items
                    WHERE folio_id = :fid ORDER BY created_at ASC
                    """
                ),
                {"fid": str(f["id"])},
            )
        ).mappings().all()
        result.append(
            {
                "id": f["code"],
                "reservationId": f["reservation_id"],
                "guestName": f["guest_name"],
                "roomLabel": f["room_label"],
                "stayDates": f["stay_dates"],
                "total": float(f["total_amount"]),
                "balance": float(f["balance_amount"]),
                "status": f["status"],
                "charges": [
                    {
                        "label": i["label"],
                        "amount": float(i["amount"]),
                        "isCredit": bool(i["is_credit"]),
                    }
                    for i in items
                ],
            }
        )
    return result


@app.post("/api/v1/folios/{code}/payments")
async def record_payment(
    code: str,
    body: RecordPaymentRequest,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ctx: TenantContext = Depends(require_permission("billing:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await set_tenant_rls_context(session, ctx.organization_id)

    endpoint_key = f"POST:/api/v1/folios/{code}/payments"
    if idempotency_key:
        cached = (
            await session.execute(
                text(
                    """
                    SELECT response_body FROM public.idempotency_keys
                    WHERE organization_id = :org AND endpoint = :ep AND idempotency_key = :ikey
                    """
                ),
                {"org": ctx.organization_id, "ep": endpoint_key, "ikey": idempotency_key},
            )
        ).first()
        if cached:
            return cached[0]

    folio = (
        await session.execute(
            text(
                """
                SELECT id, property_id, balance_amount, status FROM bil.folios
                WHERE organization_id = :org AND code = :code
                FOR UPDATE
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not folio:
        raise HTTPException(status_code=404, detail="Folio not found")

    current_balance = to_money(folio["balance_amount"])
    if current_balance <= Decimal("0.00"):
        raise HTTPException(status_code=409, detail="Folio is already settled")

    applied = min(to_money(body.amount), current_balance)
    next_balance = to_money(current_balance - applied)
    next_status = "Settled" if next_balance == Decimal("0.00") else folio["status"]

    # Append-only credit entry
    await session.execute(
        text(
            """
            INSERT INTO bil.folio_items (organization_id, folio_id, label, amount, is_credit, posted_by)
            VALUES (:org, :fid, :label, :amt, TRUE, :actor)
            """
        ),
        {
            "org": ctx.organization_id,
            "fid": str(folio["id"]),
            "label": f"Payment ({body.method})",
            "amt": -applied,
            "actor": ctx.user_id,
        },
    )
    await session.execute(
        text("UPDATE bil.folios SET balance_amount = :bal, status = :st WHERE id = :id"),
        {"bal": next_balance, "st": next_status, "id": str(folio["id"])},
    )

    resp = {"id": code, "applied": float(applied), "balance": float(next_balance), "status": next_status}
    if idempotency_key:
        await session.execute(
            text(
                """
                INSERT INTO public.idempotency_keys (organization_id, endpoint, idempotency_key, response_status, response_body)
                VALUES (:org, :ep, :ikey, 200, CAST(:body AS jsonb))
                ON CONFLICT DO NOTHING
                """
            ),
            {"org": ctx.organization_id, "ep": endpoint_key, "ikey": idempotency_key, "body": json.dumps(resp)},
        )

    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=folio["property_id"],
        aggregate_type="folio",
        aggregate_id=UUID(str(folio["id"])),
        event_type="payment.recorded",
        payload={"folio_code": code, "amount": str(applied), "balance": str(next_balance)},
    )
    await session.commit()
    trigger_outbox_relay()
    return resp


@app.post("/api/v1/folios/{code}/refunds")
async def issue_refund(
    code: str,
    body: RefundRequest,
    ctx: TenantContext = Depends(require_permission("billing:refund")),
    session: AsyncSession = Depends(get_db_session),
):
    """Refunds require explicit billing:refund permission and cannot exceed paid amount (QA §3.2)."""
    await set_tenant_rls_context(session, ctx.organization_id)
    folio = (
        await session.execute(
            text(
                """
                SELECT id, property_id, total_amount, balance_amount FROM bil.folios
                WHERE organization_id = :org AND code = :code
                FOR UPDATE
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()
    if not folio:
        raise HTTPException(status_code=404, detail="Folio not found")

    paid_so_far = to_money(folio["total_amount"]) - to_money(folio["balance_amount"])
    refund_amt = to_money(body.amount)
    if refund_amt > paid_so_far:
        raise HTTPException(
            status_code=422,
            detail=f"Refund {refund_amt} exceeds eligible paid amount {paid_so_far}",
        )

    await session.execute(
        text(
            """
            INSERT INTO bil.folio_items (organization_id, folio_id, label, amount, is_credit, posted_by)
            VALUES (:org, :fid, :label, :amt, FALSE, :actor)
            """
        ),
        {
            "org": ctx.organization_id,
            "fid": str(folio["id"]),
            "label": f"Refund Reversal — {body.reason}",
            "amt": refund_amt,
            "actor": ctx.user_id,
        },
    )
    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=folio["property_id"],
        aggregate_type="folio",
        aggregate_id=UUID(str(folio["id"])),
        event_type="payment.refunded",
        payload={"folio_code": code, "refund_amount": str(refund_amt), "reason": body.reason},
    )
    await session.commit()
    trigger_outbox_relay()
    return {"id": code, "refunded": float(refund_amt), "status": "Refund Recorded"}


@app.post("/api/v1/webhooks/payments")
async def payment_provider_webhook(
    request: Request,
    x_signature: str | None = Header(default=None, alias="X-Webhook-Signature"),
    session: AsyncSession = Depends(get_db_session),
):
    """Authenticated & deduplicated payment provider webhook receiver (BIL-11, QA §3.2)."""
    raw_body = await request.body()
    secret = os.getenv("PAYMENT_WEBHOOK_SECRET", "vorvik-dev-webhook-secret").encode("utf-8")
    expected = hmac.new(secret, raw_body, hashlib.sha256).hexdigest()

    if not x_signature or not hmac.compare_digest(x_signature, expected):
        raise HTTPException(status_code=401, detail="Invalid webhook signature")

    payload = json.loads(raw_body.decode("utf-8"))
    event_id = str(payload.get("event_id", ""))
    if not event_id:
        raise HTTPException(status_code=422, detail="Missing event_id")

    inserted = await session.execute(
        text(
            """
            INSERT INTO bil.payment_provider_events (provider_event_id, provider, payload)
            VALUES (:eid, :prov, CAST(:payload AS jsonb))
            ON CONFLICT (provider_event_id) DO NOTHING
            RETURNING provider_event_id
            """
        ),
        {"eid": event_id, "prov": payload.get("provider", "stripe"), "payload": json.dumps(payload)},
    )
    await session.commit()
    if not inserted.first():
        return {"status": "duplicate_ignored", "event_id": event_id}
    return {"status": "accepted", "event_id": event_id}


async def _generate_and_store_invoice(
    session: AsyncSession,
    ctx: TenantContext,
    code: str,
) -> tuple[bytes, dict]:
    await set_tenant_rls_context(session, ctx.organization_id)
    folio = (
        await session.execute(
            text(
                """
                SELECT id, code, reservation_id, guest_name, room_label, stay_dates,
                       total_amount, balance_amount, status
                FROM bil.folios
                WHERE organization_id = :org AND code = :code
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
                SELECT label, amount, is_credit FROM bil.folio_items
                WHERE folio_id = :fid ORDER BY created_at ASC
                """
            ),
            {"fid": str(folio["id"])},
        )
    ).mappings().all()

    charges = [
        {"label": i["label"], "amount": float(i["amount"]), "isCredit": bool(i["is_credit"])}
        for i in items
    ]
    pdf_bytes = render_folio_invoice_pdf(
        folio_code=folio["code"],
        reservation_id=folio["reservation_id"],
        guest_name=folio["guest_name"],
        room_label=folio["room_label"],
        stay_dates=folio["stay_dates"],
        status=folio["status"],
        total_amount=float(folio["total_amount"]),
        balance_amount=float(folio["balance_amount"]),
        charges=charges,
    )

    s3_key = f"invoices/{ctx.organization_id}/{folio['code']}.pdf"
    digest = hashlib.sha256(pdf_bytes).hexdigest()
    storage_backend = "s3"
    bucket_name = "inline-pdf"
    presigned = None

    try:
        stored = await asyncio.to_thread(
            upload_bytes,
            s3_key,
            pdf_bytes,
            content_type="application/pdf",
        )
        presigned = await asyncio.to_thread(generate_presigned_url, s3_key, expires_in=300)
        bucket_name = stored.bucket
        digest = stored.sha256
        await session.execute(
            text(
                """
                INSERT INTO bil.folio_documents (
                    organization_id, folio_id, folio_code, s3_bucket, s3_key,
                    content_type, size_bytes, sha256
                )
                VALUES (:org, :fid, :code, :bucket, :key, 'application/pdf', :size, :sha)
                ON CONFLICT (organization_id, folio_code) DO UPDATE
                SET s3_bucket = EXCLUDED.s3_bucket,
                    s3_key = EXCLUDED.s3_key,
                    size_bytes = EXCLUDED.size_bytes,
                    sha256 = EXCLUDED.sha256,
                    created_at = NOW()
                """
            ),
            {
                "org": ctx.organization_id,
                "fid": str(folio["id"]),
                "code": folio["code"],
                "bucket": stored.bucket,
                "key": stored.key,
                "size": stored.size_bytes,
                "sha": stored.sha256,
            },
        )
        await session.commit()
    except Exception as exc:
        logger.warning("S3 archive unavailable (%s); serving inline PDF bytes", exc)
        storage_backend = "inline"

    meta = {
        "folio_code": folio["code"],
        "s3_bucket": bucket_name,
        "s3_key": s3_key,
        "size_bytes": len(pdf_bytes),
        "sha256": digest,
        "storage_backend": storage_backend,
        "presigned_url": presigned,
        "download_url": f"/api/v1/folios/{folio['code']}/invoice/download",
    }
    return pdf_bytes, meta


@app.post("/api/v1/folios/{code}/invoice")
async def generate_folio_invoice(
    code: str,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Render branded PDF invoice, archive to private S3, and return metadata + presigned URL."""
    _pdf_bytes, meta = await _generate_and_store_invoice(session, ctx, code)
    return meta


@app.get("/api/v1/folios/{code}/invoice/download")
async def download_folio_invoice(
    code: str,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Stream tenant-scoped PDF invoice directly from private S3 storage."""
    await set_tenant_rls_context(session, ctx.organization_id)
    doc = (
        await session.execute(
            text(
                """
                SELECT s3_bucket, s3_key, sha256 FROM bil.folio_documents
                WHERE organization_id = :org AND folio_code = :code
                """
            ),
            {"org": ctx.organization_id, "code": code},
        )
    ).mappings().first()

    storage_backend = "s3"
    if doc:
        try:
            pdf_bytes = await asyncio.to_thread(
                download_bytes, doc["s3_key"], bucket=doc["s3_bucket"]
            )
            sha256 = doc["sha256"]
        except Exception:
            pdf_bytes, meta = await _generate_and_store_invoice(session, ctx, code)
            sha256 = meta["sha256"]
            storage_backend = meta["storage_backend"]
    else:
        pdf_bytes, meta = await _generate_and_store_invoice(session, ctx, code)
        sha256 = meta["sha256"]
        storage_backend = meta["storage_backend"]

    return Response(
        content=pdf_bytes,
        media_type="application/pdf",
        headers={
            "Content-Disposition": f'attachment; filename="{code}-invoice.pdf"',
            "X-Storage-Backend": storage_backend,
            "X-Content-SHA256": sha256,
        },
    )
