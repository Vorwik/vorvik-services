"""Phase 12D Router (hosted in operations-service): Automation Rules, Unified Guest Inbox, Governed MCP Server & Night Audit Cron."""

from __future__ import annotations

import hmac
import json
import os
from datetime import date, datetime, timedelta, timezone
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.database import get_db_session, set_tenant_rls_context
from vorvik_shared.phase12d_schema import ensure_phase12d_schema
from vorvik_shared.security import ROLE_PERMISSIONS, TenantContext, require_auth, require_permission

router = APIRouter(tags=["automations-inbox-mcp"])


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    return forwarded or (request.client.host if request.client else "unknown")


async def _resolve_prop(session: AsyncSession, ctx: TenantContext, requested: str | None = None) -> dict[str, Any]:
    cand = requested or ctx.active_property_id
    if cand:
        row = (
            await session.execute(
                text(
                    "SELECT id, name, slug, currency_code, business_date "
                    "FROM prop.properties WHERE organization_id = :org AND (CAST(id AS text) = :cand OR slug = :cand)"
                ),
                {"org": str(ctx.organization_id), "cand": cand},
            )
        ).mappings().first()
        if row:
            return dict(row)
    row = (
        await session.execute(
            text(
                "SELECT id, name, slug, currency_code, business_date "
                "FROM prop.properties WHERE organization_id = :org ORDER BY created_at ASC LIMIT 1"
            ),
            {"org": str(ctx.organization_id)},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="No property found")
    return dict(row)


async def _seed_default_rules(session: AsyncSession, org_id: str, prop_id: str) -> None:
    cnt = (
        await session.execute(
            text("SELECT COUNT(*) FROM ops.automation_rules WHERE organization_id = :org AND property_id = :pid"),
            {"org": org_id, "pid": prop_id},
        )
    ).scalar() or 0
    if cnt > 0:
        return
    defaults = [
        ("24h Pre-Arrival WhatsApp Queue", "pre_arrival_24h", "queue_whatsapp", True),
        ("High Unsettled Balance Manager Alert", "high_balance_alert", "notify_manager", True),
        ("Kitchen Low-Stock Restock Alert", "low_stock_alert", "create_restock_alert", True),
    ]
    for nm, trig, act, req_app in defaults:
        await session.execute(
            text(
                """
                INSERT INTO ops.automation_rules (
                    organization_id, property_id, name, trigger_event, action_type, requires_approval, is_active, created_by
                )
                VALUES (:org, :pid, :nm, :tr, :ac, :ra, TRUE, 'system')
                ON CONFLICT (property_id, trigger_event, action_type) DO NOTHING
                """
            ),
            {"org": org_id, "pid": prop_id, "nm": nm, "tr": trig, "ac": act, "ra": req_app},
        )


# ---------------------------------------------------------------------------
# 1. Rule-Based Automation & Approval Queue
# ---------------------------------------------------------------------------
class AutomationRuleCreateRequest(BaseModel):
    propertyId: str | None = None
    name: str = Field(min_length=2, max_length=160)
    triggerEvent: str = Field(pattern="^(pre_arrival_24h|high_balance_alert|low_stock_alert|checkout_turnover)$")
    actionType: str = Field(pattern="^(queue_whatsapp|notify_manager|create_restock_alert|create_hk_task)$")
    requiresApproval: bool = True


class RunDecisionRequest(BaseModel):
    decision: str = Field(pattern="^(approve|dismiss)$")


@router.get("/api/v1/automations/rules")
async def list_automation_rules(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12d_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_prop(session, ctx, property_id)
    prop_id = str(prop["id"])
    await _seed_default_rules(session, str(ctx.organization_id), prop_id)
    await session.commit()

    rows = (
        await session.execute(
            text(
                """
                SELECT id, name, trigger_event, action_type, requires_approval, is_active
                FROM ops.automation_rules
                WHERE organization_id = :org AND property_id = :pid
                ORDER BY created_at ASC
                """
            ),
            {"org": str(ctx.organization_id), "pid": prop_id},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "name": r["name"],
            "triggerEvent": r["trigger_event"],
            "actionType": r["action_type"],
            "requiresApproval": bool(r["requires_approval"]),
            "isActive": bool(r["is_active"]),
        }
        for r in rows
    ]


@router.post("/api/v1/automations/rules", status_code=status.HTTP_201_CREATED)
async def upsert_automation_rule(
    body: AutomationRuleCreateRequest,
    ctx: TenantContext = Depends(require_permission("property:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12d_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_prop(session, ctx, body.propertyId)
    prop_id = str(prop["id"])
    rid = str(uuid4())
    row = (
        await session.execute(
            text(
                """
                INSERT INTO ops.automation_rules (
                    id, organization_id, property_id, name, trigger_event, action_type, requires_approval, is_active, created_by
                )
                VALUES (:id, :org, :pid, :nm, :tr, :ac, :ra, TRUE, :by)
                ON CONFLICT (property_id, trigger_event, action_type) DO UPDATE SET
                    name = EXCLUDED.name,
                    requires_approval = EXCLUDED.requires_approval,
                    is_active = TRUE
                RETURNING id, name, trigger_event, action_type, requires_approval
                """
            ),
            {
                "id": rid,
                "org": str(ctx.organization_id),
                "pid": prop_id,
                "nm": body.name.strip(),
                "tr": body.triggerEvent,
                "ac": body.actionType,
                "ra": body.requiresApproval,
                "by": ctx.email,
            },
        )
    ).mappings().first()
    await session.commit()
    return {
        "id": str(row["id"]),
        "name": row["name"],
        "triggerEvent": row["trigger_event"],
        "actionType": row["action_type"],
        "requiresApproval": bool(row["requires_approval"]),
        "isActive": True,
    }


@router.delete("/api/v1/automations/rules/{rule_id}")
async def delete_automation_rule(
    rule_id: str,
    ctx: TenantContext = Depends(require_permission("property:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12d_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    res = await session.execute(
        text("DELETE FROM ops.automation_rules WHERE organization_id = :org AND id = :id"),
        {"org": str(ctx.organization_id), "id": rule_id},
    )
    if (res.rowcount or 0) == 0:
        raise HTTPException(status_code=404, detail="Rule not found")
    await session.commit()
    return {"status": "deleted", "id": rule_id}


@router.get("/api/v1/automations/runs")
async def list_automation_runs(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12d_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_prop(session, ctx, property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT id, rule_name, trigger_event, entity_ref, summary, proposed_payload,
                       status, executed_by, created_at
                FROM ops.automation_runs
                WHERE organization_id = :org AND property_id = :pid
                ORDER BY CASE status WHEN 'pending_approval' THEN 0 ELSE 1 END, created_at DESC
                LIMIT 60
                """
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "ruleName": r["rule_name"],
            "triggerEvent": r["trigger_event"],
            "entityRef": r["entity_ref"],
            "summary": r["summary"],
            "proposedPayload": dict(r["proposed_payload"] or {}),
            "status": r["status"],
            "executedBy": r["executed_by"],
            "createdAt": r["created_at"].isoformat() if r["created_at"] else "",
        }
        for r in rows
    ]


@router.post("/api/v1/automations/evaluate")
async def evaluate_automation_rules(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    """Scan live DB conditions against active rules and queue pending manager approvals."""
    await ensure_phase12d_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    prop = await _resolve_prop(session, ctx, property_id)
    prop_id = str(prop["id"])
    await _seed_default_rules(session, org_id, prop_id)

    rules = (
        await session.execute(
            text("SELECT id, name, trigger_event, action_type, requires_approval FROM ops.automation_rules WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE"),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()

    queued = 0
    tomorrow = date.today() + timedelta(days=1)

    for rule in rules:
        trig = rule["trigger_event"]
        candidates: list[tuple[str, str, dict]] = []

        if trig == "pre_arrival_24h":
            arr_rows = (
                await session.execute(
                    text(
                        """
                        SELECT code, guest_name, phone, room_number, check_in_date
                        FROM res.reservations
                        WHERE organization_id = :org AND property_id = :pid
                          AND booking_status = 'Confirmed'
                          AND check_in_date <= :tmw
                        ORDER BY check_in_date ASC
                        LIMIT 15
                        """
                    ),
                    {"org": org_id, "pid": prop_id, "tmw": tomorrow},
                )
            ).mappings().all()
            for a in arr_rows:
                candidates.append(
                    (
                        f"arrival:{a['code']}:{a['check_in_date'].isoformat()}",
                        f"Queue pre-arrival WhatsApp check-in greeting for {a['guest_name']} ({a['code']}, RM {a['room_number']})",
                        {"reservationCode": a["code"], "guestName": a["guest_name"], "phone": a["phone"] or ""},
                    )
                )
        elif trig == "high_balance_alert":
            bal_rows = (
                await session.execute(
                    text(
                        """
                        SELECT code, guest_name, room_label, balance_amount, currency
                        FROM bil.folios
                        WHERE organization_id = :org AND property_id = :pid AND balance_amount >= 300
                        ORDER BY balance_amount DESC
                        LIMIT 10
                        """
                    ),
                    {"org": org_id, "pid": prop_id},
                )
            ).mappings().all()
            for b in bal_rows:
                candidates.append(
                    (
                        f"balance:{b['code']}:{date.today().isoformat()}",
                        f"High balance {b['currency']} {float(b['balance_amount']):.2f} on {b['code']} ({b['guest_name']})",
                        {"folioCode": b["code"], "guestName": b["guest_name"], "balance": float(b["balance_amount"])},
                    )
                )
        elif trig == "low_stock_alert":
            try:
                low_rows = (
                    await session.execute(
                        text(
                            """
                            SELECT id, ingredient_name, current_stock, min_par_level, unit
                            FROM kit.inventory_items
                            WHERE organization_id = :org AND property_id = :pid AND current_stock <= min_par_level
                            LIMIT 10
                            """
                        ),
                        {"org": org_id, "pid": prop_id},
                    )
                ).mappings().all()
                for lw in low_rows:
                    candidates.append(
                        (
                            f"stock:{lw['ingredient_name'].lower()}:{date.today().isoformat()}",
                            f"Low kitchen stock: {lw['ingredient_name']} ({float(lw['current_stock'])}/{float(lw['min_par_level'])} {lw['unit']})",
                            {"ingredientName": lw["ingredient_name"], "currentStock": float(lw["current_stock"])},
                        )
                    )
            except Exception:
                pass

        for eref, summ, payload in candidates:
            exists = (
                await session.execute(
                    text(
                        "SELECT 1 FROM ops.automation_runs WHERE organization_id = :org AND property_id = :pid AND entity_ref = :eref LIMIT 1"
                    ),
                    {"org": org_id, "pid": prop_id, "eref": eref},
                )
            ).first()
            if exists:
                continue
            await session.execute(
                text(
                    """
                    INSERT INTO ops.automation_runs (
                        organization_id, property_id, rule_id, rule_name, trigger_event,
                        entity_ref, summary, proposed_payload, status
                    )
                    VALUES (:org, :pid, :rid, :rnm, :tr, :eref, :summ, CAST(:pl AS jsonb), 'pending_approval')
                    """
                ),
                {
                    "org": org_id,
                    "pid": prop_id,
                    "rid": str(rule["id"]),
                    "rnm": rule["name"],
                    "tr": trig,
                    "eref": eref,
                    "summ": summ[:240],
                    "pl": json.dumps(payload),
                },
            )
            queued += 1

    await session.commit()
    return {"queued": queued, "propertyId": prop_id}


@router.post("/api/v1/automations/runs/{run_id}/decision")
async def decide_automation_run(
    run_id: str,
    body: RunDecisionRequest,
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12d_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    new_st = "executed" if body.decision == "approve" else "dismissed"
    row = (
        await session.execute(
            text(
                """
                UPDATE ops.automation_runs
                SET status = :st, executed_by = :by, resolved_at = NOW()
                WHERE organization_id = :org AND id = :rid AND status = 'pending_approval'
                RETURNING id, property_id, trigger_event, summary, proposed_payload
                """
            ),
            {"st": new_st, "by": ctx.email, "org": str(ctx.organization_id), "rid": run_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Pending automation run not found")

    if body.decision == "approve" and row["trigger_event"] == "pre_arrival_24h":
        pl = dict(row["proposed_payload"] or {})
        await session.execute(
            text(
                """
                INSERT INTO ops.guest_messages (
                    organization_id, property_id, reservation_code, guest_name,
                    phone_or_email, channel, direction, subject, body, sent_by
                )
                VALUES (:org, :pid, :rc, :gn, :ph, 'WhatsApp', 'outbound', 'Pre-Arrival Check-In Approved', :bd, :by)
                """
            ),
            {
                "org": str(ctx.organization_id),
                "pid": str(row["property_id"]),
                "rc": pl.get("reservationCode", ""),
                "gn": pl.get("guestName", "Guest"),
                "ph": pl.get("phone", ""),
                "bd": row["summary"],
                "by": ctx.email,
            },
        )
    await session.commit()
    return {"id": run_id, "status": new_st}


# ---------------------------------------------------------------------------
# 2. Unified Guest Inbox (/api/v1/inbox)
# ---------------------------------------------------------------------------
class InboxMessageCreateRequest(BaseModel):
    propertyId: str | None = None
    reservationCode: str = Field(default="", max_length=32)
    guestName: str = Field(min_length=2, max_length=160)
    phoneOrEmail: str = Field(default="", max_length=160)
    channel: str = Field(default="WhatsApp", pattern="^(WhatsApp|Email|Front Desk|QR Concierge)$")
    direction: str = Field(default="outbound", pattern="^(inbound|outbound)$")
    subject: str = Field(default="", max_length=200)
    body: str = Field(min_length=2, max_length=4000)


@router.get("/api/v1/inbox")
async def list_unified_inbox(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12d_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_prop(session, ctx, property_id)
    prop_id = str(prop["id"])

    rows = (
        await session.execute(
            text(
                """
                SELECT id, reservation_code, guest_name, phone_or_email, channel,
                       direction, subject, body, sent_by, created_at
                FROM ops.guest_messages
                WHERE organization_id = :org AND property_id = :pid
                ORDER BY created_at DESC
                LIMIT 80
                """
            ),
            {"org": str(ctx.organization_id), "pid": prop_id},
        )
    ).mappings().all()

    items = [
        {
            "id": str(r["id"]),
            "reservationCode": r["reservation_code"],
            "guestName": r["guest_name"],
            "phoneOrEmail": r["phone_or_email"],
            "channel": r["channel"],
            "direction": r["direction"],
            "subject": r["subject"],
            "body": r["body"],
            "sentBy": r["sent_by"],
            "createdAt": r["created_at"].isoformat() if r["created_at"] else "",
        }
        for r in rows
    ]

    # Also blend recent QR concierge / pre-checkin notes for true unified timeline
    res_notes = (
        await session.execute(
            text(
                """
                SELECT code, guest_name, email, phone, special_requests, guest_eta, created_at
                FROM res.reservations
                WHERE organization_id = :org AND property_id = :pid
                  AND (COALESCE(special_requests, '') <> '' OR COALESCE(guest_eta, '') <> '')
                ORDER BY created_at DESC
                LIMIT 20
                """
            ),
            {"org": str(ctx.organization_id), "pid": prop_id},
        )
    ).mappings().all()
    for rn in res_notes:
        items.append(
            {
                "id": f"res-note-{rn['code']}",
                "reservationCode": rn["code"],
                "guestName": rn["guest_name"],
                "phoneOrEmail": rn["phone"] or rn["email"],
                "channel": "Pre-Check-In / Booking",
                "direction": "inbound",
                "subject": f"ETA {rn['guest_eta'] or 'TBD'} · {rn['code']}",
                "body": rn["special_requests"] or f"Guest ETA: {rn['guest_eta']}",
                "sentBy": rn["guest_name"],
                "createdAt": rn["created_at"].isoformat() if rn["created_at"] else "",
            }
        )

    items.sort(key=lambda x: x["createdAt"], reverse=True)
    return items[:100]


@router.post("/api/v1/inbox", status_code=status.HTTP_201_CREATED)
async def create_inbox_message(
    body: InboxMessageCreateRequest,
    ctx: TenantContext = Depends(require_permission("operations:front_desk")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase12d_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_prop(session, ctx, body.propertyId)
    mid = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO ops.guest_messages (
                id, organization_id, property_id, reservation_code, guest_name,
                phone_or_email, channel, direction, subject, body, sent_by
            )
            VALUES (:id, :org, :pid, :rc, :gn, :pe, :ch, :dir, :sub, :bd, :by)
            """
        ),
        {
            "id": mid,
            "org": str(ctx.organization_id),
            "pid": str(prop["id"]),
            "rc": body.reservationCode.strip(),
            "gn": body.guestName.strip(),
            "pe": body.phoneOrEmail.strip(),
            "ch": body.channel,
            "dir": body.direction,
            "sub": body.subject.strip(),
            "bd": body.body.strip(),
            "by": ctx.email if body.direction == "outbound" else body.guestName.strip(),
        },
    )
    await session.commit()
    return {"id": mid, "status": "logged"}


# ---------------------------------------------------------------------------
# 3. Governed AI MCP Gateway (/api/v1/mcp) — JSON-RPC 2.0 respecting Tenant RLS & RBAC
# ---------------------------------------------------------------------------
class McpRpcRequest(BaseModel):
    jsonrpc: str = "2.0"
    id: Any = 1
    method: str
    params: dict[str, Any] = Field(default_factory=dict)


@router.post("/api/v1/mcp")
async def mcp_gateway(
    body: McpRpcRequest,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Governed MCP endpoint allowing AI assistants to query/act inside the authenticated tenant's RBAC & RLS scope."""
    await set_tenant_rls_context(session, ctx.organization_id)
    org_id = str(ctx.organization_id)
    prop = await _resolve_prop(session, ctx, body.params.get("propertyId"))
    prop_id = str(prop["id"])

    if body.method == "initialize":
        return {
            "jsonrpc": "2.0",
            "id": body.id,
            "result": {
                "protocolVersion": "2024-11-05",
                "serverInfo": {"name": "vorwik-pms-mcp", "version": "1.0.0"},
                "capabilities": {"tools": {}},
                "tenant": {"organizationId": org_id, "property": prop["name"], "role": ctx.role},
            },
        }

    if body.method == "tools/list":
        return {
            "jsonrpc": "2.0",
            "id": body.id,
            "result": {
                "tools": [
                    {
                        "name": "get_occupancy_summary",
                        "description": "Get live occupied/available/OOO room counts and occupancy % for the hotel.",
                        "inputSchema": {"type": "object", "properties": {"date": {"type": "string"}}},
                    },
                    {
                        "name": "get_housekeeping_queue",
                        "description": "List dirty, cleaning, and maintenance rooms requiring attention.",
                        "inputSchema": {"type": "object", "properties": {}},
                    },
                    {
                        "name": "get_arrivals_departures",
                        "description": "List today's arriving Confirmed guests and In-House check-outs.",
                        "inputSchema": {"type": "object", "properties": {}},
                    },
                    {
                        "name": "create_maintenance_ticket",
                        "description": "Open a maintenance work order (requires operations:maintenance permission).",
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "roomNumber": {"type": "string"},
                                "title": {"type": "string"},
                                "priority": {"type": "string"},
                            },
                            "required": ["roomNumber", "title"],
                        },
                    },
                ]
            },
        }

    if body.method == "tools/call":
        tname = body.params.get("name", "")
        args = body.params.get("arguments") or {}

        if tname == "get_occupancy_summary":
            total_rms = (
                await session.execute(
                    text("SELECT COUNT(*) FROM prop.rooms WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE"),
                    {"org": org_id, "pid": prop_id},
                )
            ).scalar() or 0
            target_d = date.today()
            if args.get("date"):
                try:
                    target_d = date.fromisoformat(str(args["date"])[:10])
                except ValueError:
                    pass
            booked = (
                await session.execute(
                    text(
                        """
                        SELECT COUNT(DISTINCT room_number)
                        FROM res.reservations
                        WHERE organization_id = :org AND property_id = :pid
                          AND booking_status NOT IN ('Cancelled', 'Checked Out', 'No-Show')
                          AND check_in_date <= :d AND check_out_date > :d
                        """
                    ),
                    {"org": org_id, "pid": prop_id, "d": target_d},
                )
            ).scalar() or 0
            pct = round((booked / total_rms) * 100.0, 1) if total_rms else 0.0
            payload = {"property": prop["name"], "date": target_d.isoformat(), "totalRooms": total_rms, "bookedRooms": booked, "occupancyPct": pct}
        elif tname == "get_housekeeping_queue":
            hk = (
                await session.execute(
                    text(
                        "SELECT code, room, status, task_type, assigned_staff FROM ops.housekeeping_tasks "
                        "WHERE organization_id = :org AND property_id = :pid AND status <> 'Inspected' ORDER BY created_at DESC LIMIT 25"
                    ),
                    {"org": org_id, "pid": prop_id},
                )
            ).mappings().all()
            payload = {"openTasks": [dict(r) for r in hk]}
        elif tname == "get_arrivals_departures":
            arr = (
                await session.execute(
                    text(
                        "SELECT code, guest_name, room_number, booking_status, check_in_date, check_out_date "
                        "FROM res.reservations WHERE organization_id = :org AND property_id = :pid "
                        "AND booking_status IN ('Confirmed', 'Checked In') ORDER BY check_in_date ASC LIMIT 25"
                    ),
                    {"org": org_id, "pid": prop_id},
                )
            ).mappings().all()
            payload = {"stays": [{k: (v.isoformat() if isinstance(v, date) else v) for k, v in dict(r).items()} for r in arr]}
        elif tname == "create_maintenance_ticket":
            perms = ROLE_PERMISSIONS.get(ctx.role, [])
            if "*" not in perms and "operations:maintenance" not in perms:
                raise HTTPException(status_code=403, detail="Role lacks operations:maintenance permission")
            rn = str(args.get("roomNumber") or "").strip()
            title = str(args.get("title") or "").strip()
            if not rn or not title:
                raise HTTPException(status_code=422, detail="roomNumber and title are required")
            mt_seq = (await session.execute(text("SELECT nextval('ops.maintenance_code_seq')"))).scalar()
            code = f"MT-{mt_seq}"
            await session.execute(
                text(
                    """
                    INSERT INTO ops.maintenance_tickets (
                        organization_id, property_id, code, room_number, title,
                        description, priority, status, blocks_room, reported_by
                    )
                    VALUES (:org, :pid, :code, :rm, :tt, 'Created via VORWIK MCP Gateway', :pr, 'Open', FALSE, :by)
                    """
                ),
                {"org": org_id, "pid": prop_id, "code": code, "rm": rn, "tt": title[:180], "pr": str(args.get("priority") or "Normal"), "by": ctx.email},
            )
            await session.commit()
            payload = {"ticketCode": code, "roomNumber": rn, "title": title, "status": "Open"}
        else:
            raise HTTPException(status_code=404, detail=f"Unknown MCP tool: {tname}")

        return {
            "jsonrpc": "2.0",
            "id": body.id,
            "result": {"content": [{"type": "text", "text": json.dumps(payload)}], "structuredContent": payload},
        }

    raise HTTPException(status_code=400, detail=f"Unsupported MCP method: {body.method}")


# ---------------------------------------------------------------------------
# 4. Scheduled Night Audit Cron Hook (/api/v1/night-audit/cron-run)
# ---------------------------------------------------------------------------
@router.post("/api/v1/night-audit/cron-run")
async def cron_run_night_audit(
    x_cron_secret: str | None = Header(default=None, alias="X-Cron-Secret"),
    authorization: str | None = Header(default=None, alias="Authorization"),
    session: AsyncSession = Depends(get_db_session),
):
    """Idempotent Night Audit cron hook secured by CRON_SECRET (or Superadmin/Owner token)."""
    expected = os.environ.get("CRON_SECRET", "").strip()
    authorized_by_secret = bool(expected and x_cron_secret and hmac.compare_digest(x_cron_secret, expected))
    if not authorized_by_secret:
        if not authorization:
            raise HTTPException(status_code=401, detail="Missing X-Cron-Secret or Bearer token")
        # Fallback: validate JWT Owner/Superadmin when called interactively from Admin UI
        from vorvik_shared.security import decode_access_token
        token = authorization.removeprefix("Bearer ").strip()
        claims = decode_access_token(token)
        if claims.get("role") not in ("Owner", "Superadmin"):
            raise HTTPException(status_code=403, detail="Only CRON_SECRET or Owner/Superadmin may trigger cron audit")

    props = (
        await session.execute(text("SELECT id, organization_id, name, business_date FROM prop.properties"))
    ).mappings().all()
    already_closed = 0
    ready_to_close = 0
    for p in props:
        bdate = p["business_date"] or date.today()
        done = (
            await session.execute(
                text("SELECT 1 FROM ops.night_audit_runs WHERE property_id = :pid AND business_date = :bd LIMIT 1"),
                {"pid": str(p["id"]), "bd": bdate},
            )
        ).first()
        if done:
            already_closed += 1
        else:
            ready_to_close += 1
    return {
        "status": "checked",
        "propertiesScanned": len(props),
        "alreadyClosedToday": already_closed,
        "pendingAuditCount": ready_to_close,
    }
