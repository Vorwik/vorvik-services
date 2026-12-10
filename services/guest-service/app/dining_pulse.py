"""Phase 10 Router (hosted in guest-service): In-Stay Pulse, AI Menu/Buffet Voting & Google OAuth."""

from __future__ import annotations

import json
import os
import secrets
import urllib.parse
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID, uuid4

import httpx
from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.database import get_db_session, set_tenant_rls_context
from vorvik_shared.domain import write_outbox_event
from vorvik_shared.entitlements import require_feature
from vorvik_shared.security import TenantContext, require_permission
from vorvik_shared.vision_ai import extract_menu_dishes

router = APIRouter(tags=["pulse-dining-google"])

ISSUE_TO_DEPT: dict[str, tuple[str, str]] = {
    "ac_temp": ("maintenance", "room_comfort"),
    "housekeeping": ("housekeeping", "cleanliness"),
    "wifi": ("maintenance", "wifi"),
    "food": ("fnb", "food"),
    "noise": ("reception", "room_comfort"),
    "service": ("reception", "service"),
}


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    return forwarded or (request.client.host if request.client else "unknown")


class PulseSubmitRequest(BaseModel):
    mood: str = Field(pattern="^(happy|okay|fix)$")
    issues: list[str] = Field(default_factory=list)
    note: str = Field(default="", max_length=1500)
    roomNumber: str = Field(default="", max_length=32)
    guestName: str = Field(default="In-House Guest", max_length=160)
    language: str = Field(default="en", max_length=16)


class ParseMenuRequest(BaseModel):
    imageBase64: str | None = None
    mimeType: str = Field(default="image/jpeg", max_length=64)
    rawText: str = Field(default="", max_length=12000)
    defaultSession: str = Field(default="breakfast", max_length=24)


class DishCreateItem(BaseModel):
    name: str = Field(min_length=2, max_length=180)
    mealSession: str = Field(default="breakfast", max_length=24)
    category: str = Field(default="Main", max_length=80)
    priceLabel: str = Field(default="Included", max_length=32)
    dietaryTags: list[str] = Field(default_factory=list)


class BulkPublishDishesRequest(BaseModel):
    propertyId: str | None = None
    dishes: list[DishCreateItem] = Field(min_length=1, max_length=100)


class DishVoteItem(BaseModel):
    dishId: str
    isFavourite: bool = False
    thumbs: str = Field(default="", pattern="^(|up|down)$")
    issueTags: list[str] = Field(default_factory=list)


class SubmitDiningVotesRequest(BaseModel):
    mealSession: str = Field(default="breakfast", max_length=24)
    roomNumber: str = Field(default="", max_length=32)
    language: str = Field(default="en", max_length=16)
    votes: list[DishVoteItem] = Field(min_length=1, max_length=50)


async def _resolve_property_by_slug(session: AsyncSession, slug: str) -> dict[str, Any]:
    row = (
        await session.execute(
            text(
                """
                SELECT id, organization_id, name, slug, city, country,
                       COALESCE(google_review_url, '') AS google_review_url
                FROM prop.properties
                WHERE LOWER(slug) = LOWER(:slug)
                LIMIT 1
                """
            ),
            {"slug": slug.strip()},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Property not found.")
    return dict(row)


async def _resolve_org_property(
    session: AsyncSession, org_id: str, property_id: str | None
) -> dict[str, Any]:
    if property_id:
        row = (
            await session.execute(
                text("SELECT id, name, slug FROM prop.properties WHERE organization_id = :org AND id = :pid"),
                {"org": org_id, "pid": property_id},
            )
        ).mappings().first()
    else:
        row = (
            await session.execute(
                text("SELECT id, name, slug FROM prop.properties WHERE organization_id = :org ORDER BY created_at ASC LIMIT 1"),
                {"org": org_id},
            )
        ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Property not found.")
    return dict(row)


# ---------------------------------------------------------------------------
# PHASE 1: PUBLIC IN-STAY PULSE CHECK (Settle angry guests before checkout!)
# ---------------------------------------------------------------------------


@router.get("/api/v1/public/pulse/{slug}")
async def get_public_pulse_config(slug: str, session: AsyncSession = Depends(get_db_session)):
    prop = await _resolve_property_by_slug(session, slug)
    return {
        "propertyId": str(prop["id"]),
        "propertyName": prop["name"],
        "slug": prop["slug"],
        "location": ", ".join(p for p in (prop["city"], prop["country"]) if p),
        "supportedLanguages": ["en", "si", "ta"],
    }


@router.post("/api/v1/public/pulse/{slug}", status_code=status.HTTP_201_CREATED)
async def submit_public_pulse(
    slug: str,
    body: PulseSubmitRequest,
    session: AsyncSession = Depends(get_db_session),
):
    prop = await _resolve_property_by_slug(session, slug)
    org_id = str(prop["organization_id"])
    prop_id = str(prop["id"])
    await set_tenant_rls_context(session, org_id)

    pulse_id = str(uuid4())
    linked_task_code = ""
    linked_hk_code = ""
    linked_mt_code = ""

    # If guest is unhappy or neutral ("fix" / "okay"), immediately create Urgent In-House Recovery Task!
    if body.mood in ("fix", "okay"):
        first_issue = (body.issues[0].lower().replace(" ", "_").replace("/", "_") if body.issues else "service")
        dept, aspect = ISSUE_TO_DEPT.get(first_issue, ("reception", "service"))
        room_lbl = body.roomNumber.strip() or "In-House"
        issues_txt = ", ".join(body.issues) if body.issues else "General Stay Concern"
        summary_comment = f"[IN-STAY PULSE: {body.mood.upper()}] Issues: {issues_txt}. {body.note.strip()}".strip()

        # Also create a feedback entry linked to the recovery task so it appears seamlessly in /reputation
        fb_id = str(uuid4())
        rating_val = 2 if body.mood == "fix" else 3
        await session.execute(
            text(
                """
                INSERT INTO rep.feedback_entries (
                    id, organization_id, property_id, source, guest_name,
                    room_number, rating, comment, detected_language,
                    overall_sentiment, sentiment_score, confidence,
                    needs_human_review, complaint_slugs, ai_provider, ai_model
                )
                VALUES (
                    :id, :org, :pid, 'in_stay_pulse', :gn,
                    :rm, :rat, :cmt, :lang,
                    'negative', -0.800, 0.950,
                    FALSE, CAST(:cslugs AS jsonb), 'builtin', 'vorwik-pulse-v1'
                )
                """
            ),
            {
                "id": fb_id,
                "org": org_id,
                "pid": prop_id,
                "gn": body.guestName.strip() or "In-House Guest",
                "rm": body.roomNumber.strip(),
                "rat": rating_val,
                "cmt": summary_comment,
                "lang": body.language if body.language in ("en", "si", "ta") else "en",
                "cslugs": json.dumps([f"in_stay_{first_issue}"]),
            },
        )

        # Bridge into ops.housekeeping_tasks / ops.maintenance_tickets
        suffix = secrets.token_hex(3).upper()
        try:
            if dept == "housekeeping":
                linked_hk_code = f"HK-P{suffix}"
                await session.execute(
                    text(
                        """
                        INSERT INTO ops.housekeeping_tasks (
                            id, organization_id, property_id, code, room, room_type,
                            task_type, subtitle, priority, status, category
                        )
                        VALUES (
                            :id, :org, :pid, :code, :room, 'In-Stay Recovery',
                            :tt, :sub, 'Urgent', 'Pending', 'Recovery'
                        )
                        """
                    ),
                    {
                        "id": str(uuid4()),
                        "org": org_id,
                        "pid": prop_id,
                        "code": linked_hk_code,
                        "room": room_lbl,
                        "tt": f"In-Stay Pulse: {issues_txt}"[:155],
                        "sub": (body.note.strip() or "Guest requested immediate in-room attention")[:155],
                    },
                )
            elif dept == "maintenance":
                linked_mt_code = f"MT-P{suffix}"
                await session.execute(
                    text(
                        """
                        INSERT INTO ops.maintenance_tickets (
                            id, organization_id, property_id, code, room_number,
                            title, description, priority, status, blocks_room, reported_by
                        )
                        VALUES (
                            :id, :org, :pid, :code, :room,
                            :title, :desc, 'Urgent', 'Open', FALSE, 'In-Stay Guest Pulse'
                        )
                        """
                    ),
                    {
                        "id": str(uuid4()),
                        "org": org_id,
                        "pid": prop_id,
                        "code": linked_mt_code,
                        "room": room_lbl,
                        "title": f"In-Stay Pulse: {issues_txt}"[:155],
                        "desc": (body.note.strip() or "Guest reported an urgent in-room issue via Pulse QR")[:800],
                    },
                )
        except Exception:
            pass

        linked_task_code = f"PLS-{suffix}"
        await session.execute(
            text(
                """
                INSERT INTO rep.recovery_tasks (
                    id, organization_id, property_id, feedback_id, code,
                    department, aspect, complaint_slug, title, recommended_action,
                    room_number, priority, severity_score, recurrence_count,
                    status, linked_hk_code, linked_mt_code
                )
                VALUES (
                    :id, :org, :pid, :fid, :code,
                    :dept, :asp, :cslug, :title, :act,
                    :rm, :prio, 4, 1,
                    'open', :hk, :mt
                )
                """
            ),
            {
                "id": str(uuid4()),
                "org": org_id,
                "pid": prop_id,
                "fid": fb_id,
                "code": linked_task_code,
                "dept": dept,
                "asp": aspect,
                "cslug": f"in_stay_{first_issue}",
                "title": f"In-Stay Alert ({room_lbl}): {issues_txt}"[:195],
                "act": "Contact or visit guest immediately while in-house to resolve before checkout.",
                "rm": body.roomNumber.strip(),
                "prio": "urgent" if body.mood == "fix" else "high",
                "hk": linked_hk_code,
                "mt": linked_mt_code,
            },
        )

    await session.execute(
        text(
            """
            INSERT INTO rep.pulse_checks (
                id, organization_id, property_id, room_number, guest_name,
                mood, issues, note, language, linked_task_code, linked_hk_code, linked_mt_code
            )
            VALUES (
                :id, :org, :pid, :rm, :gn,
                :mood, CAST(:issues AS jsonb), :note, :lang, :tc, :hk, :mt
            )
            """
        ),
        {
            "id": pulse_id,
            "org": org_id,
            "pid": prop_id,
            "rm": body.roomNumber.strip(),
            "gn": body.guestName.strip() or "In-House Guest",
            "mood": body.mood,
            "issues": json.dumps(body.issues),
            "note": body.note.strip(),
            "lang": body.language,
            "tc": linked_task_code,
            "hk": linked_hk_code,
            "mt": linked_mt_code,
        },
    )
    await write_outbox_event(
        session,
        organization_id=UUID(org_id),
        property_id=UUID(prop_id),
        aggregate_type="in_stay_pulse",
        aggregate_id=UUID(pulse_id),
        event_type="reputation.pulse_received",
        payload={"mood": body.mood, "room": body.roomNumber.strip(), "taskCode": linked_task_code},
    )
    await session.commit()
    return {
        "submitted": True,
        "pulseId": pulse_id,
        "mood": body.mood,
        "alertDispatched": bool(linked_task_code),
        "taskCode": linked_task_code,
        "linkedHkCode": linked_hk_code,
        "linkedMtCode": linked_mt_code,
    }


# ---------------------------------------------------------------------------
# PHASE 2: PUBLIC BUFFET & DINING DISH VOTING + LIVE F&B ALERTS
# ---------------------------------------------------------------------------


@router.get("/api/v1/public/dining/{slug}")
async def get_public_dining_menu(
    slug: str,
    session_name: str | None = Query(default=None, alias="session"),
    session: AsyncSession = Depends(get_db_session),
):
    prop = await _resolve_property_by_slug(session, slug)
    org_id = str(prop["organization_id"])
    await set_tenant_rls_context(session, org_id)

    params: dict[str, Any] = {"org": org_id, "pid": str(prop["id"])}
    sess_sql = ""
    if session_name and session_name.lower() in ("breakfast", "lunch", "dinner"):
        sess_sql = "AND meal_session = :ms"
        params["ms"] = session_name.lower()

    rows = (
        await session.execute(
            text(
                f"""
                SELECT id, name, meal_session, category, price_label, dietary_tags
                FROM rep.dining_dishes
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE {sess_sql}
                ORDER BY meal_session ASC, created_at ASC
                """
            ),
            params,
        )
    ).mappings().all()

    return {
        "propertyId": str(prop["id"]),
        "propertyName": prop["name"],
        "slug": prop["slug"],
        "dishes": [
            {
                "id": str(r["id"]),
                "name": r["name"],
                "mealSession": r["meal_session"],
                "category": r["category"],
                "priceLabel": r["price_label"],
                "dietaryTags": r["dietary_tags"] or [],
            }
            for r in rows
        ],
    }


@router.post("/api/v1/public/dining/{slug}/vote", status_code=status.HTTP_201_CREATED)
async def submit_dining_votes(
    slug: str,
    body: SubmitDiningVotesRequest,
    session: AsyncSession = Depends(get_db_session),
):
    prop = await _resolve_property_by_slug(session, slug)
    org_id = str(prop["organization_id"])
    prop_id = str(prop["id"])
    await set_tenant_rls_context(session, org_id)

    recorded = 0
    alerts_triggered: list[str] = []

    for v in body.votes:
        dish = (
            await session.execute(
                text(
                    """
                    SELECT id, name, meal_session
                    FROM rep.dining_dishes
                    WHERE organization_id = :org AND property_id = :pid AND id = :did
                    """
                ),
                {"org": org_id, "pid": prop_id, "did": v.dishId},
            )
        ).mappings().first()
        if not dish:
            continue

        await session.execute(
            text(
                """
                INSERT INTO rep.dish_votes (
                    id, organization_id, property_id, dish_id, meal_session,
                    is_favourite, thumbs, issue_tags, room_number, language
                )
                VALUES (
                    :id, :org, :pid, :did, :ms,
                    :fav, :th, CAST(:tags AS jsonb), :rm, :lang
                )
                """
            ),
            {
                "id": str(uuid4()),
                "org": org_id,
                "pid": prop_id,
                "did": v.dishId,
                "ms": dish["meal_session"],
                "fav": v.isFavourite,
                "th": v.thumbs,
                "tags": json.dumps(v.issueTags[:6]),
                "rm": body.roomNumber.strip(),
                "lang": body.language,
            },
        )
        recorded += 1

        # Live Buffet Alert: if 2+ guests flag "Needs refill" or "Too cold" on this dish within 30 mins
        urgent_tags = [t for t in v.issueTags if t.lower() in ("needs refill", "too cold")]
        if urgent_tags:
            recent_cnt = (
                await session.execute(
                    text(
                        """
                        SELECT COUNT(*) FROM rep.dish_votes
                        WHERE organization_id = :org AND property_id = :pid AND dish_id = :did
                          AND created_at >= NOW() - INTERVAL '30 minutes'
                          AND (issue_tags @> '["Needs refill"]'::jsonb OR issue_tags @> '["Too cold"]'::jsonb)
                        """
                    ),
                    {"org": org_id, "pid": prop_id, "did": v.dishId},
                )
            ).scalar() or 0

            if int(recent_cnt) >= 2:
                # Avoid duplicate open alert for same dish in last 30 mins
                slug_key = f"buffet_{str(dish['id'])[:8]}"
                existing_alert = (
                    await session.execute(
                        text(
                            """
                            SELECT id FROM rep.recovery_tasks
                            WHERE organization_id = :org AND property_id = :pid
                              AND complaint_slug = :cslug AND status IN ('open', 'in_progress')
                              AND created_at >= NOW() - INTERVAL '30 minutes'
                            LIMIT 1
                            """
                        ),
                        {"org": org_id, "pid": prop_id, "cslug": slug_key},
                    )
                ).first()
                if not existing_alert:
                    fb_id = str(uuid4())
                    issue_str = ", ".join(urgent_tags)
                    await session.execute(
                        text(
                            """
                            INSERT INTO rep.feedback_entries (
                                id, organization_id, property_id, source, guest_name,
                                rating, comment, detected_language, overall_sentiment,
                                sentiment_score, confidence, complaint_slugs, ai_provider, ai_model
                            )
                            VALUES (
                                :id, :org, :pid, 'buffet_qr', 'Buffet Guests',
                                2, :cmt, 'en', 'negative', -0.700, 0.950,
                                CAST(:cslugs AS jsonb), 'builtin', 'vorwik-buffet-v1'
                            )
                            """
                        ),
                        {
                            "id": fb_id,
                            "org": org_id,
                            "pid": prop_id,
                            "cmt": f"Live Buffet Alert: {recent_cnt} guests flagged '{dish['name']}' as {issue_str}.",
                            "cslugs": json.dumps([slug_key]),
                        },
                    )
                    tcode = f"BUF-{secrets.token_hex(3).upper()}"
                    await session.execute(
                        text(
                            """
                            INSERT INTO rep.recovery_tasks (
                                id, organization_id, property_id, feedback_id, code,
                                department, aspect, complaint_slug, title, recommended_action,
                                priority, severity_score, recurrence_count, status
                            )
                            VALUES (
                                :id, :org, :pid, :fid, :code,
                                'fnb', 'food', :cslug, :title, :act,
                                'urgent', 4, :rc, 'open'
                            )
                            """
                        ),
                        {
                            "id": str(uuid4()),
                            "org": org_id,
                            "pid": prop_id,
                            "fid": fb_id,
                            "code": tcode,
                            "cslug": slug_key,
                            "title": f"Buffet Alert: '{dish['name']}' ({issue_str})"[:195],
                            "act": f"Check buffet chafing dish temperature and replenish '{dish['name']}' immediately.",
                            "rc": int(recent_cnt),
                        },
                    )
                    alerts_triggered.append(tcode)

    await session.commit()
    return {
        "submitted": True,
        "votesRecorded": recorded,
        "liveBuffetAlertsTriggered": alerts_triggered,
    }


# ---------------------------------------------------------------------------
# PHASE 2 STAFF APIs: AI MENU PARSER, DISH PUBLISHING & CHEF LEADERBOARD
# ---------------------------------------------------------------------------


@router.post("/api/v1/reputation/dining/parse-menu")
async def parse_menu_with_ai(
    body: ParseMenuRequest,
    ctx: TenantContext = Depends(require_permission("guests:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await require_feature(session, str(ctx.organization_id), "reputation_intelligence")
    if not body.imageBase64 and not body.rawText.strip():
        raise HTTPException(status_code=400, detail="Provide a menu image/PDF or pasted menu text.")
    return await extract_menu_dishes(
        image_base64=body.imageBase64,
        mime_type=body.mimeType,
        raw_text=body.rawText,
        default_session=body.defaultSession.lower() if body.defaultSession.lower() in ("breakfast", "lunch", "dinner") else "breakfast",
    )


@router.get("/api/v1/reputation/dining/dishes")
async def list_dining_dishes(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("guests:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await require_feature(session, str(ctx.organization_id), "reputation_intelligence")
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_org_property(session, str(ctx.organization_id), property_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT id, name, meal_session, category, price_label, dietary_tags, is_active, created_at
                FROM rep.dining_dishes
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                ORDER BY meal_session ASC, created_at DESC
                """
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "name": r["name"],
            "mealSession": r["meal_session"],
            "category": r["category"],
            "priceLabel": r["price_label"],
            "dietaryTags": r["dietary_tags"] or [],
            "isActive": bool(r["is_active"]),
        }
        for r in rows
    ]


@router.post("/api/v1/reputation/dining/dishes/bulk", status_code=status.HTTP_201_CREATED)
async def bulk_publish_dishes(
    body: BulkPublishDishesRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("guests:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await require_feature(session, str(ctx.organization_id), "reputation_intelligence")
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_org_property(session, str(ctx.organization_id), body.propertyId)

    created = []
    for item in body.dishes:
        did = str(uuid4())
        sess = item.mealSession.lower() if item.mealSession.lower() in ("breakfast", "lunch", "dinner") else "breakfast"
        await session.execute(
            text(
                """
                INSERT INTO rep.dining_dishes (
                    id, organization_id, property_id, name, meal_session,
                    category, price_label, dietary_tags, is_active
                )
                VALUES (
                    :id, :org, :pid, :name, :ms,
                    :cat, :price, CAST(:tags AS jsonb), TRUE
                )
                """
            ),
            {
                "id": did,
                "org": str(ctx.organization_id),
                "pid": str(prop["id"]),
                "name": item.name.strip(),
                "ms": sess,
                "cat": item.category.strip() or "Main",
                "price": item.priceLabel.strip() or "Included",
                "tags": json.dumps(item.dietaryTags[:5]),
            },
        )
        created.append({"id": did, "name": item.name.strip(), "mealSession": sess})

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop["id"],
        action="reputation.dining_dishes_published",
        entity_ref=f"property:{prop['id']}",
        ip_address=_client_ip(request),
        metadata={"count": len(created)},
    )
    await session.commit()
    return {"publishedCount": len(created), "dishes": created}


@router.delete("/api/v1/reputation/dining/dishes/{dish_id}")
async def delete_dining_dish(
    dish_id: str,
    ctx: TenantContext = Depends(require_permission("guests:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await require_feature(session, str(ctx.organization_id), "reputation_intelligence")
    await set_tenant_rls_context(session, ctx.organization_id)
    res = await session.execute(
        text("UPDATE rep.dining_dishes SET is_active = FALSE WHERE id = :did AND organization_id = :org"),
        {"did": dish_id, "org": str(ctx.organization_id)},
    )
    if (res.rowcount or 0) == 0:
        raise HTTPException(status_code=404, detail="Dish not found.")
    await session.commit()
    return {"deleted": True, "id": dish_id}


@router.get("/api/v1/reputation/dining/leaderboard")
async def get_dining_leaderboard(
    property_id: str | None = Query(default=None),
    days: int = Query(default=7, ge=1, le=90),
    ctx: TenantContext = Depends(require_permission("guests:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await require_feature(session, str(ctx.organization_id), "reputation_intelligence")
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_org_property(session, str(ctx.organization_id), property_id)
    since = datetime.now(timezone.utc) - timedelta(days=days)

    rows = (
        await session.execute(
            text(
                """
                SELECT
                    d.id AS dish_id,
                    d.name,
                    d.meal_session,
                    d.category,
                    COUNT(v.id) AS total_votes,
                    COUNT(v.id) FILTER (WHERE v.is_favourite = TRUE) AS fav_votes,
                    COUNT(v.id) FILTER (WHERE v.thumbs = 'up') AS up_votes,
                    COUNT(v.id) FILTER (WHERE v.thumbs = 'down') AS down_votes
                FROM rep.dining_dishes d
                LEFT JOIN rep.dish_votes v
                    ON v.dish_id = d.id AND v.organization_id = :org AND v.created_at >= :since
                WHERE d.organization_id = :org AND d.property_id = :pid AND d.is_active = TRUE
                GROUP BY d.id, d.name, d.meal_session, d.category
                ORDER BY fav_votes DESC, up_votes DESC
                """
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"]), "since": since},
        )
    ).mappings().all()

    scored = []
    for r in rows:
        tot = int(r["total_votes"] or 0)
        fav = int(r["fav_votes"] or 0)
        up = int(r["up_votes"] or 0)
        down = int(r["down_votes"] or 0)
        pos_pct = round(((up + fav) / max(1, up + fav + down)) * 100) if (up + fav + down) > 0 else 0
        scored.append(
            {
                "dishId": str(r["dish_id"]),
                "name": r["name"],
                "mealSession": r["meal_session"],
                "category": r["category"],
                "totalVotes": tot,
                "favouriteVotes": fav,
                "upVotes": up,
                "downVotes": down,
                "positivePct": pos_pct,
            }
        )

    top_favourites = [x for x in scored if x["totalVotes"] > 0][:6]
    lowest_rated = sorted([x for x in scored if x["downVotes"] > 0], key=lambda x: (-x["downVotes"], x["positivePct"]))[:6]

    alert_rows = (
        await session.execute(
            text(
                """
                SELECT id, code, title, status, created_at
                FROM rep.recovery_tasks
                WHERE organization_id = :org AND property_id = :pid
                  AND complaint_slug LIKE 'buffet_%'
                  AND status IN ('open', 'in_progress')
                ORDER BY created_at DESC
                LIMIT 5
                """
            ),
            {"org": str(ctx.organization_id), "pid": str(prop["id"])},
        )
    ).mappings().all()

    return {
        "windowDays": days,
        "totalVotes": sum(x["totalVotes"] for x in scored),
        "topFavourites": top_favourites,
        "lowestRated": lowest_rated,
        "liveBuffetAlerts": [
            {
                "id": str(a["id"]),
                "code": a["code"],
                "title": a["title"],
                "status": a["status"],
                "createdAt": a["created_at"].isoformat() if a["created_at"] else None,
            }
            for a in alert_rows
        ],
    }


# ---------------------------------------------------------------------------
# PHASE 4: OFFICIAL GOOGLE BUSINESS PROFILE (GBP) OAUTH SCAFFOLDING
# ---------------------------------------------------------------------------


@router.get("/api/v1/reputation/google/status")
async def get_google_gbp_status(
    ctx: TenantContext = Depends(require_permission("guests:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await require_feature(session, str(ctx.organization_id), "reputation_intelligence")
    await set_tenant_rls_context(session, ctx.organization_id)
    oauth_ready = bool(os.getenv("GOOGLE_CLIENT_ID") and os.getenv("GOOGLE_CLIENT_SECRET"))
    conn = (
        await session.execute(
            text(
                """
                SELECT id, display_name, external_location_id, status, last_synced_at
                FROM rep.source_connections
                WHERE organization_id = :org AND provider = 'google_business_api'
                ORDER BY updated_at DESC
                LIMIT 1
                """
            ),
            {"org": str(ctx.organization_id)},
        )
    ).mappings().first()

    return {
        "oauthConfigured": oauth_ready,
        "connected": bool(conn and conn["status"] == "connected"),
        "connection": (
            {
                "id": str(conn["id"]),
                "displayName": conn["display_name"],
                "externalLocationId": conn["external_location_id"],
                "status": conn["status"],
                "lastSyncedAt": conn["last_synced_at"].isoformat() if conn["last_synced_at"] else None,
            }
            if conn
            else None
        ),
        "setupGuide": (
            "Ready to connect via official Google Business Profile OAuth."
            if oauth_ready
            else "Add GOOGLE_CLIENT_ID and GOOGLE_CLIENT_SECRET after Google Cloud GBP API approval to enable one-click OAuth sync."
        ),
    }


@router.get("/api/v1/reputation/google/connect-url")
async def get_google_connect_url(
    ctx: TenantContext = Depends(require_permission("property:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await require_feature(session, str(ctx.organization_id), "reputation_intelligence")
    client_id = os.getenv("GOOGLE_CLIENT_ID", "").strip()
    redirect_uri = os.getenv("GOOGLE_REDIRECT_URI", "https://api.vorwik.com/api/v1/reputation/google/callback").strip()
    if not client_id:
        raise HTTPException(
            status_code=503,
            detail="Google Business Profile OAuth credentials (GOOGLE_CLIENT_ID / GOOGLE_CLIENT_SECRET) are not configured yet on the server.",
        )
    state_token = f"{ctx.organization_id}:{secrets.token_urlsafe(16)}"
    params = urllib.parse.urlencode(
        {
            "client_id": client_id,
            "redirect_uri": redirect_uri,
            "response_type": "code",
            "scope": "https://www.googleapis.com/auth/business.manage",
            "access_type": "offline",
            "prompt": "consent",
            "state": state_token,
        }
    )
    return {"authorizeUrl": f"https://accounts.google.com/o/oauth2/v2/auth?{params}"}
