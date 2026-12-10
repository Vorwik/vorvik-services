"""VORWIK Reputation Intelligence & Review-to-Recovery API Router (hosted in guest-service)."""

from __future__ import annotations

import json
import secrets
from datetime import date, datetime, timedelta, timezone
from typing import Any
from uuid import UUID, uuid4

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.database import get_db_session, set_tenant_rls_context
from vorvik_shared.domain import write_outbox_event
from vorvik_shared.entitlements import require_feature
from vorvik_shared.reputation_ai import (
    ASPECTS,
    ASPECT_TO_DEPARTMENT,
    analyze_feedback,
    draft_guest_response,
)
from vorvik_shared.security import ROLE_PERMISSIONS, TenantContext, require_auth, require_permission

router = APIRouter(tags=["reputation"])

ALLOWED_EXTERNAL_PROVIDERS = {
    "google_business_api",
    "tripadvisor_partner_api",
    "booking_connectivity_api",
    "authorized_csv_import",
}


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    return forwarded or (request.client.host if request.client else "unknown")


def _has_any_permission(ctx: TenantContext, perms: set[str]) -> bool:
    role_perms = ROLE_PERMISSIONS.get(ctx.role, set())
    if "*" in role_perms:
        return True
    return bool(role_perms & perms)


class PublicFeedbackSubmitRequest(BaseModel):
    rating: int = Field(ge=1, le=5)
    comment: str = Field(default="", max_length=4000)
    guestName: str = Field(default="", max_length=160)
    guestEmail: str = Field(default="", max_length=255)
    guestPhone: str = Field(default="", max_length=64)
    isAnonymous: bool = False
    roomNumber: str = Field(default="", max_length=32)
    reservationCode: str = Field(default="", max_length=40)
    stayDate: str | None = None
    idempotencyKey: str | None = Field(default=None, max_length=128)


class ManualReviewCreateRequest(BaseModel):
    propertyId: str | None = None
    source: str = Field(default="manual_entry", max_length=32)
    externalId: str | None = Field(default=None, max_length=128)
    idempotencyKey: str | None = Field(default=None, max_length=128)
    guestName: str = Field(default="Walk-in / Direct Guest", max_length=160)
    guestEmail: str = Field(default="", max_length=255)
    guestPhone: str = Field(default="", max_length=64)
    isAnonymous: bool = False
    roomNumber: str = Field(default="", max_length=32)
    reservationCode: str = Field(default="", max_length=40)
    stayDate: str | None = None
    rating: int = Field(ge=1, le=5)
    comment: str = Field(default="", max_length=4000)
    spawnOpsTickets: bool = True


class BatchReviewItem(BaseModel):
    externalId: str | None = Field(default=None, max_length=128)
    guestName: str = Field(default="Google Reviewer", max_length=160)
    rating: int = Field(ge=1, le=5)
    comment: str = Field(default="", max_length=4000)
    stayDate: str | None = None


class BatchImportReviewsRequest(BaseModel):
    propertyId: str | None = None
    source: str = Field(default="google_takeout_import", max_length=32)
    reviews: list[BatchReviewItem] = Field(min_length=1, max_length=100)


class AspectOverrideItem(BaseModel):
    aspect: str
    sentiment: str  # positive | negative | neutral


class HumanCorrectionRequest(BaseModel):
    overallSentiment: str | None = None  # positive | negative | neutral | mixed
    needsHumanReview: bool = False
    correctionNote: str = Field(default="", max_length=1000)
    aspects: list[AspectOverrideItem] | None = None


class CreateRecoveryTaskRequest(BaseModel):
    feedbackId: str
    department: str = Field(default="management", max_length=32)
    aspect: str = Field(default="service", max_length=32)
    title: str = Field(min_length=3, max_length=200)
    recommendedAction: str = Field(default="", max_length=1000)
    roomNumber: str = Field(default="", max_length=32)
    priority: str = Field(default="medium", max_length=16)
    assignedStaff: str = Field(default="", max_length=160)
    spawnOpsTicket: bool = True


class UpdateRecoveryTaskRequest(BaseModel):
    status: str | None = None  # open | in_progress | resolved | dismissed
    priority: str | None = None
    assignedStaff: str | None = None
    resolutionNotes: str | None = None


class DraftResponseRequest(BaseModel):
    language: str | None = None  # en | si | ta
    tone: str = Field(default="warm_professional", max_length=24)
    customText: str | None = Field(default=None, max_length=4000)


class ApproveResponseRequest(BaseModel):
    approvedText: str | None = Field(default=None, max_length=4000)
    publishedChannel: str = Field(default="manual_copy", max_length=32)


class SourceConnectionCreateRequest(BaseModel):
    propertyId: str | None = None
    provider: str = Field(min_length=3, max_length=40)
    displayName: str = Field(min_length=2, max_length=140)
    externalLocationId: str = Field(default="", max_length=160)
    authMode: str = Field(default="authorized_api", max_length=32)


class RetentionPolicyUpdateRequest(BaseModel):
    piiRetentionDays: int = Field(ge=30, le=3650, default=365)
    autoAnonymizeGuest: bool = False
    requireHumanReply: bool = True
    allowAnonymousQr: bool = True
    privacyNotice: str = Field(default="", max_length=1000)


class AnonymizeRequest(BaseModel):
    reviewId: str | None = None
    olderThanDays: int | None = Field(default=None, ge=0, le=3650)


async def _resolve_default_property(
    session: AsyncSession, org_id: str, property_id: str | None
) -> dict[str, Any]:
    if property_id:
        row = (
            await session.execute(
                text(
                    """
                    SELECT id, name, slug, currency, city, country
                    FROM prop.properties
                    WHERE organization_id = :org AND id = :pid
                    """
                ),
                {"org": org_id, "pid": property_id},
            )
        ).mappings().first()
    else:
        row = (
            await session.execute(
                text(
                    """
                    SELECT id, name, slug, currency, city, country
                    FROM prop.properties
                    WHERE organization_id = :org
                    ORDER BY created_at ASC
                    LIMIT 1
                    """
                ),
                {"org": org_id},
            )
        ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Property not found for this organization.")
    return dict(row)


async def _get_prior_recurrence(
    session: AsyncSession, org_id: str, property_id: str
) -> dict[str, int]:
    rows = (
        await session.execute(
            text(
                """
                SELECT complaint_slug, COUNT(*) AS cnt
                FROM rep.recovery_tasks
                WHERE organization_id = :org
                  AND property_id = :pid
                  AND complaint_slug <> ''
                  AND created_at >= NOW() - INTERVAL '30 days'
                GROUP BY complaint_slug
                """
            ),
            {"org": org_id, "pid": property_id},
        )
    ).mappings().all()
    return {str(r["complaint_slug"]): int(r["cnt"]) for r in rows}


async def _spawn_ops_ticket_if_applicable(
    session: AsyncSession,
    *,
    org_id: str,
    property_id: str,
    department: str,
    room_number: str,
    title: str,
    recommended_action: str,
    priority: str,
    reported_by: str,
) -> tuple[str, str]:
    """Bridge Review-to-Recovery directly into ops.housekeeping_tasks or ops.maintenance_tickets."""
    prio_title = {"urgent": "Urgent", "high": "High", "medium": "Normal", "low": "Low"}.get(
        priority.lower(), "Normal"
    )
    room_label = room_number.strip() or "General"
    suffix = secrets.token_hex(3).upper()

    try:
        if department == "housekeeping":
            hk_code = f"HK-R{suffix}"
            await session.execute(
                text(
                    """
                    INSERT INTO ops.housekeeping_tasks (
                        id, organization_id, property_id, code, room, room_type,
                        task_type, subtitle, priority, assigned_staff, status, category
                    )
                    VALUES (
                        :id, :org, :pid, :code, :room, 'Guest Recovery',
                        :tt, :sub, :prio, NULL, 'Pending', 'Recovery'
                    )
                    """
                ),
                {
                    "id": str(uuid4()),
                    "org": org_id,
                    "pid": property_id,
                    "code": hk_code,
                    "room": room_label,
                    "tt": title[:155],
                    "sub": f"AI Review Recovery · {recommended_action[:120]}",
                    "prio": prio_title,
                },
            )
            return hk_code, ""

        if department == "maintenance":
            mt_code = f"MT-R{suffix}"
            await session.execute(
                text(
                    """
                    INSERT INTO ops.maintenance_tickets (
                        id, organization_id, property_id, code, room_number,
                        title, description, priority, status, blocks_room, reported_by
                    )
                    VALUES (
                        :id, :org, :pid, :code, :room,
                        :title, :desc, :prio, 'Open', FALSE, :rep
                    )
                    """
                ),
                {
                    "id": str(uuid4()),
                    "org": org_id,
                    "pid": property_id,
                    "code": mt_code,
                    "room": room_label,
                    "title": title[:155],
                    "desc": recommended_action[:800],
                    "prio": prio_title,
                    "rep": reported_by[:150],
                },
            )
            return "", mt_code
    except Exception:
        # Never fail feedback submission if ops table hasn't been initialized in a fresh test DB
        return "", ""

    return "", ""


async def _ingest_and_analyze_feedback(
    session: AsyncSession,
    *,
    org_id: str,
    property_id: str,
    property_name: str,
    source: str,
    rating: int,
    comment: str,
    guest_name: str,
    guest_email: str,
    guest_phone: str,
    is_anonymous: bool,
    room_number: str,
    reservation_code: str,
    stay_date_str: str | None,
    external_id: str | None = None,
    idempotency_key: str | None = None,
    spawn_ops_tickets: bool = True,
    actor_label: str = "QR Guest Feedback",
) -> dict[str, Any]:
    # Idempotency check
    if idempotency_key:
        existing = (
            await session.execute(
                text(
                    """
                    SELECT id, overall_sentiment, detected_language, confidence, needs_human_review
                    FROM rep.feedback_entries
                    WHERE organization_id = :org AND idempotency_key = :ikey
                    """
                ),
                {"org": org_id, "ikey": idempotency_key},
            )
        ).mappings().first()
        if existing:
            return {
                "id": str(existing["id"]),
                "idempotentReplay": True,
                "overallSentiment": existing["overall_sentiment"],
                "detectedLanguage": existing["detected_language"],
                "confidence": float(existing["confidence"]),
                "needsHumanReview": bool(existing["needs_human_review"]),
                "recoveryTasksCreated": 0,
            }

    prior_rec = await _get_prior_recurrence(session, org_id, property_id)
    analysis = await analyze_feedback(
        rating=rating,
        comment=comment,
        room_number=room_number,
        prior_recurrence=prior_rec,
    )

    feedback_id = str(uuid4())
    safe_guest_name = "Anonymous Guest" if is_anonymous or not guest_name.strip() else guest_name.strip()
    safe_email = "" if is_anonymous else guest_email.strip()
    safe_phone = "" if is_anonymous else guest_phone.strip()

    parsed_stay_date: date | None = None
    if stay_date_str:
        try:
            parsed_stay_date = date.fromisoformat(stay_date_str[:10])
        except ValueError:
            parsed_stay_date = None

    await session.execute(
        text(
            """
            INSERT INTO rep.feedback_entries (
                id, organization_id, property_id, source, external_id, idempotency_key,
                guest_name, guest_email, guest_phone, is_anonymous,
                room_number, reservation_code, stay_date, rating, comment,
                detected_language, overall_sentiment, sentiment_score, confidence,
                needs_human_review, topics, positive_highlights, complaint_slugs,
                ai_provider, ai_model, analysis_status
            )
            VALUES (
                :id, :org, :pid, :src, :ext, :ikey,
                :gn, :ge, :gp, :anon,
                :rm, :res, :sdate, :rat, :cmt,
                :lang, :sent, :score, :conf,
                :nhr, CAST(:topics AS jsonb), CAST(:pos AS jsonb), CAST(:cslugs AS jsonb),
                :prov, :mdl, 'completed'
            )
            """
        ),
        {
            "id": feedback_id,
            "org": org_id,
            "pid": property_id,
            "src": source,
            "ext": external_id or None,
            "ikey": idempotency_key or None,
            "gn": safe_guest_name,
            "ge": safe_email,
            "gp": safe_phone,
            "anon": is_anonymous,
            "rm": room_number.strip(),
            "res": reservation_code.strip(),
            "sdate": parsed_stay_date,
            "rat": rating,
            "cmt": comment.strip(),
            "lang": analysis.detected_language,
            "sent": analysis.overall_sentiment,
            "score": analysis.sentiment_score,
            "conf": analysis.confidence,
            "nhr": analysis.needs_human_review,
            "topics": json.dumps(analysis.topics),
            "pos": json.dumps(analysis.positive_highlights),
            "cslugs": json.dumps(analysis.complaint_slugs),
            "prov": analysis.ai_provider,
            "mdl": analysis.ai_model,
        },
    )

    for asp in analysis.aspects:
        await session.execute(
            text(
                """
                INSERT INTO rep.aspect_sentiments (
                    id, organization_id, property_id, feedback_id,
                    aspect, sentiment, score, confidence, evidence_snippet, department
                )
                VALUES (
                    :id, :org, :pid, :fid,
                    :asp, :sent, :score, :conf, :snip, :dept
                )
                """
            ),
            {
                "id": str(uuid4()),
                "org": org_id,
                "pid": property_id,
                "fid": feedback_id,
                "asp": asp.aspect,
                "sent": asp.sentiment,
                "score": asp.score,
                "conf": asp.confidence,
                "snip": asp.evidence_snippet,
                "dept": asp.department,
            },
        )

    created_tasks: list[dict[str, Any]] = []
    for prop in analysis.recovery_proposals:
        task_id = str(uuid4())
        task_code = f"REC-{secrets.token_hex(3).upper()}"
        rec_count = prior_rec.get(prop.complaint_slug, 0) + 1
        hk_code, mt_code = ("", "")
        if spawn_ops_tickets and prop.department in ("housekeeping", "maintenance"):
            hk_code, mt_code = await _spawn_ops_ticket_if_applicable(
                session,
                org_id=org_id,
                property_id=property_id,
                department=prop.department,
                room_number=room_number,
                title=prop.title,
                recommended_action=prop.recommended_action,
                priority=prop.priority,
                reported_by=actor_label,
            )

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
                    :dept, :asp, :cslug, :title, :action,
                    :rm, :prio, :sev, :rec,
                    'open', :hk, :mt
                )
                """
            ),
            {
                "id": task_id,
                "org": org_id,
                "pid": property_id,
                "fid": feedback_id,
                "code": task_code,
                "dept": prop.department,
                "asp": prop.aspect,
                "cslug": prop.complaint_slug,
                "title": prop.title,
                "action": prop.recommended_action,
                "rm": room_number.strip(),
                "prio": prop.priority,
                "sev": prop.severity_score,
                "rec": rec_count,
                "hk": hk_code,
                "mt": mt_code,
            },
        )
        created_tasks.append(
            {
                "id": task_id,
                "code": task_code,
                "department": prop.department,
                "priority": prop.priority,
                "title": prop.title,
                "linkedHkCode": hk_code,
                "linkedMtCode": mt_code,
            }
        )

    # Always generate a draft response (status='draft' — NEVER auto-published)
    draft_text = draft_guest_response(
        property_name=property_name,
        guest_name=safe_guest_name,
        rating=rating,
        overall_sentiment=analysis.overall_sentiment,
        detected_language=analysis.detected_language,
        positive_highlights=analysis.positive_highlights,
        complaint_slugs=analysis.complaint_slugs,
    )
    draft_id = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO rep.response_drafts (
                id, organization_id, property_id, feedback_id,
                language, tone, draft_text, status, ai_provider
            )
            VALUES (
                :id, :org, :pid, :fid,
                :lang, 'warm_professional', :txt, 'draft', :prov
            )
            """
        ),
        {
            "id": draft_id,
            "org": org_id,
            "pid": property_id,
            "fid": feedback_id,
            "lang": analysis.detected_language if analysis.detected_language in ("en", "si", "ta") else "en",
            "txt": draft_text,
            "prov": analysis.ai_provider,
        },
    )

    await write_outbox_event(
        session,
        organization_id=UUID(org_id),
        property_id=UUID(property_id),
        aggregate_type="reputation_feedback",
        aggregate_id=UUID(feedback_id),
        event_type="reputation.feedback_analyzed",
        payload={
            "rating": rating,
            "sentiment": analysis.overall_sentiment,
            "language": analysis.detected_language,
            "recoveryTasksCreated": len(created_tasks),
        },
    )

    return {
        "id": feedback_id,
        "idempotentReplay": False,
        "detectedLanguage": analysis.detected_language,
        "overallSentiment": analysis.overall_sentiment,
        "sentimentScore": analysis.sentiment_score,
        "confidence": analysis.confidence,
        "needsHumanReview": analysis.needs_human_review,
        "aspects": [
            {
                "aspect": a.aspect,
                "sentiment": a.sentiment,
                "score": a.score,
                "confidence": a.confidence,
                "department": a.department,
            }
            for a in analysis.aspects
        ],
        "positiveHighlights": analysis.positive_highlights,
        "complaintSlugs": analysis.complaint_slugs,
        "recoveryTasksCreated": len(created_tasks),
        "recoveryTasks": created_tasks,
        "draftResponseId": draft_id,
        "aiProvider": analysis.ai_provider,
        "aiModel": analysis.ai_model,
    }


# ---------------------------------------------------------------------------
# PUBLIC QR / LINK GUEST FEEDBACK ENDPOINTS (No auth, zero selective gating)
# ---------------------------------------------------------------------------


@router.get("/api/v1/public/feedback/{slug}")
async def get_public_feedback_config(
    slug: str,
    session: AsyncSession = Depends(get_db_session),
):
    prop = (
        await session.execute(
            text(
                """
                SELECT id, organization_id, name, slug, city, country,
                       website_tagline, COALESCE(google_review_url, '') AS google_review_url
                FROM prop.properties
                WHERE LOWER(slug) = LOWER(:slug)
                LIMIT 1
                """
            ),
            {"slug": slug.strip().lower()},
        )
    ).mappings().first()
    if not prop:
        raise HTTPException(status_code=404, detail="Hotel feedback page not found.")

    await set_tenant_rls_context(session, str(prop["organization_id"]))
    pol = (
        await session.execute(
            text(
                """
                SELECT allow_anonymous_qr, privacy_notice, pii_retention_days
                FROM rep.retention_policies
                WHERE organization_id = :org
                """
            ),
            {"org": str(prop["organization_id"])},
        )
    ).mappings().first()

    return {
        "propertyId": str(prop["id"]),
        "propertyName": prop["name"],
        "slug": prop["slug"],
        "location": ", ".join(p for p in (prop["city"], prop["country"]) if p),
        "tagline": prop["website_tagline"] or "",
        "coverImageUrl": "",
        "googleReviewUrl": prop["google_review_url"] or "",
        "allowAnonymousQr": bool(pol["allow_anonymous_qr"]) if pol else True,
        "piiRetentionDays": int(pol["pii_retention_days"]) if pol else 365,
        "privacyNotice": (
            pol["privacy_notice"]
            if pol and pol["privacy_notice"]
            else "Your honest feedback helps our team improve your stay. All reviews — positive or constructive — are shared directly with hotel management."
        ),
        "supportedLanguages": ["en", "si", "ta"],
    }


@router.post("/api/v1/public/feedback/{slug}", status_code=status.HTTP_201_CREATED)
async def submit_public_feedback(
    slug: str,
    body: PublicFeedbackSubmitRequest,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    session: AsyncSession = Depends(get_db_session),
):
    prop = (
        await session.execute(
            text(
                """
                SELECT id, organization_id, name
                FROM prop.properties
                WHERE LOWER(slug) = LOWER(:slug)
                LIMIT 1
                """
            ),
            {"slug": slug.strip().lower()},
        )
    ).mappings().first()
    if not prop:
        raise HTTPException(status_code=404, detail="Hotel feedback page not found.")

    org_id = str(prop["organization_id"])
    await set_tenant_rls_context(session, org_id)

    result = await _ingest_and_analyze_feedback(
        session,
        org_id=org_id,
        property_id=str(prop["id"]),
        property_name=prop["name"],
        source="qr_form",
        rating=body.rating,
        comment=body.comment,
        guest_name=body.guestName,
        guest_email=body.guestEmail,
        guest_phone=body.guestPhone,
        is_anonymous=body.isAnonymous,
        room_number=body.roomNumber,
        reservation_code=body.reservationCode,
        stay_date_str=body.stayDate,
        idempotency_key=idempotency_key or body.idempotencyKey,
        spawn_ops_tickets=True,
        actor_label="QR Guest Feedback",
    )
    await session.commit()
    return {
        "submitted": True,
        "message": "Thank you for sharing your honest feedback with our team.",
        "feedbackId": result["id"],
        "idempotentReplay": result["idempotentReplay"],
        "detectedLanguage": result["detectedLanguage"],
    }


# ---------------------------------------------------------------------------
# AUTHENTICATED STAFF / MANAGEMENT REPUTATION INTELLIGENCE APIs
# ---------------------------------------------------------------------------


@router.get("/api/v1/reputation/reviews")
async def list_reviews(
    property_id: str | None = Query(default=None),
    sentiment: str | None = Query(default=None),
    aspect: str | None = Query(default=None),
    rating: int | None = Query(default=None, ge=1, le=5),
    needs_review: bool | None = Query(default=None),
    date_from: str | None = Query(default=None),
    date_to: str | None = Query(default=None),
    search: str | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=250),
    ctx: TenantContext = Depends(require_permission("guests:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await require_feature(session, str(ctx.organization_id), "reputation_intelligence")
    await set_tenant_rls_context(session, ctx.organization_id)

    clauses = ["f.organization_id = :org"]
    params: dict[str, Any] = {"org": str(ctx.organization_id), "lim": limit}

    if property_id:
        clauses.append("f.property_id = :pid")
        params["pid"] = property_id
    if sentiment:
        clauses.append("f.overall_sentiment = :sent")
        params["sent"] = sentiment.lower()
    if rating is not None:
        clauses.append("f.rating = :rat")
        params["rat"] = rating
    if needs_review is not None:
        clauses.append("f.needs_human_review = :nhr")
        params["nhr"] = needs_review
    if date_from:
        clauses.append("f.created_at >= CAST(:dfrom AS timestamptz)")
        params["dfrom"] = f"{date_from[:10]}T00:00:00Z"
    if date_to:
        clauses.append("f.created_at <= CAST(:dto AS timestamptz)")
        params["dto"] = f"{date_to[:10]}T23:59:59Z"
    if search and search.strip():
        clauses.append("(f.comment ILIKE :q OR f.guest_name ILIKE :q OR f.room_number ILIKE :q)")
        params["q"] = f"%{search.strip()}%"
    if aspect:
        clauses.append(
            "EXISTS (SELECT 1 FROM rep.aspect_sentiments a WHERE a.feedback_id = f.id AND a.aspect = :asp)"
        )
        params["asp"] = aspect.lower()

    where_sql = " AND ".join(clauses)
    rows = (
        await session.execute(
            text(
                f"""
                SELECT f.*, p.name AS property_name, p.slug AS property_slug
                FROM rep.feedback_entries f
                JOIN prop.properties p ON p.id = f.property_id
                WHERE {where_sql}
                ORDER BY f.created_at DESC
                LIMIT :lim
                """
            ),
            params,
        )
    ).mappings().all()

    feedback_ids = [str(r["id"]) for r in rows]
    aspects_by_fid: dict[str, list[dict[str, Any]]] = {}
    tasks_by_fid: dict[str, list[dict[str, Any]]] = {}
    drafts_by_fid: dict[str, list[dict[str, Any]]] = {}

    if feedback_ids:
        asp_rows = (
            await session.execute(
                text(
                    """
                    SELECT id, feedback_id, aspect, sentiment, score, confidence,
                           evidence_snippet, department, is_human_corrected
                    FROM rep.aspect_sentiments
                    WHERE organization_id = :org AND feedback_id = ANY(CAST(:fids AS uuid[]))
                    ORDER BY aspect ASC
                    """
                ),
                {"org": str(ctx.organization_id), "fids": feedback_ids},
            )
        ).mappings().all()
        for a in asp_rows:
            aspects_by_fid.setdefault(str(a["feedback_id"]), []).append(
                {
                    "id": str(a["id"]),
                    "aspect": a["aspect"],
                    "sentiment": a["sentiment"],
                    "score": float(a["score"]),
                    "confidence": float(a["confidence"]),
                    "evidenceSnippet": a["evidence_snippet"],
                    "department": a["department"],
                    "isHumanCorrected": bool(a["is_human_corrected"]),
                }
            )

        t_rows = (
            await session.execute(
                text(
                    """
                    SELECT id, feedback_id, code, department, aspect, complaint_slug,
                           title, recommended_action, room_number, priority, recurrence_count,
                           status, assigned_staff, linked_hk_code, linked_mt_code,
                           resolution_notes, resolved_by, resolved_at, resolution_minutes, created_at
                    FROM rep.recovery_tasks
                    WHERE organization_id = :org AND feedback_id = ANY(CAST(:fids AS uuid[]))
                    ORDER BY created_at DESC
                    """
                ),
                {"org": str(ctx.organization_id), "fids": feedback_ids},
            )
        ).mappings().all()
        for t in t_rows:
            tasks_by_fid.setdefault(str(t["feedback_id"]), []).append(
                {
                    "id": str(t["id"]),
                    "code": t["code"],
                    "department": t["department"],
                    "aspect": t["aspect"],
                    "complaintSlug": t["complaint_slug"],
                    "title": t["title"],
                    "recommendedAction": t["recommended_action"],
                    "roomNumber": t["room_number"],
                    "priority": t["priority"],
                    "recurrenceCount": int(t["recurrence_count"]),
                    "status": t["status"],
                    "assignedStaff": t["assigned_staff"],
                    "linkedHkCode": t["linked_hk_code"],
                    "linkedMtCode": t["linked_mt_code"],
                    "resolutionNotes": t["resolution_notes"],
                    "resolvedBy": t["resolved_by"],
                    "resolvedAt": t["resolved_at"].isoformat() if t["resolved_at"] else None,
                    "resolutionMinutes": t["resolution_minutes"],
                    "createdAt": t["created_at"].isoformat() if t["created_at"] else None,
                }
            )

        d_rows = (
            await session.execute(
                text(
                    """
                    SELECT id, feedback_id, language, tone, draft_text, approved_text,
                           status, ai_provider, approved_by, approved_at, published_channel, created_at
                    FROM rep.response_drafts
                    WHERE organization_id = :org AND feedback_id = ANY(CAST(:fids AS uuid[]))
                    ORDER BY created_at DESC
                    """
                ),
                {"org": str(ctx.organization_id), "fids": feedback_ids},
            )
        ).mappings().all()
        for d in d_rows:
            drafts_by_fid.setdefault(str(d["feedback_id"]), []).append(
                {
                    "id": str(d["id"]),
                    "language": d["language"],
                    "tone": d["tone"],
                    "draftText": d["draft_text"],
                    "approvedText": d["approved_text"],
                    "status": d["status"],
                    "aiProvider": d["ai_provider"],
                    "approvedBy": d["approved_by"],
                    "approvedAt": d["approved_at"].isoformat() if d["approved_at"] else None,
                    "publishedChannel": d["published_channel"],
                    "createdAt": d["created_at"].isoformat() if d["created_at"] else None,
                }
            )

    return [
        {
            "id": str(r["id"]),
            "propertyId": str(r["property_id"]),
            "propertyName": r["property_name"],
            "propertySlug": r["property_slug"],
            "source": r["source"],
            "guestName": r["guest_name"],
            "guestEmail": r["guest_email"],
            "guestPhone": r["guest_phone"],
            "isAnonymous": bool(r["is_anonymous"]),
            "roomNumber": r["room_number"],
            "reservationCode": r["reservation_code"],
            "stayDate": r["stay_date"].isoformat() if r["stay_date"] else None,
            "rating": int(r["rating"]),
            "comment": r["comment"],
            "detectedLanguage": r["detected_language"],
            "overallSentiment": r["overall_sentiment"],
            "sentimentScore": float(r["sentiment_score"]),
            "confidence": float(r["confidence"]),
            "needsHumanReview": bool(r["needs_human_review"]),
            "topics": r["topics"] or [],
            "positiveHighlights": r["positive_highlights"] or [],
            "complaintSlugs": r["complaint_slugs"] or [],
            "aiProvider": r["ai_provider"],
            "aiModel": r["ai_model"],
            "humanCorrected": bool(r["human_corrected"]),
            "correctedBy": r["corrected_by"],
            "correctionNote": r["correction_note"],
            "anonymizedAt": r["anonymized_at"].isoformat() if r["anonymized_at"] else None,
            "createdAt": r["created_at"].isoformat() if r["created_at"] else None,
            "aspects": aspects_by_fid.get(str(r["id"]), []),
            "recoveryTasks": tasks_by_fid.get(str(r["id"]), []),
            "responseDrafts": drafts_by_fid.get(str(r["id"]), []),
        }
        for r in rows
    ]


@router.post("/api/v1/reputation/reviews", status_code=status.HTTP_201_CREATED)
async def create_manual_review(
    body: ManualReviewCreateRequest,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ctx: TenantContext = Depends(require_permission("guests:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await require_feature(session, str(ctx.organization_id), "reputation_intelligence")
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_default_property(session, str(ctx.organization_id), body.propertyId)

    result = await _ingest_and_analyze_feedback(
        session,
        org_id=str(ctx.organization_id),
        property_id=str(prop["id"]),
        property_name=prop["name"],
        source=body.source.strip() or "manual_entry",
        rating=body.rating,
        comment=body.comment,
        guest_name=body.guestName,
        guest_email=body.guestEmail,
        guest_phone=body.guestPhone,
        is_anonymous=body.isAnonymous,
        room_number=body.roomNumber,
        reservation_code=body.reservationCode,
        stay_date_str=body.stayDate,
        external_id=body.externalId,
        idempotency_key=idempotency_key or body.idempotencyKey,
        spawn_ops_tickets=body.spawnOpsTickets,
        actor_label=f"Staff ({ctx.email})",
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop["id"],
        action="reputation.review_created",
        entity_ref=f"reputation_feedback:{result['id']}",
        ip_address=_client_ip(request),
        metadata={"source": body.source, "rating": body.rating, "sentiment": result["overallSentiment"]},
    )
    await session.commit()
    return result


@router.post("/api/v1/reputation/reviews/import-batch", status_code=status.HTTP_201_CREATED)
async def import_reviews_batch(
    body: BatchImportReviewsRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("guests:write")),
    session: AsyncSession = Depends(get_db_session),
):
    """Zero-approval authorized import of exported Google Reviews (Takeout/CSV) with deduplication."""
    await require_feature(session, str(ctx.organization_id), "reputation_intelligence")
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await _resolve_default_property(session, str(ctx.organization_id), body.propertyId)
    org_id = str(ctx.organization_id)
    src = body.source.strip() or "google_takeout_import"

    imported = 0
    skipped = 0
    tasks_created = 0
    for item in body.reviews:
        ext_id = (item.externalId or "").strip() or None
        if ext_id:
            dup = (
                await session.execute(
                    text(
                        """
                        SELECT id FROM rep.feedback_entries
                        WHERE organization_id = :org AND source = :src AND external_id = :ext
                        """
                    ),
                    {"org": org_id, "src": src, "ext": ext_id},
                )
            ).first()
            if dup:
                skipped += 1
                continue

        res = await _ingest_and_analyze_feedback(
            session,
            org_id=org_id,
            property_id=str(prop["id"]),
            property_name=prop["name"],
            source=src,
            rating=item.rating,
            comment=item.comment,
            guest_name=item.guestName,
            guest_email="",
            guest_phone="",
            is_anonymous=False,
            room_number="",
            reservation_code="",
            stay_date_str=item.stayDate,
            external_id=ext_id,
            spawn_ops_tickets=True,
            actor_label=f"Authorized Import ({ctx.email})",
        )
        imported += 1
        tasks_created += int(res.get("recoveryTasksCreated", 0))

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop["id"],
        action="reputation.reviews_batch_imported",
        entity_ref=f"property:{prop['id']}",
        ip_address=_client_ip(request),
        metadata={"source": src, "imported": imported, "skipped": skipped, "tasksCreated": tasks_created},
    )
    await session.commit()
    return {"importedCount": imported, "skippedDuplicates": skipped, "recoveryTasksCreated": tasks_created}


@router.patch("/api/v1/reputation/reviews/{review_id}/correct")
async def correct_review_classification(
    review_id: str,
    body: HumanCorrectionRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("guests:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await require_feature(session, str(ctx.organization_id), "reputation_intelligence")
    await set_tenant_rls_context(session, ctx.organization_id)

    row = (
        await session.execute(
            text(
                """
                SELECT id, property_id, overall_sentiment
                FROM rep.feedback_entries
                WHERE id = :rid AND organization_id = :org
                """
            ),
            {"rid": review_id, "org": str(ctx.organization_id)},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Review not found.")

    new_sentiment = row["overall_sentiment"]
    if body.overallSentiment:
        cand = body.overallSentiment.lower()
        if cand not in ("positive", "negative", "neutral", "mixed"):
            raise HTTPException(status_code=400, detail="Invalid overallSentiment value.")
        new_sentiment = cand

    await session.execute(
        text(
            """
            UPDATE rep.feedback_entries
            SET overall_sentiment = :sent,
                needs_human_review = :nhr,
                human_corrected = TRUE,
                corrected_by = :cby,
                corrected_at = NOW(),
                correction_note = :note,
                confidence = 1.000,
                updated_at = NOW()
            WHERE id = :rid AND organization_id = :org
            """
        ),
        {
            "sent": new_sentiment,
            "nhr": body.needsHumanReview,
            "cby": ctx.email,
            "note": body.correctionNote.strip(),
            "rid": review_id,
            "org": str(ctx.organization_id),
        },
    )

    if body.aspects is not None:
        for item in body.aspects:
            asp = item.aspect.lower()
            s = item.sentiment.lower()
            if asp not in ASPECTS or s not in ("positive", "negative", "neutral"):
                continue
            existing_asp = (
                await session.execute(
                    text(
                        """
                        SELECT id FROM rep.aspect_sentiments
                        WHERE organization_id = :org AND feedback_id = :fid AND aspect = :asp
                        """
                    ),
                    {"org": str(ctx.organization_id), "fid": review_id, "asp": asp},
                )
            ).mappings().first()
            score_val = 0.9 if s == "positive" else (-0.9 if s == "negative" else 0.0)
            if existing_asp:
                await session.execute(
                    text(
                        """
                        UPDATE rep.aspect_sentiments
                        SET sentiment = :s, score = :sc, confidence = 1.000, is_human_corrected = TRUE
                        WHERE id = :aid AND organization_id = :org
                        """
                    ),
                    {"s": s, "sc": score_val, "aid": str(existing_asp["id"]), "org": str(ctx.organization_id)},
                )
            else:
                await session.execute(
                    text(
                        """
                        INSERT INTO rep.aspect_sentiments (
                            id, organization_id, property_id, feedback_id,
                            aspect, sentiment, score, confidence, evidence_snippet,
                            department, is_human_corrected
                        )
                        VALUES (
                            :id, :org, :pid, :fid,
                            :asp, :s, :sc, 1.000, 'Human verified', :dept, TRUE
                        )
                        """
                    ),
                    {
                        "id": str(uuid4()),
                        "org": str(ctx.organization_id),
                        "pid": str(row["property_id"]),
                        "fid": review_id,
                        "asp": asp,
                        "s": s,
                        "sc": score_val,
                        "dept": ASPECT_TO_DEPARTMENT[asp],
                    },
                )

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=row["property_id"],
        action="reputation.classification_corrected",
        entity_ref=f"reputation_feedback:{review_id}",
        ip_address=_client_ip(request),
        metadata={
            "previousSentiment": row["overall_sentiment"],
            "newSentiment": new_sentiment,
            "note": body.correctionNote.strip(),
        },
    )
    await session.commit()
    return {"id": review_id, "overallSentiment": new_sentiment, "humanCorrected": True}


# ---------------------------------------------------------------------------
# REVIEW-TO-RECOVERY TASKS
# ---------------------------------------------------------------------------


@router.get("/api/v1/reputation/recovery-tasks")
async def list_recovery_tasks(
    property_id: str | None = Query(default=None),
    department: str | None = Query(default=None),
    task_status: str | None = Query(default=None, alias="status"),
    priority: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    if not _has_any_permission(ctx, {"guests:read", "operations:front_desk", "operations:housekeeping", "operations:manage"}):
        raise HTTPException(status_code=403, detail="Insufficient permission to view recovery tasks.")
    await require_feature(session, str(ctx.organization_id), "reputation_intelligence")
    await set_tenant_rls_context(session, ctx.organization_id)

    clauses = ["t.organization_id = :org"]
    params: dict[str, Any] = {"org": str(ctx.organization_id)}
    if property_id:
        clauses.append("t.property_id = :pid")
        params["pid"] = property_id
    if department:
        clauses.append("t.department = :dept")
        params["dept"] = department.lower()
    if task_status:
        clauses.append("t.status = :st")
        params["st"] = task_status.lower()
    if priority:
        clauses.append("t.priority = :prio")
        params["prio"] = priority.lower()

    rows = (
        await session.execute(
            text(
                f"""
                SELECT t.*, f.guest_name, f.rating, f.comment, p.name AS property_name
                FROM rep.recovery_tasks t
                JOIN rep.feedback_entries f ON f.id = t.feedback_id
                JOIN prop.properties p ON p.id = t.property_id
                WHERE {' AND '.join(clauses)}
                ORDER BY
                    CASE t.status WHEN 'open' THEN 1 WHEN 'in_progress' THEN 2 WHEN 'resolved' THEN 3 ELSE 4 END,
                    CASE t.priority WHEN 'urgent' THEN 1 WHEN 'high' THEN 2 WHEN 'medium' THEN 3 ELSE 4 END,
                    t.created_at DESC
                LIMIT 200
                """
            ),
            params,
        )
    ).mappings().all()

    return [
        {
            "id": str(r["id"]),
            "code": r["code"],
            "propertyId": str(r["property_id"]),
            "propertyName": r["property_name"],
            "feedbackId": str(r["feedback_id"]),
            "guestName": r["guest_name"],
            "rating": int(r["rating"]),
            "comment": r["comment"],
            "department": r["department"],
            "aspect": r["aspect"],
            "complaintSlug": r["complaint_slug"],
            "title": r["title"],
            "recommendedAction": r["recommended_action"],
            "roomNumber": r["room_number"],
            "priority": r["priority"],
            "recurrenceCount": int(r["recurrence_count"]),
            "status": r["status"],
            "assignedStaff": r["assigned_staff"],
            "linkedHkCode": r["linked_hk_code"],
            "linkedMtCode": r["linked_mt_code"],
            "resolutionNotes": r["resolution_notes"],
            "resolvedBy": r["resolved_by"],
            "resolvedAt": r["resolved_at"].isoformat() if r["resolved_at"] else None,
            "resolutionMinutes": r["resolution_minutes"],
            "createdAt": r["created_at"].isoformat() if r["created_at"] else None,
        }
        for r in rows
    ]


@router.post("/api/v1/reputation/recovery-tasks", status_code=status.HTTP_201_CREATED)
async def create_recovery_task(
    body: CreateRecoveryTaskRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("guests:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await require_feature(session, str(ctx.organization_id), "reputation_intelligence")
    await set_tenant_rls_context(session, ctx.organization_id)

    fb = (
        await session.execute(
            text(
                """
                SELECT id, property_id, room_number
                FROM rep.feedback_entries
                WHERE id = :fid AND organization_id = :org
                """
            ),
            {"fid": body.feedbackId, "org": str(ctx.organization_id)},
        )
    ).mappings().first()
    if not fb:
        raise HTTPException(status_code=404, detail="Feedback entry not found.")

    task_id = str(uuid4())
    code = f"REC-{secrets.token_hex(3).upper()}"
    room = body.roomNumber.strip() or fb["room_number"]
    dept = body.department.lower()
    hk_code, mt_code = ("", "")
    if body.spawnOpsTicket and dept in ("housekeeping", "maintenance"):
        hk_code, mt_code = await _spawn_ops_ticket_if_applicable(
            session,
            org_id=str(ctx.organization_id),
            property_id=str(fb["property_id"]),
            department=dept,
            room_number=room,
            title=body.title,
            recommended_action=body.recommendedAction or body.title,
            priority=body.priority,
            reported_by=ctx.email,
        )

    await session.execute(
        text(
            """
            INSERT INTO rep.recovery_tasks (
                id, organization_id, property_id, feedback_id, code,
                department, aspect, complaint_slug, title, recommended_action,
                room_number, priority, status, assigned_staff, linked_hk_code, linked_mt_code
            )
            VALUES (
                :id, :org, :pid, :fid, :code,
                :dept, :asp, 'manual_recovery', :title, :act,
                :rm, :prio, 'open', :staff, :hk, :mt
            )
            """
        ),
        {
            "id": task_id,
            "org": str(ctx.organization_id),
            "pid": str(fb["property_id"]),
            "fid": body.feedbackId,
            "code": code,
            "dept": dept,
            "asp": body.aspect.lower(),
            "title": body.title.strip(),
            "act": body.recommendedAction.strip(),
            "rm": room,
            "prio": body.priority.lower(),
            "staff": body.assignedStaff.strip(),
            "hk": hk_code,
            "mt": mt_code,
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=fb["property_id"],
        action="reputation.recovery_task_created",
        entity_ref=f"recovery_task:{task_id}",
        ip_address=_client_ip(request),
        metadata={"code": code, "department": dept, "priority": body.priority},
    )
    await session.commit()
    return {
        "id": task_id,
        "code": code,
        "department": dept,
        "priority": body.priority.lower(),
        "status": "open",
        "linkedHkCode": hk_code,
        "linkedMtCode": mt_code,
    }


@router.patch("/api/v1/reputation/recovery-tasks/{task_id}")
async def update_recovery_task(
    task_id: str,
    body: UpdateRecoveryTaskRequest,
    request: Request,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    if not _has_any_permission(ctx, {"guests:write", "operations:front_desk", "operations:housekeeping", "operations:manage"}):
        raise HTTPException(status_code=403, detail="Insufficient permission to update recovery tasks.")
    await require_feature(session, str(ctx.organization_id), "reputation_intelligence")
    await set_tenant_rls_context(session, ctx.organization_id)

    row = (
        await session.execute(
            text(
                """
                SELECT id, code, status, priority, assigned_staff, resolution_notes, created_at
                FROM rep.recovery_tasks
                WHERE id = :tid AND organization_id = :org
                """
            ),
            {"tid": task_id, "org": str(ctx.organization_id)},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Recovery task not found.")

    new_status = row["status"]
    if body.status:
        cand = body.status.lower()
        if cand not in ("open", "in_progress", "resolved", "dismissed"):
            raise HTTPException(status_code=400, detail="Invalid recovery task status.")
        new_status = cand

    new_prio = body.priority.lower() if body.priority else row["priority"]
    new_staff = body.assignedStaff.strip() if body.assignedStaff is not None else row["assigned_staff"]
    new_notes = body.resolutionNotes.strip() if body.resolutionNotes is not None else row["resolution_notes"]

    resolved_at = None
    resolved_by = ""
    res_mins = None
    if new_status == "resolved":
        now = datetime.now(timezone.utc)
        resolved_at = now
        resolved_by = ctx.email
        created = row["created_at"]
        if created:
            delta = max(1, int((now - created).total_seconds() // 60))
            res_mins = delta

    await session.execute(
        text(
            """
            UPDATE rep.recovery_tasks
            SET status = :st,
                priority = :prio,
                assigned_staff = :staff,
                resolution_notes = :notes,
                resolved_at = COALESCE(:rat, resolved_at),
                resolved_by = CASE WHEN :rby <> '' THEN :rby ELSE resolved_by END,
                resolution_minutes = COALESCE(:rmins, resolution_minutes),
                updated_at = NOW()
            WHERE id = :tid AND organization_id = :org
            """
        ),
        {
            "st": new_status,
            "prio": new_prio,
            "staff": new_staff,
            "notes": new_notes,
            "rat": resolved_at,
            "rby": resolved_by,
            "rmins": res_mins,
            "tid": task_id,
            "org": str(ctx.organization_id),
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        action="reputation.recovery_task_updated",
        entity_ref=f"recovery_task:{task_id}",
        ip_address=_client_ip(request),
        metadata={"code": row["code"], "status": new_status, "assignedStaff": new_staff, "resolutionMinutes": res_mins},
    )
    await session.commit()
    return {
        "id": task_id,
        "code": row["code"],
        "status": new_status,
        "priority": new_prio,
        "assignedStaff": new_staff,
        "resolutionNotes": new_notes,
        "resolutionMinutes": res_mins,
    }


# ---------------------------------------------------------------------------
# HUMAN-IN-THE-LOOP RESPONSE DRAFTING & APPROVAL (NEVER AUTO-PUBLISHED)
# ---------------------------------------------------------------------------


@router.post("/api/v1/reputation/reviews/{review_id}/draft-response", status_code=status.HTTP_201_CREATED)
async def generate_response_draft(
    review_id: str,
    body: DraftResponseRequest,
    ctx: TenantContext = Depends(require_permission("guests:write")),
    session: AsyncSession = Depends(get_db_session),
):
    await require_feature(session, str(ctx.organization_id), "reputation_intelligence")
    await set_tenant_rls_context(session, ctx.organization_id)

    fb = (
        await session.execute(
            text(
                """
                SELECT f.id, f.property_id, f.guest_name, f.rating, f.overall_sentiment,
                       f.detected_language, f.positive_highlights, f.complaint_slugs,
                       p.name AS property_name
                FROM rep.feedback_entries f
                JOIN prop.properties p ON p.id = f.property_id
                WHERE f.id = :rid AND f.organization_id = :org
                """
            ),
            {"rid": review_id, "org": str(ctx.organization_id)},
        )
    ).mappings().first()
    if not fb:
        raise HTTPException(status_code=404, detail="Review not found.")

    lang = (body.language or fb["detected_language"] or "en").lower()
    if lang not in ("en", "si", "ta"):
        lang = "en"

    text_val = (
        body.customText.strip()
        if body.customText and body.customText.strip()
        else draft_guest_response(
            property_name=fb["property_name"],
            guest_name=fb["guest_name"],
            rating=int(fb["rating"]),
            overall_sentiment=fb["overall_sentiment"],
            detected_language=lang,
            positive_highlights=list(fb["positive_highlights"] or []),
            complaint_slugs=list(fb["complaint_slugs"] or []),
            tone=body.tone,
        )
    )
    draft_id = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO rep.response_drafts (
                id, organization_id, property_id, feedback_id,
                language, tone, draft_text, status, ai_provider
            )
            VALUES (
                :id, :org, :pid, :fid,
                :lang, :tone, :txt, 'draft', 'builtin'
            )
            """
        ),
        {
            "id": draft_id,
            "org": str(ctx.organization_id),
            "pid": str(fb["property_id"]),
            "fid": review_id,
            "lang": lang,
            "tone": body.tone,
            "txt": text_val,
        },
    )
    await session.commit()
    return {
        "id": draft_id,
        "feedbackId": review_id,
        "language": lang,
        "draftText": text_val,
        "status": "draft",
        "requiresHumanApproval": True,
    }


@router.post("/api/v1/reputation/responses/{draft_id}/approve")
async def approve_response_draft(
    draft_id: str,
    body: ApproveResponseRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("property:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    """Explicit human approval required before a response can be marked approved/ready to send."""
    await require_feature(session, str(ctx.organization_id), "reputation_intelligence")
    await set_tenant_rls_context(session, ctx.organization_id)

    row = (
        await session.execute(
            text(
                """
                SELECT id, feedback_id, draft_text, status
                FROM rep.response_drafts
                WHERE id = :did AND organization_id = :org
                """
            ),
            {"did": draft_id, "org": str(ctx.organization_id)},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Response draft not found.")

    final_text = body.approvedText.strip() if body.approvedText and body.approvedText.strip() else row["draft_text"]
    await session.execute(
        text(
            """
            UPDATE rep.response_drafts
            SET approved_text = :txt,
                status = 'approved',
                approved_by = :aby,
                approved_at = NOW(),
                published_channel = :chan,
                updated_at = NOW()
            WHERE id = :did AND organization_id = :org
            """
        ),
        {
            "txt": final_text,
            "aby": ctx.email,
            "chan": body.publishedChannel.strip() or "manual_copy",
            "did": draft_id,
            "org": str(ctx.organization_id),
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        action="reputation.response_approved",
        entity_ref=f"response_draft:{draft_id}",
        ip_address=_client_ip(request),
        metadata={"feedbackId": str(row["feedback_id"]), "channel": body.publishedChannel},
    )
    await session.commit()
    return {
        "id": draft_id,
        "status": "approved",
        "approvedBy": ctx.email,
        "approvedText": final_text,
        "publishedChannel": body.publishedChannel,
    }


# ---------------------------------------------------------------------------
# REPUTATION INTELLIGENCE MANAGEMENT DASHBOARD
# ---------------------------------------------------------------------------


@router.get("/api/v1/reputation/dashboard")
async def get_reputation_dashboard(
    property_id: str | None = Query(default=None),
    days: int = Query(default=30, ge=7, le=365),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    if not _has_any_permission(ctx, {"guests:read", "analytics:read", "operations:manage"}):
        raise HTTPException(status_code=403, detail="Insufficient permission to view reputation analytics.")
    await require_feature(session, str(ctx.organization_id), "reputation_intelligence")
    await set_tenant_rls_context(session, ctx.organization_id)

    org_id = str(ctx.organization_id)
    since = datetime.now(timezone.utc) - timedelta(days=days)
    prop_filter = "AND property_id = :pid" if property_id else ""
    params: dict[str, Any] = {"org": org_id, "since": since}
    if property_id:
        params["pid"] = property_id

    summary = (
        await session.execute(
            text(
                f"""
                SELECT
                    COUNT(*) AS total_reviews,
                    COALESCE(AVG(rating), 0) AS avg_rating,
                    COUNT(*) FILTER (WHERE overall_sentiment = 'positive') AS pos_cnt,
                    COUNT(*) FILTER (WHERE overall_sentiment = 'negative') AS neg_cnt,
                    COUNT(*) FILTER (WHERE overall_sentiment = 'mixed') AS mix_cnt,
                    COUNT(*) FILTER (WHERE overall_sentiment = 'neutral') AS neu_cnt,
                    COUNT(*) FILTER (WHERE needs_human_review = TRUE) AS uncertain_cnt
                FROM rep.feedback_entries
                WHERE organization_id = :org AND created_at >= :since {prop_filter}
                """
            ),
            params,
        )
    ).mappings().first()

    total_rev = int(summary["total_reviews"] or 0)
    pos_rate = round((int(summary["pos_cnt"] or 0) / total_rev) * 100, 1) if total_rev else 0.0
    neg_rate = round((int(summary["neg_cnt"] or 0) / total_rev) * 100, 1) if total_rev else 0.0
    mix_rate = round((int(summary["mix_cnt"] or 0) / total_rev) * 100, 1) if total_rev else 0.0

    # Recovery task KPIs
    task_kpi = (
        await session.execute(
            text(
                f"""
                SELECT
                    COUNT(*) AS total_tasks,
                    COUNT(*) FILTER (WHERE status IN ('open', 'in_progress')) AS open_tasks,
                    COUNT(*) FILTER (WHERE status = 'resolved') AS resolved_tasks,
                    COALESCE(AVG(resolution_minutes) FILTER (WHERE status = 'resolved'), 0) AS avg_res_mins
                FROM rep.recovery_tasks
                WHERE organization_id = :org AND created_at >= :since {prop_filter}
                """
            ),
            params,
        )
    ).mappings().first()

    total_tasks = int(task_kpi["total_tasks"] or 0)
    resolved_tasks = int(task_kpi["resolved_tasks"] or 0)
    res_rate = round((resolved_tasks / total_tasks) * 100, 1) if total_tasks else 100.0

    # Response approval rate
    resp_kpi = (
        await session.execute(
            text(
                f"""
                SELECT
                    COUNT(*) AS total_drafts,
                    COUNT(*) FILTER (WHERE status = 'approved') AS approved_drafts
                FROM rep.response_drafts
                WHERE organization_id = :org AND created_at >= :since {prop_filter}
                """
            ),
            params,
        )
    ).mappings().first()
    total_drafts = int(resp_kpi["total_drafts"] or 0)
    approved_drafts = int(resp_kpi["approved_drafts"] or 0)
    resp_approval_rate = round((approved_drafts / total_drafts) * 100, 1) if total_drafts else 0.0

    # Sentiment trend by date
    trend_rows = (
        await session.execute(
            text(
                f"""
                SELECT
                    TO_CHAR(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD') AS day,
                    COUNT(*) AS total,
                    COUNT(*) FILTER (WHERE overall_sentiment = 'positive') AS positive,
                    COUNT(*) FILTER (WHERE overall_sentiment = 'negative') AS negative,
                    COUNT(*) FILTER (WHERE overall_sentiment = 'mixed') AS mixed,
                    ROUND(AVG(rating)::numeric, 2) AS avg_rating
                FROM rep.feedback_entries
                WHERE organization_id = :org AND created_at >= :since {prop_filter}
                GROUP BY 1
                ORDER BY 1 ASC
                """
            ),
            params,
        )
    ).mappings().all()

    # Aspect performance
    aspect_rows = (
        await session.execute(
            text(
                f"""
                SELECT
                    aspect,
                    COUNT(*) AS mentions,
                    COUNT(*) FILTER (WHERE sentiment = 'positive') AS positive,
                    COUNT(*) FILTER (WHERE sentiment = 'negative') AS negative,
                    COUNT(*) FILTER (WHERE sentiment = 'neutral') AS neutral,
                    ROUND(AVG(score)::numeric, 3) AS avg_score
                FROM rep.aspect_sentiments
                WHERE organization_id = :org AND created_at >= :since {prop_filter}
                GROUP BY aspect
                ORDER BY mentions DESC
                """
            ),
            params,
        )
    ).mappings().all()

    # Department performance
    dept_rows = (
        await session.execute(
            text(
                f"""
                SELECT
                    department,
                    COUNT(*) AS total,
                    COUNT(*) FILTER (WHERE status IN ('open', 'in_progress')) AS open_cnt,
                    COUNT(*) FILTER (WHERE status = 'resolved') AS resolved_cnt,
                    COALESCE(ROUND(CAST(AVG(resolution_minutes) FILTER (WHERE status = 'resolved') AS numeric), 0), 0) AS avg_mins
                FROM rep.recovery_tasks
                WHERE organization_id = :org AND created_at >= :since {prop_filter}
                GROUP BY department
                ORDER BY open_cnt DESC, total DESC
                """
            ),
            params,
        )
    ).mappings().all()

    # Recurring complaints
    rec_rows = (
        await session.execute(
            text(
                f"""
                SELECT complaint_slug, department, COUNT(*) AS occurrences,
                       MAX(priority) AS top_priority
                FROM rep.recovery_tasks
                WHERE organization_id = :org AND created_at >= :since AND complaint_slug <> '' {prop_filter}
                GROUP BY complaint_slug, department
                ORDER BY occurrences DESC
                LIMIT 10
                """
            ),
            params,
        )
    ).mappings().all()

    # Positive highlights aggregation
    hl_rows = (
        await session.execute(
            text(
                f"""
                SELECT hl AS highlight, COUNT(*) AS occurrences
                FROM rep.feedback_entries,
                     LATERAL jsonb_array_elements_text(positive_highlights) AS hl
                WHERE organization_id = :org AND created_at >= :since {prop_filter}
                GROUP BY hl
                ORDER BY occurrences DESC
                LIMIT 8
                """
            ),
            params,
        )
    ).mappings().all()

    # Property comparison (all properties of this tenant)
    prop_comp_rows = (
        await session.execute(
            text(
                """
                SELECT
                    p.id AS property_id,
                    p.name AS property_name,
                    p.slug,
                    COUNT(f.id) AS total_reviews,
                    COALESCE(ROUND(AVG(f.rating)::numeric, 2), 0) AS avg_rating,
                    COUNT(f.id) FILTER (WHERE f.overall_sentiment = 'positive') AS positive_cnt,
                    (
                        SELECT COUNT(*)
                        FROM rep.recovery_tasks t
                        WHERE t.organization_id = :org AND t.property_id = p.id
                          AND t.status IN ('open', 'in_progress')
                    ) AS open_tasks
                FROM prop.properties p
                LEFT JOIN rep.feedback_entries f
                    ON f.property_id = p.id AND f.organization_id = :org AND f.created_at >= :since
                WHERE p.organization_id = :org
                GROUP BY p.id, p.name, p.slug
                ORDER BY avg_rating DESC, total_reviews DESC
                """
            ),
            {"org": org_id, "since": since},
        )
    ).mappings().all()

    # Actionable AI management insights derived strictly from live metrics
    insights: list[dict[str, str]] = []
    if rec_rows:
        top_c = rec_rows[0]
        label = str(top_c["complaint_slug"]).replace("_", " ").title()
        insights.append(
            {
                "severity": "high" if int(top_c["occurrences"]) >= 2 else "medium",
                "title": f"Top recurring issue: {label}",
                "detail": f"Reported {int(top_c['occurrences'])} time(s) in the last {days} days under {top_c['department']}. Prioritize root-cause inspection to prevent repeat negative ratings.",
            }
        )
    if int(task_kpi["open_tasks"] or 0) > 0:
        insights.append(
            {
                "severity": "medium",
                "title": f"{int(task_kpi['open_tasks'])} open recovery task(s) awaiting closure",
                "detail": "Assign open department tasks to shift leads and record resolution notes to improve guest recovery SLA.",
            }
        )
    if int(summary["uncertain_cnt"] or 0) > 0:
        insights.append(
            {
                "severity": "info",
                "title": f"{int(summary['uncertain_cnt'])} review(s) flagged for human verification",
                "detail": "These reviews had mixed signals or rating-text mismatches. Use 'Verify / Correct' in the Reviews tab to keep accuracy high.",
            }
        )
    if hl_rows:
        top_pos = hl_rows[0]
        insights.append(
            {
                "severity": "positive",
                "title": f"Strongest guest strength: {top_pos['highlight']}",
                "detail": f"Praised in {int(top_pos['occurrences'])} recent review(s). Highlight this strength on your direct booking website.",
            }
        )
    if not insights:
        insights.append(
            {
                "severity": "info",
                "title": "Start collecting verified stay feedback",
                "detail": "Print your Feedback QR card in the Collect & Privacy tab and place it at check-out or in guest rooms.",
            }
        )

    return {
        "windowDays": days,
        "summary": {
            "totalReviews": total_rev,
            "avgRating": round(float(summary["avg_rating"] or 0), 2),
            "positiveRate": pos_rate,
            "negativeRate": neg_rate,
            "mixedRate": mix_rate,
            "uncertainCount": int(summary["uncertain_cnt"] or 0),
            "openTasks": int(task_kpi["open_tasks"] or 0),
            "resolvedTasks": resolved_tasks,
            "resolutionRate": res_rate,
            "avgResolutionMinutes": round(float(task_kpi["avg_res_mins"] or 0), 1),
            "totalDrafts": total_drafts,
            "approvedDrafts": approved_drafts,
            "responseApprovalRate": resp_approval_rate,
        },
        "sentimentTrends": [
            {
                "day": r["day"],
                "total": int(r["total"]),
                "positive": int(r["positive"]),
                "negative": int(r["negative"]),
                "mixed": int(r["mixed"]),
                "avgRating": float(r["avg_rating"] or 0),
            }
            for r in trend_rows
        ],
        "aspectPerformance": [
            {
                "aspect": r["aspect"],
                "mentions": int(r["mentions"]),
                "positive": int(r["positive"]),
                "negative": int(r["negative"]),
                "neutral": int(r["neutral"]),
                "avgScore": float(r["avg_score"] or 0),
            }
            for r in aspect_rows
        ],
        "departmentPerformance": [
            {
                "department": r["department"],
                "total": int(r["total"]),
                "open": int(r["open_cnt"]),
                "resolved": int(r["resolved_cnt"]),
                "avgResolutionMinutes": int(r["avg_mins"] or 0),
            }
            for r in dept_rows
        ],
        "recurringComplaints": [
            {
                "slug": r["complaint_slug"],
                "label": str(r["complaint_slug"]).replace("_", " ").title(),
                "department": r["department"],
                "occurrences": int(r["occurrences"]),
                "topPriority": r["top_priority"],
            }
            for r in rec_rows
        ],
        "positiveHighlights": [
            {"highlight": r["highlight"], "occurrences": int(r["occurrences"])}
            for r in hl_rows
        ],
        "propertyComparison": [
            {
                "propertyId": str(r["property_id"]),
                "propertyName": r["property_name"],
                "slug": r["slug"],
                "totalReviews": int(r["total_reviews"] or 0),
                "avgRating": float(r["avg_rating"] or 0),
                "positiveRate": (
                    round((int(r["positive_cnt"] or 0) / int(r["total_reviews"])) * 100, 1)
                    if int(r["total_reviews"] or 0) > 0
                    else 0.0
                ),
                "openTasks": int(r["open_tasks"] or 0),
            }
            for r in prop_comp_rows
        ],
        "aiInsights": insights,
    }


# ---------------------------------------------------------------------------
# AUTHORIZED EXTERNAL SOURCES (API-only, zero scraping) & PRIVACY CONTROLS
# ---------------------------------------------------------------------------


@router.get("/api/v1/reputation/sources")
async def list_external_sources(
    ctx: TenantContext = Depends(require_permission("guests:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await require_feature(session, str(ctx.organization_id), "reputation_intelligence")
    await set_tenant_rls_context(session, ctx.organization_id)
    rows = (
        await session.execute(
            text(
                """
                SELECT s.*, p.name AS property_name
                FROM rep.source_connections s
                JOIN prop.properties p ON p.id = s.property_id
                WHERE s.organization_id = :org
                ORDER BY s.created_at DESC
                """
            ),
            {"org": str(ctx.organization_id)},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "propertyId": str(r["property_id"]),
            "propertyName": r["property_name"],
            "provider": r["provider"],
            "displayName": r["display_name"],
            "externalLocationId": r["external_location_id"],
            "authMode": r["auth_mode"],
            "status": r["status"],
            "lastSyncedAt": r["last_synced_at"].isoformat() if r["last_synced_at"] else None,
        }
        for r in rows
    ]


@router.post("/api/v1/reputation/sources", status_code=status.HTTP_201_CREATED)
async def create_external_source(
    body: SourceConnectionCreateRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("property:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await require_feature(session, str(ctx.organization_id), "reputation_intelligence")
    await set_tenant_rls_context(session, ctx.organization_id)

    prov = body.provider.strip().lower()
    if prov not in ALLOWED_EXTERNAL_PROVIDERS:
        raise HTTPException(
            status_code=400,
            detail=f"Only authorized API providers are permitted ({', '.join(sorted(ALLOWED_EXTERNAL_PROVIDERS))}). Scraping is not supported.",
        )
    if "scrap" in body.authMode.lower():
        raise HTTPException(status_code=400, detail="Unauthorized scraping is prohibited.")

    prop = await _resolve_default_property(session, str(ctx.organization_id), body.propertyId)
    sid = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO rep.source_connections (
                id, organization_id, property_id, provider, display_name,
                external_location_id, auth_mode, status
            )
            VALUES (
                :id, :org, :pid, :prov, :dn, :loc, 'authorized_api', 'awaiting_oauth'
            )
            """
        ),
        {
            "id": sid,
            "org": str(ctx.organization_id),
            "pid": str(prop["id"]),
            "prov": prov,
            "dn": body.displayName.strip(),
            "loc": body.externalLocationId.strip(),
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop["id"],
        action="reputation.source_configured",
        entity_ref=f"source_connection:{sid}",
        ip_address=_client_ip(request),
        metadata={"provider": prov, "locationId": body.externalLocationId.strip()},
    )
    await session.commit()
    return {
        "id": sid,
        "provider": prov,
        "displayName": body.displayName.strip(),
        "status": "awaiting_oauth",
        "note": "Authorized API adapter registered. Add official partner OAuth credentials in environment variables to enable live sync.",
    }


@router.get("/api/v1/reputation/privacy")
async def get_privacy_policy(
    ctx: TenantContext = Depends(require_permission("guests:read")),
    session: AsyncSession = Depends(get_db_session),
):
    await require_feature(session, str(ctx.organization_id), "reputation_intelligence")
    await set_tenant_rls_context(session, ctx.organization_id)
    row = (
        await session.execute(
            text("SELECT * FROM rep.retention_policies WHERE organization_id = :org"),
            {"org": str(ctx.organization_id)},
        )
    ).mappings().first()
    if not row:
        return {
            "piiRetentionDays": 365,
            "autoAnonymizeGuest": False,
            "requireHumanReply": True,
            "allowAnonymousQr": True,
            "privacyNotice": "Your feedback helps our team improve your stay. Personal details are handled strictly under our property privacy policy.",
            "updatedBy": "",
            "updatedAt": None,
        }
    return {
        "piiRetentionDays": int(row["pii_retention_days"]),
        "autoAnonymizeGuest": bool(row["auto_anonymize_guest"]),
        "requireHumanReply": bool(row["require_human_reply"]),
        "allowAnonymousQr": bool(row["allow_anonymous_qr"]),
        "privacyNotice": row["privacy_notice"],
        "updatedBy": row["updated_by"],
        "updatedAt": row["updated_at"].isoformat() if row["updated_at"] else None,
    }


@router.put("/api/v1/reputation/privacy")
async def update_privacy_policy(
    body: RetentionPolicyUpdateRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("property:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await require_feature(session, str(ctx.organization_id), "reputation_intelligence")
    await set_tenant_rls_context(session, ctx.organization_id)
    notice = body.privacyNotice.strip() or "Your feedback helps our team improve your stay. Personal details are handled strictly under our property privacy policy."
    await session.execute(
        text(
            """
            INSERT INTO rep.retention_policies (
                id, organization_id, pii_retention_days, auto_anonymize_guest,
                require_human_reply, allow_anonymous_qr, privacy_notice, updated_by, updated_at
            )
            VALUES (
                :id, :org, :days, :auto, TRUE, :anon, :notice, :uby, NOW()
            )
            ON CONFLICT (organization_id) DO UPDATE SET
                pii_retention_days = EXCLUDED.pii_retention_days,
                auto_anonymize_guest = EXCLUDED.auto_anonymize_guest,
                require_human_reply = TRUE,
                allow_anonymous_qr = EXCLUDED.allow_anonymous_qr,
                privacy_notice = EXCLUDED.privacy_notice,
                updated_by = EXCLUDED.updated_by,
                updated_at = NOW()
            """
        ),
        {
            "id": str(uuid4()),
            "org": str(ctx.organization_id),
            "days": body.piiRetentionDays,
            "auto": body.autoAnonymizeGuest,
            "anon": body.allowAnonymousQr,
            "notice": notice,
            "uby": ctx.email,
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        action="reputation.privacy_policy_updated",
        entity_ref=f"retention_policy:{ctx.organization_id}",
        ip_address=_client_ip(request),
        metadata={"piiRetentionDays": body.piiRetentionDays, "allowAnonymousQr": body.allowAnonymousQr},
    )
    await session.commit()
    return {
        "piiRetentionDays": body.piiRetentionDays,
        "autoAnonymizeGuest": body.autoAnonymizeGuest,
        "requireHumanReply": True,
        "allowAnonymousQr": body.allowAnonymousQr,
        "privacyNotice": notice,
    }


@router.post("/api/v1/reputation/privacy/anonymize")
async def anonymize_guest_pii(
    body: AnonymizeRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("property:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    """Strip guest PII (name, email, phone) while preserving anonymized analytics."""
    await require_feature(session, str(ctx.organization_id), "reputation_intelligence")
    await set_tenant_rls_context(session, ctx.organization_id)

    if body.reviewId:
        res = await session.execute(
            text(
                """
                UPDATE rep.feedback_entries
                SET guest_name = 'Anonymized Guest',
                    guest_email = '',
                    guest_phone = '',
                    is_anonymous = TRUE,
                    anonymized_at = NOW(),
                    updated_at = NOW()
                WHERE organization_id = :org AND id = :rid
                """
            ),
            {"org": str(ctx.organization_id), "rid": body.reviewId},
        )
        affected = res.rowcount or 0
    else:
        days = body.olderThanDays
        if days is None:
            pol = (
                await session.execute(
                    text("SELECT pii_retention_days FROM rep.retention_policies WHERE organization_id = :org"),
                    {"org": str(ctx.organization_id)},
                )
            ).mappings().first()
            days = int(pol["pii_retention_days"]) if pol else 365
        cutoff = datetime.now(timezone.utc) - timedelta(days=days)
        res = await session.execute(
            text(
                """
                UPDATE rep.feedback_entries
                SET guest_name = 'Anonymized Guest',
                    guest_email = '',
                    guest_phone = '',
                    is_anonymous = TRUE,
                    anonymized_at = NOW(),
                    updated_at = NOW()
                WHERE organization_id = :org
                  AND anonymized_at IS NULL
                  AND created_at <= :cutoff
                """
            ),
            {"org": str(ctx.organization_id), "cutoff": cutoff},
        )
        affected = res.rowcount or 0

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        action="reputation.pii_anonymized",
        entity_ref=f"reputation_feedback:{body.reviewId or ctx.organization_id}",
        ip_address=_client_ip(request),
        metadata={"affectedRows": affected},
    )
    await session.commit()
    return {"anonymizedCount": affected}
