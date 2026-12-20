"""Immutable audit logging helper & universal zero-gap request audit middleware across VORWIK microservices."""

from __future__ import annotations

import contextvars
import json
import logging
import re
from typing import Any, Callable
from uuid import UUID

from fastapi import FastAPI, Request
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

_audit_logger = logging.getLogger("vorvik.audit")

_audit_state_var: contextvars.ContextVar[dict[str, Any] | None] = contextvars.ContextVar(
    "vorvik_audit_state_in_request", default=None
)

_SENSITIVE_KEY_TOKENS = (
    "password",
    "passcode",
    "pin",
    "secret",
    "token",
    "authorization",
    "cookie",
    "api_key",
    "apikey",
    "photobase64",
    "datauri",
    "signature",
)

_ENTITY_KEYS = (
    "code",
    "reservationCode",
    "roomNumber",
    "room",
    "roomKey",
    "hallNumber",
    "number",
    "id",
    "blockId",
    "guestName",
    "email",
    "title",
    "name",
    "slug",
)


def reset_request_audit_context(correlation_id: str = "") -> contextvars.Token[dict[str, Any] | None]:
    return _audit_state_var.set({"recorded": False, "correlation_id": correlation_id or ""})


def clear_request_audit_context(token: contextvars.Token[dict[str, Any] | None]) -> None:
    _audit_state_var.reset(token)


def was_request_audited() -> bool:
    st = _audit_state_var.get()
    return bool(st and st.get("recorded"))


def sanitize_audit_payload(obj: Any, *, depth: int = 0) -> Any:
    """Redact credentials, PINs, tokens, and huge base64 blobs before persisting into iam.audit_logs."""
    if depth > 4:
        return "..."
    if isinstance(obj, dict):
        cleaned: dict[str, Any] = {}
        for idx, (k, v) in enumerate(obj.items()):
            if idx >= 30:
                cleaned["_truncated_keys"] = len(obj) - 30
                break
            ks = str(k)
            kl = ks.lower()
            if any(tok in kl for tok in _SENSITIVE_KEY_TOKENS):
                cleaned[ks] = "[REDACTED]"
            else:
                cleaned[ks] = sanitize_audit_payload(v, depth=depth + 1)
        return cleaned
    if isinstance(obj, list):
        items = [sanitize_audit_payload(x, depth=depth + 1) for x in obj[:15]]
        if len(obj) > 15:
            items.append(f"...(+{len(obj) - 15} more)")
        return items
    if isinstance(obj, str):
        if obj.startswith("data:") and len(obj) > 120:
            return f"[DATA_URI:{len(obj)} chars]"
        return obj[:280] + ("…" if len(obj) > 280 else "")
    return obj


def _derive_action_and_entity(service_name: str, method: str, path: str, body: dict[str, Any] | None) -> tuple[str, str]:
    clean_path = path.split("?", 1)[0]
    stripped = re.sub(r"^/api/v\d+/", "", clean_path).strip("/")
    segments = [s for s in stripped.split("/") if s]
    norm_segs: list[str] = []
    captured_ids: list[str] = []
    for seg in segments:
        if re.fullmatch(r"[0-9a-fA-F-]{36}", seg) or re.fullmatch(r"(?:VRV|FOL|HK|MT|ST|GST)-\d+", seg) or seg.isdigit():
            captured_ids.append(seg)
        else:
            norm_segs.append(seg.replace("-", "_"))

    slug = ".".join(norm_segs[:3]) or service_name.replace("-", "_")
    verb = method.lower()
    action = f"{service_name.replace('-service', '').replace('-', '_')}.{slug}.{verb}"[:80]

    entity_ref = ""
    if body:
        for k in _ENTITY_KEYS:
            val = body.get(k)
            if isinstance(val, (str, int)) and str(val).strip():
                entity_ref = str(val).strip()[:120]
                break
    if not entity_ref and captured_ids:
        entity_ref = captured_ids[0][:120]
    if not entity_ref and segments:
        entity_ref = segments[-1][:120]
    return action, entity_ref or clean_path[:120]


async def record_audit_log(
    session: AsyncSession,
    *,
    organization_id: str | UUID,
    actor_id: str | UUID | None,
    actor_email: str = "",
    actor_role: str = "",
    property_id: str | UUID | None = None,
    action: str,
    entity_ref: str,
    metadata: dict[str, Any] | None = None,
    old_values: dict[str, Any] | None = None,
    new_values: dict[str, Any] | None = None,
    reason: str = "",
    ip_address: str = "",
    correlation_id: str = "",
) -> None:
    """Append an immutable audit log record inside the caller's ACID transaction."""
    st = _audit_state_var.get()
    if st is not None:
        st["recorded"] = True
    corr = (correlation_id or (st.get("correlation_id") if st else "") or "")[:64]
    meta_payload = dict(metadata or {})
    if old_values is not None:
        meta_payload["oldValues"] = sanitize_audit_payload(old_values)
    if new_values is not None:
        meta_payload["newValues"] = sanitize_audit_payload(new_values)
    await session.execute(
        text(
            """
            INSERT INTO iam.audit_logs (
                organization_id, actor_id, actor_email, actor_role, property_id,
                action, entity_ref, metadata, reason, ip_address, correlation_id
            )
            VALUES (
                :org_id, :actor_id, :actor_email, :actor_role, :prop_id,
                :action, :entity_ref, CAST(:meta AS jsonb), :reason, :ip, :corr
            )
            """
        ),
        {
            "org_id": str(organization_id),
            "actor_id": str(actor_id) if actor_id else None,
            "actor_email": actor_email,
            "actor_role": actor_role,
            "prop_id": str(property_id) if property_id else None,
            "action": action,
            "entity_ref": entity_ref,
            "meta": json.dumps(meta_payload, default=str),
            "reason": reason,
            "ip": ip_address,
            "corr": corr,
        },
    )


def attach_universal_audit_middleware(
    app: FastAPI,
    service_name: str,
    *,
    session_factory: Callable[[], Any] | None = None,
) -> None:
    """
    Zero-gap audit safeguard: automatically records every successful authenticated
    mutating request (POST/PUT/PATCH/DELETE) to iam.audit_logs if the handler did
    not already call record_audit_log() inside its transaction.
    """
    if getattr(app.state, "_vorvik_universal_audit_ready", False):
        return
    app.state._vorvik_universal_audit_ready = True

    @app.middleware("http")
    async def universal_audit_middleware(request: Request, call_next):
        method = request.method.upper()
        is_mutation = method in ("POST", "PUT", "PATCH", "DELETE")
        corr = (
            request.headers.get("X-Correlation-ID")
            or request.headers.get("X-Request-ID")
            or ""
        )
        tokens = reset_request_audit_context(corr)

        parsed_body: dict[str, Any] | None = None
        if is_mutation:
            ctype = (request.headers.get("content-type") or "").lower()
            try:
                clen = int(request.headers.get("content-length") or "0")
            except ValueError:
                clen = 0
            if "application/json" in ctype and 0 < clen <= 32768:
                try:
                    raw = await request.body()
                    loaded = json.loads(raw.decode("utf-8"))
                    if isinstance(loaded, dict):
                        parsed_body = loaded
                except Exception:
                    parsed_body = None

        status_code = 500
        try:
            response = await call_next(request)
            status_code = response.status_code
            return response
        finally:
            try:
                if is_mutation and 200 <= status_code < 400 and not was_request_audited():
                    auth_hdr = request.headers.get("authorization") or ""
                    if auth_hdr.lower().startswith("bearer "):
                        token_str = auth_hdr.split(" ", 1)[1].strip()
                        if token_str:
                            from vorvik_shared.security import decode_access_token

                            try:
                                ctx = decode_access_token(token_str)
                            except Exception:
                                ctx = None

                            if ctx and ctx.organization_id:
                                action, entity_ref = _derive_action_and_entity(
                                    service_name, method, request.url.path, parsed_body
                                )
                                header_prop = request.headers.get("x-property-id") or ""
                                try:
                                    prop_uuid = str(UUID(header_prop)) if header_prop else None
                                except ValueError:
                                    prop_uuid = None
                                if prop_uuid is None and ctx.property_ids and len(ctx.property_ids) == 1:
                                    try:
                                        prop_uuid = str(UUID(str(ctx.property_ids[0])))
                                    except ValueError:
                                        prop_uuid = None

                                fwd = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
                                ip_addr = fwd or (request.client.host if request.client else "unknown")
                                safe_payload = sanitize_audit_payload(parsed_body) if parsed_body else {}
                                reason_val = ""
                                if isinstance(parsed_body, dict):
                                    reason_val = str(
                                        parsed_body.get("reason")
                                        or parsed_body.get("resolutionNotes")
                                        or parsed_body.get("releaseReason")
                                        or parsed_body.get("overrideReason")
                                        or ""
                                    )[:400]

                                factory = session_factory
                                if factory is None:
                                    from vorvik_shared.database import AsyncSessionLocal

                                    factory = AsyncSessionLocal

                                async with factory() as audit_sess:
                                    await record_audit_log(
                                        audit_sess,
                                        organization_id=ctx.organization_id,
                                        actor_id=ctx.user_id,
                                        actor_email=ctx.email,
                                        actor_role=ctx.role,
                                        property_id=prop_uuid,
                                        action=action,
                                        entity_ref=entity_ref,
                                        metadata={
                                            "method": method,
                                            "path": request.url.path,
                                            "status": status_code,
                                            "payload": safe_payload,
                                            "capturedBy": "universal_audit_middleware",
                                        },
                                        reason=reason_val,
                                        ip_address=ip_addr,
                                        correlation_id=corr,
                                    )
                                    await audit_sess.commit()
            except Exception as exc:
                _audit_logger.debug("Catch-all audit skipped gracefully: %s", exc)
            finally:
                clear_request_audit_context(tokens)
