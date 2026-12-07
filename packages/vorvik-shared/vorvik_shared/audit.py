"""Immutable audit logging helper shared across all VORWIK microservices."""

from __future__ import annotations

import json
from typing import Any
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession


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
    reason: str = "",
    ip_address: str = "",
    correlation_id: str = "",
) -> None:
    """Append an immutable audit log record inside the caller's ACID transaction."""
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
            "meta": json.dumps(metadata or {}),
            "reason": reason,
            "ip": ip_address,
            "corr": correlation_id,
        },
    )
