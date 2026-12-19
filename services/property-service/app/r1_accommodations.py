"""Phase 16 (RFQ R1) Router: Dormitory Halls & Beds, Operational Statuses, Facilities Inheritance & Multi-Photo Management."""

from __future__ import annotations

import asyncio
import json
import re
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any
from urllib.parse import urlparse
from uuid import UUID, uuid4

from fastapi import APIRouter, Body, Depends, HTTPException, Query, Request, Response, status
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.audit import record_audit_log
from vorvik_shared.cache import cache_delete_prefix, cache_get_json, cache_set_json
from vorvik_shared.database import get_db_session, set_tenant_rls_context
from vorvik_shared.domain import write_outbox_event
from vorvik_shared.dormitory_locks import (
    VALID_OPERATIONAL_STATUSES,
    apply_parent_hall_operational_restriction,
    derive_effective_operational_status,
    normalize_room_block_type,
    operational_status_to_flags,
    record_room_status_change,
    validate_and_lock_room_block_window,
    validate_room_status_transition,
)
from vorvik_shared.entitlements import require_quota
from vorvik_shared.media_storage import (
    decode_and_validate_image_payload,
    delete_accommodation_image,
    load_accommodation_image,
    store_accommodation_image,
    verify_photo_signature,
)
from vorvik_shared.phase16_r1_schema import (
    ensure_phase16_r1_schema,
    ensure_property_default_facilities,
)
from vorvik_shared.phase17_r2_schema import ensure_phase17_r2_schema
from vorvik_shared.phase18_r4_schema import ensure_phase18_r4_schema
from vorvik_shared.security import (
    TenantContext,
    decode_access_token,
    require_auth,
    require_permission,
    resolve_org_property_scoped,
)

router = APIRouter(tags=["r1-accommodations"])

VALID_CATEGORIES = ("standard_room", "dormitory_hall", "dormitory_bed", "villa")


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    return forwarded or (request.client.host if request.client else "unknown")


def _make_room_key(label: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9-]+", "", label.replace("RM ", "").replace("Room ", "").replace("Bed ", "B"))
    return (cleaned[:16] or label[:16] or "UNIT").upper()


async def _sync_rooms_count(session: AsyncSession, property_id: str) -> int:
    cnt = (
        await session.execute(
            text("SELECT COUNT(*) FROM prop.rooms WHERE property_id = :pid AND is_active = TRUE"),
            {"pid": property_id},
        )
    ).scalar() or 0
    await session.execute(
        text("UPDATE prop.properties SET rooms_count = :cnt WHERE id = :pid"),
        {"cnt": cnt, "pid": property_id},
    )
    return int(cnt)


async def sync_room_type_facilities_and_cache(
    session: AsyncSession,
    org_id: str,
    prop_id: str,
    rt_id: str,
    *,
    facility_ids: list[str] | None = None,
    amenity_names: list[str] | None = None,
) -> list[str]:
    """Attach normalized facilities to a room_type and sync its amenities JSONB compatibility array."""
    await ensure_property_default_facilities(session, org_id, prop_id)
    resolved_ids: list[str] = []

    if facility_ids is not None:
        cleaned_ids = [str(fid).strip() for fid in facility_ids if str(fid).strip()]
        if cleaned_ids:
            valid_rows = (
                await session.execute(
                    text(
                        """
                        SELECT id FROM prop.facilities
                        WHERE organization_id = :org AND property_id = :pid
                          AND CAST(id AS text) = ANY(:ids) AND is_active = TRUE
                        """
                    ),
                    {"org": org_id, "pid": prop_id, "ids": cleaned_ids},
                )
            ).all()
            resolved_ids = [str(r[0]) for r in valid_rows]
    elif amenity_names is not None:
        for raw_name in amenity_names:
            name = str(raw_name).strip()
            if not name:
                continue
            code = re.sub(r"[^A-Z0-9]+", "_", name.upper()).strip("_")[:64] or f"FAC_{uuid4().hex[:6].upper()}"
            existing = (
                await session.execute(
                    text(
                        """
                        SELECT id FROM prop.facilities
                        WHERE property_id = :pid AND (code = :code OR LOWER(name) = LOWER(:name))
                        LIMIT 1
                        """
                    ),
                    {"pid": prop_id, "code": code, "name": name},
                )
            ).first()
            if existing:
                resolved_ids.append(str(existing[0]))
            else:
                new_fid = str(uuid4())
                await session.execute(
                    text(
                        """
                        INSERT INTO prop.facilities (id, organization_id, property_id, code, name, category, icon, is_system_preset)
                        VALUES (:id, :org, :pid, :code, :name, 'Custom', 'check', FALSE)
                        """
                    ),
                    {"id": new_fid, "org": org_id, "pid": prop_id, "code": code, "name": name[:120]},
                )
                resolved_ids.append(new_fid)

    await session.execute(
        text("DELETE FROM prop.room_type_facilities WHERE organization_id = :org AND room_type_id = :rt_id"),
        {"org": org_id, "rt_id": rt_id},
    )
    for fid in dict.fromkeys(resolved_ids):
        await session.execute(
            text(
                """
                INSERT INTO prop.room_type_facilities (organization_id, room_type_id, facility_id)
                VALUES (:org, :rt_id, :fid)
                ON CONFLICT (room_type_id, facility_id) DO NOTHING
                """
            ),
            {"org": org_id, "rt_id": rt_id, "fid": fid},
        )

    names_rows = (
        await session.execute(
            text(
                """
                SELECT f.name
                FROM prop.room_type_facilities rtf
                JOIN prop.facilities f ON f.id = rtf.facility_id
                WHERE rtf.room_type_id = :rt_id AND f.is_active = TRUE
                ORDER BY f.is_system_preset DESC, f.name ASC
                """
            ),
            {"rt_id": rt_id},
        )
    ).all()
    names = [str(r[0]) for r in names_rows]
    await session.execute(
        text("UPDATE prop.room_types SET amenities = CAST(:amen AS jsonb) WHERE id = :rt_id"),
        {"amen": json.dumps(names), "rt_id": rt_id},
    )
    return names


async def load_effective_facilities_maps(
    session: AsyncSession,
    org_id: str,
    prop_id: str,
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, dict[str, list[str]]]]:
    """
    Return:
      - rt_facilities: {room_type_id: [{id, code, name, category, icon}]}
      - unit_overrides: {room_id: {'include': [fid...], 'exclude': [fid...]}}
    """
    rt_rows = (
        await session.execute(
            text(
                """
                SELECT rtf.room_type_id, f.id, f.code, f.name, f.category, f.icon
                FROM prop.room_type_facilities rtf
                JOIN prop.facilities f ON f.id = rtf.facility_id
                WHERE rtf.organization_id = :org AND f.property_id = :pid AND f.is_active = TRUE
                ORDER BY f.is_system_preset DESC, f.name ASC
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()
    rt_map: dict[str, list[dict[str, Any]]] = {}
    for row in rt_rows:
        rt_map.setdefault(str(row["room_type_id"]), []).append(
            {
                "id": str(row["id"]),
                "code": row["code"],
                "name": row["name"],
                "category": row["category"],
                "icon": row["icon"],
            }
        )

    ru_rows = (
        await session.execute(
            text(
                """
                SELECT ruf.room_id, ruf.facility_id, ruf.state, f.code, f.name, f.category, f.icon
                FROM prop.room_unit_facilities ruf
                JOIN prop.facilities f ON f.id = ruf.facility_id
                WHERE ruf.organization_id = :org AND f.property_id = :pid AND f.is_active = TRUE
                ORDER BY f.name ASC
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()
    unit_map: dict[str, dict[str, Any]] = {}
    for row in ru_rows:
        entry = unit_map.setdefault(
            str(row["room_id"]),
            {"include": [], "exclude": [], "includeObjs": []},
        )
        fid = str(row["facility_id"])
        if row["state"] == "exclude":
            entry["exclude"].append(fid)
        else:
            entry["include"].append(fid)
            entry["includeObjs"].append(
                {
                    "id": fid,
                    "code": row["code"],
                    "name": row["name"],
                    "category": row["category"],
                    "icon": row["icon"],
                }
            )
    return rt_map, unit_map


async def load_photos_maps(
    session: AsyncSession,
    org_id: str,
    prop_id: str,
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, list[dict[str, Any]]]]:
    """Return ordered photos keyed by room_type_id and room_id."""
    rows = (
        await session.execute(
            text(
                """
                SELECT id, room_type_id, room_id, storage_backend, url, caption,
                       mime_type, size_bytes, sort_order, is_primary, created_at
                FROM prop.accommodation_photos
                WHERE organization_id = :org AND property_id = :pid
                ORDER BY is_primary DESC, sort_order ASC, created_at ASC
                """
            ),
            {"org": org_id, "pid": prop_id},
        )
    ).mappings().all()
    by_rt: dict[str, list[dict[str, Any]]] = {}
    by_room: dict[str, list[dict[str, Any]]] = {}
    for r in rows:
        item = {
            "id": str(r["id"]),
            "roomTypeId": str(r["room_type_id"]) if r["room_type_id"] else None,
            "roomId": str(r["room_id"]) if r["room_id"] else None,
            "storageBackend": r["storage_backend"],
            "url": r["url"],
            "caption": r["caption"] or "",
            "mimeType": r["mime_type"],
            "sizeBytes": int(r["size_bytes"] or 0),
            "sortOrder": int(r["sort_order"] or 0),
            "isPrimary": bool(r["is_primary"]),
        }
        if r["room_type_id"]:
            by_rt.setdefault(str(r["room_type_id"]), []).append(item)
        if r["room_id"]:
            by_room.setdefault(str(r["room_id"]), []).append(item)
    return by_rt, by_room


async def _sync_room_type_cover_image(session: AsyncSession, rt_id: str) -> None:
    cover = (
        await session.execute(
            text(
                """
                SELECT url FROM prop.accommodation_photos
                WHERE room_type_id = :rt_id
                ORDER BY is_primary DESC, sort_order ASC, created_at ASC
                LIMIT 1
                """
            ),
            {"rt_id": rt_id},
        )
    ).first()
    if cover:
        await session.execute(
            text("UPDATE prop.room_types SET image_url = :u WHERE id = :rt_id"),
            {"u": str(cover[0]), "rt_id": rt_id},
        )


# ---------------------------------------------------------------------------
# Request Schemas
# ---------------------------------------------------------------------------
class CreateFacilityRequest(BaseModel):
    propertyId: str | None = None
    name: str = Field(min_length=2, max_length=120)
    category: str = Field(default="Custom", max_length=48)
    icon: str = Field(default="check", max_length=48)


class AssignTypeFacilitiesRequest(BaseModel):
    propertyId: str | None = None
    facilityIds: list[str] = Field(default_factory=list)


class AssignUnitFacilitiesRequest(BaseModel):
    propertyId: str | None = None
    includeFacilityIds: list[str] = Field(default_factory=list)
    excludeFacilityIds: list[str] = Field(default_factory=list)


class BedInput(BaseModel):
    bedNumber: str = Field(min_length=1, max_length=32)
    bedName: str = Field(default="", max_length=120)
    bedType: str = Field(default="Single Bunk Bed", max_length=120)
    capacity: int = Field(default=1, ge=1, le=6)
    baseRateOverride: Decimal | None = Field(default=None, ge=Decimal("0"))


class CreateDormitoryHallRequest(BaseModel):
    propertyId: str | None = None
    hallNumber: str = Field(min_length=1, max_length=32)
    hallName: str = Field(min_length=2, max_length=120)
    hallRoomTypeId: str
    bedRoomTypeId: str | None = None
    description: str = Field(default="", max_length=2000)
    floor: int = Field(default=1, ge=-5, le=200)
    locationLabel: str = Field(default="", max_length=120)
    maxOccupancy: int | None = Field(default=None, ge=1, le=100)
    bedCount: int = Field(default=0, ge=0, le=100)
    bedPrefix: str = Field(default="", max_length=16)
    defaultBedType: str = Field(default="Single Bunk Bed", max_length=120)
    defaultBedRate: Decimal | None = Field(default=None, ge=Decimal("0"))
    beds: list[BedInput] = Field(default_factory=list)
    wholeHallRateOverride: Decimal | None = Field(default=None, ge=Decimal("0"))
    includeFacilityIds: list[str] = Field(default_factory=list)


class AddBedsToHallRequest(BaseModel):
    propertyId: str | None = None
    bedRoomTypeId: str | None = None
    bedCount: int = Field(default=0, ge=0, le=50)
    bedPrefix: str = Field(default="", max_length=16)
    defaultBedType: str = Field(default="Single Bunk Bed", max_length=120)
    defaultBedCapacity: int = Field(default=1, ge=1, le=6)
    defaultBedRate: Decimal | None = Field(default=None, ge=Decimal("0"))
    beds: list[BedInput] = Field(default_factory=list)


class UpdateBedRequest(BaseModel):
    propertyId: str | None = None
    bedNumber: str | None = Field(default=None, min_length=1, max_length=32)
    bedName: str | None = Field(default=None, max_length=120)
    bedType: str | None = Field(default=None, max_length=120)
    capacity: int | None = Field(default=None, ge=1, le=6)
    baseRateOverride: Decimal | None = Field(default=None, ge=Decimal("0"))
    operationalStatus: str | None = None
    reason: str = Field(default="", max_length=320)


class UpdateOperationalStatusRequest(BaseModel):
    propertyId: str | None = None
    operationalStatus: str
    note: str | None = Field(default=None, max_length=160)
    reason: str = Field(default="", max_length=320)


class PhotoUploadRequest(BaseModel):
    propertyId: str | None = None
    roomTypeId: str | None = None
    roomId: str | None = None
    roomKey: str | None = None
    dataUri: str | None = None
    imageUrl: str | None = None
    caption: str = Field(default="", max_length=240)
    isPrimary: bool = False


class UpdatePhotoRequest(BaseModel):
    caption: str | None = Field(default=None, max_length=240)
    isPrimary: bool | None = None


class ReorderPhotosRequest(BaseModel):
    propertyId: str | None = None
    photoIds: list[str] = Field(min_length=1, max_length=50)


class CreateRoomBlockRequest(BaseModel):
    propertyId: str | None = None
    roomNumber: str = Field(min_length=1, max_length=32)
    blockType: str = Field(default="MAINTENANCE", max_length=32)
    startDate: date
    endDate: date
    reason: str = Field(min_length=2, max_length=500)


class UpdateRoomBlockRequest(BaseModel):
    propertyId: str | None = None
    blockType: str | None = Field(default=None, max_length=32)
    startDate: date | None = None
    endDate: date | None = None
    reason: str | None = Field(default=None, min_length=2, max_length=500)


class ReleaseRoomBlockRequest(BaseModel):
    releaseReason: str = Field(default="", max_length=500)
    restoreStatus: str | None = Field(default=None, max_length=32)


# ---------------------------------------------------------------------------
# Facilities Endpoints
# ---------------------------------------------------------------------------
@router.get("/api/v1/facilities")
async def list_facilities(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase16_r1_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_org_property_scoped(session, ctx, property_id, columns="id")
    prop_id = str(prop["id"])
    await ensure_property_default_facilities(session, ctx.organization_id, prop_id)
    await session.commit()

    rows = (
        await session.execute(
            text(
                """
                SELECT id, code, name, category, icon, is_system_preset
                FROM prop.facilities
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                ORDER BY is_system_preset DESC, category ASC, name ASC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "code": r["code"],
            "name": r["name"],
            "category": r["category"],
            "icon": r["icon"],
            "isSystemPreset": bool(r["is_system_preset"]),
        }
        for r in rows
    ]


@router.post("/api/v1/facilities", status_code=status.HTTP_201_CREATED)
async def create_custom_facility(
    body: CreateFacilityRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase16_r1_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_org_property_scoped(session, ctx, body.propertyId, columns="id")
    prop_id = str(prop["id"])

    clean_name = body.name.strip()
    code = re.sub(r"[^A-Z0-9]+", "_", clean_name.upper()).strip("_")[:64]
    if not code:
        raise HTTPException(status_code=422, detail="Invalid facility name")

    existing = (
        await session.execute(
            text(
                """
                SELECT id, is_active FROM prop.facilities
                WHERE property_id = :pid AND (code = :code OR LOWER(name) = LOWER(:name))
                LIMIT 1
                """
            ),
            {"pid": prop_id, "code": code, "name": clean_name},
        )
    ).mappings().first()
    if existing:
        if not existing["is_active"]:
            await session.execute(
                text("UPDATE prop.facilities SET is_active = TRUE, name = :name WHERE id = :id"),
                {"id": str(existing["id"]), "name": clean_name},
            )
            await session.commit()
            return {
                "id": str(existing["id"]),
                "code": code,
                "name": clean_name,
                "category": body.category.strip() or "Custom",
                "icon": body.icon.strip() or "check",
                "isSystemPreset": False,
            }
        raise HTTPException(status_code=409, detail=f"Facility '{clean_name}' already exists for this property")

    fid = str(uuid4())
    await session.execute(
        text(
            """
            INSERT INTO prop.facilities (id, organization_id, property_id, code, name, category, icon, is_system_preset)
            VALUES (:id, :org, :pid, :code, :name, :cat, :icon, FALSE)
            """
        ),
        {
            "id": fid,
            "org": ctx.organization_id,
            "pid": prop_id,
            "code": code,
            "name": clean_name,
            "cat": body.category.strip() or "Custom",
            "icon": body.icon.strip() or "check",
        },
    )
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="facility.created",
        entity_ref=code,
        metadata={"name": clean_name},
        ip_address=_client_ip(request),
    )
    await session.commit()
    return {
        "id": fid,
        "code": code,
        "name": clean_name,
        "category": body.category.strip() or "Custom",
        "icon": body.icon.strip() or "check",
        "isSystemPreset": False,
    }


@router.delete("/api/v1/facilities/{facility_id}")
async def delete_facility(
    facility_id: str,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase16_r1_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_org_property_scoped(session, ctx, property_id, columns="id")
    prop_id = str(prop["id"])
    row = (
        await session.execute(
            text(
                """
                UPDATE prop.facilities SET is_active = FALSE
                WHERE id = :id AND organization_id = :org AND property_id = :pid
                RETURNING id
                """
            ),
            {"id": facility_id, "org": ctx.organization_id, "pid": prop_id},
        )
    ).first()
    if not row:
        raise HTTPException(status_code=404, detail="Facility not found")
    await session.execute(
        text("DELETE FROM prop.room_type_facilities WHERE facility_id = :fid"),
        {"fid": facility_id},
    )
    await session.execute(
        text("DELETE FROM prop.room_unit_facilities WHERE facility_id = :fid"),
        {"fid": facility_id},
    )
    await session.commit()
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    return {"status": "deleted", "id": facility_id}


@router.put("/api/v1/room-types/{rt_id}/facilities")
async def assign_room_type_facilities(
    rt_id: str,
    body: AssignTypeFacilitiesRequest,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase16_r1_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    rt = (
        await session.execute(
            text(
                """
                SELECT id, property_id FROM prop.room_types
                WHERE id = :id AND organization_id = :org AND is_active = TRUE
                """
            ),
            {"id": rt_id, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not rt:
        raise HTTPException(status_code=404, detail="Room type not found")
    prop_id = str(rt["property_id"])
    ctx.assert_tenant_scope(ctx.organization_id, prop_id)

    names = await sync_room_type_facilities_and_cache(
        session, ctx.organization_id, prop_id, rt_id, facility_ids=body.facilityIds
    )
    await session.commit()
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    await cache_delete_prefix("pub:hotel:")
    return {"roomTypeId": rt_id, "facilities": names}


@router.put("/api/v1/rooms/{room_key}/facilities")
async def assign_unit_facility_overrides(
    room_key: str,
    body: AssignUnitFacilitiesRequest,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase16_r1_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_org_property_scoped(session, ctx, body.propertyId or property_id, columns="id")
    prop_id = str(prop["id"])
    rm = (
        await session.execute(
            text(
                """
                SELECT id, room_number FROM prop.rooms
                WHERE organization_id = :org AND property_id = :pid
                  AND (room_key = :rk OR room_number = :rk) AND is_active = TRUE
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "rk": room_key},
        )
    ).mappings().first()
    if not rm:
        raise HTTPException(status_code=404, detail="Accommodation unit not found")
    room_id = str(rm["id"])

    await session.execute(
        text("DELETE FROM prop.room_unit_facilities WHERE organization_id = :org AND room_id = :rid"),
        {"org": ctx.organization_id, "rid": room_id},
    )
    exclude_set = {x.strip() for x in body.excludeFacilityIds if x.strip()}
    include_set = {x.strip() for x in body.includeFacilityIds if x.strip()} - exclude_set
    all_ids = list(include_set | exclude_set)
    if all_ids:
        valid = (
            await session.execute(
                text(
                    """
                    SELECT id FROM prop.facilities
                    WHERE organization_id = :org AND property_id = :pid
                      AND CAST(id AS text) = ANY(:ids) AND is_active = TRUE
                    """
                ),
                {"org": ctx.organization_id, "pid": prop_id, "ids": all_ids},
            )
        ).all()
        valid_ids = {str(r[0]) for r in valid}
        for fid in include_set & valid_ids:
            await session.execute(
                text(
                    """
                    INSERT INTO prop.room_unit_facilities (organization_id, room_id, facility_id, state)
                    VALUES (:org, :rid, :fid, 'include')
                    ON CONFLICT (room_id, facility_id) DO UPDATE SET state = 'include'
                    """
                ),
                {"org": ctx.organization_id, "rid": room_id, "fid": fid},
            )
        for fid in exclude_set & valid_ids:
            await session.execute(
                text(
                    """
                    INSERT INTO prop.room_unit_facilities (organization_id, room_id, facility_id, state)
                    VALUES (:org, :rid, :fid, 'exclude')
                    ON CONFLICT (room_id, facility_id) DO UPDATE SET state = 'exclude'
                    """
                ),
                {"org": ctx.organization_id, "rid": room_id, "fid": fid},
            )

    await session.commit()
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    return {
        "roomKey": room_key,
        "includeFacilityIds": sorted(include_set),
        "excludeFacilityIds": sorted(exclude_set),
    }


# ---------------------------------------------------------------------------
# Dormitory Halls & Configurable Individual Beds Endpoints
# ---------------------------------------------------------------------------
@router.post("/api/v1/rooms/dormitories", status_code=status.HTTP_201_CREATED)
async def create_dormitory_hall_with_beds(
    body: CreateDormitoryHallRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    """Create a parent Dormitory Hall plus any configurable number of child Dormitory Beds atomically."""
    await ensure_phase16_r1_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_org_property_scoped(session, ctx, body.propertyId, columns="id")
    prop_id = str(prop["id"])

    requested_beds: list[BedInput] = list(body.beds)
    if not requested_beds and body.bedCount > 0:
        prefix = body.bedPrefix.strip()
        if not prefix:
            # Derive readable prefix like "A" from "Dormitory Hall A" or "Bed"
            tokens = [t for t in re.split(r"\s+", body.hallName.strip()) if t]
            suffix = tokens[-1] if tokens and len(tokens[-1]) <= 3 else ""
            prefix = f"Bed {suffix}" if suffix else f"{body.hallNumber.strip()}-B"
        for idx in range(1, body.bedCount + 1):
            label = f"{prefix}{idx}" if prefix.endswith("-") or len(prefix.split()) > 1 else f"{prefix} {idx}"
            requested_beds.append(
                BedInput(
                    bedNumber=label[:32],
                    bedName=label[:120],
                    bedType=body.defaultBedType,
                    capacity=1,
                    baseRateOverride=body.defaultBedRate,
                )
            )

    total_new_units = 1 + len(requested_beds)
    rooms_used = int(
        (
            await session.execute(
                text("SELECT COUNT(*) FROM prop.rooms WHERE organization_id = :org AND is_active = TRUE"),
                {"org": ctx.organization_id},
            )
        ).scalar()
        or 0
    )
    await require_quota(
        session, ctx.organization_id, quota_key="maxRooms", current_count=rooms_used, increment=total_new_units
    )

    hall_rt = (
        await session.execute(
            text(
                """
                SELECT id, name, bed_config, size_sqm, base_rate, max_adults, max_children
                FROM prop.room_types
                WHERE id = :rt_id AND organization_id = :org AND property_id = :pid AND is_active = TRUE
                """
            ),
            {"rt_id": body.hallRoomTypeId, "org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().first()
    if not hall_rt:
        raise HTTPException(status_code=404, detail="Dormitory hall category/type not found for property")

    bed_rt_id = body.bedRoomTypeId or str(hall_rt["id"])
    bed_rt = (
        await session.execute(
            text(
                """
                SELECT id, name, base_rate, bed_config
                FROM prop.room_types
                WHERE id = :rt_id AND organization_id = :org AND property_id = :pid AND is_active = TRUE
                """
            ),
            {"rt_id": bed_rt_id, "org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().first()
    if not bed_rt:
        raise HTTPException(status_code=404, detail="Dormitory bed category/type not found for property")

    hall_num = body.hallNumber.strip()
    hall_key = _make_room_key(hall_num)
    dup_hall = await session.execute(
        text("SELECT id FROM prop.rooms WHERE property_id = :pid AND (room_number = :num OR room_key = :rk)"),
        {"pid": prop_id, "num": hall_num, "rk": hall_key},
    )
    if dup_hall.first():
        raise HTTPException(status_code=409, detail=f"Accommodation '{hall_num}' already exists in this property")

    max_occ = body.maxOccupancy or max(len(requested_beds), int(hall_rt["max_adults"] or 1))
    hall_id = str(uuid4())
    hall_details = f"{body.hallName.strip()} · {len(requested_beds)} beds · {hall_rt['bed_config']}"
    await session.execute(
        text(
            """
            INSERT INTO prop.rooms (
                id, organization_id, property_id, room_type_id, room_key, room_number,
                room_type, category, parent_unit_id, unit_name, description,
                floor, location_label, details, occupancy, housekeeping, operational_status,
                occupant_or_note, base_rate_override, max_adults, max_children, total_capacity,
                bedroom_count, bed_config
            )
            VALUES (
                :id, :org, :pid, :rt_id, :rk, :num,
                :rtype, 'dormitory_hall', NULL, :uname, :desc,
                :fl, :loc, :det, 'Available', 'Inspected', 'Available',
                '', :override, :madults, 0, :tot_cap,
                1, :bconf
            )
            """
        ),
        {
            "id": hall_id,
            "org": ctx.organization_id,
            "pid": prop_id,
            "rt_id": str(hall_rt["id"]),
            "rk": hall_key,
            "num": hall_num,
            "rtype": hall_rt["name"],
            "uname": body.hallName.strip(),
            "desc": body.description.strip(),
            "fl": body.floor,
            "loc": body.locationLabel.strip(),
            "det": hall_details[:255],
            "override": body.wholeHallRateOverride,
            "madults": max_occ,
            "tot_cap": max_occ,
            "bconf": f"{len(requested_beds)} Shared Dormitory Beds" if requested_beds else hall_rt["bed_config"],
        },
    )

    created_beds: list[dict[str, Any]] = []
    seen_bed_nums: set[str] = {hall_num.lower()}
    for bed in requested_beds:
        bnum = bed.bedNumber.strip()
        if bnum.lower() in seen_bed_nums:
            raise HTTPException(status_code=409, detail=f"Duplicate bed identifier '{bnum}'")
        seen_bed_nums.add(bnum.lower())
        bkey = _make_room_key(bnum)
        dup_bed = await session.execute(
            text("SELECT id FROM prop.rooms WHERE property_id = :pid AND (room_number = :num OR room_key = :rk)"),
            {"pid": prop_id, "num": bnum, "rk": bkey},
        )
        if dup_bed.first():
            raise HTTPException(status_code=409, detail=f"Unit identifier '{bnum}' already exists in property")

        bed_id = str(uuid4())
        bname = bed.bedName.strip() or bnum
        await session.execute(
            text(
                """
                INSERT INTO prop.rooms (
                    id, organization_id, property_id, room_type_id, room_key, room_number,
                    room_type, category, parent_unit_id, unit_name, description,
                    floor, location_label, details, occupancy, housekeeping, operational_status,
                    occupant_or_note, base_rate_override, max_adults, max_children, total_capacity,
                    bedroom_count, bed_config
                )
                VALUES (
                    :id, :org, :pid, :rt_id, :rk, :num,
                    :rtype, 'dormitory_bed', :pid_parent, :uname, :desc,
                    :fl, :loc, :det, 'Available', 'Inspected', 'Available',
                    '', :override, :cap, 0, :cap,
                    1, :bconf
                )
                """
            ),
            {
                "id": bed_id,
                "org": ctx.organization_id,
                "pid": prop_id,
                "rt_id": str(bed_rt["id"]),
                "rk": bkey,
                "num": bnum,
                "rtype": bed_rt["name"],
                "pid_parent": hall_id,
                "uname": bname,
                "desc": f"Bed in {body.hallName.strip()}",
                "fl": body.floor,
                "loc": body.hallName.strip(),
                "det": f"{bed.bedType.strip()} · {body.hallName.strip()}"[:255],
                "override": bed.baseRateOverride,
                "cap": bed.capacity,
                "bconf": bed.bedType.strip(),
            },
        )
        created_beds.append(
            {
                "uuid": bed_id,
                "id": bkey,
                "number": bnum,
                "unitName": bname,
                "bedType": bed.bedType.strip(),
                "capacity": bed.capacity,
                "operationalStatus": "Available",
                "baseRate": float(bed.baseRateOverride if bed.baseRateOverride is not None else bed_rt["base_rate"]),
            }
        )

    if body.includeFacilityIds:
        for fid in dict.fromkeys(body.includeFacilityIds):
            await session.execute(
                text(
                    """
                    INSERT INTO prop.room_unit_facilities (organization_id, room_id, facility_id, state)
                    VALUES (:org, :rid, :fid, 'include')
                    ON CONFLICT DO NOTHING
                    """
                ),
                {"org": ctx.organization_id, "rid": hall_id, "fid": fid},
            )

    await _sync_rooms_count(session, prop_id)
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="dormitory_hall.created",
        entity_ref=hall_num,
        metadata={"hallName": body.hallName.strip(), "bedCount": len(created_beds)},
        ip_address=_client_ip(request),
    )
    await session.commit()
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    await cache_delete_prefix(f"properties:{ctx.organization_id}")
    return {
        "uuid": hall_id,
        "id": hall_key,
        "number": hall_num,
        "unitName": body.hallName.strip(),
        "category": "dormitory_hall",
        "bedCount": len(created_beds),
        "beds": created_beds,
    }


# ---------------------------------------------------------------------------
# R4 Room Blocking Endpoints (Maintenance & Owner Use with Reason + Date Range)
# ---------------------------------------------------------------------------
def _require_block_permission(ctx: TenantContext, block_type: str) -> None:
    can_manage = ctx.has_permission("rooms:manage") or ctx.has_permission("operations:manage")
    can_front_desk = can_manage or ctx.has_permission("operations:front_desk")
    can_hk = can_front_desk or ctx.has_permission("operations:housekeeping")
    if block_type == "OWNER":
        if not can_front_desk:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Front Desk or Management permission is required to place or release Owner Use blocks.",
            )
        return
    if not can_hk:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Maintenance, Housekeeping, Front Desk, or Management permission is required to manage maintenance blocks.",
        )


def _block_target_op_status(block_type: str) -> str:
    return "Maintenance" if block_type == "MAINTENANCE" else "Blocked"


def _serialize_room_block(row: dict[str, Any], today_d: date) -> dict[str, Any]:
    sd: date = row["start_date"]
    ed: date = row["end_date"]
    is_act = bool(row.get("is_active", True))
    if not is_act:
        lifecycle = "Released"
    elif sd <= today_d < ed:
        lifecycle = "Active Now"
    elif sd > today_d:
        lifecycle = "Scheduled"
    else:
        lifecycle = "Completed"
    btype = (row.get("block_type") or "OOO").upper()
    return {
        "id": str(row["id"]),
        "roomId": str(row["room_id"]) if row.get("room_id") else None,
        "roomNumber": row["room_number"],
        "unitName": row.get("unit_name") or row["room_number"],
        "roomType": row.get("room_type") or "",
        "category": row.get("category") or "standard_room",
        "blockType": btype,
        "blockLabel": "Owner Use" if btype == "OWNER" else ("Maintenance" if btype == "MAINTENANCE" else ("iCal Sync" if btype == "ICAL" else "OOO / Maintenance")),
        "startDate": sd.isoformat(),
        "endDate": ed.isoformat(),
        "nights": max(1, (ed - sd).days),
        "reason": row.get("reason") or "",
        "maintenanceTicketId": str(row["maintenance_ticket_id"]) if row.get("maintenance_ticket_id") else None,
        "isActive": is_act,
        "lifecycle": lifecycle,
        "createdByEmail": row.get("created_by_email") or "",
        "createdByName": row.get("created_by_name") or "",
        "createdAt": row["created_at"].isoformat() if row.get("created_at") else None,
        "releasedAt": row["released_at"].isoformat() if row.get("released_at") else None,
        "releasedByEmail": row.get("released_by_email") or "",
        "releaseReason": row.get("release_reason") or "",
    }


@router.get("/api/v1/rooms/blocks")
async def list_room_blocks(
    property_id: str | None = Query(default=None),
    room_number: str | None = Query(default=None),
    block_type: str | None = Query(default=None),
    include_released: bool = Query(default=False),
    start_date: date | None = Query(default=None),
    end_date: date | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """List room blocks (Maintenance, Owner Use, OOO, iCal) with date range and reason metadata."""
    await ensure_phase16_r1_schema(session)
    await ensure_phase18_r4_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_org_property_scoped(session, ctx, property_id, columns="id")
    prop_id = str(prop["id"])

    rows = (
        await session.execute(
            text(
                """
                SELECT blk.id, blk.room_id, blk.room_number, blk.block_type, blk.start_date, blk.end_date,
                       blk.reason, blk.maintenance_ticket_id, blk.is_active,
                       blk.created_by_email, blk.created_by_name, blk.created_at,
                       blk.released_at, blk.released_by_email, blk.release_reason,
                       r.unit_name, r.room_type, r.category
                FROM prop.room_blocks blk
                LEFT JOIN prop.rooms r ON r.property_id = blk.property_id AND r.room_number = blk.room_number AND r.is_active = TRUE
                WHERE blk.organization_id = :org AND blk.property_id = :pid
                  AND (:inc_rel = TRUE OR blk.is_active = TRUE)
                ORDER BY blk.is_active DESC, blk.start_date ASC, blk.created_at DESC
                LIMIT 500
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "inc_rel": include_released},
        )
    ).mappings().all()

    today_d = date.today()
    items = [_serialize_room_block(dict(r), today_d) for r in rows]

    if room_number:
        rn_q = room_number.strip().lower()
        items = [x for x in items if x["roomNumber"].lower() == rn_q or x["unitName"].lower() == rn_q]
    if block_type and block_type.strip().upper() != "ALL":
        bt_q = block_type.strip().upper()
        if bt_q == "MAINTENANCE_ALL":
            items = [x for x in items if x["blockType"] in ("MAINTENANCE", "OOO")]
        else:
            items = [x for x in items if x["blockType"] == bt_q]
    if start_date:
        items = [x for x in items if x["endDate"] > start_date.isoformat()]
    if end_date:
        items = [x for x in items if x["startDate"] < end_date.isoformat()]

    active_items = [x for x in items if x["isActive"]]
    return {
        "propertyId": prop_id,
        "summary": {
            "activeTotal": len(active_items),
            "maintenanceCount": sum(1 for x in active_items if x["blockType"] in ("MAINTENANCE", "OOO")),
            "ownerUseCount": sum(1 for x in active_items if x["blockType"] == "OWNER"),
            "coveringTodayCount": sum(1 for x in active_items if x["lifecycle"] == "Active Now"),
            "scheduledFutureCount": sum(1 for x in active_items if x["lifecycle"] == "Scheduled"),
        },
        "blocks": items,
    }


@router.post("/api/v1/rooms/blocks", status_code=status.HTTP_201_CREATED)
async def create_room_block(
    body: CreateRoomBlockRequest,
    request: Request,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Create a Maintenance or Owner Use block on a room, dormitory hall, bed, or villa for a date range & reason."""
    await ensure_phase16_r1_schema(session)
    await ensure_phase17_r2_schema(session)
    await ensure_phase18_r4_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_org_property_scoped(session, ctx, body.propertyId, columns="id")
    prop_id = str(prop["id"])

    norm_type = normalize_room_block_type(body.blockType)
    _require_block_permission(ctx, norm_type)

    clean_reason = body.reason.strip()
    unit = await validate_and_lock_room_block_window(
        session,
        prop_id,
        body.roomNumber.strip(),
        body.startDate,
        body.endDate,
        clean_reason,
    )
    canonical_rn = unit["room_number"]
    room_id = str(unit["id"])
    block_id = str(uuid4())

    try:
        await session.execute(
            text(
                """
                INSERT INTO prop.room_blocks (
                    id, organization_id, property_id, room_id, room_number, block_type,
                    start_date, end_date, reason, is_active,
                    created_by, created_by_email, created_by_name
                )
                VALUES (
                    :id, :org, :pid, :rid, :rn, :btype,
                    :sd, :ed, :reason, TRUE,
                    :by, :bemail, :bname
                )
                """
            ),
            {
                "id": block_id,
                "org": ctx.organization_id,
                "pid": prop_id,
                "rid": room_id,
                "rn": canonical_rn,
                "btype": norm_type,
                "sd": body.startDate,
                "ed": body.endDate,
                "reason": clean_reason,
                "by": ctx.user_id,
                "bemail": ctx.email,
                "bname": ctx.full_name or ctx.email,
            },
        )
    except IntegrityError as exc:
        await session.rollback()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Room {canonical_rn} already has an overlapping block during {body.startDate} → {body.endDate}.",
        ) from exc

    today_d = date.today()
    status_updated = None
    if body.startDate <= today_d < body.endDate:
        prev_op = derive_effective_operational_status(
            unit["occupancy"], unit["housekeeping"], unit["operational_status"]
        )
        target_op = _block_target_op_status(norm_type)
        _, next_occ, next_hk = operational_status_to_flags(target_op)
        note_prefix = "Owner Use" if norm_type == "OWNER" else "Maintenance Block"
        await session.execute(
            text(
                """
                UPDATE prop.rooms
                SET operational_status = :op,
                    occupancy = :occ,
                    housekeeping = :hk,
                    occupant_or_note = :note
                WHERE id = :rid
                """
            ),
            {
                "op": target_op,
                "occ": next_occ,
                "hk": next_hk,
                "note": f"{note_prefix}: {clean_reason[:80]}",
                "rid": room_id,
            },
        )
        if prev_op != target_op:
            await record_room_status_change(
                session,
                organization_id=ctx.organization_id,
                property_id=prop_id,
                room_id=room_id,
                room_number=canonical_rn,
                actor_id=ctx.user_id,
                actor_email=ctx.email,
                actor_name=ctx.full_name,
                actor_role=ctx.role,
                previous_state=prev_op,
                new_state=target_op,
                reason=f"{note_prefix} ({body.startDate} → {body.endDate}): {clean_reason}",
                source="room_block",
                ip_address=_client_ip(request),
            )
        status_updated = target_op
    else:
        await record_audit_log(
            session,
            organization_id=ctx.organization_id,
            actor_id=ctx.user_id,
            actor_email=ctx.email,
            actor_role=ctx.role,
            property_id=prop_id,
            action="room_block.created",
            entity_ref=canonical_rn,
            metadata={
                "blockId": block_id,
                "blockType": norm_type,
                "startDate": body.startDate.isoformat(),
                "endDate": body.endDate.isoformat(),
            },
            reason=clean_reason,
            ip_address=_client_ip(request),
        )

    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=UUID(prop_id),
        aggregate_type="room_block",
        aggregate_id=UUID(block_id),
        event_type="room_block.created",
        payload={
            "blockId": block_id,
            "roomNumber": canonical_rn,
            "blockType": norm_type,
            "startDate": body.startDate.isoformat(),
            "endDate": body.endDate.isoformat(),
            "reason": clean_reason,
        },
    )
    await session.commit()
    await cache_set_json(
        f"room_status:version:{prop_id}",
        {"ts": datetime.now(timezone.utc).isoformat(), "room": canonical_rn, "status": status_updated or "ScheduledBlock"},
        ttl_seconds=3600,
    )
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    await cache_delete_prefix("pub:hotel:")

    return {
        "id": block_id,
        "roomId": room_id,
        "roomNumber": canonical_rn,
        "blockType": norm_type,
        "blockLabel": "Owner Use" if norm_type == "OWNER" else ("Maintenance" if norm_type == "MAINTENANCE" else "OOO / Maintenance"),
        "startDate": body.startDate.isoformat(),
        "endDate": body.endDate.isoformat(),
        "nights": (body.endDate - body.startDate).days,
        "reason": clean_reason,
        "lifecycle": "Active Now" if body.startDate <= today_d < body.endDate else ("Scheduled" if body.startDate > today_d else "Completed"),
        "operationalStatusUpdated": status_updated,
        "isActive": True,
    }


@router.patch("/api/v1/rooms/blocks/{block_id}")
async def update_room_block(
    block_id: str,
    body: UpdateRoomBlockRequest,
    request: Request,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Update a Maintenance or Owner Use room block's dates, type, or reason."""
    await ensure_phase16_r1_schema(session)
    await ensure_phase17_r2_schema(session)
    await ensure_phase18_r4_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_org_property_scoped(session, ctx, body.propertyId or property_id, columns="id")
    prop_id = str(prop["id"])

    existing = (
        await session.execute(
            text(
                """
                SELECT id, room_id, room_number, block_type, start_date, end_date, reason
                FROM prop.room_blocks
                WHERE id = :bid AND organization_id = :org AND property_id = :pid AND is_active = TRUE
                FOR UPDATE
                """
            ),
            {"bid": block_id, "org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().first()
    if not existing:
        raise HTTPException(status_code=404, detail="Active room block not found")
    if (existing["block_type"] or "").upper() == "ICAL":
        raise HTTPException(status_code=409, detail="External OTA iCal blocks cannot be edited directly.")

    old_type = (existing["block_type"] or "MAINTENANCE").upper()
    new_type = normalize_room_block_type(body.blockType) if body.blockType is not None else old_type
    _require_block_permission(ctx, old_type)
    _require_block_permission(ctx, new_type)

    new_sd = body.startDate or existing["start_date"]
    new_ed = body.endDate or existing["end_date"]
    new_reason = body.reason.strip() if body.reason is not None else (existing["reason"] or "").strip()

    unit = await validate_and_lock_room_block_window(
        session,
        prop_id,
        existing["room_number"],
        new_sd,
        new_ed,
        new_reason,
        exclude_block_id=block_id,
    )

    try:
        await session.execute(
            text(
                """
                UPDATE prop.room_blocks
                SET block_type = :btype, start_date = :sd, end_date = :ed, reason = :reason, updated_at = NOW()
                WHERE id = :bid AND organization_id = :org AND property_id = :pid
                """
            ),
            {"btype": new_type, "sd": new_sd, "ed": new_ed, "reason": new_reason, "bid": block_id, "org": ctx.organization_id, "pid": prop_id},
        )
    except IntegrityError as exc:
        await session.rollback()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Updated range {new_sd} → {new_ed} overlaps another active block on {existing['room_number']}.",
        ) from exc

    today_d = date.today()
    prev_op = derive_effective_operational_status(unit["occupancy"], unit["housekeeping"], unit["operational_status"])
    was_today = existing["start_date"] <= today_d < existing["end_date"]
    is_today = new_sd <= today_d < new_ed

    if is_today:
        target_op = _block_target_op_status(new_type)
        _, next_occ, next_hk = operational_status_to_flags(target_op)
        await session.execute(
            text("UPDATE prop.rooms SET operational_status = :op, occupancy = :occ, housekeeping = :hk, occupant_or_note = :note WHERE id = :rid"),
            {"op": target_op, "occ": next_occ, "hk": next_hk, "note": new_reason[:80], "rid": str(unit["id"])},
        )
        if prev_op != target_op:
            await record_room_status_change(
                session,
                organization_id=ctx.organization_id,
                property_id=prop_id,
                room_id=unit["id"],
                room_number=unit["room_number"],
                actor_id=ctx.user_id,
                actor_email=ctx.email,
                actor_name=ctx.full_name,
                actor_role=ctx.role,
                previous_state=prev_op,
                new_state=target_op,
                reason=f"Updated room block ({new_sd} → {new_ed}): {new_reason}",
                source="room_block",
                ip_address=_client_ip(request),
            )
    elif was_today and not is_today and prev_op in ("Blocked", "Maintenance"):
        restore_op = "Dirty" if new_type in ("MAINTENANCE", "OOO") else "Available"
        _, next_occ, next_hk = operational_status_to_flags(restore_op)
        await session.execute(
            text("UPDATE prop.rooms SET operational_status = :op, occupancy = :occ, housekeeping = :hk, occupant_or_note = '' WHERE id = :rid"),
            {"op": restore_op, "occ": next_occ, "hk": next_hk, "rid": str(unit["id"])},
        )
        await record_room_status_change(
            session,
            organization_id=ctx.organization_id,
            property_id=prop_id,
            room_id=unit["id"],
            room_number=unit["room_number"],
            actor_id=ctx.user_id,
            actor_email=ctx.email,
            actor_name=ctx.full_name,
            actor_role=ctx.role,
            previous_state=prev_op,
            new_state=restore_op,
            reason=f"Block rescheduled to {new_sd} → {new_ed}",
            source="room_block",
            ip_address=_client_ip(request),
        )

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="room_block.updated",
        entity_ref=unit["room_number"],
        metadata={"blockId": block_id, "blockType": new_type, "startDate": new_sd.isoformat(), "endDate": new_ed.isoformat()},
        reason=new_reason,
        ip_address=_client_ip(request),
    )
    await session.commit()
    await cache_set_json(
        f"room_status:version:{prop_id}",
        {"ts": datetime.now(timezone.utc).isoformat(), "room": unit["room_number"], "status": "BlockUpdated"},
        ttl_seconds=3600,
    )
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    await cache_delete_prefix("pub:hotel:")
    return {
        "id": block_id,
        "roomNumber": unit["room_number"],
        "blockType": new_type,
        "startDate": new_sd.isoformat(),
        "endDate": new_ed.isoformat(),
        "nights": (new_ed - new_sd).days,
        "reason": new_reason,
        "isActive": True,
    }


@router.post("/api/v1/rooms/blocks/{block_id}/release")
@router.delete("/api/v1/rooms/blocks/{block_id}")
async def release_room_block(
    block_id: str,
    request: Request,
    property_id: str | None = Query(default=None),
    body: ReleaseRoomBlockRequest | None = Body(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Release / remove an active Maintenance or Owner Use block early and restore room inventory."""
    await ensure_phase16_r1_schema(session)
    await ensure_phase17_r2_schema(session)
    await ensure_phase18_r4_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_org_property_scoped(session, ctx, property_id, columns="id")
    prop_id = str(prop["id"])

    blk = (
        await session.execute(
            text(
                """
                SELECT id, room_id, room_number, block_type, start_date, end_date, reason, maintenance_ticket_id
                FROM prop.room_blocks
                WHERE id = :bid AND organization_id = :org AND property_id = :pid AND is_active = TRUE
                FOR UPDATE
                """
            ),
            {"bid": block_id, "org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().first()
    if not blk:
        raise HTTPException(status_code=404, detail="Active room block not found")

    btype = (blk["block_type"] or "MAINTENANCE").upper()
    _require_block_permission(ctx, btype)
    rel_reason = (body.releaseReason.strip() if body and body.releaseReason else "") or "Released by staff"

    await session.execute(
        text(
            """
            UPDATE prop.room_blocks
            SET is_active = FALSE, released_at = NOW(), released_by = :uid,
                released_by_email = :uemail, release_reason = :rreason, updated_at = NOW()
            WHERE id = :bid AND organization_id = :org AND property_id = :pid
            """
        ),
        {"bid": block_id, "org": ctx.organization_id, "pid": prop_id, "uid": ctx.user_id, "uemail": ctx.email, "rreason": rel_reason},
    )

    today_d = date.today()
    restored_to: str | None = None
    if blk["start_date"] <= today_d < blk["end_date"]:
        other_today = (
            await session.execute(
                text(
                    """
                    SELECT id FROM prop.room_blocks
                    WHERE property_id = :pid AND room_number = :rn AND is_active = TRUE
                      AND start_date <= :td AND end_date > :td
                    LIMIT 1
                    """
                ),
                {"pid": prop_id, "rn": blk["room_number"], "td": today_d},
            )
        ).first()
        if not other_today:
            rm = (
                await session.execute(
                    text(
                        """
                        SELECT id, occupancy, housekeeping, operational_status
                        FROM prop.rooms
                        WHERE property_id = :pid AND room_number = :rn AND is_active = TRUE
                        """
                    ),
                    {"pid": prop_id, "rn": blk["room_number"]},
                )
            ).mappings().first()
            if rm:
                prev_op = derive_effective_operational_status(
                    rm["occupancy"], rm["housekeeping"], rm["operational_status"]
                )
                if prev_op in ("Blocked", "Maintenance"):
                    default_restore = "Dirty" if btype in ("MAINTENANCE", "OOO") else "Available"
                    target_restore = body.restoreStatus if (body and body.restoreStatus) else default_restore
                    next_op, next_occ, next_hk = operational_status_to_flags(target_restore)
                    await session.execute(
                        text(
                            "UPDATE prop.rooms SET operational_status = :op, occupancy = :occ, housekeeping = :hk, occupant_or_note = '' WHERE id = :rid"
                        ),
                        {"op": next_op, "occ": next_occ, "hk": next_hk, "rid": str(rm["id"])},
                    )
                    await record_room_status_change(
                        session,
                        organization_id=ctx.organization_id,
                        property_id=prop_id,
                        room_id=rm["id"],
                        room_number=blk["room_number"],
                        actor_id=ctx.user_id,
                        actor_email=ctx.email,
                        actor_name=ctx.full_name,
                        actor_role=ctx.role,
                        previous_state=prev_op,
                        new_state=next_op,
                        reason=f"Block released: {rel_reason}",
                        source="room_block",
                        ip_address=_client_ip(request),
                    )
                    restored_to = next_op

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="room_block.released",
        entity_ref=blk["room_number"],
        metadata={"blockId": block_id, "blockType": btype, "restoredStatus": restored_to},
        reason=rel_reason,
        ip_address=_client_ip(request),
    )
    await session.commit()
    await cache_set_json(
        f"room_status:version:{prop_id}",
        {"ts": datetime.now(timezone.utc).isoformat(), "room": blk["room_number"], "status": restored_to or "BlockReleased"},
        ttl_seconds=3600,
    )
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    await cache_delete_prefix("pub:hotel:")
    return {
        "status": "released",
        "id": block_id,
        "roomNumber": blk["room_number"],
        "restoredStatus": restored_to,
    }


@router.get("/api/v1/rooms/{hall_key}/beds")
async def list_dormitory_beds(
    hall_key: str,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase16_r1_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_org_property_scoped(session, ctx, property_id, columns="id")
    prop_id = str(prop["id"])

    hall = (
        await session.execute(
            text(
                """
                SELECT id, room_key, room_number, unit_name, category, occupancy, housekeeping, operational_status
                FROM prop.rooms
                WHERE organization_id = :org AND property_id = :pid
                  AND (room_key = :rk OR room_number = :rk)
                  AND category = 'dormitory_hall' AND is_active = TRUE
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "rk": hall_key},
        )
    ).mappings().first()
    if not hall:
        raise HTTPException(status_code=404, detail="Dormitory hall not found")

    rows = (
        await session.execute(
            text(
                """
                SELECT r.id, r.room_key, r.room_number, r.unit_name, r.bed_config,
                       COALESCE(r.total_capacity, r.max_adults, 1) AS capacity,
                       r.occupancy, r.housekeeping, r.operational_status,
                       r.occupant_or_note, r.room_type_id, r.room_type,
                       COALESCE(r.base_rate_override, rt.base_rate, 0) AS effective_rate,
                       r.base_rate_override,
                       (
                           SELECT COUNT(*) FROM res.reservations res
                           WHERE res.property_id = r.property_id
                             AND res.room_number = r.room_number
                             AND res.booking_status NOT IN ('Cancelled', 'Checked Out', 'No-Show')
                       ) AS active_res_count
                FROM prop.rooms r
                LEFT JOIN prop.room_types rt ON rt.id = r.room_type_id
                WHERE r.organization_id = :org AND r.parent_unit_id = :hall_id AND r.is_active = TRUE
                ORDER BY r.room_number ASC
                """
            ),
            {"org": ctx.organization_id, "hall_id": str(hall["id"])},
        )
    ).mappings().all()

    hall_op = derive_effective_operational_status(hall["occupancy"], hall["housekeeping"], hall["operational_status"])
    return {
        "hall": {
            "uuid": str(hall["id"]),
            "id": hall["room_key"],
            "number": hall["room_number"],
            "unitName": hall["unit_name"] or hall["room_number"],
            "operationalStatus": hall_op,
        },
        "beds": [
            {
                "uuid": str(b["id"]),
                "id": b["room_key"],
                "number": b["room_number"],
                "unitName": b["unit_name"] or b["room_number"],
                "bedType": b["bed_config"] or "Single Bunk Bed",
                "capacity": int(b["capacity"] or 1),
                "occupancy": (
                    hall_op
                    if hall_op in ("Blocked", "Maintenance") and b["occupancy"] not in ("Blocked", "Maintenance", "Out of Order")
                    else b["occupancy"]
                ),
                "housekeeping": b["housekeeping"],
                "operationalStatus": apply_parent_hall_operational_restriction(
                    derive_effective_operational_status(b["occupancy"], b["housekeeping"], b["operational_status"]),
                    hall_op,
                ),
                "parentHallOperationalStatus": hall_op,
                "occupantOrNote": b["occupant_or_note"] or "",
                "roomTypeId": str(b["room_type_id"]) if b["room_type_id"] else None,
                "roomType": b["room_type"],
                "baseRate": float(b["effective_rate"] or 0),
                "baseRateOverride": float(b["base_rate_override"]) if b["base_rate_override"] is not None else None,
                "activeReservationCount": int(b["active_res_count"] or 0),
            }
            for b in rows
        ],
    }


@router.post("/api/v1/rooms/{hall_key}/beds", status_code=status.HTTP_201_CREATED)
async def add_beds_to_dormitory_hall(
    hall_key: str,
    body: AddBedsToHallRequest,
    request: Request,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase16_r1_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_org_property_scoped(session, ctx, body.propertyId, columns="id")
    prop_id = str(prop["id"])

    hall = (
        await session.execute(
            text(
                """
                SELECT id, room_number, unit_name, floor, room_type_id
                FROM prop.rooms
                WHERE organization_id = :org AND property_id = :pid
                  AND (room_key = :rk OR room_number = :rk)
                  AND category = 'dormitory_hall' AND is_active = TRUE
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "rk": hall_key},
        )
    ).mappings().first()
    if not hall:
        raise HTTPException(status_code=404, detail="Dormitory hall not found")

    existing_count = int(
        (
            await session.execute(
                text("SELECT COUNT(*) FROM prop.rooms WHERE parent_unit_id = :hid AND is_active = TRUE"),
                {"hid": str(hall["id"])},
            )
        ).scalar()
        or 0
    )

    to_add: list[BedInput] = list(body.beds)
    if not to_add and body.bedCount > 0:
        prefix = body.bedPrefix.strip() or f"{hall['room_number']}-B"
        for i in range(1, body.bedCount + 1):
            num = existing_count + i
            label = f"{prefix}{num}" if prefix.endswith("-") or len(prefix.split()) > 1 else f"{prefix} {num}"
            to_add.append(
                BedInput(
                    bedNumber=label[:32],
                    bedName=label[:120],
                    bedType=body.defaultBedType,
                    capacity=body.defaultBedCapacity,
                    baseRateOverride=body.defaultBedRate,
                )
            )
    if not to_add:
        raise HTTPException(status_code=422, detail="Provide bedCount > 0 or explicit beds list")

    rooms_used = int(
        (
            await session.execute(
                text("SELECT COUNT(*) FROM prop.rooms WHERE organization_id = :org AND is_active = TRUE"),
                {"org": ctx.organization_id},
            )
        ).scalar()
        or 0
    )
    await require_quota(session, ctx.organization_id, quota_key="maxRooms", current_count=rooms_used, increment=len(to_add))

    rt_id = body.bedRoomTypeId or (str(hall["room_type_id"]) if hall["room_type_id"] else None)
    bed_rt = None
    if rt_id:
        bed_rt = (
            await session.execute(
                text(
                    "SELECT id, name, base_rate FROM prop.room_types WHERE id = :rt AND property_id = :pid AND is_active = TRUE"
                ),
                {"rt": rt_id, "pid": prop_id},
            )
        ).mappings().first()
    if not bed_rt:
        raise HTTPException(status_code=404, detail="Room type for bed not found")

    hall_label = hall["unit_name"] or hall["room_number"]
    created: list[dict[str, Any]] = []
    for bed in to_add:
        bnum = bed.bedNumber.strip()
        bkey = _make_room_key(bnum)
        dup = await session.execute(
            text("SELECT id FROM prop.rooms WHERE property_id = :pid AND (room_number = :num OR room_key = :rk)"),
            {"pid": prop_id, "num": bnum, "rk": bkey},
        )
        if dup.first():
            raise HTTPException(status_code=409, detail=f"Bed '{bnum}' already exists in property")

        bid = str(uuid4())
        bname = bed.bedName.strip() or bnum
        await session.execute(
            text(
                """
                INSERT INTO prop.rooms (
                    id, organization_id, property_id, room_type_id, room_key, room_number,
                    room_type, category, parent_unit_id, unit_name, description,
                    floor, location_label, details, occupancy, housekeeping, operational_status,
                    occupant_or_note, base_rate_override, max_adults, max_children, total_capacity,
                    bedroom_count, bed_config
                )
                VALUES (
                    :id, :org, :pid, :rt_id, :rk, :num,
                    :rtype, 'dormitory_bed', :hid, :uname, :desc,
                    :fl, :loc, :det, 'Available', 'Inspected', 'Available',
                    '', :override, :cap, 0, :cap,
                    1, :bconf
                )
                """
            ),
            {
                "id": bid,
                "org": ctx.organization_id,
                "pid": prop_id,
                "rt_id": str(bed_rt["id"]),
                "rk": bkey,
                "num": bnum,
                "rtype": bed_rt["name"],
                "hid": str(hall["id"]),
                "uname": bname,
                "desc": f"Bed in {hall_label}",
                "fl": hall["floor"],
                "loc": hall_label,
                "det": f"{bed.bedType.strip()} · {hall_label}"[:255],
                "override": bed.baseRateOverride,
                "cap": bed.capacity,
                "bconf": bed.bedType.strip(),
            },
        )
        created.append(
            {
                "uuid": bid,
                "id": bkey,
                "number": bnum,
                "unitName": bname,
                "bedType": bed.bedType.strip(),
                "capacity": bed.capacity,
                "operationalStatus": "Available",
                "baseRate": float(bed.baseRateOverride if bed.baseRateOverride is not None else bed_rt["base_rate"]),
            }
        )

    await _sync_rooms_count(session, prop_id)
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="dormitory_beds.added",
        entity_ref=hall["room_number"],
        metadata={"addedCount": len(created)},
        ip_address=_client_ip(request),
    )
    await session.commit()
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    await cache_delete_prefix(f"properties:{ctx.organization_id}")
    return {"hallNumber": hall["room_number"], "added": created, "addedCount": len(created)}


@router.patch("/api/v1/rooms/{hall_key}/beds/{bed_key}")
async def update_dormitory_bed(
    hall_key: str,
    bed_key: str,
    body: UpdateBedRequest,
    request: Request,
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase16_r1_schema(session)
    await ensure_phase17_r2_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_org_property_scoped(session, ctx, body.propertyId, columns="id")
    prop_id = str(prop["id"])

    if any(
        val is not None
        for val in (body.bedNumber, body.bedName, body.bedType, body.capacity, body.baseRateOverride)
    ) and not ctx.has_permission("rooms:manage"):
        raise HTTPException(status_code=403, detail="Only Management can modify bed configuration or pricing")

    bed = (
        await session.execute(
            text(
                """
                SELECT b.id, b.room_number, b.room_key, b.occupancy, b.housekeeping, b.operational_status,
                       h.room_number AS hall_number, h.unit_name AS hall_name,
                       h.occupancy AS hall_occupancy, h.housekeeping AS hall_housekeeping, h.operational_status AS hall_op_status
                FROM prop.rooms b
                JOIN prop.rooms h ON h.id = b.parent_unit_id
                WHERE b.organization_id = :org AND b.property_id = :pid
                  AND (h.room_key = :hk OR h.room_number = :hk)
                  AND (b.room_key = :bk OR b.room_number = :bk)
                  AND b.category = 'dormitory_bed' AND b.is_active = TRUE
                FOR UPDATE
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "hk": hall_key, "bk": bed_key},
        )
    ).mappings().first()
    if not bed:
        raise HTTPException(status_code=404, detail="Dormitory bed not found")

    prev_op = derive_effective_operational_status(bed["occupancy"], bed["housekeeping"], bed["operational_status"])
    hall_op = derive_effective_operational_status(
        bed["hall_occupancy"], bed["hall_housekeeping"], bed["hall_op_status"]
    )
    is_override = False
    if body.operationalStatus is not None:
        is_override = validate_room_status_transition(
            ctx,
            prev_op,
            body.operationalStatus,
            body.reason,
            category="dormitory_bed",
            unit_label=bed["room_number"],
            parent_hall_status=hall_op,
            parent_hall_label=bed["hall_name"] or bed["hall_number"],
        )

    if body.bedNumber and body.bedNumber.strip() != bed["room_number"]:
        res_ref = (
            await session.execute(
                text(
                    "SELECT COUNT(*) FROM res.reservations WHERE property_id = :pid AND room_number = :rn"
                ),
                {"pid": prop_id, "rn": bed["room_number"]},
            )
        ).scalar() or 0
        if int(res_ref) > 0:
            raise HTTPException(
                status_code=409,
                detail="Cannot rename bed identifier that already has linked reservations; edit bedName instead.",
            )
        dup = (
            await session.execute(
                text("SELECT 1 FROM prop.rooms WHERE property_id = :pid AND room_number = :rn AND id <> :id"),
                {"pid": prop_id, "rn": body.bedNumber.strip(), "id": str(bed["id"])},
            )
        ).first()
        if dup:
            raise HTTPException(status_code=409, detail=f"Bed identifier '{body.bedNumber.strip()}' already exists")

    next_op, next_occ, next_hk = (
        operational_status_to_flags(body.operationalStatus)
        if body.operationalStatus is not None
        else (prev_op, bed["occupancy"], bed["housekeeping"])
    )

    new_num = body.bedNumber.strip() if body.bedNumber else bed["room_number"]
    await session.execute(
        text(
            """
            UPDATE prop.rooms
            SET room_number = :num,
                unit_name = COALESCE(:uname, unit_name),
                bed_config = COALESCE(:bconf, bed_config),
                max_adults = COALESCE(:cap, max_adults),
                total_capacity = COALESCE(:cap, total_capacity),
                base_rate_override = COALESCE(:rate, base_rate_override),
                operational_status = :op,
                occupancy = :occ,
                housekeeping = :hk
            WHERE id = :id
            """
        ),
        {
            "num": new_num,
            "uname": body.bedName.strip() if body.bedName is not None else None,
            "bconf": body.bedType.strip() if body.bedType is not None else None,
            "cap": body.capacity,
            "rate": body.baseRateOverride,
            "op": next_op,
            "occ": next_occ,
            "hk": next_hk,
            "id": str(bed["id"]),
        },
    )
    if next_op != prev_op:
        await record_room_status_change(
            session,
            organization_id=ctx.organization_id,
            property_id=prop_id,
            room_id=bed["id"],
            room_number=new_num,
            actor_id=ctx.user_id,
            actor_email=ctx.email,
            actor_name=ctx.full_name,
            actor_role=ctx.role,
            previous_state=prev_op,
            new_state=next_op,
            reason=body.reason,
            source="supervisor_override" if is_override else "manual",
            ip_address=_client_ip(request),
        )
    else:
        await record_audit_log(
            session,
            organization_id=ctx.organization_id,
            actor_id=ctx.user_id,
            actor_email=ctx.email,
            actor_role=ctx.role,
            property_id=prop_id,
            action="dormitory_bed.updated",
            entity_ref=new_num,
            metadata={"operationalStatus": next_op},
            ip_address=_client_ip(request),
        )
    await session.commit()
    await cache_set_json(f"room_status:version:{prop_id}", {"ts": datetime.now(timezone.utc).isoformat(), "room": new_num, "status": next_op}, ttl_seconds=3600)
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    return {"id": bed["room_key"], "number": new_num, "operationalStatus": next_op}


@router.delete("/api/v1/rooms/{hall_key}/beds/{bed_key}")
async def remove_dormitory_bed(
    hall_key: str,
    bed_key: str,
    request: Request,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase16_r1_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_org_property_scoped(session, ctx, property_id, columns="id")
    prop_id = str(prop["id"])

    bed = (
        await session.execute(
            text(
                """
                SELECT b.id, b.room_number, b.occupancy
                FROM prop.rooms b
                JOIN prop.rooms h ON h.id = b.parent_unit_id
                WHERE b.organization_id = :org AND b.property_id = :pid
                  AND (h.room_key = :hk OR h.room_number = :hk)
                  AND (b.room_key = :bk OR b.room_number = :bk)
                  AND b.category = 'dormitory_bed' AND b.is_active = TRUE
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "hk": hall_key, "bk": bed_key},
        )
    ).mappings().first()
    if not bed:
        raise HTTPException(status_code=404, detail="Dormitory bed not found")
    if bed["occupancy"] == "Occupied":
        raise HTTPException(status_code=409, detail="Cannot remove an occupied bed.")

    res_cnt = int(
        (
            await session.execute(
                text("SELECT COUNT(*) FROM res.reservations WHERE property_id = :pid AND room_number = :rn"),
                {"pid": prop_id, "rn": bed["room_number"]},
            )
        ).scalar()
        or 0
    )
    if res_cnt > 0:
        raise HTTPException(
            status_code=409,
            detail=f"Cannot remove bed {bed['room_number']}: referenced by {res_cnt} active or historical reservation(s). Mark it Out of Order instead.",
        )

    await session.execute(
        text("UPDATE prop.rooms SET is_active = FALSE WHERE id = :id"),
        {"id": str(bed["id"])},
    )
    await _sync_rooms_count(session, prop_id)
    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="dormitory_bed.removed",
        entity_ref=bed["room_number"],
        ip_address=_client_ip(request),
    )
    await session.commit()
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    await cache_delete_prefix(f"properties:{ctx.organization_id}")
    return {"status": "removed", "number": bed["room_number"]}


@router.patch("/api/v1/rooms/{room_key}/status")
async def update_operational_status(
    room_key: str,
    body: UpdateOperationalStatusRequest,
    request: Request,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase16_r1_schema(session)
    await ensure_phase17_r2_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_org_property_scoped(session, ctx, body.propertyId or property_id, columns="id")
    prop_id = str(prop["id"])

    row = (
        await session.execute(
            text(
                """
                SELECT id, property_id, room_number, category, parent_unit_id, occupancy, housekeeping, operational_status
                FROM prop.rooms
                WHERE organization_id = :org AND property_id = :pid
                  AND (room_key = :rk OR room_number = :rk) AND is_active = TRUE
                FOR UPDATE
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "rk": room_key},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Accommodation unit not found")

    prev_op = derive_effective_operational_status(row["occupancy"], row["housekeeping"], row["operational_status"])
    next_op, next_occ, next_hk = operational_status_to_flags(body.operationalStatus)

    parent_hall_op: str | None = None
    parent_hall_label: str | None = None
    if row["category"] == "dormitory_bed" and row["parent_unit_id"]:
        parent_hall = (
            await session.execute(
                text(
                    "SELECT room_number, unit_name, occupancy, housekeeping, operational_status "
                    "FROM prop.rooms WHERE id = :hid AND is_active = TRUE"
                ),
                {"hid": str(row["parent_unit_id"])},
            )
        ).mappings().first()
        if parent_hall:
            parent_hall_op = derive_effective_operational_status(
                parent_hall["occupancy"], parent_hall["housekeeping"], parent_hall["operational_status"]
            )
            parent_hall_label = parent_hall["unit_name"] or parent_hall["room_number"]

    is_override = validate_room_status_transition(
        ctx,
        prev_op,
        next_op,
        body.reason,
        category=row["category"] or "standard_room",
        unit_label=row["room_number"],
        parent_hall_status=parent_hall_op,
        parent_hall_label=parent_hall_label,
    )

    await session.execute(
        text(
            """
            UPDATE prop.rooms
            SET operational_status = :op,
                occupancy = :occ,
                housekeeping = :hk,
                occupant_or_note = COALESCE(:note, occupant_or_note)
            WHERE id = :id
            """
        ),
        {
            "op": next_op,
            "occ": next_occ,
            "hk": next_hk,
            "note": body.note.strip() if body.note is not None else None,
            "id": str(row["id"]),
        },
    )
    if next_op != prev_op:
        await record_room_status_change(
            session,
            organization_id=ctx.organization_id,
            property_id=prop_id,
            room_id=row["id"],
            room_number=row["room_number"],
            actor_id=ctx.user_id,
            actor_email=ctx.email,
            actor_name=ctx.full_name,
            actor_role=ctx.role,
            previous_state=prev_op,
            new_state=next_op,
            reason=body.reason,
            source="supervisor_override" if is_override else "manual",
            ip_address=_client_ip(request),
        )
    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=row["property_id"],
        aggregate_type="room",
        aggregate_id=UUID(str(row["id"])),
        event_type="room.status_changed",
        payload={
            "room_key": room_key,
            "roomNumber": row["room_number"],
            "previousStatus": prev_op,
            "operationalStatus": next_op,
            "occupancy": next_occ,
            "housekeeping": next_hk,
            "reason": body.reason.strip(),
            "actorEmail": ctx.email,
        },
    )
    await session.commit()
    await cache_set_json(
        f"room_status:version:{prop_id}",
        {"ts": datetime.now(timezone.utc).isoformat(), "room": row["room_number"], "status": next_op},
        ttl_seconds=3600,
    )
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    return {
        "id": room_key,
        "number": row["room_number"],
        "previousStatus": prev_op,
        "operationalStatus": next_op,
        "occupancy": next_occ,
        "housekeeping": next_hk,
        "overrideApplied": is_override,
        "allowedStatuses": list(VALID_OPERATIONAL_STATUSES),
    }


@router.post("/api/v1/rooms/{room_key}/release")
async def release_inspected_room(
    room_key: str,
    request: Request,
    property_id: str | None = Query(default=None),
    reason: str = Query(default="Released to Available after inspection"),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Release an Inspected (or Blocked) accommodation unit back to Available (authorized staff only)."""
    return await update_operational_status(
        room_key=room_key,
        body=UpdateOperationalStatusRequest(
            propertyId=property_id,
            operationalStatus="Available",
            reason=reason,
        ),
        request=request,
        property_id=property_id,
        ctx=ctx,
        session=session,
    )


@router.get("/api/v1/rooms/status-summary")
async def get_room_status_summary(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Live per-status metrics and dormitory hall bed-level status breakdowns."""
    await ensure_phase16_r1_schema(session)
    await ensure_phase17_r2_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_org_property_scoped(session, ctx, property_id, columns="id")
    prop_id = str(prop["id"])

    rows = (
        await session.execute(
            text(
                """
                SELECT id, room_key, room_number, unit_name, category, parent_unit_id,
                       occupancy, housekeeping, operational_status
                FROM prop.rooms
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                ORDER BY room_number ASC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()

    hall_rows = [r for r in rows if (r["category"] or "standard_room") == "dormitory_hall"]
    hall_op_map: dict[str, str] = {
        str(h["id"]): derive_effective_operational_status(
            h["occupancy"], h["housekeeping"], h["operational_status"]
        )
        for h in hall_rows
    }
    hall_bed_breakdowns: dict[str, dict[str, int]] = {
        str(h["id"]): {st: 0 for st in VALID_OPERATIONAL_STATUSES} for h in hall_rows
    }
    hall_bed_totals: dict[str, int] = {str(h["id"]): 0 for h in hall_rows}
    status_counts: dict[str, int] = {st: 0 for st in VALID_OPERATIONAL_STATUSES}

    for r in rows:
        cat = r["category"] or "standard_room"
        op = derive_effective_operational_status(r["occupancy"], r["housekeeping"], r["operational_status"])
        if cat == "dormitory_bed" and r["parent_unit_id"]:
            hid = str(r["parent_unit_id"])
            op = apply_parent_hall_operational_restriction(op, hall_op_map.get(hid))
            if hid in hall_bed_breakdowns:
                hall_bed_breakdowns[hid][op] = hall_bed_breakdowns[hid].get(op, 0) + 1
                hall_bed_totals[hid] = hall_bed_totals.get(hid, 0) + 1
        status_counts[op] = status_counts.get(op, 0) + 1

    return {
        "propertyId": prop_id,
        "totalUnits": len(rows),
        "statusCounts": status_counts,
        "dormitoryHalls": [
            {
                "uuid": str(h["id"]),
                "id": h["room_key"],
                "number": h["room_number"],
                "unitName": h["unit_name"] or h["room_number"],
                "operationalStatus": hall_op_map[str(h["id"])],
                "bedCount": hall_bed_totals.get(str(h["id"]), 0),
                "statusCounts": hall_bed_breakdowns.get(str(h["id"]), {st: 0 for st in VALID_OPERATIONAL_STATUSES}),
            }
            for h in hall_rows
        ],
    }


@router.get("/api/v1/rooms/live-version")
async def get_room_status_live_version(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Lightweight version probe enabling live cross-tab and multi-client status synchronization."""
    await ensure_phase17_r2_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_org_property_scoped(session, ctx, property_id, columns="id")
    prop_id = str(prop["id"])

    cached = await cache_get_json(f"room_status:version:{prop_id}")
    latest = (
        await session.execute(
            text(
                """
                SELECT h.changed_at, h.previous_state, h.new_state, r.room_number
                FROM prop.room_status_history h
                JOIN prop.rooms r ON r.id = h.room_id
                WHERE h.organization_id = :org AND r.property_id = :pid
                ORDER BY h.changed_at DESC
                LIMIT 1
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().first()

    db_ts = latest["changed_at"].isoformat() if latest and latest["changed_at"] else ""
    cache_ts = str(cached.get("ts") or "") if isinstance(cached, dict) else ""
    version = f"{db_ts}|{cache_ts}"
    return {
        "propertyId": prop_id,
        "version": version,
        "latestChangedAt": db_ts or cache_ts or None,
        "latestRoomNumber": (latest["room_number"] if latest else (cached.get("room") if isinstance(cached, dict) else None)),
        "latestPreviousState": latest["previous_state"] if latest else None,
        "latestNewState": (latest["new_state"] if latest else (cached.get("status") if isinstance(cached, dict) else None)),
    }


@router.get("/api/v1/rooms/status-stream")
async def stream_room_status_updates(
    request: Request,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """SSE stream emitting live room status updates to persistent dashboard connections."""
    await ensure_phase17_r2_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_org_property_scoped(session, ctx, property_id, columns="id")
    prop_id = str(prop["id"])

    async def _event_gen():
        last_version = ""
        for _ in range(18):
            if await request.is_disconnected():
                break
            cached = await cache_get_json(f"room_status:version:{prop_id}")
            cur_version = str(cached.get("ts") or "") if isinstance(cached, dict) else ""
            if cur_version and cur_version != last_version:
                last_version = cur_version
                payload = json.dumps({"propertyId": prop_id, **(cached if isinstance(cached, dict) else {})})
                yield f"event: room_status_changed\ndata: {payload}\n\n"
            else:
                yield ": keepalive\n\n"
            await asyncio.sleep(2.0)

    return StreamingResponse(
        _event_gen(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@router.get("/api/v1/rooms/{room_key}/status-history")
async def get_room_status_history(
    room_key: str,
    property_id: str | None = Query(default=None),
    limit: int = Query(default=30, ge=1, le=100),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    """Return chronological audit history of operational status changes for a room/hall/bed/villa."""
    await ensure_phase17_r2_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_org_property_scoped(session, ctx, property_id, columns="id")
    prop_id = str(prop["id"])

    rm = (
        await session.execute(
            text(
                """
                SELECT id, room_key, room_number, occupancy, housekeeping, operational_status
                FROM prop.rooms
                WHERE organization_id = :org AND property_id = :pid
                  AND (room_key = :rk OR room_number = :rk OR CAST(id AS text) = :rk)
                  AND is_active = TRUE
                LIMIT 1
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "rk": room_key},
        )
    ).mappings().first()
    if not rm:
        raise HTTPException(status_code=404, detail="Accommodation unit not found")

    rows = (
        await session.execute(
            text(
                """
                SELECT id, previous_state, new_state, actor_id, actor_email, actor_name,
                       actor_role, reason, source, changed_at
                FROM prop.room_status_history
                WHERE organization_id = :org AND room_id = :rid
                ORDER BY changed_at DESC
                LIMIT :lim
                """
            ),
            {"org": ctx.organization_id, "rid": str(rm["id"]), "lim": limit},
        )
    ).mappings().all()

    return {
        "roomKey": rm["room_key"],
        "roomNumber": rm["room_number"],
        "operationalStatus": derive_effective_operational_status(
            rm["occupancy"], rm["housekeeping"], rm["operational_status"]
        ),
        "history": [
            {
                "id": str(h["id"]),
                "previousState": h["previous_state"],
                "newState": h["new_state"],
                "actorId": str(h["actor_id"]) if h["actor_id"] else None,
                "actorEmail": h.get("actor_email") or "",
                "actorName": h.get("actor_name") or "",
                "actorRole": h.get("actor_role") or "",
                "reason": h.get("reason") or "",
                "source": h.get("source") or "manual",
                "changedAt": h["changed_at"].isoformat() if h["changed_at"] else None,
            }
            for h in rows
        ],
    }


# ---------------------------------------------------------------------------
# Overview Metrics & Rich Details
# ---------------------------------------------------------------------------
@router.get("/api/v1/accommodations/summary")
async def get_accommodation_summary(
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase16_r1_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_org_property_scoped(session, ctx, property_id, columns="id")
    prop_id = str(prop["id"])

    rows = (
        await session.execute(
            text(
                """
                SELECT id, category, parent_unit_id, occupancy, housekeeping, operational_status
                FROM prop.rooms
                WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id},
        )
    ).mappings().all()

    hall_op_map: dict[str, str] = {}
    for r in rows:
        if (r["category"] or "standard_room") == "dormitory_hall":
            hall_op_map[str(r["id"])] = derive_effective_operational_status(
                r["occupancy"], r["housekeeping"], r["operational_status"]
            )

    status_counts: dict[str, int] = {st: 0 for st in VALID_OPERATIONAL_STATUSES}
    total_standard = 0
    total_halls = 0
    total_beds = 0
    total_villas = 0
    available = 0
    occupied = 0
    maint_ooo = 0
    for r in rows:
        cat = r["category"] or "standard_room"
        if cat == "standard_room":
            total_standard += 1
        elif cat == "dormitory_hall":
            total_halls += 1
        elif cat == "dormitory_bed":
            total_beds += 1
        elif cat == "villa":
            total_villas += 1
        op = derive_effective_operational_status(r["occupancy"], r["housekeeping"], r["operational_status"])
        if cat == "dormitory_bed" and r["parent_unit_id"]:
            op = apply_parent_hall_operational_restriction(op, hall_op_map.get(str(r["parent_unit_id"])))
        status_counts[op] = status_counts.get(op, 0) + 1
        if op == "Available":
            available += 1
        elif op in ("Occupied", "Reserved"):
            occupied += 1
        elif op in ("Maintenance", "Blocked"):
            maint_ooo += 1

    return {
        "totalStandardRooms": total_standard,
        "totalDormitoryHalls": total_halls,
        "totalDormitoryBeds": total_beds,
        "totalVillas": total_villas,
        "availableUnits": available,
        "occupiedUnits": occupied,
        "maintenanceOrOooUnits": maint_ooo,
        "totalUnits": len(rows),
        "statusCounts": status_counts,
    }


@router.get("/api/v1/accommodations/{unit_key}/details")
async def get_accommodation_details(
    unit_key: str,
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase16_r1_schema(session)
    await ensure_phase17_r2_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_org_property_scoped(session, ctx, property_id, columns="id")
    prop_id = str(prop["id"])

    rm = (
        await session.execute(
            text(
                """
                SELECT r.*,
                       rt.name AS rt_name, rt.description AS rt_desc, rt.base_rate AS rt_base_rate,
                       rt.max_adults AS rt_max_adults, rt.max_children AS rt_max_children,
                       rt.bed_config AS rt_bed_config, rt.bedroom_count AS rt_bedroom_count,
                       rt.amenities AS rt_amenities, COALESCE(rt.image_url, '') AS rt_image_url,
                       h.room_key AS parent_hall_key, h.room_number AS parent_hall_number,
                       h.unit_name AS parent_hall_name,
                       h.occupancy AS parent_hall_occ, h.housekeeping AS parent_hall_hk, h.operational_status AS parent_hall_op
                FROM prop.rooms r
                LEFT JOIN prop.room_types rt ON rt.id = r.room_type_id
                LEFT JOIN prop.rooms h ON h.id = r.parent_unit_id
                WHERE r.organization_id = :org AND r.property_id = :pid
                  AND (r.room_key = :uk OR r.room_number = :uk OR CAST(r.id AS text) = :uk)
                  AND r.is_active = TRUE
                LIMIT 1
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "uk": unit_key},
        )
    ).mappings().first()
    if not rm:
        raise HTTPException(status_code=404, detail="Accommodation unit not found")

    rt_fac_map, unit_ov_map = await load_effective_facilities_maps(session, ctx.organization_id, prop_id)
    rt_photos, unit_photos = await load_photos_maps(session, ctx.organization_id, prop_id)

    rt_id = str(rm["room_type_id"]) if rm["room_type_id"] else ""
    room_id = str(rm["id"])
    inherited_facs = rt_fac_map.get(rt_id, [])
    overrides = unit_ov_map.get(room_id, {"include": [], "exclude": [], "includeObjs": []})
    excl_set = set(overrides["exclude"])
    seen_fids: set[str] = set()
    effective_facs: list[dict[str, Any]] = []
    for f in inherited_facs:
        if f["id"] not in excl_set:
            seen_fids.add(f["id"])
            effective_facs.append({**f, "source": "inherited"})
    for f in overrides["includeObjs"]:
        if f["id"] not in seen_fids:
            seen_fids.add(f["id"])
            effective_facs.append({**f, "source": "unit_override"})

    own_photos = unit_photos.get(room_id, [])
    inherited_photos = [{**p, "inherited": True} for p in rt_photos.get(rt_id, [])]
    combined_photos = own_photos if own_photos else inherited_photos

    unit_op = derive_effective_operational_status(
        rm["occupancy"], rm["housekeeping"], rm["operational_status"]
    )
    parent_hall_op: str | None = None
    if (rm["category"] or "standard_room") == "dormitory_bed" and rm["parent_unit_id"]:
        parent_hall_op = derive_effective_operational_status(
            rm.get("parent_hall_occ"), rm.get("parent_hall_hk"), rm.get("parent_hall_op")
        )
        unit_op = apply_parent_hall_operational_restriction(unit_op, parent_hall_op)

    child_beds: list[dict[str, Any]] = []
    if rm["category"] == "dormitory_hall":
        bed_rows = (
            await session.execute(
                text(
                    """
                    SELECT r.id, r.room_key, r.room_number, r.unit_name, r.bed_config,
                           COALESCE(r.total_capacity, r.max_adults, 1) AS capacity,
                           r.occupancy, r.housekeeping, r.operational_status,
                           COALESCE(r.base_rate_override, rt.base_rate, 0) AS effective_rate
                    FROM prop.rooms r
                    LEFT JOIN prop.room_types rt ON rt.id = r.room_type_id
                    WHERE r.parent_unit_id = :hid AND r.is_active = TRUE
                    ORDER BY r.room_number ASC
                    """
                ),
                {"hid": room_id},
            )
        ).mappings().all()
        child_beds = [
            {
                "uuid": str(b["id"]),
                "id": b["room_key"],
                "number": b["room_number"],
                "unitName": b["unit_name"] or b["room_number"],
                "bedType": b["bed_config"] or "Single Bunk Bed",
                "capacity": int(b["capacity"] or 1),
                "operationalStatus": apply_parent_hall_operational_restriction(
                    derive_effective_operational_status(b["occupancy"], b["housekeeping"], b["operational_status"]),
                    unit_op,
                ),
                "baseRate": float(b["effective_rate"] or 0),
            }
            for b in bed_rows
        ]

    res_targets = [rm["room_number"]] + [b["number"] for b in child_beds]
    rel_reservations = (
        await session.execute(
            text(
                """
                SELECT code, guest_name, room_number, check_in_date, check_out_date,
                       dates_full, booking_status, payment_status, total_amount
                FROM res.reservations
                WHERE organization_id = :org AND property_id = :pid
                  AND room_number = ANY(:targets)
                ORDER BY check_in_date DESC
                LIMIT 15
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "targets": res_targets},
        )
    ).mappings().all()

    history = (
        await session.execute(
            text(
                """
                SELECT id, previous_state, new_state, actor_email, actor_name, actor_role, reason, source, changed_at
                FROM prop.room_status_history
                WHERE organization_id = :org AND room_id = :rid
                ORDER BY changed_at DESC
                LIMIT 20
                """
            ),
            {"org": ctx.organization_id, "rid": room_id},
        )
    ).mappings().all()

    max_adults = int(rm["max_adults"] if rm["max_adults"] is not None else (rm["rt_max_adults"] or 2))
    max_children = int(rm["max_children"] if rm["max_children"] is not None else (rm["rt_max_children"] or 0))
    total_cap = int(rm["total_capacity"] if rm["total_capacity"] is not None else (max_adults + max_children))

    rel_blocks = (
        await session.execute(
            text(
                """
                SELECT blk.id, blk.room_id, blk.room_number, blk.block_type, blk.start_date, blk.end_date,
                       blk.reason, blk.maintenance_ticket_id, blk.is_active,
                       blk.created_by_email, blk.created_by_name, blk.created_at,
                       blk.released_at, blk.released_by_email, blk.release_reason
                FROM prop.room_blocks blk
                WHERE blk.organization_id = :org AND blk.property_id = :pid
                  AND blk.is_active = TRUE
                  AND blk.room_number = ANY(:targets)
                ORDER BY blk.start_date ASC
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "targets": res_targets},
        )
    ).mappings().all()

    maint_rows = []
    try:
        async with session.begin_nested():
            maint_rows = (
                await session.execute(
                    text(
                        """
                        SELECT code, room_number, title, category, priority, status,
                               blocks_room, ooo_start_date, ooo_end_date,
                               reported_by, assigned_to, resolved_by, resolution_notes,
                               estimated_cost, resolved_at, created_at
                        FROM ops.maintenance_tickets
                        WHERE organization_id = :org AND property_id = :pid
                          AND room_number = ANY(:targets)
                        ORDER BY created_at DESC
                        LIMIT 20
                        """
                    ),
                    {"org": ctx.organization_id, "pid": prop_id, "targets": res_targets},
                )
            ).mappings().all()
    except Exception:
        maint_rows = []

    today_d = date.today()

    return {
        "uuid": room_id,
        "id": rm["room_key"],
        "number": rm["room_number"],
        "unitName": rm["unit_name"] or rm["room_number"],
        "category": rm["category"] or "standard_room",
        "roomTypeId": rt_id or None,
        "type": rm["rt_name"] or rm["room_type"],
        "description": rm["description"] or rm["rt_desc"] or "",
        "floor": rm["floor"],
        "locationLabel": rm["location_label"] or "",
        "maxAdults": max_adults,
        "maxChildren": max_children,
        "totalCapacity": total_cap,
        "bedroomCount": int(rm["bedroom_count"] if rm["bedroom_count"] is not None else (rm["rt_bedroom_count"] or 1)),
        "bedConfig": rm["bed_config"] or rm["rt_bed_config"] or "Queen Bed",
        "baseRate": float(rm["base_rate_override"] if rm["base_rate_override"] is not None else (rm["rt_base_rate"] or 0)),
        "operationalStatus": unit_op,
        "occupancy": (
            unit_op
            if parent_hall_op in ("Blocked", "Maintenance") and rm["occupancy"] not in ("Blocked", "Maintenance", "Out of Order")
            else rm["occupancy"]
        ),
        "dormitoryHallSummary": (
            {
                st: sum(1 for cb in child_beds if cb["operationalStatus"] == st)
                for st in VALID_OPERATIONAL_STATUSES
            }
            if rm["category"] == "dormitory_hall"
            else None
        ),
        "housekeeping": rm["housekeeping"],
        "parentHall": (
            {
                "id": rm["parent_hall_key"],
                "number": rm["parent_hall_number"],
                "unitName": rm["parent_hall_name"],
                "operationalStatus": parent_hall_op,
            }
            if rm["parent_hall_number"]
            else None
        ),
        "beds": child_beds,
        "facilities": effective_facs,
        "unitFacilityOverrides": {
            "includeFacilityIds": overrides["include"],
            "excludeFacilityIds": overrides["exclude"],
        },
        "photos": combined_photos,
        "ownPhotos": own_photos,
        "inheritedTypePhotos": inherited_photos,
        "reservations": [
            {
                "code": r["code"],
                "guestName": r["guest_name"],
                "roomNumber": r["room_number"],
                "checkInDate": r["check_in_date"].isoformat() if r["check_in_date"] else None,
                "checkOutDate": r["check_out_date"].isoformat() if r["check_out_date"] else None,
                "datesFull": r["dates_full"],
                "bookingStatus": r["booking_status"],
                "paymentStatus": r["payment_status"],
                "totalAmount": float(r["total_amount"] or 0),
            }
            for r in rel_reservations
        ],
        "statusHistory": [
            {
                "id": str(h["id"]) if h.get("id") else None,
                "previousState": h["previous_state"],
                "newState": h["new_state"],
                "actorEmail": h.get("actor_email") or "",
                "actorName": h.get("actor_name") or "",
                "actorRole": h.get("actor_role") or "",
                "reason": h.get("reason") or "",
                "source": h.get("source") or "manual",
                "changedAt": h["changed_at"].isoformat() if h["changed_at"] else None,
            }
            for h in history
        ],
        "roomBlocks": [_serialize_room_block(dict(b), today_d) for b in rel_blocks],
        "maintenanceHistory": [
            {
                "id": m["code"],
                "roomNumber": m["room_number"],
                "title": m["title"],
                "category": m.get("category") or "General",
                "priority": m["priority"],
                "status": m["status"],
                "blocksRoom": bool(m["blocks_room"]),
                "oooStartDate": m["ooo_start_date"].isoformat() if m.get("ooo_start_date") else None,
                "oooEndDate": m["ooo_end_date"].isoformat() if m.get("ooo_end_date") else None,
                "reportedBy": m.get("reported_by") or "",
                "assignedTo": m.get("assigned_to"),
                "resolvedBy": m.get("resolved_by") or "",
                "resolutionNotes": m.get("resolution_notes") or "",
                "estimatedCost": float(m.get("estimated_cost") or 0),
                "resolvedAt": m["resolved_at"].isoformat() if m.get("resolved_at") else None,
                "createdAt": m["created_at"].isoformat() if m.get("created_at") else None,
            }
            for m in maint_rows
        ],
    }


# ---------------------------------------------------------------------------
# Multi-Photo Management Endpoints
# ---------------------------------------------------------------------------
@router.get("/api/v1/accommodations/photos")
async def list_accommodation_photos(
    room_type_id: str | None = Query(default=None),
    room_id: str | None = Query(default=None),
    property_id: str | None = Query(default=None),
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase16_r1_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_org_property_scoped(session, ctx, property_id, columns="id")
    prop_id = str(prop["id"])

    if not room_type_id and not room_id:
        raise HTTPException(status_code=422, detail="Provide room_type_id or room_id")

    where_extra = "AND room_type_id = :rtid" if room_type_id else "AND room_id = :rid"
    params: dict[str, Any] = {"org": ctx.organization_id, "pid": prop_id}
    if room_type_id:
        params["rtid"] = room_type_id
    else:
        params["rid"] = room_id

    rows = (
        await session.execute(
            text(
                f"""
                SELECT id, room_type_id, room_id, storage_backend, url, caption,
                       mime_type, size_bytes, sort_order, is_primary
                FROM prop.accommodation_photos
                WHERE organization_id = :org AND property_id = :pid {where_extra}
                ORDER BY is_primary DESC, sort_order ASC, created_at ASC
                """
            ),
            params,
        )
    ).mappings().all()
    return [
        {
            "id": str(r["id"]),
            "roomTypeId": str(r["room_type_id"]) if r["room_type_id"] else None,
            "roomId": str(r["room_id"]) if r["room_id"] else None,
            "storageBackend": r["storage_backend"],
            "url": r["url"],
            "caption": r["caption"] or "",
            "mimeType": r["mime_type"],
            "sizeBytes": int(r["size_bytes"] or 0),
            "sortOrder": int(r["sort_order"] or 0),
            "isPrimary": bool(r["is_primary"]),
        }
        for r in rows
    ]


@router.post("/api/v1/accommodations/photos", status_code=status.HTTP_201_CREATED)
async def upload_accommodation_photo(
    request: Request,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase16_r1_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)

    ct = (request.headers.get("content-type") or "").lower()
    if ct.startswith("image/"):
        raw = await request.body()
        room_type_id = request.query_params.get("roomTypeId")
        room_id = request.query_params.get("roomId")
        room_key = request.query_params.get("roomKey")
        property_id = request.query_params.get("propertyId")
        caption = request.query_params.get("caption", "")[:240]
        is_primary = request.query_params.get("isPrimary", "false").lower() == "true"
        data_uri = None
        image_url = None
        raw_bytes, mime_type, ext = decode_and_validate_image_payload(raw_bytes=raw, declared_mime=ct.split(";")[0])
    else:
        payload_json = await request.json()
        body = PhotoUploadRequest.model_validate(payload_json)
        room_type_id = body.roomTypeId
        room_id = body.roomId
        room_key = body.roomKey
        property_id = body.propertyId
        caption = body.caption.strip()
        is_primary = body.isPrimary
        data_uri = body.dataUri
        image_url = body.imageUrl.strip() if body.imageUrl else None
        raw_bytes = None
        mime_type = "image/jpeg"
        ext = "jpg"

    prop = await resolve_org_property_scoped(session, ctx, property_id, columns="id")
    prop_id = str(prop["id"])

    target_rt_id: str | None = None
    target_room_id: str | None = None
    if room_type_id:
        rt_ok = (
            await session.execute(
                text(
                    "SELECT id FROM prop.room_types WHERE id = :id AND organization_id = :org AND property_id = :pid AND is_active = TRUE"
                ),
                {"id": room_type_id, "org": ctx.organization_id, "pid": prop_id},
            )
        ).first()
        if not rt_ok:
            raise HTTPException(status_code=404, detail="Room type not found in property")
        target_rt_id = str(rt_ok[0])
    elif room_id or room_key:
        rm_ok = (
            await session.execute(
                text(
                    """
                    SELECT id FROM prop.rooms
                    WHERE organization_id = :org AND property_id = :pid
                      AND (CAST(id AS text) = :ref OR room_key = :ref OR room_number = :ref)
                      AND is_active = TRUE
                    """
                ),
                {"org": ctx.organization_id, "pid": prop_id, "ref": room_id or room_key},
            )
        ).first()
        if not rm_ok:
            raise HTTPException(status_code=404, detail="Accommodation unit not found in property")
        target_room_id = str(rm_ok[0])
    else:
        raise HTTPException(status_code=422, detail="Target roomTypeId or roomId/roomKey is required")

    photo_id = str(uuid4())
    storage_backend = "external"
    object_key = ""
    final_url = ""
    size_bytes = 0

    if raw_bytes is not None or data_uri:
        decoded_bytes, mime_type, ext = decode_and_validate_image_payload(
            raw_bytes=raw_bytes, declared_mime=mime_type if raw_bytes is not None else None, data_uri=data_uri
        )
        size_bytes = len(decoded_bytes)
        storage_backend, object_key, final_url = await store_accommodation_image(
            photo_id=photo_id,
            organization_id=ctx.organization_id,
            property_id=prop_id,
            raw_bytes=decoded_bytes,
            mime_type=mime_type,
            ext=ext,
        )
    elif image_url:
        parsed = urlparse(image_url)
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            raise HTTPException(status_code=422, detail="External imageUrl must be a valid http/https URL")
        final_url = image_url
    else:
        raise HTTPException(status_code=422, detail="Provide uploaded image data (dataUri / image binary) or valid imageUrl")

    target_filter = "room_type_id = :target_id" if target_rt_id else "room_id = :target_id"
    target_val = target_rt_id or target_room_id
    existing_cnt = int(
        (
            await session.execute(
                text(
                    f"SELECT COUNT(*) FROM prop.accommodation_photos WHERE property_id = :pid AND {target_filter}"
                ),
                {"pid": prop_id, "target_id": target_val},
            )
        ).scalar()
        or 0
    )
    if existing_cnt >= 20:
        raise HTTPException(status_code=422, detail="Maximum 20 photos allowed per accommodation target")

    effective_primary = bool(is_primary or existing_cnt == 0)
    if effective_primary:
        await session.execute(
            text(
                f"UPDATE prop.accommodation_photos SET is_primary = FALSE WHERE property_id = :pid AND {target_filter}"
            ),
            {"pid": prop_id, "target_id": target_val},
        )

    await session.execute(
        text(
            """
            INSERT INTO prop.accommodation_photos (
                id, organization_id, property_id, room_type_id, room_id,
                storage_backend, object_key, url, caption, mime_type, size_bytes, sort_order, is_primary
            )
            VALUES (
                :id, :org, :pid, :rt_id, :rm_id,
                :backend, :okey, :url, :cap, :mime, :sz, :sord, :prim
            )
            """
        ),
        {
            "id": photo_id,
            "org": ctx.organization_id,
            "pid": prop_id,
            "rt_id": target_rt_id,
            "rm_id": target_room_id,
            "backend": storage_backend,
            "okey": object_key,
            "url": final_url,
            "cap": caption,
            "mime": mime_type,
            "sz": size_bytes,
            "sord": existing_cnt,
            "prim": effective_primary,
        },
    )
    if target_rt_id and effective_primary:
        await session.execute(
            text("UPDATE prop.room_types SET image_url = :u WHERE id = :rt_id"),
            {"u": final_url, "rt_id": target_rt_id},
        )

    await record_audit_log(
        session,
        organization_id=ctx.organization_id,
        actor_id=ctx.user_id,
        actor_email=ctx.email,
        actor_role=ctx.role,
        property_id=prop_id,
        action="accommodation_photo.uploaded",
        entity_ref=photo_id,
        metadata={"storageBackend": storage_backend, "sizeBytes": size_bytes},
        ip_address=_client_ip(request),
    )
    await session.commit()
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    await cache_delete_prefix("pub:hotel:")
    return {
        "id": photo_id,
        "roomTypeId": target_rt_id,
        "roomId": target_room_id,
        "storageBackend": storage_backend,
        "url": final_url,
        "caption": caption,
        "mimeType": mime_type,
        "sizeBytes": size_bytes,
        "sortOrder": existing_cnt,
        "isPrimary": effective_primary,
    }


@router.patch("/api/v1/accommodations/photos/{photo_id}")
async def update_accommodation_photo(
    photo_id: str,
    body: UpdatePhotoRequest,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase16_r1_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    ph = (
        await session.execute(
            text(
                """
                SELECT id, property_id, room_type_id, room_id, url
                FROM prop.accommodation_photos
                WHERE id = :id AND organization_id = :org
                FOR UPDATE
                """
            ),
            {"id": photo_id, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not ph:
        raise HTTPException(status_code=404, detail="Photo not found")
    prop_id = str(ph["property_id"])
    ctx.assert_tenant_scope(ctx.organization_id, prop_id)

    if body.isPrimary is True:
        target_filter = "room_type_id = :tid" if ph["room_type_id"] else "room_id = :tid"
        target_val = str(ph["room_type_id"] or ph["room_id"])
        await session.execute(
            text(
                f"UPDATE prop.accommodation_photos SET is_primary = FALSE WHERE property_id = :pid AND {target_filter}"
            ),
            {"pid": prop_id, "tid": target_val},
        )

    row = (
        await session.execute(
            text(
                """
                UPDATE prop.accommodation_photos
                SET caption = COALESCE(:cap, caption),
                    is_primary = COALESCE(:prim, is_primary)
                WHERE id = :id AND organization_id = :org
                RETURNING id, room_type_id, room_id, url, caption, is_primary, sort_order
                """
            ),
            {
                "cap": body.caption.strip() if body.caption is not None else None,
                "prim": body.isPrimary,
                "id": photo_id,
                "org": ctx.organization_id,
            },
        )
    ).mappings().first()

    if ph["room_type_id"] and body.isPrimary is True:
        await session.execute(
            text("UPDATE prop.room_types SET image_url = :u WHERE id = :rt_id"),
            {"u": ph["url"], "rt_id": str(ph["room_type_id"])},
        )

    await session.commit()
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    await cache_delete_prefix("pub:hotel:")
    return {
        "id": str(row["id"]),
        "caption": row["caption"],
        "isPrimary": bool(row["is_primary"]),
        "sortOrder": int(row["sort_order"] or 0),
        "url": row["url"],
    }


@router.put("/api/v1/accommodations/photos/reorder")
async def reorder_accommodation_photos(
    body: ReorderPhotosRequest,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase16_r1_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    prop = await resolve_org_property_scoped(session, ctx, body.propertyId, columns="id")
    prop_id = str(prop["id"])

    rows = (
        await session.execute(
            text(
                """
                SELECT id FROM prop.accommodation_photos
                WHERE organization_id = :org AND property_id = :pid AND CAST(id AS text) = ANY(:ids)
                """
            ),
            {"org": ctx.organization_id, "pid": prop_id, "ids": body.photoIds},
        )
    ).all()
    if len(rows) != len(set(body.photoIds)):
        raise HTTPException(status_code=403, detail="One or more photos do not belong to this property")

    for idx, pid in enumerate(body.photoIds):
        await session.execute(
            text(
                "UPDATE prop.accommodation_photos SET sort_order = :ord WHERE id = :id AND organization_id = :org AND property_id = :pid"
            ),
            {"ord": idx, "id": pid, "org": ctx.organization_id, "pid": prop_id},
        )
    await session.commit()
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    await cache_delete_prefix("pub:hotel:")
    return {"status": "reordered", "photoIds": body.photoIds}


@router.delete("/api/v1/accommodations/photos/{photo_id}")
async def delete_accommodation_photo(
    photo_id: str,
    ctx: TenantContext = Depends(require_permission("rooms:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    await ensure_phase16_r1_schema(session)
    await set_tenant_rls_context(session, ctx.organization_id)
    ph = (
        await session.execute(
            text(
                """
                SELECT id, property_id, room_type_id, room_id, storage_backend, object_key, is_primary
                FROM prop.accommodation_photos
                WHERE id = :id AND organization_id = :org
                FOR UPDATE
                """
            ),
            {"id": photo_id, "org": ctx.organization_id},
        )
    ).mappings().first()
    if not ph:
        raise HTTPException(status_code=404, detail="Photo not found")
    prop_id = str(ph["property_id"])
    ctx.assert_tenant_scope(ctx.organization_id, prop_id)

    await session.execute(
        text("DELETE FROM prop.accommodation_photos WHERE id = :id AND organization_id = :org"),
        {"id": photo_id, "org": ctx.organization_id},
    )

    if ph["is_primary"]:
        target_filter = "room_type_id = :tid" if ph["room_type_id"] else "room_id = :tid"
        target_val = str(ph["room_type_id"] or ph["room_id"])
        nxt = (
            await session.execute(
                text(
                    f"""
                    SELECT id, url FROM prop.accommodation_photos
                    WHERE property_id = :pid AND {target_filter}
                    ORDER BY sort_order ASC, created_at ASC
                    LIMIT 1
                    """
                ),
                {"pid": prop_id, "tid": target_val},
            )
        ).mappings().first()
        if nxt:
            await session.execute(
                text("UPDATE prop.accommodation_photos SET is_primary = TRUE WHERE id = :nid"),
                {"nid": str(nxt["id"])},
            )
            if ph["room_type_id"]:
                await session.execute(
                    text("UPDATE prop.room_types SET image_url = :u WHERE id = :rt_id"),
                    {"u": nxt["url"], "rt_id": str(ph["room_type_id"])},
                )
        elif ph["room_type_id"]:
            await session.execute(
                text("UPDATE prop.room_types SET image_url = '' WHERE id = :rt_id"),
                {"rt_id": str(ph["room_type_id"])},
            )

    await session.commit()
    await delete_accommodation_image(ph["storage_backend"], ph["object_key"])
    await cache_delete_prefix(f"rooms:{ctx.organization_id}")
    await cache_delete_prefix("pub:hotel:")
    return {"status": "deleted", "id": photo_id}


@router.get("/api/v1/accommodations/photos/{photo_id}/file")
async def serve_accommodation_photo_file(
    photo_id: str,
    request: Request,
    exp: int | None = Query(default=None),
    org: str | None = Query(default=None),
    sig: str | None = Query(default=None),
    session: AsyncSession = Depends(get_db_session),
):
    """Serve stored accommodation image after verifying EITHER valid HMAC read signature OR owner JWT."""
    await ensure_phase16_r1_schema(session)
    auth_header = request.headers.get("Authorization", "")
    token = auth_header[7:].strip() if auth_header.startswith("Bearer ") else None

    ctx: TenantContext | None = None
    if token:
        ctx = decode_access_token(token)
        await set_tenant_rls_context(session, ctx.organization_id)
    elif org:
        await set_tenant_rls_context(session, org)

    row = (
        await session.execute(
            text(
                """
                SELECT id, organization_id, property_id, storage_backend, object_key, mime_type
                FROM prop.accommodation_photos
                WHERE id = :id
                """
            ),
            {"id": photo_id},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Photo not found")

    org_id = str(row["organization_id"])
    prop_id = str(row["property_id"])

    if ctx is not None:
        ctx.assert_tenant_scope(org_id, prop_id)
    elif exp is not None and sig:
        if not verify_photo_signature(photo_id, org_id, prop_id, exp, sig):
            raise HTTPException(status_code=403, detail="Expired or invalid media access signature")
    else:
        raise HTTPException(status_code=401, detail="Authentication or signed media token required")

    data = await load_accommodation_image(row["storage_backend"], row["object_key"])
    return Response(
        content=data,
        media_type=row["mime_type"] or "image/webp",
        headers={"Cache-Control": "private, max-age=86400"},
    )
