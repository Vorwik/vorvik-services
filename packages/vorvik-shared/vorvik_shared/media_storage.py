"""Tenant-scoped accommodation media validation, storage (S3/R2 primary, scoped disk fallback), and signed access."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import logging
import os
import re
import time
from pathlib import Path

from fastapi import HTTPException, status

from vorvik_shared.config import get_settings
from vorvik_shared.storage import _build_s3_client, download_bytes, upload_bytes

logger = logging.getLogger("vorvik.media_storage")

ALLOWED_IMAGE_MIME_TYPES: dict[str, str] = {
    "image/jpeg": "jpg",
    "image/jpg": "jpg",
    "image/png": "png",
    "image/webp": "webp",
}

MAX_UPLOAD_BYTES = 5 * 1024 * 1024  # 5 MB hard limit
_DATA_URI_RE = re.compile(r"^data:(image/[a-z0-9.+-]+);base64,([A-Za-z0-9+/=\s]+)$", re.IGNORECASE)


def _media_root() -> Path:
    configured = os.getenv("VORWIK_MEDIA_DIR", "").strip()
    root = Path(configured) if configured else Path("/tmp/vorvik_media")
    root.mkdir(parents=True, exist_ok=True)
    return root


def _is_s3_configured() -> bool:
    s = get_settings()
    if os.getenv("VORWIK_DISABLE_S3_MEDIA", "").lower() in ("1", "true", "yes"):
        return False
    # Treat default placeholder localhost MinIO as disabled unless explicitly enabled
    if s.s3_endpoint_url == "http://localhost:9000" and os.getenv("VORWIK_ENABLE_LOCAL_S3", "").lower() != "true":
        return False
    return bool(s.s3_endpoint_url and s.s3_access_key and s.s3_secret_key and s.s3_bucket)


def _sniff_mime_from_bytes(raw: bytes) -> str | None:
    if raw.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if raw.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if len(raw) >= 12 and raw[:4] == b"RIFF" and raw[8:12] == b"WEBP":
        return "image/webp"
    return None


def decode_and_validate_image_payload(
    *,
    raw_bytes: bytes | None = None,
    declared_mime: str | None = None,
    data_uri: str | None = None,
) -> tuple[bytes, str, str]:
    """Validate MIME signature and byte size ceiling, returning (raw_bytes, mime_type, ext)."""
    mime = (declared_mime or "").strip().lower()
    payload = raw_bytes

    if payload is None and data_uri:
        m = _DATA_URI_RE.match(data_uri.strip())
        if not m:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail="Invalid image data URI. Expected JPEG, PNG, or WebP.",
            )
        mime = m.group(1).lower()
        try:
            payload = base64.b64decode(m.group(2), validate=True)
        except Exception as exc:
            raise HTTPException(status_code=422, detail="Corrupted base64 image payload") from exc

    if not payload:
        raise HTTPException(status_code=422, detail="Empty image file uploaded")
    if len(payload) > MAX_UPLOAD_BYTES:
        raise HTTPException(
            status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
            detail=f"Image exceeds maximum allowed size of {MAX_UPLOAD_BYTES // (1024 * 1024)} MB",
        )

    sniffed = _sniff_mime_from_bytes(payload)
    if not sniffed:
        raise HTTPException(
            status_code=status.HTTP_415_UNSUPPORTED_MEDIA_TYPE,
            detail="Unsupported or invalid image binary. Only JPEG, PNG, and WebP images are accepted.",
        )

    if mime and mime not in ALLOWED_IMAGE_MIME_TYPES:
        raise HTTPException(
            status_code=status.HTTP_415_UNSUPPORTED_MEDIA_TYPE,
            detail="Unsupported image format. Allowed types: JPEG, PNG, WebP.",
        )

    canonical_mime = sniffed
    ext = ALLOWED_IMAGE_MIME_TYPES[canonical_mime]
    return payload, canonical_mime, ext


def sign_photo_access(photo_id: str, org_id: str, prop_id: str, ttl_seconds: int = 86400 * 30) -> str:
    """Create HMAC-SHA256 query signature for authenticated <img> delivery."""
    settings = get_settings()
    exp = int(time.time()) + ttl_seconds
    msg = f"{photo_id}:{org_id}:{prop_id}:{exp}".encode("utf-8")
    sig = hmac.new(settings.jwt_secret_key.encode("utf-8"), msg, hashlib.sha256).hexdigest()
    return f"/api/v1/accommodations/photos/{photo_id}/file?exp={exp}&org={org_id}&sig={sig}"


def verify_photo_signature(photo_id: str, org_id: str, prop_id: str, exp: int, sig: str) -> bool:
    if exp < int(time.time()):
        return False
    settings = get_settings()
    msg = f"{photo_id}:{org_id}:{prop_id}:{exp}".encode("utf-8")
    expected = hmac.new(settings.jwt_secret_key.encode("utf-8"), msg, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, sig or "")


async def store_accommodation_image(
    *,
    photo_id: str,
    organization_id: str,
    property_id: str,
    raw_bytes: bytes,
    mime_type: str,
    ext: str,
) -> tuple[str, str, str]:
    """
    Persist image binary in S3/R2 when configured, otherwise in tenant-isolated local disk storage.
    Returns (storage_backend, object_key, delivery_url). Never embeds raw blobs in relational DB columns.
    """
    object_key = f"accommodations/{organization_id}/{property_id}/{photo_id}.{ext}"

    if _is_s3_configured():
        try:
            await asyncio.to_thread(upload_bytes, object_key, raw_bytes, content_type=mime_type)
            return ("s3", object_key, sign_photo_access(photo_id, organization_id, property_id))
        except Exception as exc:
            logger.warning("S3 upload failed, falling back to local media storage: %s", exc)

    dest = (_media_root() / object_key).resolve()
    root_resolved = _media_root().resolve()
    if not str(dest).startswith(str(root_resolved)):
        raise HTTPException(status_code=400, detail="Invalid media storage path")
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(raw_bytes)
    return ("local", object_key, sign_photo_access(photo_id, organization_id, property_id))


async def load_accommodation_image(storage_backend: str, object_key: str) -> bytes:
    if not object_key:
        raise HTTPException(status_code=404, detail="Media object key not found")
    if storage_backend == "s3":
        return await asyncio.to_thread(download_bytes, object_key)
    if storage_backend == "local":
        root_resolved = _media_root().resolve()
        target = (root_resolved / object_key).resolve()
        if not str(target).startswith(str(root_resolved)) or not target.is_file():
            raise HTTPException(status_code=404, detail="Image file not found on storage")
        return target.read_bytes()
    raise HTTPException(status_code=404, detail="Unsupported storage backend for binary fetch")


async def delete_accommodation_image(storage_backend: str, object_key: str) -> None:
    if not object_key:
        return
    if storage_backend == "s3":
        try:
            s = get_settings()
            client = _build_s3_client()
            await asyncio.to_thread(client.delete_object, Bucket=s.s3_bucket, Key=object_key)
        except Exception as exc:
            logger.warning("Failed deleting S3 object %s: %s", object_key, exc)
    elif storage_backend == "local":
        try:
            root_resolved = _media_root().resolve()
            target = (root_resolved / object_key).resolve()
            if str(target).startswith(str(root_resolved)) and target.is_file():
                target.unlink()
        except Exception as exc:
            logger.warning("Failed deleting local object %s: %s", object_key, exc)
