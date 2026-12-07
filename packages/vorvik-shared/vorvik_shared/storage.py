from __future__ import annotations

import hashlib
import logging
from dataclasses import dataclass

from .config import get_settings

logger = logging.getLogger("vorvik.storage")


@dataclass(frozen=True)
class StoredObject:
    bucket: str
    key: str
    size_bytes: int
    sha256: str


def _build_s3_client():
    import boto3
    from botocore.client import Config

    settings = get_settings()
    endpoint = settings.s3_endpoint_url.strip() or None
    if not endpoint and not settings.s3_access_key:
        raise RuntimeError("S3 storage is not configured")
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=settings.s3_access_key,
        aws_secret_access_key=settings.s3_secret_key,
        region_name="us-east-1",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            connect_timeout=2,
            read_timeout=3,
            retries={"max_attempts": 1},
        ),
    )


def ensure_bucket_exists(client=None, bucket: str | None = None) -> str:
    from botocore.exceptions import ClientError

    settings = get_settings()
    target_bucket = bucket or settings.s3_bucket
    s3 = client or _build_s3_client()
    try:
        s3.head_bucket(Bucket=target_bucket)
    except ClientError:
        try:
            s3.create_bucket(Bucket=target_bucket)
            logger.info("Created private S3 bucket '%s'", target_bucket)
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code not in {"BucketAlreadyOwnedByYou", "BucketAlreadyExists"}:
                raise
    return target_bucket


def upload_bytes(
    key: str,
    data: bytes,
    *,
    content_type: str = "application/pdf",
    bucket: str | None = None,
) -> StoredObject:
    s3 = _build_s3_client()
    target_bucket = ensure_bucket_exists(s3, bucket)
    digest = hashlib.sha256(data).hexdigest()
    s3.put_object(
        Bucket=target_bucket,
        Key=key,
        Body=data,
        ContentType=content_type,
        Metadata={"sha256": digest},
    )
    return StoredObject(
        bucket=target_bucket,
        key=key,
        size_bytes=len(data),
        sha256=digest,
    )


def download_bytes(key: str, *, bucket: str | None = None) -> bytes:
    settings = get_settings()
    target_bucket = bucket or settings.s3_bucket
    s3 = _build_s3_client()
    obj = s3.get_object(Bucket=target_bucket, Key=key)
    return obj["Body"].read()


def generate_presigned_url(
    key: str,
    *,
    expires_in: int = 300,
    bucket: str | None = None,
) -> str:
    settings = get_settings()
    target_bucket = bucket or settings.s3_bucket
    s3 = _build_s3_client()
    return s3.generate_presigned_url(
        "get_object",
        Params={"Bucket": target_bucket, "Key": key},
        ExpiresIn=expires_in,
    )
