from __future__ import annotations

from collections.abc import AsyncGenerator
import os
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from vorvik_shared.config import get_settings


def normalize_asyncpg_url(raw_url: str) -> tuple[str, dict]:
    """Accept standard Neon/Supabase/Render postgres:// URLs and convert cleanly for asyncpg."""
    url = raw_url.strip()
    if url.startswith("postgres://"):
        url = "postgresql+asyncpg://" + url[len("postgres://") :]
    elif url.startswith("postgresql://"):
        url = "postgresql+asyncpg://" + url[len("postgresql://") :]

    parts = urlsplit(url)
    params = dict(parse_qsl(parts.query, keep_blank_values=True))
    connect_args: dict = {}

    sslmode = params.pop("sslmode", "").lower()
    params.pop("channel_binding", None)
    if sslmode in {"require", "verify-ca", "verify-full", "prefer"}:
        connect_args["ssl"] = "require"
    if "-pooler." in parts.netloc:
        # Neon PgBouncer transaction pooler requires disabling asyncpg prepared-statement cache
        connect_args["statement_cache_size"] = 0

    clean_url = urlunsplit(
        (parts.scheme, parts.netloc, parts.path, urlencode(params), parts.fragment)
    )
    return clean_url, connect_args


_settings = get_settings()
_db_url, _connect_args = normalize_asyncpg_url(_settings.database_url)

if os.getenv("VERCEL") == "1":
    # Official SQLAlchemy + asyncpg serverless pattern: NullPool prevents cross-loop errors
    engine = create_async_engine(
        _db_url,
        connect_args=_connect_args,
        poolclass=NullPool,
    )
else:
    engine = create_async_engine(
        _db_url,
        connect_args=_connect_args,
        pool_pre_ping=True,
        pool_size=5,
        max_overflow=10,
    )

AsyncSessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
)


async def get_db_session() -> AsyncGenerator[AsyncSession, None]:
    async with AsyncSessionLocal() as session:
        yield session


async def set_tenant_rls_context(session: AsyncSession, organization_id: str) -> None:
    """Apply transaction-local PostgreSQL RLS tenant scope (SRS §7.2)."""
    await session.execute(
        text("SELECT set_config('app.current_org_id', :org_id, true)"),
        {"org_id": str(organization_id)},
    )
