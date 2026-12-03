from __future__ import annotations

import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

from fastapi import Cookie, Depends, FastAPI, HTTPException, Request, Response, status
from pydantic import BaseModel, EmailStr, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from vorvik_shared.cache import check_rate_limit
from vorvik_shared.config import get_settings
from vorvik_shared.observability import setup_observability
from vorvik_shared.database import AsyncSessionLocal, get_db_session
from vorvik_shared.domain import write_outbox_event
from vorvik_shared.security import (
    ROLE_PERMISSIONS,
    TenantContext,
    create_access_token,
    generate_refresh_token,
    hash_password,
    hash_refresh_token,
    require_auth,
    require_permission,
    verify_password,
)

DEFAULT_ORG_ID = "11111111-1111-1111-1111-111111111111"
ALDER_PROP_ID = "22222222-2222-2222-2222-222222222221"
REFRESH_COOKIE_NAME = "vorvik_refresh_token"


async def init_iam_schema() -> None:
    async with AsyncSessionLocal() as session:
        for ddl in [
            """
            CREATE TABLE IF NOT EXISTS iam.users (
                id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                organization_id UUID NOT NULL,
                code            VARCHAR(32) NOT NULL,
                full_name       VARCHAR(160) NOT NULL,
                email           VARCHAR(255) NOT NULL UNIQUE,
                password_hash   TEXT NOT NULL,
                role            VARCHAR(40) NOT NULL,
                properties_label VARCHAR(160) NOT NULL DEFAULT 'The Alder House',
                property_ids    JSONB NOT NULL DEFAULT '["*"]'::jsonb,
                status          VARCHAR(32) NOT NULL DEFAULT 'Active',
                last_active     VARCHAR(64) NOT NULL DEFAULT 'Just now',
                is_active       BOOLEAN NOT NULL DEFAULT TRUE,
                created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS iam.refresh_sessions (
                id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                user_id         UUID NOT NULL REFERENCES iam.users(id) ON DELETE CASCADE,
                family_id       UUID NOT NULL,
                token_hash      VARCHAR(64) NOT NULL UNIQUE,
                expires_at      TIMESTAMPTZ NOT NULL,
                revoked_at      TIMESTAMPTZ,
                created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS iam.audit_logs (
                id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                organization_id UUID NOT NULL,
                actor_id        UUID,
                action          VARCHAR(128) NOT NULL,
                entity_ref      VARCHAR(128) NOT NULL,
                metadata        JSONB NOT NULL DEFAULT '{}'::jsonb,
                created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """,
        ]:
            await session.execute(text(ddl))
        existing = await session.execute(text("SELECT COUNT(*) FROM iam.users"))
        if (existing.scalar() or 0) == 0:
            demo_pw = hash_password(os.getenv("VORVIK_DEMO_PASSWORD", "Vorvik2026!"))
            seed_users = [
                ("ST-01", "Henrik Vorvik", "henrik@vorvik.ch", "Owner", "All Properties (3)", '["*"]', "Just now"),
                ("ST-02", "Elena Rostova", "elena.r@alderhouse.ch", "Manager", "The Alder House", f'["{ALDER_PROP_ID}"]', "2m ago"),
                ("ST-03", "Sofia Lind", "sofia.l@alderhouse.ch", "Receptionist", "The Alder House", f'["{ALDER_PROP_ID}"]', "12m ago"),
                ("ST-04", "Marco Totti", "marco.t@alderhouse.ch", "Housekeeping", "The Alder House", f'["{ALDER_PROP_ID}"]', "28m ago"),
                ("ST-05", "Daniel Chen", "d.chen@vorvik.ch", "Accountant", "All Properties (3)", '["*"]', "1h ago"),
            ]
            for code, full_name, email, role, props_label, prop_ids, last_active in seed_users:
                await session.execute(
                    text(
                        """
                        INSERT INTO iam.users (
                            organization_id, code, full_name, email, password_hash,
                            role, properties_label, property_ids, last_active
                        )
                        VALUES (
                            :org_id, :code, :full_name, :email, :password_hash,
                            :role, :props_label, CAST(:prop_ids AS jsonb), :last_active
                        )
                        """
                    ),
                    {
                        "org_id": DEFAULT_ORG_ID,
                        "code": code,
                        "full_name": full_name,
                        "email": email,
                        "password_hash": demo_pw,
                        "role": role,
                        "props_label": props_label,
                        "prop_ids": prop_ids,
                        "last_active": last_active,
                    },
                )
        await session.commit()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    try:
        await init_iam_schema()
    except Exception:
        # Allow health & unit tests when DB is not attached
        pass
    yield


app = FastAPI(title="VORWIK Identity & Access Service", version="1.0.0", lifespan=lifespan)
setup_observability(app, "identity-service")


class LoginRequest(BaseModel):
    email: EmailStr
    password: str = Field(min_length=6)


class RegisterRequest(BaseModel):
    full_name: str = Field(min_length=2, max_length=160)
    email: EmailStr
    password: str = Field(min_length=8)
    organization_name: str = Field(default="Independent Hotel")


class InviteStaffRequest(BaseModel):
    name: str = Field(min_length=2, max_length=160)
    email: EmailStr
    role: str
    properties: str = "The Alder House"


class UpdateRoleRequest(BaseModel):
    role: str
    properties: str = "The Alder House"


def _set_refresh_cookie(response: Response, raw_token: str) -> None:
    settings = get_settings()
    response.set_cookie(
        key=REFRESH_COOKIE_NAME,
        value=raw_token,
        httponly=True,
        secure=settings.cookie_secure,
        samesite=settings.cookie_samesite,
        domain=settings.cookie_domain or None,
        max_age=settings.refresh_token_expire_days * 86400,
        path="/api/v1/auth",
    )


def _clear_refresh_cookie(response: Response) -> None:
    settings = get_settings()
    response.delete_cookie(
        REFRESH_COOKIE_NAME,
        path="/api/v1/auth",
        domain=settings.cookie_domain or None,
    )


@app.get("/health")
async def health():
    return {"service": "identity-service", "status": "ok"}


@app.post("/api/v1/auth/register", status_code=status.HTTP_201_CREATED)
async def register(
    body: RegisterRequest,
    response: Response,
    session: AsyncSession = Depends(get_db_session),
):
    exists = await session.execute(
        text("SELECT id FROM iam.users WHERE email = :email"), {"email": body.email.lower()}
    )
    if exists.first():
        raise HTTPException(status_code=409, detail="Email already registered")

    org_id = str(uuid4())
    user_id = str(uuid4())
    pw_hash = hash_password(body.password)

    await session.execute(
        text(
            """
            INSERT INTO iam.users (
                id, organization_id, code, full_name, email, password_hash,
                role, properties_label, property_ids
            )
            VALUES (
                :id, :org_id, 'ST-01', :full_name, :email, :pw_hash,
                'Owner', :org_name, '["*"]'::jsonb
            )
            """
        ),
        {
            "id": user_id,
            "org_id": org_id,
            "full_name": body.full_name.strip(),
            "email": body.email.lower(),
            "pw_hash": pw_hash,
            "org_name": body.organization_name,
        },
    )

    raw_refresh, refresh_hash = generate_refresh_token()
    settings = get_settings()
    await session.execute(
        text(
            """
            INSERT INTO iam.refresh_sessions (user_id, family_id, token_hash, expires_at)
            VALUES (:user_id, :family_id, :token_hash, :expires_at)
            """
        ),
        {
            "user_id": user_id,
            "family_id": str(uuid4()),
            "token_hash": refresh_hash,
            "expires_at": datetime.now(timezone.utc)
            + timedelta(days=settings.refresh_token_expire_days),
        },
    )
    await session.commit()

    access_token = create_access_token(
        user_id=user_id,
        email=body.email.lower(),
        full_name=body.full_name.strip(),
        organization_id=org_id,
        role="Owner",
        property_ids=["*"],
    )
    _set_refresh_cookie(response, raw_refresh)
    return {
        "access_token": access_token,
        "token_type": "bearer",
        "user": {
            "id": user_id,
            "email": body.email.lower(),
            "full_name": body.full_name.strip(),
            "role": "Owner",
            "organization_id": org_id,
        },
    }


@app.post("/api/v1/auth/login")
async def login(
    body: LoginRequest,
    request: Request,
    response: Response,
    session: AsyncSession = Depends(get_db_session),
):
    forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    client_ip = forwarded or (request.client.host if request.client else "unknown")
    rl_key = f"ratelimit:login:{client_ip}:{body.email.lower()}"
    rl = await check_rate_limit(rl_key, limit=10, window_seconds=60)
    response.headers["X-RateLimit-Limit"] = str(rl.limit)
    response.headers["X-RateLimit-Remaining"] = str(rl.remaining)
    if not rl.allowed:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Too many login attempts. Please retry later.",
            headers={
                "Retry-After": str(rl.retry_after),
                "X-RateLimit-Limit": str(rl.limit),
                "X-RateLimit-Remaining": "0",
            },
        )

    row = (
        await session.execute(
            text(
                """
                SELECT id, organization_id, full_name, email, password_hash, role, property_ids, is_active
                FROM iam.users WHERE email = :email
                """
            ),
            {"email": body.email.lower()},
        )
    ).mappings().first()

    if not row or not verify_password(body.password, row["password_hash"]):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid credentials")

    if not row["is_active"]:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Account is deactivated")

    raw_refresh, refresh_hash = generate_refresh_token()
    settings = get_settings()
    await session.execute(
        text(
            """
            INSERT INTO iam.refresh_sessions (user_id, family_id, token_hash, expires_at)
            VALUES (:user_id, :family_id, :token_hash, :expires_at)
            """
        ),
        {
            "user_id": str(row["id"]),
            "family_id": str(uuid4()),
            "token_hash": refresh_hash,
            "expires_at": datetime.now(timezone.utc)
            + timedelta(days=settings.refresh_token_expire_days),
        },
    )
    await session.execute(
        text("UPDATE iam.users SET last_active = 'Just now' WHERE id = :id"),
        {"id": str(row["id"])},
    )
    await session.commit()

    access_token = create_access_token(
        user_id=str(row["id"]),
        email=row["email"],
        full_name=row["full_name"],
        organization_id=str(row["organization_id"]),
        role=row["role"],
        property_ids=list(row["property_ids"] or ["*"]),
    )
    _set_refresh_cookie(response, raw_refresh)
    return {
        "access_token": access_token,
        "token_type": "bearer",
        "user": {
            "id": str(row["id"]),
            "email": row["email"],
            "full_name": row["full_name"],
            "role": row["role"],
            "organization_id": str(row["organization_id"]),
        },
    }


@app.post("/api/v1/auth/refresh")
async def refresh_session(
    response: Response,
    vorvik_refresh_token: str | None = Cookie(default=None),
    session: AsyncSession = Depends(get_db_session),
):
    if not vorvik_refresh_token:
        raise HTTPException(status_code=401, detail="Missing refresh cookie")

    token_hash = hash_refresh_token(vorvik_refresh_token)
    rec = (
        await session.execute(
            text(
                """
                SELECT rs.id, rs.user_id, rs.family_id, rs.expires_at, rs.revoked_at,
                       u.organization_id, u.full_name, u.email, u.role, u.property_ids, u.is_active
                FROM iam.refresh_sessions rs
                JOIN iam.users u ON u.id = rs.user_id
                WHERE rs.token_hash = :token_hash
                """
            ),
            {"token_hash": token_hash},
        )
    ).mappings().first()

    if not rec:
        raise HTTPException(status_code=401, detail="Invalid refresh session")

    # Token reuse detection: revoke entire token family immediately
    if rec["revoked_at"] is not None:
        await session.execute(
            text("UPDATE iam.refresh_sessions SET revoked_at = NOW() WHERE family_id = :fid"),
            {"fid": str(rec["family_id"])},
        )
        await session.commit()
        _clear_refresh_cookie(response)
        raise HTTPException(status_code=401, detail="Refresh token reuse detected; session revoked")

    if rec["expires_at"] < datetime.now(timezone.utc) or not rec["is_active"]:
        raise HTTPException(status_code=401, detail="Refresh session expired or inactive")

    # Rotate refresh token atomically
    new_raw, new_hash = generate_refresh_token()
    settings = get_settings()
    await session.execute(
        text("UPDATE iam.refresh_sessions SET revoked_at = NOW() WHERE id = :id"),
        {"id": str(rec["id"])},
    )
    await session.execute(
        text(
            """
            INSERT INTO iam.refresh_sessions (user_id, family_id, token_hash, expires_at)
            VALUES (:user_id, :family_id, :token_hash, :expires_at)
            """
        ),
        {
            "user_id": str(rec["user_id"]),
            "family_id": str(rec["family_id"]),
            "token_hash": new_hash,
            "expires_at": datetime.now(timezone.utc)
            + timedelta(days=settings.refresh_token_expire_days),
        },
    )
    await session.commit()

    access_token = create_access_token(
        user_id=str(rec["user_id"]),
        email=rec["email"],
        full_name=rec["full_name"],
        organization_id=str(rec["organization_id"]),
        role=rec["role"],
        property_ids=list(rec["property_ids"] or ["*"]),
    )
    _set_refresh_cookie(response, new_raw)
    return {
        "access_token": access_token,
        "token_type": "bearer",
        "user": {
            "id": str(rec["user_id"]),
            "email": rec["email"],
            "full_name": rec["full_name"],
            "role": rec["role"],
            "organization_id": str(rec["organization_id"]),
        },
    }


@app.post("/api/v1/auth/logout")
async def logout(
    response: Response,
    vorvik_refresh_token: str | None = Cookie(default=None),
    session: AsyncSession = Depends(get_db_session),
):
    if vorvik_refresh_token:
        token_hash = hash_refresh_token(vorvik_refresh_token)
        await session.execute(
            text("UPDATE iam.refresh_sessions SET revoked_at = NOW() WHERE token_hash = :th"),
            {"th": token_hash},
        )
        await session.commit()
    _clear_refresh_cookie(response)
    return {"status": "logged_out"}


@app.get("/api/v1/auth/me")
async def me(ctx: TenantContext = Depends(require_auth)):
    return {
        "user_id": ctx.user_id,
        "email": ctx.email,
        "full_name": ctx.full_name,
        "organization_id": ctx.organization_id,
        "role": ctx.role,
        "property_ids": ctx.property_ids,
    }


@app.get("/api/v1/staff")
async def list_staff(
    ctx: TenantContext = Depends(require_auth),
    session: AsyncSession = Depends(get_db_session),
):
    rows = (
        await session.execute(
            text(
                """
                SELECT code, full_name, email, role, properties_label, last_active, status
                FROM iam.users
                WHERE organization_id = :org_id
                ORDER BY code ASC
                """
            ),
            {"org_id": ctx.organization_id},
        )
    ).mappings().all()
    return [
        {
            "id": r["code"],
            "name": r["full_name"],
            "email": r["email"],
            "role": r["role"],
            "properties": r["properties_label"],
            "lastActive": r["last_active"],
            "status": r["status"],
        }
        for r in rows
    ]


@app.post("/api/v1/staff/invite", status_code=201)
async def invite_staff(
    body: InviteStaffRequest,
    ctx: TenantContext = Depends(require_permission("staff:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    if body.role not in ROLE_PERMISSIONS:
        raise HTTPException(status_code=422, detail=f"Unsupported role: {body.role}")

    count_res = await session.execute(
        text("SELECT COUNT(*) FROM iam.users WHERE organization_id = :org_id"),
        {"org_id": ctx.organization_id},
    )
    code = f"ST-{(count_res.scalar() or 0) + 1:02d}"
    user_id = str(uuid4())
    temp_hash = hash_password(str(uuid4()))

    await session.execute(
        text(
            """
            INSERT INTO iam.users (
                id, organization_id, code, full_name, email, password_hash,
                role, properties_label, last_active, status
            )
            VALUES (
                :id, :org_id, :code, :name, :email, :pw_hash,
                :role, :props, 'Invited', 'Invited'
            )
            """
        ),
        {
            "id": user_id,
            "org_id": ctx.organization_id,
            "code": code,
            "name": body.name.strip(),
            "email": body.email.lower(),
            "pw_hash": temp_hash,
            "role": body.role,
            "props": body.properties,
        },
    )
    await session.execute(
        text(
            """
            INSERT INTO iam.audit_logs (organization_id, actor_id, action, entity_ref, metadata)
            VALUES (:org_id, :actor_id, 'staff.invited', :ref, CAST(:meta AS jsonb))
            """
        ),
        {
            "org_id": ctx.organization_id,
            "actor_id": ctx.user_id,
            "ref": code,
            "meta": f'{{"role":"{body.role}","email":"{body.email.lower()}"}}',
        },
    )
    await write_outbox_event(
        session,
        organization_id=ctx.organization_id,
        property_id=None,
        aggregate_type="staff",
        aggregate_id=UUID(user_id),
        event_type="staff.invited",
        payload={"code": code, "role": body.role},
    )
    await session.commit()
    return {
        "id": code,
        "name": body.name.strip(),
        "email": body.email.lower(),
        "role": body.role,
        "properties": body.properties,
        "lastActive": "Invited",
        "status": "Invited",
    }


@app.patch("/api/v1/staff/{code}/role")
async def update_staff_role(
    code: str,
    body: UpdateRoleRequest,
    ctx: TenantContext = Depends(require_permission("staff:manage")),
    session: AsyncSession = Depends(get_db_session),
):
    if body.role not in ROLE_PERMISSIONS:
        raise HTTPException(status_code=422, detail=f"Unsupported role: {body.role}")

    row = (
        await session.execute(
            text(
                """
                UPDATE iam.users
                SET role = :role, properties_label = :props
                WHERE organization_id = :org_id AND code = :code
                RETURNING id, code, full_name, email, role, properties_label, last_active, status
                """
            ),
            {
                "role": body.role,
                "props": body.properties,
                "org_id": ctx.organization_id,
                "code": code,
            },
        )
    ).mappings().first()

    if not row:
        raise HTTPException(status_code=404, detail="Staff member not found")

    await session.execute(
        text(
            """
            INSERT INTO iam.audit_logs (organization_id, actor_id, action, entity_ref, metadata)
            VALUES (:org_id, :actor_id, 'staff.role_changed', :ref, CAST(:meta AS jsonb))
            """
        ),
        {
            "org_id": ctx.organization_id,
            "actor_id": ctx.user_id,
            "ref": code,
            "meta": f'{{"new_role":"{body.role}","properties":"{body.properties}"}}',
        },
    )
    await session.commit()
    return {
        "id": row["code"],
        "name": row["full_name"],
        "email": row["email"],
        "role": row["role"],
        "properties": row["properties_label"],
        "lastActive": row["last_active"],
        "status": row["status"],
    }
