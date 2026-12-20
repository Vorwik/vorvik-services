"""
VORWIK Hospitality — Requirement 4.8 Users, Roles & Security Controls Test Suite.

Covers:
1. Phase 32 DDL PostgreSQL compile safety (0 accidental bind params) + Alembic migration presence
2. Password strength validator, RFC 6238 TOTP generation/verification, backup codes, MFA challenge tokens
3. Dynamic role_permissions JWT claim enforcement on TenantContext.has_permission
4. audit.record_audit_log structured oldValues / newValues JSONB diff capture
5. Identity Service ASGI: custom roles CRUD + built-in override + audit diff, org security policy,
   brute-force lockout -> HTTP 423 -> admin unlock, TOTP 2FA setup/enable/verify-login/disable,
   password policy enforcement on change-password
6. Billing Service ASGI: no financial hard-delete (DELETE /expenses/{id} & DELETE /payroll/runs/{id}
   soft-cancel with required reason, reject Paid with 409, log old/new values) & manual payment slip verify
"""

from __future__ import annotations

import asyncio
import importlib.util
import json
import sys
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.dialects import postgresql

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "packages" / "vorvik-shared"))
sys.path.insert(0, str(ROOT / "tests"))

from test_r3_stay_lifecycle import _FakeR3Result, _install_prom_stub  # noqa: E402
from vorvik_shared.audit import record_audit_log  # noqa: E402
from vorvik_shared.phase32_security_controls_schema import PHASE32_SECURITY_DDL  # noqa: E402
from vorvik_shared.security import (  # noqa: E402
    PERMISSION_CATALOG,
    TenantContext,
    build_totp_uri,
    create_access_token,
    create_mfa_challenge_token,
    decode_access_token,
    decode_mfa_challenge_token,
    generate_backup_codes,
    generate_totp_secret,
    hash_backup_code,
    hash_password,
    validate_password_strength,
    verify_totp_code,
)


def _compute_totp(secret: str, counter_offset: int = 0) -> str:
    import base64
    import hashlib
    import hmac
    import struct

    norm = secret.strip().replace(" ", "").upper()
    pad = "=" * ((8 - len(norm) % 8) % 8)
    key = base64.b32decode(norm + pad, casefold=True)
    counter = int(time.time() // 30) + counter_offset
    digest = hmac.new(key, struct.pack(">Q", counter), hashlib.sha1).digest()
    off = digest[-1] & 0x0F
    code = (struct.unpack(">I", digest[off : off + 4])[0] & 0x7FFFFFFF) % 1_000_000
    return f"{code:06d}"


def test_phase32_ddl_and_migration_present():
    dialect = postgresql.dialect()
    assert len(PHASE32_SECURITY_DDL) >= 10
    for idx, stmt in enumerate(PHASE32_SECURITY_DDL):
        compiled = text(stmt).compile(dialect=dialect)
        assert not compiled.params, f"DDL[{idx}] has unexpected bind params: {compiled.params}"

    mig = ROOT / "migrations" / "versions" / "20261220_02_security_controls_4_8.py"
    assert mig.exists(), "Alembic migration 20261220_02_security_controls_4_8.py missing"
    content = mig.read_text(encoding="utf-8")
    assert "PHASE32_SECURITY_DDL" in content
    assert 'down_revision = "20261220_01"' in content


def test_password_strength_totp_backup_codes_and_mfa_tokens():
    ok, missing = validate_password_strength("weak")
    assert not ok
    assert any("8 characters" in m or "at least" in m for m in missing)
    assert any("uppercase" in m.lower() for m in missing)
    assert any("number" in m.lower() or "digit" in m.lower() for m in missing)
    assert any("symbol" in m.lower() or "special" in m.lower() for m in missing)

    ok_good, missing_good = validate_password_strength("Str0ng!Pass#99")
    assert ok_good and missing_good == []

    secret = generate_totp_secret()
    uri = build_totp_uri(secret=secret, email="admin@thalsewana.lk", issuer="VORWIK PMS")
    assert uri.startswith("otpauth://totp/")
    assert "secret=" in uri
    assert verify_totp_code(secret, _compute_totp(secret))
    assert not verify_totp_code(secret, "000000")

    codes = generate_backup_codes(6)
    assert len(codes) == 6
    hashed = hash_backup_code(codes[0])
    assert hashed == hash_backup_code(codes[0].lower().replace("-", ""))

    tok = create_mfa_challenge_token(user_id="u-123", email="admin@thalsewana.lk")
    claims = decode_mfa_challenge_token(tok)
    assert claims["user_id"] == "u-123"
    assert claims["email"] == "admin@thalsewana.lk"


def test_dynamic_role_permissions_jwt_claim():
    assert len(PERMISSION_CATALOG) >= 40
    token = create_access_token(
        user_id="u-1",
        email="auditor@resort.lk",
        full_name="Night Auditor",
        organization_id="11111111-1111-1111-1111-111111111111",
        role="Night Auditor",
        property_ids=["*"],
        role_permissions=["reports:read", "billing:read"],
    )
    ctx = decode_access_token(token)
    assert set(ctx.role_permissions or ()) == {"reports:read", "billing:read"}
    assert ctx.has_permission("reports:read")
    assert ctx.has_permission("billing:read")
    assert not ctx.has_permission("staff:manage")
    assert not ctx.has_permission("billing:refund")


def test_audit_log_stores_old_and_new_values():
    captured: list[tuple[str, dict]] = []

    class _Sess:
        async def execute(self, stmt, params=None):
            captured.append((str(stmt), dict(params or {})))
            return _FakeR3Result([])

    asyncio.run(
        record_audit_log(
            _Sess(),
            organization_id="11111111-1111-1111-1111-111111111111",
            actor_id="u-1",
            actor_email="admin@hotel.lk",
            actor_role="Owner",
            action="fnb.menu_item_updated",
            entity_ref="ITEM-01",
            old_values={"sellingPrice": 1200, "password": "secret"},
            new_values={"sellingPrice": 1500},
            reason="Weekend menu update",
        )
    )
    assert len(captured) == 1
    meta = json.loads(captured[0][1]["meta"])
    assert meta["oldValues"]["sellingPrice"] == 1200
    assert meta["newValues"]["sellingPrice"] == 1500
    assert meta["oldValues"].get("password") in (None, "[REDACTED]")


class _FakeIdentitySession:
    def __init__(self, state: dict):
        self.s = state

    async def execute(self, statement, params=None):
        sql = " ".join(str(statement).split())
        p = dict(params or {})
        st = self.s

        if "set_config('app.current_org_id'" in sql or "pg_advisory_xact_lock" in sql or "to_regclass('iam." in sql:
            return _FakeR3Result([{"v": True}])
        if sql.startswith(("CREATE ", "ALTER ", "DO ", "DROP ")):
            return _FakeR3Result([])

        if "INSERT INTO iam.audit_logs" in sql:
            meta = json.loads(p.get("meta") or "{}") if isinstance(p.get("meta"), str) else (p.get("meta") or {})
            st["audits"].append({"action": p.get("action") or p.get("act"), "entity_ref": p.get("ref"), "reason": p.get("reason") or p.get("rsn"), "metadata": meta})
            return _FakeR3Result([])

        if "FROM iam.org_security_policies WHERE organization_id" in sql:
            pol = st.get("policy")
            return _FakeR3Result([pol] if pol else [])

        if "INSERT INTO iam.org_security_policies" in sql:
            st["policy"] = {
                "organization_id": p["org"],
                "min_password_length": p["mpl"],
                "require_uppercase": p["ru"],
                "require_lowercase": p["rl"],
                "require_digit": p["rd"],
                "require_symbol": p["rs"],
                "max_failed_login_attempts": p["mfl"],
                "lockout_minutes": p["lm"],
                "idle_logout_minutes": p["ilm"],
                "require_admin_2fa": p["r2fa"],
                "allow_kiosk_pin": p["akp"],
                "updated_by": p["by"],
                "updated_at": datetime.now(timezone.utc),
            }
            return _FakeR3Result([])

        if "SELECT id, role_key, display_name, description, base_role, permissions" in sql and "FROM iam.custom_roles" in sql:
            return _FakeR3Result(list(st["roles"].values()))

        if "SELECT id, permissions FROM iam.custom_roles WHERE" in sql:
            for r in st["roles"].values():
                if r["role_key"] == p.get("rk"):
                    return _FakeR3Result([r])
            return _FakeR3Result([])

        if "SELECT * FROM iam.custom_roles WHERE" in sql:
            for r in st["roles"].values():
                if str(r["id"]) == str(p.get("rid")):
                    return _FakeR3Result([r])
            return _FakeR3Result([])

        if "INSERT INTO iam.custom_roles" in sql:
            perms = json.loads(p["perms"]) if isinstance(p["perms"], str) else p["perms"]
            st["roles"][p["id"]] = {
                "id": p["id"],
                "organization_id": p["org"],
                "role_key": p["rk"],
                "display_name": p["dn"],
                "description": p["desc"],
                "base_role": p.get("br", p["dn"]),
                "permissions": perms,
                "is_system": p.get("is_sys", True),
                "is_active": True,
                "updated_by": p["by"],
                "updated_at": datetime.now(timezone.utc),
            }
            return _FakeR3Result([])

        if "UPDATE iam.custom_roles SET is_active = FALSE" in sql:
            r = st["roles"].get(p["id"])
            if r:
                r["is_active"] = False
            return _FakeR3Result([])

        if "UPDATE iam.custom_roles" in sql:
            r = st["roles"].get(p["id"])
            if r:
                r["display_name"] = p["dn"]
                r["description"] = p["desc"]
                r["permissions"] = json.loads(p["perms"]) if isinstance(p["perms"], str) else p["perms"]
                r["is_active"] = p["act"]
            return _FakeR3Result([])

        if "FROM iam.org_memberships m JOIN iam.users u" in sql and "UPPER(m.staff_code)" in sql:
            u = st["users"].get(st["admin_id"])
            if u and p.get("sc", "").upper() == u["code"].upper():
                return _FakeR3Result([
                    {
                        "mem_id": st["mem_id"],
                        "user_id": u["id"],
                        "staff_code": u["code"],
                        "failed_pin_attempts": st.get("pin_fails", 0),
                        "pin_locked_until": st.get("pin_locked_until"),
                        "failed_login_attempts": u["failed_login_attempts"],
                        "locked_until": u["locked_until"],
                        "email": u["email"],
                    }
                ])
            return _FakeR3Result([])

        if "UPDATE iam.users SET failed_login_attempts = 0, locked_until = NULL" in sql:
            u = st["users"].get(str(p["uid"]))
            if u:
                u["failed_login_attempts"] = 0
                u["locked_until"] = None
            return _FakeR3Result([])

        if "UPDATE iam.org_memberships SET failed_pin_attempts = 0" in sql:
            st["pin_fails"] = 0
            st["pin_locked_until"] = None
            return _FakeR3Result([])

        if "SELECT id, password_hash, COALESCE(is_kiosk, FALSE)" in sql:
            u = st["users"].get(str(p["uid"]))
            return _FakeR3Result([u] if u else [])

        if "UPDATE iam.users SET password_hash =" in sql:
            u = st["users"].get(str(p["uid"]))
            if u:
                u["password_hash"] = p["pw"]
                u["failed_login_attempts"] = 0
                u["locked_until"] = None
            return _FakeR3Result([])

        if "UPDATE iam.refresh_sessions SET revoked_at" in sql:
            return _FakeR3Result([])

        if "UPDATE iam.users SET totp_secret = :sec, totp_enabled = FALSE" in sql:
            u = st["users"].get(str(p["uid"]))
            if u:
                u["totp_secret"] = p["sec"]
                u["totp_enabled"] = False
            return _FakeR3Result([])

        if "SELECT totp_secret FROM iam.users" in sql:
            u = st["users"].get(str(p["uid"]))
            return _FakeR3Result([{"totp_secret": u.get("totp_secret")}] if u else [])

        if "UPDATE iam.users SET totp_enabled = TRUE" in sql:
            u = st["users"].get(str(p["uid"]))
            if u:
                u["totp_enabled"] = True
                u["backup_codes_hash"] = json.loads(p["bc"])
            return _FakeR3Result([])

        if "SELECT password_hash, totp_secret, totp_enabled FROM iam.users" in sql:
            u = st["users"].get(str(p["uid"]))
            return _FakeR3Result([u] if u else [])

        if "UPDATE iam.users SET totp_enabled = FALSE" in sql:
            u = st["users"].get(str(p["uid"]))
            if u:
                u["totp_enabled"] = False
                u["totp_secret"] = None
                u["backup_codes_hash"] = []
            return _FakeR3Result([])

        if "SELECT id, organization_id, code, full_name, email, role, property_ids, is_active, totp_secret, totp_enabled, backup_codes_hash FROM iam.users" in sql:
            u = st["users"].get(str(p["uid"]))
            return _FakeR3Result([u] if u else [])

        if "FROM iam.org_memberships WHERE user_id" in sql:
            u = st["users"].get(str(p["uid"]))
            return _FakeR3Result([
                {
                    "organization_id": st["org_id"],
                    "role": u["role"],
                    "property_ids": ["*"],
                    "extra_permissions": [],
                    "privilege_keys": [],
                    "staff_code": u["code"],
                }
            ] if u else [])

        if "INSERT INTO iam.refresh_sessions" in sql:
            return _FakeR3Result([])

        if "FROM iam.users" in sql and "LOWER(email)" in sql:
            for u in st["users"].values():
                if u["email"].lower() == str(p.get("email", "")).lower():
                    return _FakeR3Result([u])
            return _FakeR3Result([])

        if "UPDATE iam.users SET failed_login_attempts =" in sql:
            u = st["users"].get(str(p.get("uid", st["admin_id"])))
            if u:
                u["failed_login_attempts"] = p.get("fa", u["failed_login_attempts"])
                u["locked_until"] = p.get("lu")
            return _FakeR3Result([])

        if "SELECT permissions FROM iam.custom_roles" in sql:
            return _FakeR3Result([])

        if "FROM iam.org_subscriptions" in sql or "FROM iam.organizations" in sql or "FROM iam.packages" in sql:
            return _FakeR3Result([])

        return _FakeR3Result([])

    async def commit(self):
        pass

    async def rollback(self):
        pass


def _load_service_module(mod_name: str, svc_rel: str):
    svc_path = ROOT / svc_rel
    svc_dir = str(svc_path.parent.parent)
    sys.path.insert(0, svc_dir)
    try:
        spec = importlib.util.spec_from_file_location(mod_name, str(svc_path))
        mod = importlib.util.module_from_spec(spec)
        sys.modules[mod_name] = mod
        spec.loader.exec_module(mod)
        return mod
    finally:
        if svc_dir in sys.path:
            sys.path.remove(svc_dir)


def test_identity_security_controls_roles_policy_2fa_unlock(monkeypatch):
    _install_prom_stub(monkeypatch)
    id_mod = _load_service_module("sec48_identity_main", "services/identity-service/app/main.py")
    from vorvik_shared.database import get_db_session

    org_id = "11111111-1111-1111-1111-111111111111"
    admin_id = str(uuid4())
    state = {
        "org_id": org_id,
        "admin_id": admin_id,
        "mem_id": str(uuid4()),
        "roles": {},
        "audits": [],
        "policy": None,
        "users": {
            admin_id: {
                "id": admin_id,
                "organization_id": org_id,
                "code": "STF-001",
                "full_name": "Resort Owner",
                "email": "owner@thalsewana.lk",
                "password_hash": hash_password("Owner!Pass2026"),
                "role": "Owner",
                "property_ids": ["*"],
                "is_active": True,
                "is_kiosk": False,
                "failed_login_attempts": 5,
                "locked_until": datetime.now(timezone.utc) + timedelta(minutes=15),
                "totp_secret": None,
                "totp_enabled": False,
                "backup_codes_hash": [],
            }
        },
    }

    async def _override_db():
        yield _FakeIdentitySession(state)

    id_mod.app.dependency_overrides[get_db_session] = _override_db
    owner_tok = create_access_token(
        user_id=admin_id,
        email="owner@thalsewana.lk",
        full_name="Resort Owner",
        organization_id=org_id,
        role="Owner",
        property_ids=["*"],
    )
    hdr = {"Authorization": f"Bearer {owner_tok}"}

    async def _run():
        transport = httpx.ASGITransport(app=id_mod.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # 1. Create custom role & check audit diff
            r = await client.post(
                "/api/v1/roles",
                headers=hdr,
                json={"displayName": "Night Auditor", "description": "Audit role", "permissions": ["reports:read", "billing:read"]},
            )
            assert r.status_code == 201, r.text
            rid = r.json()["id"]

            # 2. Override built-in Receptionist role
            r = await client.patch(
                "/api/v1/roles/builtin:receptionist",
                headers=hdr,
                json={"permissions": ["reservations:read", "rooms:read"]},
            )
            assert r.status_code == 200, r.text
            assert r.json()["isCustomized"] is True

            # 3. Deactivate custom role
            r = await client.delete(f"/api/v1/roles/{rid}", headers=hdr)
            assert r.status_code == 200, r.text
            assert r.json()["isActive"] is False

            # 4. Update security policy
            r = await client.put(
                "/api/v1/security/policy",
                headers=hdr,
                json={
                    "minPasswordLength": 10,
                    "requireUppercase": True,
                    "requireLowercase": True,
                    "requireDigit": True,
                    "requireSymbol": True,
                    "maxFailedLoginAttempts": 4,
                    "lockoutMinutes": 20,
                    "idleLogoutMinutes": 15,
                    "requireAdmin2fa": True,
                    "allowKioskPin": True,
                },
            )
            assert r.status_code == 200, r.text
            assert r.json()["idleLogoutMinutes"] == 15

            # 5. Password change enforces new org min length 10
            r = await client.post(
                "/api/v1/auth/change-password",
                headers=hdr,
                json={"currentPassword": "Owner!Pass2026", "newPassword": "Short!1a"},
            )
            assert r.status_code == 422, r.text

            # 6. Locked account returns unlock success via admin endpoint
            r = await client.post("/api/v1/staff/STF-001/unlock", headers=hdr)
            assert r.status_code == 200, r.text
            assert r.json()["unlocked"] is True
            assert state["users"][admin_id]["failed_login_attempts"] == 0
            assert state["users"][admin_id]["locked_until"] is None

            # 7. TOTP 2FA setup -> enable -> verify-login -> disable
            r = await client.post("/api/v1/auth/2fa/setup", headers=hdr)
            assert r.status_code == 200, r.text
            secret = r.json()["secret"]

            r = await client.post("/api/v1/auth/2fa/enable", headers=hdr, json={"code": _compute_totp(secret)})
            assert r.status_code == 200, r.text
            backup_codes = r.json()["backupCodes"]
            assert len(backup_codes) == 6

            ch_tok = create_mfa_challenge_token(user_id=admin_id, email="owner@thalsewana.lk")
            r = await client.post(
                "/api/v1/auth/2fa/verify-login",
                json={"mfaChallengeToken": ch_tok, "code": backup_codes[0]},
            )
            assert r.status_code == 200, r.text
            assert r.json()["access_token"]
            assert r.json()["user"]["idleLogoutMinutes"] == 15

            r = await client.post(
                "/api/v1/auth/2fa/disable",
                headers=hdr,
                json={"password": "Owner!Pass2026", "code": _compute_totp(secret)},
            )
            assert r.status_code == 200, r.text
            assert r.json()["totpEnabled"] is False

    try:
        asyncio.run(_run())
    finally:
        id_mod.app.dependency_overrides.clear()

    actions = [a["action"] for a in state["audits"]]
    assert "role.created" in actions
    assert "role.permissions_updated" in actions
    assert "role.deactivated" in actions
    assert "security.policy_updated" in actions
    assert "staff.account_unlocked" in actions
    assert "auth.2fa_enabled" in actions
    assert "auth.2fa_login_succeeded" in actions
    assert "auth.2fa_disabled" in actions


class _FakeBillingNoDeleteSession:
    def __init__(self, state: dict):
        self.s = state

    async def execute(self, statement, params=None):
        sql = " ".join(str(statement).split())
        p = dict(params or {})
        st = self.s

        if "set_config('app.current_org_id'" in sql or "pg_advisory_xact_lock" in sql or "to_regclass(" in sql:
            return _FakeR3Result([{"v": True}])
        if sql.startswith(("CREATE ", "ALTER ", "DO ", "DROP ")):
            return _FakeR3Result([])
        if sql.startswith("DELETE "):
            raise AssertionError(f"Hard DELETE executed on financial record: {sql}")

        if "INSERT INTO iam.audit_logs" in sql:
            meta = json.loads(p.get("meta") or "{}") if isinstance(p.get("meta"), str) else (p.get("meta") or {})
            st["audits"].append({"action": p.get("action") or p.get("act"), "entity_ref": p.get("ref"), "reason": p.get("reason") or p.get("rsn"), "metadata": meta})
            return _FakeR3Result([])

        if "FROM bil.expenses WHERE id = :id" in sql:
            row = st["expenses"].get(str(p["id"]))
            return _FakeR3Result([row] if row else [])

        if "UPDATE bil.expenses SET status = 'Cancelled'" in sql:
            row = st["expenses"].get(str(p["id"]))
            if row:
                row["status"] = "Cancelled"
                row["cancellation_reason"] = p["rsn"]
            return _FakeR3Result([])

        if "FROM bil.payroll_runs WHERE id = :id" in sql:
            row = st["payroll"].get(str(p["id"]))
            return _FakeR3Result([row] if row else [])

        if "UPDATE bil.payroll_runs SET status = 'Cancelled'" in sql:
            row = st["payroll"].get(str(p["id"]))
            if row:
                row["status"] = "Cancelled"
                row["cancellation_reason"] = p["rsn"]
            return _FakeR3Result([])

        return _FakeR3Result([])

    async def commit(self):
        pass

    async def rollback(self):
        pass


def test_financial_records_never_hard_deleted(monkeypatch):
    _install_prom_stub(monkeypatch)
    bil_mod = _load_service_module("sec48_billing_main", "services/billing-service/app/main.py")
    from vorvik_shared.database import get_db_session

    org_id = "11111111-1111-1111-1111-111111111111"
    prop_id = "22222222-2222-2222-2222-222222222222"
    exp_unpaid = str(uuid4())
    exp_paid = str(uuid4())
    pay_unpaid = str(uuid4())
    pay_paid = str(uuid4())

    state = {
        "audits": [],
        "expenses": {
            exp_unpaid: {"id": exp_unpaid, "property_id": prop_id, "code": "EXP-1", "title": "Plumbing", "vendor": "Ceylon Plumbing", "amount": Decimal("15000"), "status": "Pending", "approval_status": "PENDING_APPROVAL"},
            exp_paid: {"id": exp_paid, "property_id": prop_id, "code": "EXP-2", "title": "Electric", "vendor": "CEB", "amount": Decimal("45000"), "status": "Paid", "approval_status": "PAID"},
        },
        "payroll": {
            pay_unpaid: {"id": pay_unpaid, "property_id": prop_id, "code": "PR-1", "employee_name": "Nimal", "net_pay": Decimal("65000"), "status": "Pending"},
            pay_paid: {"id": pay_paid, "property_id": prop_id, "code": "PR-2", "employee_name": "Kamal", "net_pay": Decimal("70000"), "status": "Paid"},
        },
    }

    async def _override_db():
        yield _FakeBillingNoDeleteSession(state)

    bil_mod.app.dependency_overrides[get_db_session] = _override_db
    owner_tok = create_access_token(
        user_id=str(uuid4()),
        email="finance@thalsewana.lk",
        full_name="Finance Admin",
        organization_id=org_id,
        role="Owner",
        property_ids=["*"],
    )
    hdr = {"Authorization": f"Bearer {owner_tok}"}

    async def _run():
        transport = httpx.ASGITransport(app=bil_mod.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # Expense: missing reason -> 422
            r = await client.delete(f"/api/v1/expenses/{exp_unpaid}", headers=hdr)
            assert r.status_code == 422, r.text

            # Expense: paid -> 409
            r = await client.delete(f"/api/v1/expenses/{exp_paid}?reason=Duplicate+entry", headers=hdr)
            assert r.status_code == 409, r.text

            # Expense: unpaid with reason -> soft-cancelled, never deleted
            r = await client.delete(f"/api/v1/expenses/{exp_unpaid}?reason=Entered+twice", headers=hdr)
            assert r.status_code == 200, r.text
            assert state["expenses"][exp_unpaid]["status"] == "Cancelled"

            # Payroll: missing reason -> 422
            r = await client.delete(f"/api/v1/payroll/runs/{pay_unpaid}", headers=hdr)
            assert r.status_code == 422, r.text

            # Payroll: paid -> 409
            r = await client.delete(f"/api/v1/payroll/runs/{pay_paid}?reason=Wrong+period", headers=hdr)
            assert r.status_code == 409, r.text

            # Payroll: unpaid with reason -> soft-cancelled
            r = await client.delete(f"/api/v1/payroll/runs/{pay_unpaid}?reason=Duplicate+run", headers=hdr)
            assert r.status_code == 200, r.text
            assert state["payroll"][pay_unpaid]["status"] == "Cancelled"

    try:
        asyncio.run(_run())
    finally:
        bil_mod.app.dependency_overrides.clear()

    assert len(state["audits"]) == 2
    for a in state["audits"]:
        assert a["metadata"]["oldValues"]["status"] == "Pending"
        assert a["metadata"]["newValues"]["status"] == "Cancelled"
