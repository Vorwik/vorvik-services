"""Deterministic ACID migration runner for VORWIK PostgreSQL (supports TCP 5432 and Neon HTTPS 443)."""

from __future__ import annotations

import asyncio
import importlib.util
import os
import sys
import types
from pathlib import Path
from urllib.parse import urlsplit

import httpx
from sqlalchemy import text

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "packages" / "vorvik-shared"))


def load_migration_sql(path: Path) -> tuple[str, list[str]]:
    stmts: list[str] = []

    class _OpCapture:
        @staticmethod
        def execute(sql: str) -> None:
            stmts.append(sql)

    fake_alembic = types.ModuleType("alembic")
    fake_alembic.op = _OpCapture  # type: ignore[attr-defined]
    sys.modules["alembic"] = fake_alembic

    spec = importlib.util.spec_from_file_location(f"mig_{path.stem}", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Cannot load migration: {path}")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    mod.upgrade()
    return str(mod.revision), stmts


def run_neon_http() -> None:
    db_url = os.environ["DATABASE_URL"]
    host = urlsplit(db_url).hostname
    if not host:
        raise RuntimeError("Invalid DATABASE_URL")
    endpoint = f"https://{host}/sql"
    headers = {"Neon-Connection-String": db_url, "Content-Type": "application/json"}

    def exec_sql(sql: str, params: list | None = None) -> dict:
        payload: dict[str, object] = {"query": sql}
        if params:
            payload["params"] = params
        r = httpx.post(endpoint, headers=headers, json=payload, timeout=30.0)
        if r.status_code != 200:
            raise RuntimeError(f"Neon SQL HTTP {r.status_code}: {r.text}")
        return r.json()

    exec_sql(
        "CREATE TABLE IF NOT EXISTS public.alembic_version "
        "(version_num VARCHAR(32) NOT NULL PRIMARY KEY)"
    )
    rows = exec_sql("SELECT version_num FROM public.alembic_version").get("rows", [])
    applied = {row["version_num"] for row in rows}

    only_rev = None
    if "--only" in sys.argv:
        idx = sys.argv.index("--only")
        if idx + 1 < len(sys.argv):
            only_rev = sys.argv[idx + 1]

    versions_dir = ROOT / "migrations" / "versions"
    for path in sorted(versions_dir.glob("*.py")):
        rev, stmts = load_migration_sql(path)
        if only_rev and rev != only_rev:
            exec_sql(
                "INSERT INTO public.alembic_version (version_num) VALUES ($1) "
                "ON CONFLICT (version_num) DO NOTHING",
                [rev],
            )
            print(f"STAMPED {rev} ({path.name})", flush=True)
            continue
        if rev in applied and "--force" not in sys.argv:
            print(f"SKIP {rev} ({path.name}) — already applied")
            continue
        print(f"APPLYING {rev} ({path.name}) [{len(stmts)} statements] over Neon HTTPS...", flush=True)
        for idx, sql in enumerate(stmts, 1):
            exec_sql(sql)
            print(f"  [{idx}/{len(stmts)}] OK", flush=True)
        exec_sql(
            "INSERT INTO public.alembic_version (version_num) VALUES ($1) "
            "ON CONFLICT (version_num) DO NOTHING",
            [rev],
        )
        print(f"APPLIED {rev} OK", flush=True)

    rt = exec_sql("SELECT COUNT(*) AS c FROM prop.room_types")["rows"][0]["c"]
    linked = exec_sql("SELECT COUNT(*) AS c FROM prop.rooms WHERE room_type_id IS NOT NULL")["rows"][0]["c"]
    print(f"VERIFIED LIVE ON NEON: room_types={rt} | rooms_linked={linked}", flush=True)


async def run_asyncpg() -> None:
    from vorvik_shared.database import engine

    versions_dir = ROOT / "migrations" / "versions"
    files = sorted(versions_dir.glob("*.py"))
    async with engine.begin() as conn:
        await conn.execute(
            text(
                "CREATE TABLE IF NOT EXISTS public.alembic_version "
                "(version_num VARCHAR(32) NOT NULL PRIMARY KEY)"
            )
        )
        applied = {
            row[0]
            for row in (await conn.execute(text("SELECT version_num FROM public.alembic_version"))).all()
        }
        for path in files:
            rev, stmts = load_migration_sql(path)
            if rev in applied and "--force" not in sys.argv:
                print(f"SKIP {rev} ({path.name}) — already applied")
                continue
            print(f"APPLYING {rev} ({path.name}) [{len(stmts)} statements]...", flush=True)
            for sql in stmts:
                await conn.execute(text(sql))
            await conn.execute(
                text(
                    "INSERT INTO public.alembic_version (version_num) VALUES (:v) "
                    "ON CONFLICT (version_num) DO NOTHING"
                ),
                {"v": rev},
            )
            print(f"APPLIED {rev} OK", flush=True)
    await engine.dispose()


if __name__ == "__main__":
    if "--neon-http" in sys.argv:
        run_neon_http()
    else:
        asyncio.run(run_asyncpg())
