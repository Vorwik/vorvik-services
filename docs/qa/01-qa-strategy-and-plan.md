# 01 — VORWIK QA Strategy & Plan

- **Architecture:** Next.js 15 Frontend + Nginx API Gateway + 7 FastAPI Microservices (`identity`, `property`, `reservation`, `guest`, `billing`, `operations`, `analytics`) + PostgreSQL 16 (source of truth) + Redis 7 + Redpanda (Kafka) + Celery + MinIO (S3).
- **Mandatory Automated Regression Pillars:**
  1. **Tenant Isolation & RBAC:** Cross-tenant access attempts (`Hotel A` vs `Hotel B`), header spoofing, PostgreSQL RLS, server-side permission checks.
  2. **Reservation & Inventory Integrity:** Half-open `[check_in, check_out)` date intervals, PostgreSQL `btree_gist` non-overlapping room assignments, `SELECT ... FOR UPDATE`, `Idempotency-Key` deduplication.
  3. **Financial Integrity:** Fixed-precision `NUMERIC(12,2)` calculations, append-only `bil.folio_items`, refund limits & permissions, HMAC-verified deduplicated payment webhooks.
- **Test Stack:** `pytest`, `httpx`, `Testcontainers`, `Playwright`, `Locust` (`p95 <= 500 ms`), `Ruff`, `mypy`, `Bandit`, `Semgrep`, `Trivy`.
