# VORWIK Services (`vorvik-services`)

[![CI/CD](https://github.com/Vorwik/vorvik-services/actions/workflows/ci.yml/badge.svg)](https://github.com/Vorwik/vorvik-services/actions/workflows/ci.yml)

Enterprise event-driven microservices backend for **VORWIK PMS** — **7 independent FastAPI services**, **Nginx API Gateway**, **Celery Worker + Beat**, **PostgreSQL 16 (schema-per-service)**, **Redis 7**, **Redpanda (Kafka-compatible event streaming)**, **SeaweedFS / AWS S3**, **Alembic migrations**, and **OpenTelemetry + Prometheus observability**.

---

## System Architecture

```mermaid
flowchart LR
    Client["Next.js / Expo Mobile"] --> GW["Nginx API Gateway (:8080)<br/>X-Correlation-ID + Rate Limiting"]
    GW --> ID["identity-service (:8001)<br/>JWT + Argon2id + RBAC"]
    GW --> PROP["property-service (:8002)<br/>Hotels & Rooms"]
    GW --> RES["reservation-service (:8003)<br/>GIST Zero Double-Booking"]
    GW --> GST["guest-service (:8004)<br/>Guest CRM"]
    GW --> BIL["billing-service (:8005)<br/>Folios & S3 PDF Invoices"]
    GW --> OPS["operations-service (:8006)<br/>Front Desk & Housekeeping"]
    GW --> ANA["analytics-service (:8007)<br/>Portfolio KPIs"]

    RES -->|Atomic TX + Outbox| PG[("PostgreSQL 16<br/>6 Domain Schemas")]
    Celery["celery-worker (-B)"] -->|FOR UPDATE SKIP LOCKED| PG
    Celery -->|aiokafka| Kafka[["Redpanda / Kafka<br/>vorvik.events"]]
    Kafka --> BIL
    Kafka --> OPS
    Kafka --> ANA
    ID <--> Redis[("Redis 7<br/>Cache + Rate Limit + Broker")]
    PROP <--> Redis
    ANA <--> Redis
    BIL <--> S3[("SeaweedFS / AWS S3<br/>vorvik-private PDF Archive")]
```

---

## Measured Production-Style Benchmarks (Verified Locally)

| Verification Gate | Measured Result | Target / SLA |
| :--- | :--- | :--- |
| **Automated Test Suite** | **18/18 passed** (12 unit invariants + 6 live E2E integration) | 100% pass |
| **Locust Load Test (25 Staff Users)** | **38.3 req/s · p50 = `11 ms` · p95 = `29 ms` · p99 = `47 ms`** | `p95 <= 500 ms` |
| **Redis Cache Speedup** | `/rooms` p95 `20 ms`, `/analytics` p95 `21 ms` vs `/folios` `49 ms` | `X-Cache: HIT` |
| **Zero Double-Booking Concurrency** | Concurrent overlapping race → `[201, 409]` (`btree_gist` `[)`) | Zero oversell |
| **Kafka Outbox Pipeline** | Auto-creates folio + Front Desk arrival + invalidates cache (< 3s) | Effectively-once |
| **Private S3 PDF Invoices** | Branded `fpdf2` PDF uploaded via `boto3` + streamed with SHA-256 | Private bucket |
| **PostgreSQL DR Drill (`pg_dump`/`pg_restore`)** | **`1.44s` RTO** · 100% row-count parity across all 6 schemas | Verified DR |

Full QA sign-off: [`docs/qa/03-release-readiness-report.md`](./docs/qa/03-release-readiness-report.md).

---

## Services & Bounded Contexts

| Service | Port | Schema | Key Capabilities |
| :--- | :---: | :---: | :--- |
| `gateway` (Nginx) | `:8080` | — | Path routing, CORS, `X-Correlation-ID` preservation, burst protection |
| `identity-service` | `:8001` | `iam` | First-party JWT (15m) + rotating HttpOnly refresh cookies (7d), Argon2id, RBAC, Redis `10/min` login rate limit |
| `property-service` | `:8002` | `prop` | Multi-property catalog, rooms, Redis caching (`X-Cache`) + write invalidation |
| `reservation-service` | `:8003` | `res` | Idempotency keys, `btree_gist` zero-double-booking lock, Transactional Outbox |
| `guest-service` | `:8004` | `gst` | Guest CRM profiles, stay history, preferences |
| `billing-service` | `:8005` | `bil` | Append-only folios, Kafka auto-folio consumer, `fpdf2` + `boto3` private S3 PDF invoices |
| `operations-service` | `:8006` | `ops` | Front Desk arrivals/departures, Kafka consumer, housekeeping tasks |
| `analytics-service` | `:8007` | read | Live KPIs, Redis cache + Kafka event-driven invalidation |
| `celery-worker` | — | — | Transactional Outbox → Redpanda relay (`aiokafka`) & booking-hold expiry |

---

## Run Locally (13 Containers)
```bash
docker compose build identity-service
docker compose up -d
docker compose exec -w /app reservation-service alembic upgrade head
```
- **API Gateway:** `http://localhost:8080/api/v1`
- **Local Dev Seeding:** For local-only development, set a strong password in your untracked `.env` (`VORVIK_DEMO_PASSWORD`) or create a fresh tenant via `POST /api/v1/auth/signup-hotel`. Static demo accounts are disabled in production.

## Run Tests & Load Benchmark
```bash
# Unit invariants (offline-safe)
pytest tests/test_core_invariants.py -v

# Live E2E integration suite (against running Docker stack)
pytest tests/test_integration_live.py -v

# 25-user Locust load benchmark
locust -f tests/load/locustfile.py --host http://localhost:8080 --headless -u 25 -r 5 -t 30s
```

## Related Repositories
- **[Vorwik/vorvik-web](https://github.com/Vorwik/vorvik-web)** — Next.js 15 frontend
- **[Vorwik/vorvik-mobile](https://github.com/Vorwik/vorvik-mobile)** — Cross-platform Android & iOS mobile app (Expo SDK 54)
- **[Vorwik/vorvik-infra](https://github.com/Vorwik/vorvik-infra)** — AWS Terraform, Helm, Argo CD & Observability
