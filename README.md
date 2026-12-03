# VORWIK Services (`vorvik-services`)

Enterprise microservices backend for **VORWIK PMS** — 7 independent FastAPI services, Nginx API Gateway, Celery workers, PostgreSQL 16 (schema-per-service), Redis 7, Redpanda (Kafka-compatible event bus), SeaweedFS (S3-compatible private storage), Pytest invariants, and Locust load tests.

## Related Repositories
- **`vorvik-web`** — Next.js 15 frontend (Vercel / Docker).
- **`vorvik-services`** (this repo) — Backend microservices, API gateway, data layer, and QA suite.
- **`vorvik-infra`** — Terraform AWS EKS/RDS/ElastiCache/S3 blueprint, Helm chart, Argo CD GitOps, and Observability stack.

## Services & Ports
| Service | Port | Schema | Responsibility |
| :--- | :---: | :---: | :--- |
| `gateway` (Nginx) | `:8080` | — | Edge API Gateway (`/api/v1/*`) |
| `identity-service` | `:8001` | `iam` | First-party JWT, rotating HttpOnly refresh cookies, Argon2id, RBAC |
| `property-service` | `:8002` | `prop` | Hotels, room types, rooms |
| `reservation-service` | `:8003` | `res` | Bookings, holds, transactional outbox |
| `guest-service` | `:8004` | `guest` | Guest CRM profiles |
| `billing-service` | `:8005` | `bill` | Folios, charges, payments |
| `operations-service` | `:8006` | `ops` | Front desk, housekeeping, staff |
| `analytics-service` | `:8007` | read | Occupancy, ADR, RevPAR, revenue |
| `celery-worker` | — | — | Hold expiry & outbox event relay |

## Run Locally (13 Containers)
```bash
docker compose build identity-service
docker compose up -d
```
API Gateway will be live at `http://localhost:8080/api/v1`.

## Run Tests & Load Tests
```bash
pip install -e packages/vorvik-shared pytest locust
pytest tests/ -v
locust -f tests/load/locustfile.py --host http://localhost:8080
```
