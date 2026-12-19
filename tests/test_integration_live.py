"""
VORWIK PMS Live Integration Test Suite (Phase 8).
Executes end-to-end against the running 14-container Docker Compose stack.

Run inside Docker network:
  pytest tests/test_integration_live.py -v
"""

from __future__ import annotations

import asyncio
import os
import random
import time

import httpx
import pytest

GATEWAY_URL = os.getenv("VORVIK_GATEWAY_URL", "http://gateway:8000/api/v1").rstrip("/")
SERVICE_METRICS_URLS = [
    ("identity-service", "http://identity-service:8001/metrics"),
    ("property-service", "http://property-service:8002/metrics"),
    ("reservation-service", "http://reservation-service:8003/metrics"),
    ("guest-service", "http://guest-service:8004/metrics"),
    ("billing-service", "http://billing-service:8005/metrics"),
    ("operations-service", "http://operations-service:8006/metrics"),
    ("analytics-service", "http://analytics-service:8007/metrics"),
]


def _login(email: str, password: str | None = None) -> tuple[str, httpx.Response]:
    resolved_pw = password or os.environ["VORWIK_DEMO_PASSWORD"]
    with httpx.Client(timeout=10.0) as client:
        resp = client.post(
            f"{GATEWAY_URL}/auth/login",
            json={"email": email, "password": resolved_pw},
        )
        assert resp.status_code == 200, f"Login failed for {email}: {resp.status_code} {resp.text}"
        return resp.json()["access_token"], resp


@pytest.fixture(scope="module")
def manager_headers() -> dict[str, str]:
    if not os.getenv("VORWIK_DEMO_PASSWORD"):
        pytest.skip(
            "Live integration prerequisites unavailable: start the Docker Compose stack (docker compose up -d) and set VORWIK_DEMO_PASSWORD"
        )
    token, _ = _login("elena.r@alderhouse.ch")
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture(scope="module")
def receptionist_headers() -> dict[str, str]:
    if not os.getenv("VORWIK_DEMO_PASSWORD"):
        pytest.skip(
            "Live integration prerequisites unavailable: start the Docker Compose stack (docker compose up -d) and set VORWIK_DEMO_PASSWORD"
        )
    token, _ = _login("sofia.l@alderhouse.ch")
    return {"Authorization": f"Bearer {token}"}


def test_live_auth_rbac_and_unauthenticated_blocked(receptionist_headers: dict[str, str]):
    with httpx.Client(timeout=10.0) as client:
        # Missing token -> 401
        unauth = client.get(f"{GATEWAY_URL}/reservations")
        assert unauth.status_code == 401

        # Receptionist lacks billing:refund -> 403 Forbidden
        forbidden = client.post(
            f"{GATEWAY_URL}/folios/FOL-4011/refunds",
            headers=receptionist_headers,
            json={"amount": "10.00", "reason": "RBAC integration check"},
        )
        assert forbidden.status_code == 403


def test_live_redis_cache_hit_on_analytics_and_rooms(manager_headers: dict[str, str]):
    with httpx.Client(timeout=10.0) as client:
        # First call warms cache (or hits if already warm); second call MUST be HIT
        r1 = client.get(f"{GATEWAY_URL}/analytics/summary?range=90d", headers=manager_headers)
        r2 = client.get(f"{GATEWAY_URL}/analytics/summary?range=90d", headers=manager_headers)
        assert r1.status_code == 200 and r2.status_code == 200
        assert r2.headers.get("x-cache") == "HIT"

        rm1 = client.get(f"{GATEWAY_URL}/rooms", headers=manager_headers)
        rm2 = client.get(f"{GATEWAY_URL}/rooms", headers=manager_headers)
        assert rm1.status_code == 200 and rm2.status_code == 200
        assert rm2.headers.get("x-cache") == "HIT"


def test_live_kafka_outbox_pipeline_creates_folio_arrival_and_invalidates_cache(
    manager_headers: dict[str, str],
):
    room_num = f"RM {random.randint(600, 699)}"
    with httpx.Client(timeout=15.0) as client:
        # Warm analytics cache
        client.get(f"{GATEWAY_URL}/analytics/summary?range=30d", headers=manager_headers)
        warm = client.get(f"{GATEWAY_URL}/analytics/summary?range=30d", headers=manager_headers)
        assert warm.headers.get("x-cache") == "HIT"

        # Create reservation -> Outbox -> Celery -> Redpanda -> Consumers
        created = client.post(
            f"{GATEWAY_URL}/reservations",
            headers=manager_headers,
            json={
                "guestName": "Integration Kafka Guest",
                "email": "kafka.qa@vorvik.ch",
                "roomNumber": room_num,
                "roomType": "Deluxe King",
                "nights": 2,
                "channel": "Direct",
                "checkInDate": "2027-01-10",
            },
        )
        assert created.status_code == 201, created.text
        code = created.json()["id"]

        # Poll up to 8s for asynchronous Redpanda consumer delivery
        matched_folio = None
        matched_fd = None
        for _ in range(8):
            time.sleep(1.0)
            folios = client.get(f"{GATEWAY_URL}/folios", headers=manager_headers).json()
            fd = client.get(f"{GATEWAY_URL}/front-desk", headers=manager_headers).json()
            matched_folio = next((f for f in folios if f["reservationId"] == code), None)
            matched_fd = next((i for i in fd if i["id"] == code), None)
            if matched_folio and matched_fd:
                break

        assert matched_folio is not None, f"billing-service did not auto-create folio for {code}"
        assert matched_fd is not None, f"operations-service did not auto-enqueue arrival for {code}"

        # Analytics Redis cache must have been invalidated by analytics-service Kafka consumer
        after = client.get(f"{GATEWAY_URL}/analytics/summary?range=30d", headers=manager_headers)
        assert after.headers.get("x-cache") == "MISS"


def test_live_concurrent_double_booking_lock_and_back_to_back_range(
    manager_headers: dict[str, str],
):
    room_num = f"RM {random.randint(700, 799)}"

    async def _run_race():
        async with httpx.AsyncClient(timeout=15.0) as client:
            b1 = {
                "guestName": "Concurrent Guest One",
                "email": "one@vorvik.ch",
                "roomNumber": room_num,
                "roomType": "Junior Suite",
                "nights": 2,
                "channel": "Direct",
                "checkInDate": "2027-02-10",
            }
            b2 = {
                "guestName": "Concurrent Guest Two",
                "email": "two@vorvik.ch",
                "roomNumber": room_num,
                "roomType": "Junior Suite",
                "nights": 2,
                "channel": "Direct",
                "checkInDate": "2027-02-11",
            }
            r1, r2 = await asyncio.gather(
                client.post(f"{GATEWAY_URL}/reservations", json=b1, headers=manager_headers),
                client.post(f"{GATEWAY_URL}/reservations", json=b2, headers=manager_headers),
            )
            assert sorted([r1.status_code, r2.status_code]) == [201, 409]

            # Back-to-back check-in on the exact check-out date [) must succeed
            next_ci = "2027-02-12" if r1.status_code == 201 else "2027-02-13"
            b3 = {
                "guestName": "BackToBack Guest",
                "email": "b2b@vorvik.ch",
                "roomNumber": room_num,
                "roomType": "Junior Suite",
                "nights": 2,
                "channel": "Direct",
                "checkInDate": next_ci,
            }
            r3 = await client.post(f"{GATEWAY_URL}/reservations", json=b3, headers=manager_headers)
            assert r3.status_code == 201, r3.text

    asyncio.run(_run_race())


def test_live_s3_pdf_invoice_generation_and_download(manager_headers: dict[str, str]):
    with httpx.Client(timeout=15.0) as client:
        gen = client.post(f"{GATEWAY_URL}/folios/FOL-4012/invoice", headers=manager_headers)
        assert gen.status_code == 200, gen.text
        meta = gen.json()
        assert meta["s3_key"].endswith("FOL-4012.pdf")
        assert meta["size_bytes"] > 1000

        dl = client.get(f"{GATEWAY_URL}/folios/FOL-4012/invoice/download", headers=manager_headers)
        assert dl.status_code == 200
        assert dl.headers.get("content-type") == "application/pdf"
        assert dl.headers.get("x-storage-backend") == "s3"
        assert dl.content.startswith(b"%PDF-")


def test_live_correlation_id_and_all_7_prometheus_metrics(manager_headers: dict[str, str]):
    with httpx.Client(timeout=10.0) as client:
        resp = client.get(
            f"{GATEWAY_URL}/properties",
            headers={**manager_headers, "X-Correlation-ID": "qa-phase8-trace-001"},
        )
        assert resp.status_code == 200
        assert resp.headers.get("x-correlation-id") == "qa-phase8-trace-001"

        for svc_name, url in SERVICE_METRICS_URLS:
            m = client.get(url)
            assert m.status_code == 200, f"{svc_name} /metrics failed: {m.status_code}"
            assert "vorvik_http_requests_total" in m.text
