"""
VORWIK PMS Performance Load Test (SRS §4.1 target: API read p95 <= 500 ms).

Run headless (25 concurrent hotel staff users for 30s):
  locust -f tests/load/locustfile.py --host http://gateway:8000 --headless -u 25 -r 5 -t 30s
"""

from __future__ import annotations

import httpx
from locust import HttpUser, between, events, task

SHARED_AUTH_HEADERS: dict[str, str] = {}


@events.test_start.add_listener
def authenticate_once(environment, **_kwargs):
    """Acquire a valid JWT once at load-test start so virtual users exercise read/write APIs cleanly."""
    host = (environment.host or "http://gateway:8000").rstrip("/")
    resp = httpx.post(
        f"{host}/api/v1/auth/login",
        json={"email": "elena.r@alderhouse.ch", "password": os.environ.get("VORWIK_DEMO_PASSWORD", "")},
        timeout=10.0,
    )
    if resp.status_code == 200:
        token = resp.json().get("access_token")
        if token:
            SHARED_AUTH_HEADERS["Authorization"] = f"Bearer {token}"


class HotelStaffUser(HttpUser):
    wait_time = between(0.25, 0.9)

    def on_start(self):
        if not SHARED_AUTH_HEADERS:
            authenticate_once(self.environment)

    @task(3)
    def view_reservations(self):
        self.client.get("/api/v1/reservations", headers=SHARED_AUTH_HEADERS)

    @task(3)
    def view_rooms(self):
        self.client.get("/api/v1/rooms", headers=SHARED_AUTH_HEADERS)

    @task(2)
    def view_front_desk(self):
        self.client.get("/api/v1/front-desk", headers=SHARED_AUTH_HEADERS)

    @task(2)
    def view_analytics(self):
        self.client.get("/api/v1/analytics/summary?range=30d", headers=SHARED_AUTH_HEADERS)

    @task(2)
    def view_folios(self):
        self.client.get("/api/v1/folios", headers=SHARED_AUTH_HEADERS)

    @task(1)
    def view_guests(self):
        self.client.get("/api/v1/guests", headers=SHARED_AUTH_HEADERS)

    @task(1)
    def view_housekeeping(self):
        self.client.get("/api/v1/housekeeping", headers=SHARED_AUTH_HEADERS)

    @task(1)
    def view_properties(self):
        self.client.get("/api/v1/properties", headers=SHARED_AUTH_HEADERS)

    @task(1)
    def view_staff(self):
        self.client.get("/api/v1/staff", headers=SHARED_AUTH_HEADERS)

    @task(1)
    def gateway_health(self):
        self.client.get("/health")
