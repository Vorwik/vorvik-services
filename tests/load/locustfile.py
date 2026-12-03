"""
VORWIK PMS Performance Load Test (SRS §4.1 target: API read p95 <= 500 ms).
Run: locust -f tests/load/locustfile.py --host http://localhost:8000
"""

from locust import HttpUser, between, task


class HotelStaffUser(HttpUser):
    wait_time = between(0.5, 2.0)

    def on_start(self):
        resp = self.client.post(
            "/api/v1/auth/login",
            json={"email": "elena.r@alderhouse.ch", "password": "Vorvik2026!"},
        )
        if resp.status_code == 200:
            token = resp.json().get("access_token")
            self.headers = {"Authorization": f"Bearer {token}"}
        else:
            self.headers = {}

    @task(3)
    def view_reservations(self):
        self.client.get("/api/v1/reservations", headers=self.headers)

    @task(3)
    def view_rooms(self):
        self.client.get("/api/v1/rooms", headers=self.headers)

    @task(2)
    def view_front_desk(self):
        self.client.get("/api/v1/front-desk", headers=self.headers)

    @task(1)
    def view_folios(self):
        self.client.get("/api/v1/folios", headers=self.headers)

    @task(1)
    def gateway_health(self):
        self.client.get("/health")
