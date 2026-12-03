# 02 — VORWIK Test Cases & Scenarios

| Test ID | Pillar | Scenario | Expected Result | Status |
| :--- | :--- | :--- | :--- | :--- |
| TC-SEC-01 | Security | Argon2id password hashing & invalid credential rejection | Hash uses `$argon2id$`, wrong password returns `401` | Automated (`tests/test_core_invariants.py`) |
| TC-SEC-02 | Security | Cross-tenant isolation (`Hotel A` accesses `Hotel B` org/property) | Rejected with `403 Forbidden` | Automated (`tests/test_core_invariants.py`) |
| TC-SEC-03 | Security | Receptionist attempts refund or role edit | Rejected with `403 Forbidden` | Automated (`tests/test_core_invariants.py`) |
| TC-SEC-04 | Security | Rotating refresh cookie reuse detected | Entire refresh token family revoked | Implemented (`identity-service`) |
| TC-RES-01 | Reservation | Checkout June 10 + Check-in June 10 on same room | Allowed (`[check_in, check_out)`) | Automated (`tests/test_core_invariants.py`) |
| TC-RES-02 | Reservation | Duplicate booking with same `Idempotency-Key` | Returns original response; 1 booking created | Implemented (`reservation-service`) |
| TC-RES-03 | Reservation | Overlapping physical room assignment | Blocked by PostgreSQL `EXCLUDE USING gist` | Enforced (`operations-service`) |
| TC-FIN-01 | Finance | Decimal tax & multi-night stay calculation | Exact `NUMERIC(12,2)`, zero float drift | Automated (`tests/test_core_invariants.py`) |
| TC-FIN-02 | Finance | Duplicate payment webhook (`provider_event_id`) | Accepted once, duplicates ignored | Implemented (`billing-service`) |
| TC-FIN-03 | Finance | Refund exceeding paid amount | Rejected with `422 Unprocessable Entity` | Implemented (`billing-service`) |
