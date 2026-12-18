"""
VORWIK PMS — Requirement R1 Automated Verification Suite:
- Relational DDL triggers, constraints, RLS, and Alembic migration chain
- Operational status lifecycle & hierarchy derivation
- Dormitory Hall <-> Individual Bed availability & symmetric lock matrix
- Simultaneous concurrency race protection (Hall vs Bed advisory lock serialization)
- Facilities inheritance & unit overrides, Lighthouse Villa single-unit pricing
- Photo upload validation (MIME/size), off-DB storage, signed URLs & cross-tenant isolation
- Full FastAPI ASGI integration exercises against property-service r1_accommodations router
"""

from __future__ import annotations

import asyncio
import base64
import importlib.util
import sys
import time
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs, urlparse
from uuid import uuid4

import httpx
import pytest
from fastapi import FastAPI, HTTPException

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "packages" / "vorvik-shared"))

from vorvik_shared.dormitory_locks import (
    VALID_OPERATIONAL_STATUSES,
    derive_effective_operational_status,
    expand_unavailable_dormitory_units,
    operational_status_to_flags,
    validate_unit_and_hierarchy_availability,
)
from vorvik_shared.media_storage import (
    MAX_UPLOAD_BYTES,
    decode_and_validate_image_payload,
    delete_accommodation_image,
    load_accommodation_image,
    sign_photo_access,
    store_accommodation_image,
    verify_photo_signature,
)
from vorvik_shared.phase16_r1_schema import DEFAULT_FACILITY_PRESETS, PHASE16_R1_DDL
from vorvik_shared.pricing import RatePlanRule, calculate_stay_quote
from vorvik_shared.security import create_access_token

# 1x1 transparent PNG and minimal JPEG SOI/EOI fixtures
TINY_PNG_BYTES = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
)
TINY_PNG_DATA_URI = "data:image/png;base64," + base64.b64encode(TINY_PNG_BYTES).decode("ascii")
TINY_JPEG_BYTES = b"\xff\xd8\xff\xe0\x00\x10JFIF\x00\x01\x01\x01\x00`\x00`\x00\x00\xff\xd9"


# ---------------------------------------------------------------------------
# Stateful Async Session Double (Shared DB State + Per-Transaction Sessions)
# ---------------------------------------------------------------------------
class _FakeResult:
    def __init__(self, rows: list[dict] | None = None, as_mappings: bool = False):
        self._rows = rows or []
        self._as_mappings = as_mappings

    def mappings(self) -> _FakeResult:
        return _FakeResult(self._rows, as_mappings=True)

    def all(self):
        if self._as_mappings:
            return [dict(r) if isinstance(r, dict) else r for r in self._rows]
        return [tuple(r.values()) if isinstance(r, dict) else r for r in self._rows]

    def first(self):
        if not self._rows:
            return None
        row = self._rows[0]
        if self._as_mappings:
            return dict(row) if isinstance(row, dict) else row
        return tuple(row.values()) if isinstance(row, dict) else row

    def scalar(self):
        if not self._rows:
            return None
        row = self._rows[0]
        return next(iter(row.values())) if isinstance(row, dict) else row[0]


class SharedR1State:
    """Shared relational store & advisory lock table across concurrent sessions/requests."""

    def __init__(self):
        self.advisory_locks: dict[str, asyncio.Lock] = {}
        self.properties: list[dict] = []
        self.room_types: list[dict] = []
        self.rooms: list[dict] = []
        self.room_blocks: list[dict] = []
        self.reservations: list[dict] = []
        self.facilities: list[dict] = []
        self.rt_facilities: list[dict] = []
        self.unit_facilities: list[dict] = []
        self.photos: list[dict] = []
        self.status_history: list[dict] = []
        self.audit_logs: list[dict] = []
        self.outbox: list[dict] = []
        self.max_rooms_quota: int = 250


class StatefulR1Session:
    """Per-transaction session mimicking PostgreSQL pg_advisory_xact_lock & R1 queries."""

    def __init__(self, state: SharedR1State | None = None):
        self.state = state or SharedR1State()
        self.held_locks: list[asyncio.Lock] = []
        self.current_org_id: str | None = None
        self.committed = False

    def __getattr__(self, name: str):
        # Proxy table lists cleanly to shared state for backward-compatible test assertions
        if hasattr(self.state, name):
            return getattr(self.state, name)
        raise AttributeError(name)

    def _release_locks(self):
        while self.held_locks:
            lk = self.held_locks.pop()
            if lk.locked():
                lk.release()

    async def commit(self):
        self.committed = True
        self._release_locks()

    async def rollback(self):
        self._release_locks()

    @staticmethod
    def _overlap(s1: date, e1: date, s2: date, e2: date) -> bool:
        return s1 < e2 and s2 < e1

    async def execute(self, stmt, params: dict | None = None) -> _FakeResult:
        sql = " ".join(str(stmt).split())
        p = dict(params or {})
        st = self.state

        if "set_config('app.current_org_id'" in sql:
            self.current_org_id = str(p.get("org_id") or "")
            return _FakeResult([])

        if "pg_advisory_xact_lock" in sql:
            key = str(p.get("lkey") or p.get("dkey") or p.get("hkey") or "")
            lk = st.advisory_locks.setdefault(key, asyncio.Lock())
            if lk not in self.held_locks:
                await lk.acquire()
                self.held_locks.append(lk)
            return _FakeResult([{"ok": 1}])

        if (
            "CREATE TABLE" in sql
            or "ALTER TABLE" in sql
            or "DO $$" in sql
            or "CREATE OR REPLACE FUNCTION" in sql
            or "CREATE INDEX" in sql
        ):
            return _FakeResult([])

        # Entitlements lookup (quota support)
        if "FROM iam.org_subscriptions" in sql:
            return _FakeResult(
                [
                    {
                        "organization_id": p["org"],
                        "package_code": "enterprise",
                        "status": "Active",
                        "custom_monthly_price": None,
                        "custom_max_properties": 10,
                        "custom_max_rooms": st.max_rooms_quota,
                        "custom_max_staff": 50,
                        "trial_ends_at": None,
                        "current_period_end": None,
                        "billing_notes": "",
                    }
                ]
            )
        if "FROM iam.billing_packages" in sql:
            return _FakeResult(
                [
                    {
                        "code": p.get("code", "enterprise"),
                        "name": "Enterprise",
                        "monthly_price_usd": Decimal("99.00"),
                        "max_properties": 10,
                        "max_rooms": st.max_rooms_quota,
                        "max_staff": 50,
                        "features": {},
                    }
                ]
            )

        # Property resolution
        if "FROM prop.properties" in sql:
            matches = [
                pr
                for pr in st.properties
                if (
                    ("organization_id = :org" not in sql or pr["organization_id"] == p.get("org"))
                    and (
                        ":cand" not in sql
                        or pr["id"] == p.get("cand")
                        or pr["slug"].lower() == str(p.get("cand", "")).lower()
                    )
                )
            ]
            return _FakeResult(matches[:1])

        if sql.startswith("UPDATE prop.properties SET rooms_count"):
            cnt = sum(1 for r in st.rooms if r["property_id"] == p["pid"] and r["is_active"])
            for pr in st.properties:
                if pr["id"] == p["pid"]:
                    pr["rooms_count"] = cnt
            return _FakeResult([])

        # Unit + parent hall lock query in dormitory_locks.py
        if "LEFT JOIN prop.rooms h ON h.id = r.parent_unit_id" in sql and "WHERE r.property_id = :pid" in sql:
            rn = str(p.get("rn", ""))
            for r in st.rooms:
                if r["property_id"] == p["pid"] and r["is_active"] and (r["room_number"] == rn or r["room_key"] == rn):
                    h = next((x for x in st.rooms if x["id"] == r.get("parent_unit_id")), None)
                    return _FakeResult(
                        [
                            {
                                "id": r["id"],
                                "room_number": r["room_number"],
                                "category": r["category"],
                                "parent_unit_id": r.get("parent_unit_id"),
                                "occupancy": r["occupancy"],
                                "housekeeping": r["housekeeping"],
                                "operational_status": r["operational_status"],
                                "parent_hall_uuid": h["id"] if h else None,
                                "parent_hall_room_number": h["room_number"] if h else None,
                                "parent_hall_name": h["unit_name"] if h else None,
                                "parent_hall_occupancy": h["occupancy"] if h else None,
                                "parent_hall_housekeeping": h["housekeeping"] if h else None,
                                "parent_hall_op_status": h["operational_status"] if h else None,
                            }
                        ]
                    )
            return _FakeResult([])

        # Room blocks overlap
        if "FROM prop.room_blocks blk" in sql and "JOIN prop.rooms b" in sql:
            for blk in st.room_blocks:
                if not blk["is_active"]:
                    continue
                b = next(
                    (
                        x
                        for x in st.rooms
                        if x["property_id"] == blk["property_id"]
                        and x["room_number"] == blk["room_number"]
                        and x.get("parent_unit_id") == p["hall_id"]
                        and x["is_active"]
                    ),
                    None,
                )
                if b and self._overlap(blk["start_date"], blk["end_date"], p["ci"], p["co"]):
                    return _FakeResult([{"room_number": b["room_number"], "reason": blk["reason"]}])
            return _FakeResult([])

        if "FROM prop.room_blocks" in sql and "room_number = ANY(:targets)" in sql:
            targets = set(p.get("targets") or [])
            for blk in st.room_blocks:
                if (
                    blk["property_id"] == p["pid"]
                    and blk["is_active"]
                    and blk["room_number"] in targets
                    and self._overlap(blk["start_date"], blk["end_date"], p["ci"], p["co"])
                ):
                    return _FakeResult([blk])
            return _FakeResult([])

        # Child bed reservation overlap when checking hall
        if "FROM res.reservations r JOIN prop.rooms b" in sql and "WHERE b.parent_unit_id = :hall_id" in sql:
            for res in st.reservations:
                if res["booking_status"] in ("Cancelled", "Checked Out", "No-Show"):
                    continue
                if p.get("excl_id") and res["id"] == p["excl_id"]:
                    continue
                b = next(
                    (
                        x
                        for x in st.rooms
                        if x["property_id"] == res["property_id"]
                        and x["room_number"] == res["room_number"]
                        and x.get("parent_unit_id") == p["hall_id"]
                        and x["is_active"]
                    ),
                    None,
                )
                if b and self._overlap(res["check_in_date"], res["check_out_date"], p["ci"], p["co"]):
                    return _FakeResult([{"code": res["code"], "room_number": res["room_number"]}])
            return _FakeResult([])

        # Direct or parent hall reservation overlap
        if "SELECT code FROM res.reservations WHERE property_id = :pid" in sql:
            target_rn = p.get("rn") or p.get("hall_rn")
            for res in st.reservations:
                if (
                    res["property_id"] == p["pid"]
                    and res["room_number"] == target_rn
                    and res["booking_status"] not in ("Cancelled", "Checked Out", "No-Show")
                    and (not p.get("excl_id") or res["id"] != p["excl_id"])
                    and self._overlap(res["check_in_date"], res["check_out_date"], p["ci"], p["co"])
                ):
                    return _FakeResult([{"code": res["code"]}])
            return _FakeResult([])

        if "FROM prop.rooms WHERE parent_unit_id = :hall_id AND is_active = TRUE AND occupancy IN" in sql:
            for b in st.rooms:
                if (
                    b.get("parent_unit_id") == p["hall_id"]
                    and b["is_active"]
                    and b["occupancy"] in ("Occupied", "Out of Order", "Maintenance")
                ):
                    return _FakeResult([{"room_number": b["room_number"], "occupancy": b["occupancy"]}])
            return _FakeResult([])

        # Facilities seed & CRUD
        if sql.startswith("SELECT COUNT(*) FROM prop.facilities"):
            return _FakeResult([{"cnt": sum(1 for f in st.facilities if f["property_id"] == p["pid"])}])

        if sql.startswith("INSERT INTO prop.facilities"):
            existing = next(
                (
                    f
                    for f in st.facilities
                    if f["property_id"] == p["pid"]
                    and (f["code"] == p["code"] or f["name"].lower() == p["name"].lower())
                ),
                None,
            )
            if existing and "ON CONFLICT" in sql:
                return _FakeResult([])
            st.facilities.append(
                {
                    "id": p.get("id") or str(uuid4()),
                    "organization_id": p["org"],
                    "property_id": p["pid"],
                    "code": p["code"],
                    "name": p["name"],
                    "category": p.get("cat") or p.get("category", "Custom"),
                    "icon": p.get("icon", "check"),
                    "is_system_preset": "TRUE)" in sql or p.get("preset", False),
                    "is_active": True,
                }
            )
            return _FakeResult([])

        if "FROM prop.facilities" in sql:
            if "CAST(id AS text) = ANY(:ids)" in sql:
                ids = set(p.get("ids") or [])
                return _FakeResult(
                    [
                        {"id": f["id"]}
                        for f in st.facilities
                        if f["organization_id"] == p["org"]
                        and f["property_id"] == p["pid"]
                        and f["id"] in ids
                        and f["is_active"]
                    ]
                )
            if "WHERE organization_id = :org AND property_id = :pid AND is_active = TRUE" in sql:
                rows = [
                    f
                    for f in st.facilities
                    if f["organization_id"] == p["org"] and f["property_id"] == p["pid"] and f["is_active"]
                ]
                return _FakeResult(rows)
            if "SELECT id, is_active FROM prop.facilities" in sql or "LOWER(name) = LOWER(:name)" in sql:
                return _FakeResult(
                    [
                        f
                        for f in st.facilities
                        if f["property_id"] == p["pid"]
                        and (f["code"] == p.get("code") or f["name"].lower() == p.get("name", "").lower())
                    ]
                )

        if sql.startswith("UPDATE prop.facilities SET is_active = FALSE"):
            matched = []
            for f in st.facilities:
                if f["id"] == p["id"] and f["organization_id"] == p["org"] and f["property_id"] == p["pid"]:
                    f["is_active"] = False
                    matched.append({"id": f["id"]})
            return _FakeResult(matched)

        if sql.startswith("UPDATE prop.facilities SET is_active = TRUE"):
            for f in st.facilities:
                if f["id"] == p["id"]:
                    f["is_active"] = True
                    f["name"] = p["name"]
            return _FakeResult([])

        if sql.startswith("DELETE FROM prop.room_type_facilities"):
            if "facility_id = :fid" in sql:
                st.rt_facilities = [x for x in st.rt_facilities if x["facility_id"] != p["fid"]]
            else:
                st.rt_facilities = [
                    x
                    for x in st.rt_facilities
                    if not (x["room_type_id"] == p["rt_id"] and x["organization_id"] == p["org"])
                ]
            return _FakeResult([])

        if sql.startswith("INSERT INTO prop.room_type_facilities"):
            if not any(
                x["room_type_id"] == p["rt_id"] and x["facility_id"] == p["fid"] for x in st.rt_facilities
            ):
                st.rt_facilities.append(
                    {"organization_id": p["org"], "room_type_id": p["rt_id"], "facility_id": p["fid"]}
                )
            return _FakeResult([])

        if "FROM prop.room_type_facilities rtf JOIN prop.facilities f" in sql:
            rows = []
            for link in st.rt_facilities:
                f = next((x for x in st.facilities if x["id"] == link["facility_id"] and x["is_active"]), None)
                if not f:
                    continue
                if "rt_id" in p and link["room_type_id"] == p["rt_id"]:
                    rows.append({"name": f["name"]})
                elif "org" in p and link["organization_id"] == p["org"] and f["property_id"] == p["pid"]:
                    rows.append(
                        {
                            "room_type_id": link["room_type_id"],
                            "id": f["id"],
                            "code": f["code"],
                            "name": f["name"],
                            "category": f["category"],
                            "icon": f["icon"],
                        }
                    )
            return _FakeResult(rows)

        if sql.startswith("DELETE FROM prop.room_unit_facilities"):
            if "facility_id = :fid" in sql:
                st.unit_facilities = [x for x in st.unit_facilities if x["facility_id"] != p["fid"]]
            else:
                st.unit_facilities = [
                    x
                    for x in st.unit_facilities
                    if not (x["room_id"] == p["rid"] and x["organization_id"] == p["org"])
                ]
            return _FakeResult([])

        if sql.startswith("INSERT INTO prop.room_unit_facilities"):
            state_val = p.get("st") or ("exclude" if "'exclude'" in sql else "include")
            existing_link = next(
                (
                    x
                    for x in st.unit_facilities
                    if x["room_id"] == p["rid"] and x["facility_id"] == p["fid"]
                ),
                None,
            )
            if existing_link:
                existing_link["state"] = state_val
            else:
                st.unit_facilities.append(
                    {
                        "organization_id": p["org"],
                        "room_id": p["rid"],
                        "facility_id": p["fid"],
                        "state": state_val,
                    }
                )
            return _FakeResult([])

        if "FROM prop.room_unit_facilities ruf JOIN prop.facilities f" in sql:
            rows = []
            for ulink in st.unit_facilities:
                f = next((x for x in st.facilities if x["id"] == ulink["facility_id"] and x["is_active"]), None)
                if f and ulink["organization_id"] == p["org"] and f["property_id"] == p["pid"]:
                    rows.append(
                        {
                            "room_id": ulink["room_id"],
                            "facility_id": ulink["facility_id"],
                            "state": ulink["state"],
                            "code": f["code"],
                            "name": f["name"],
                            "category": f["category"],
                            "icon": f["icon"],
                        }
                    )
            return _FakeResult(rows)

        if sql.startswith("UPDATE prop.room_types SET amenities"):
            for rt in st.room_types:
                if rt["id"] == p["rt_id"]:
                    rt["amenities"] = p["amen"]
            return _FakeResult([])

        if sql.startswith("UPDATE prop.room_types SET image_url"):
            for rt in st.room_types:
                if rt["id"] == p["rt_id"]:
                    rt["image_url"] = p["u"]
            return _FakeResult([])

        # Room Types lookup
        if "FROM prop.room_types" in sql:
            rt_lookup = p.get("id") or p.get("rt_id") or p.get("rt")
            rows = [
                {**rt, "max_adults": rt.get("max_adults", 2), "max_children": rt.get("max_children", 0)}
                for rt in st.room_types
                if (rt_lookup is None or rt["id"] == rt_lookup)
                and (":pid" not in sql or rt["property_id"] == p.get("pid"))
                and (":org" not in sql or rt["organization_id"] == p.get("org"))
                and rt.get("is_active", True)
            ]
            return _FakeResult(rows)

        # Counts on prop.rooms & res.reservations
        if sql.startswith("SELECT COUNT(*) FROM prop.rooms"):
            rows = [r for r in st.rooms if r["is_active"]]
            if ":org" in sql:
                rows = [r for r in rows if r["organization_id"] == p["org"]]
            if ":pid" in sql:
                rows = [r for r in rows if r["property_id"] == p["pid"]]
            if ":hid" in sql:
                rows = [r for r in rows if r.get("parent_unit_id") == p["hid"]]
            return _FakeResult([{"cnt": len(rows)}])

        if sql.startswith("SELECT COUNT(*) FROM res.reservations"):
            cnt = sum(
                1
                for res in st.reservations
                if res["property_id"] == p["pid"] and res["room_number"] == p["rn"]
            )
            return _FakeResult([{"cnt": cnt}])

        # Duplicate room check (insert hall/bed)
        if "SELECT id FROM prop.rooms WHERE property_id = :pid AND (room_number = :num OR room_key = :rk)" in sql:
            rows = [
                {"id": r["id"]}
                for r in st.rooms
                if r["property_id"] == p["pid"]
                and (r["room_number"] == p["num"] or r["room_key"] == p["rk"])
                and r["is_active"]
            ]
            return _FakeResult(rows[:1])

        if "SELECT 1 FROM prop.rooms WHERE property_id = :pid AND room_number = :rn AND id <> :id" in sql:
            rows = [
                {"ok": 1}
                for r in st.rooms
                if r["property_id"] == p["pid"] and r["room_number"] == p["rn"] and r["id"] != p["id"]
            ]
            return _FakeResult(rows[:1])

        # INSERT prop.rooms (supports both create_dormitory_hall_with_beds and add_beds_to_dormitory_hall bind names)
        if sql.startswith("INSERT INTO prop.rooms"):
            cat = (
                "dormitory_hall"
                if "'dormitory_hall'" in sql
                else ("dormitory_bed" if "'dormitory_bed'" in sql else p.get("cat", "standard_room"))
            )
            rn = p.get("rn") or p.get("num")
            row = {
                "id": p["id"],
                "organization_id": p["org"],
                "property_id": p["pid"],
                "room_type_id": p.get("rt_id"),
                "room_key": p["rk"],
                "room_number": rn,
                "room_type": p.get("rtype") or p.get("rt_name", ""),
                "category": cat,
                "parent_unit_id": p.get("pid_parent") or p.get("hid") or p.get("parent_id"),
                "unit_name": p.get("uname") or p.get("bname") or rn,
                "description": p.get("desc", ""),
                "floor": p.get("fl", p.get("floor", 1)),
                "location_label": p.get("loc", ""),
                "details": p.get("det", p.get("details", "")),
                "occupancy": "Available",
                "housekeeping": "Inspected",
                "operational_status": "Available",
                "occupant_or_note": p.get("note", ""),
                "max_adults": p.get("madults", p.get("cap", p.get("ma", 1))),
                "max_children": p.get("mc", 0),
                "total_capacity": p.get("tot_cap", p.get("cap", p.get("tot", 1))),
                "bedroom_count": p.get("brc", 1),
                "bed_config": p.get("bconf", p.get("bc", p.get("btype", ""))),
                "base_rate_override": p.get("override", p.get("rate")),
                "is_active": True,
            }
            st.rooms.append(row)
            return _FakeResult([])

        # Dormitory bed join queries (PATCH/DELETE /rooms/{hall_key}/beds/{bed_key})
        if "FROM prop.rooms b JOIN prop.rooms h ON h.id = b.parent_unit_id" in sql:
            for b in st.rooms:
                if (
                    b["organization_id"] == p["org"]
                    and b["property_id"] == p["pid"]
                    and b["category"] == "dormitory_bed"
                    and b["is_active"]
                    and (b["room_key"] == p["bk"] or b["room_number"] == p["bk"])
                ):
                    h = next((x for x in st.rooms if x["id"] == b.get("parent_unit_id")), None)
                    if h and (h["room_key"] == p["hk"] or h["room_number"] == p["hk"]):
                        return _FakeResult(
                            [
                                {
                                    **b,
                                    "hall_number": h["room_number"],
                                    "hall_name": h["unit_name"],
                                    "hall_occupancy": h["occupancy"],
                                    "hall_housekeeping": h["housekeeping"],
                                    "hall_op_status": h["operational_status"],
                                }
                            ]
                        )
            return _FakeResult([])

        # Unit details rich join query (GET /accommodations/{unit_key}/details)
        if "LEFT JOIN prop.room_types rt ON rt.id = r.room_type_id LEFT JOIN prop.rooms h ON h.id = r.parent_unit_id" in sql:
            uk = p["uk"]
            for r in st.rooms:
                if (
                    r["organization_id"] == p["org"]
                    and r["property_id"] == p["pid"]
                    and r["is_active"]
                    and (r["room_key"] == uk or r["room_number"] == uk or str(r["id"]) == uk)
                ):
                    rt = next((t for t in st.room_types if t["id"] == r.get("room_type_id")), {})
                    h = next((x for x in st.rooms if x["id"] == r.get("parent_unit_id")), None)
                    return _FakeResult(
                        [
                            {
                                **r,
                                "rt_name": rt.get("name"),
                                "rt_desc": rt.get("description"),
                                "rt_base_rate": rt.get("base_rate"),
                                "rt_max_adults": rt.get("max_adults"),
                                "rt_max_children": rt.get("max_children"),
                                "rt_bed_config": rt.get("bed_config"),
                                "rt_bedroom_count": rt.get("bedroom_count"),
                                "rt_amenities": rt.get("amenities", []),
                                "rt_image_url": rt.get("image_url", ""),
                                "parent_hall_key": h["room_key"] if h else None,
                                "parent_hall_number": h["room_number"] if h else None,
                                "parent_hall_name": h["unit_name"] if h else None,
                                "parent_hall_occ": h["occupancy"] if h else None,
                                "parent_hall_hk": h["housekeeping"] if h else None,
                                "parent_hall_op": h["operational_status"] if h else None,
                            }
                        ]
                    )
            return _FakeResult([])

        # Child beds list query (list_dormitory_beds & get_accommodation_details)
        if "FROM prop.rooms r LEFT JOIN prop.room_types rt ON rt.id = r.room_type_id WHERE" in sql:
            hid = p.get("hall_id") or p.get("hid")
            rows = []
            for b in st.rooms:
                if not b["is_active"]:
                    continue
                if hid and b.get("parent_unit_id") != hid:
                    continue
                if ":org" in sql and b["organization_id"] != p["org"]:
                    continue
                if ":pid" in sql and b["property_id"] != p["pid"]:
                    continue
                rt = next((t for t in st.room_types if t["id"] == b.get("room_type_id")), {})
                active_res = sum(
                    1
                    for res in st.reservations
                    if res["property_id"] == b["property_id"]
                    and res["room_number"] == b["room_number"]
                    and res["booking_status"] not in ("Cancelled", "Checked Out", "No-Show")
                )
                rows.append(
                    {
                        **b,
                        "capacity": b.get("total_capacity") or b.get("max_adults") or 1,
                        "effective_rate": (
                            b["base_rate_override"]
                            if b["base_rate_override"] is not None
                            else rt.get("base_rate", 100)
                        ),
                        "active_res_count": active_res,
                        "type_adults": rt.get("max_adults", 2),
                        "type_children": rt.get("max_children", 0),
                        "type_bedrooms": rt.get("bedroom_count", 1),
                        "type_bed_config": rt.get("bed_config", "Single"),
                        "type_desc": rt.get("description", ""),
                    }
                )
            rows.sort(key=lambda x: x["room_number"])
            return _FakeResult(rows)

        # General single-room / hall / photo target lookup in prop.rooms
        if "FROM prop.rooms WHERE" in sql:
            if "SELECT id, category, parent_unit_id, occupancy, housekeeping, operational_status FROM prop.rooms" in sql:
                rows = [
                    r
                    for r in st.rooms
                    if r["organization_id"] == p["org"] and r["property_id"] == p["pid"] and r["is_active"]
                ]
                return _FakeResult(rows)

            key = p.get("rk") or p.get("ref") or p.get("key") or p.get("hall_key") or p.get("id") or p.get("hid")
            rows = [
                r
                for r in st.rooms
                if r["organization_id"] == p.get("org", r["organization_id"])
                and r["property_id"] == p.get("pid", r["property_id"])
                and r["is_active"]
                and ("category = 'dormitory_hall'" not in sql or r["category"] == "dormitory_hall")
                and (r["room_key"] == key or r["room_number"] == key or str(r["id"]) == key)
            ]
            return _FakeResult(rows[:1])

        if sql.startswith("UPDATE prop.rooms SET"):
            target_id = p.get("id")
            for r in st.rooms:
                if r["id"] == target_id:
                    if "is_active = FALSE" in sql:
                        r["is_active"] = False
                    if "occupancy = :occ" in sql:
                        r["occupancy"] = p["occ"]
                    if "housekeeping = :hk" in sql:
                        r["housekeeping"] = p["hk"]
                    if "operational_status = :op" in sql:
                        r["operational_status"] = p["op"]
                    if p.get("num") is not None:
                        r["room_number"] = p["num"]
                    if p.get("rk") is not None:
                        r["room_key"] = p["rk"]
                    if p.get("uname") is not None:
                        r["unit_name"] = p["uname"]
                    if p.get("bconf") is not None:
                        r["bed_config"] = p["bconf"]
                    if p.get("cap") is not None:
                        r["max_adults"] = p["cap"]
                        r["total_capacity"] = p["cap"]
                    if p.get("rate") is not None:
                        r["base_rate_override"] = p["rate"]
                    if p.get("note") is not None:
                        r["occupant_or_note"] = p["note"]
            return _FakeResult([])

        if sql.startswith("INSERT INTO prop.room_status_history"):
            st.status_history.append(
                {
                    "id": str(uuid4()),
                    "organization_id": p["org"],
                    "room_id": p["rid"],
                    "actor_id": p.get("actor"),
                    "previous_state": p.get("prev_s") or p.get("prev"),
                    "new_state": p.get("new_s") or p.get("nxt"),
                    "changed_at": datetime.now(timezone.utc),
                }
            )
            return _FakeResult([])

        if "FROM prop.room_status_history" in sql:
            rows = [h for h in st.status_history if h["room_id"] == p["rid"]]
            return _FakeResult(rows)

        if "FROM res.reservations" in sql and "room_number = ANY(:targets)" in sql:
            targets = set(p.get("targets") or [])
            return _FakeResult(
                [
                    res
                    for res in st.reservations
                    if res["organization_id"] == p["org"]
                    and res["property_id"] == p["pid"]
                    and res["room_number"] in targets
                ]
            )

        # Photos CRUD & Serve
        if "SELECT COUNT(*) FROM prop.accommodation_photos" in sql:
            tid = p["target_id"]
            if "room_type_id = :target_id" in sql:
                cnt = sum(1 for ph in st.photos if ph["property_id"] == p["pid"] and ph["room_type_id"] == tid)
            else:
                cnt = sum(1 for ph in st.photos if ph["property_id"] == p["pid"] and ph["room_id"] == tid)
            return _FakeResult([{"cnt": cnt}])

        if sql.startswith("UPDATE prop.accommodation_photos SET is_primary = FALSE"):
            tid = p.get("target_id") or p.get("tid")
            by_rt = "room_type_id =" in sql
            for ph in st.photos:
                if ph["property_id"] == p["pid"]:
                    if (by_rt and ph["room_type_id"] == tid) or (not by_rt and ph["room_id"] == tid):
                        ph["is_primary"] = False
            return _FakeResult([])

        if sql.startswith("INSERT INTO prop.accommodation_photos"):
            st.photos.append(
                {
                    "id": p["id"],
                    "organization_id": p["org"],
                    "property_id": p["pid"],
                    "room_type_id": p.get("rt_id"),
                    "room_id": p.get("rm_id") or p.get("rid"),
                    "storage_backend": p["backend"],
                    "object_key": p["okey"],
                    "url": p["url"],
                    "caption": p.get("cap", p.get("caption", "")),
                    "mime_type": p.get("mime", "image/png"),
                    "size_bytes": p.get("sz", p.get("size", 0)),
                    "sort_order": p.get("sord", p.get("sort_order", 0)),
                    "is_primary": bool(p.get("prim", p.get("primary", False))),
                    "created_at": datetime.now(timezone.utc),
                }
            )
            return _FakeResult([])

        if sql.startswith("UPDATE prop.accommodation_photos SET is_primary = TRUE WHERE id = :nid"):
            for ph in st.photos:
                if ph["id"] == p["nid"]:
                    ph["is_primary"] = True
            return _FakeResult([])

        if sql.startswith("UPDATE prop.accommodation_photos SET sort_order = :ord"):
            for ph in st.photos:
                if ph["id"] == p["id"] and ph["organization_id"] == p["org"] and ph["property_id"] == p["pid"]:
                    ph["sort_order"] = p["ord"]
            return _FakeResult([])

        if "UPDATE prop.accommodation_photos SET caption" in sql:
            for ph in st.photos:
                if ph["id"] == p["id"] and ph["organization_id"] == p["org"]:
                    if p.get("cap") is not None:
                        ph["caption"] = p["cap"]
                    if p.get("prim") is not None:
                        ph["is_primary"] = bool(p["prim"])
                    return _FakeResult([ph])
            return _FakeResult([])

        if "SELECT id, url FROM prop.accommodation_photos" in sql:
            tid = p["tid"]
            by_rt = "room_type_id =" in sql
            matches = [
                ph
                for ph in st.photos
                if ph["property_id"] == p["pid"]
                and ((by_rt and ph["room_type_id"] == tid) or (not by_rt and ph["room_id"] == tid))
            ]
            matches.sort(key=lambda x: (x["sort_order"], x["created_at"]))
            return _FakeResult(matches[:1])

        if "SELECT url FROM prop.accommodation_photos WHERE room_type_id = :rt_id" in sql:
            matches = [ph for ph in st.photos if ph["room_type_id"] == p["rt_id"]]
            matches.sort(key=lambda x: (not x["is_primary"], x["sort_order"]))
            return _FakeResult([{"url": matches[0]["url"]}] if matches else [])

        if "FROM prop.accommodation_photos WHERE organization_id = :org AND property_id = :pid AND CAST(id AS text) = ANY(:ids)" in sql:
            ids = set(p.get("ids") or [])
            return _FakeResult(
                [
                    {"id": ph["id"]}
                    for ph in st.photos
                    if ph["organization_id"] == p["org"] and ph["property_id"] == p["pid"] and ph["id"] in ids
                ]
            )

        if "FROM prop.accommodation_photos WHERE organization_id = :org AND property_id = :pid" in sql:
            rows = [
                ph
                for ph in st.photos
                if ph["organization_id"] == p["org"]
                and ph["property_id"] == p["pid"]
                and ("room_id = :rid" not in sql or ph["room_id"] == p.get("rid"))
                and ("room_type_id = :rtid" not in sql or ph["room_type_id"] == p.get("rtid"))
            ]
            rows.sort(key=lambda x: (not x["is_primary"], x["sort_order"], x["created_at"]))
            return _FakeResult(rows)

        if "FROM prop.accommodation_photos WHERE id = :id" in sql:
            rows = [
                ph
                for ph in st.photos
                if ph["id"] == p["id"] and ("organization_id = :org" not in sql or ph["organization_id"] == p.get("org"))
            ]
            return _FakeResult(rows[:1])

        if sql.startswith("DELETE FROM prop.accommodation_photos WHERE id = :id"):
            st.photos = [ph for ph in st.photos if not (ph["id"] == p["id"] and ph["organization_id"] == p["org"])]
            return _FakeResult([])

        if "prop.audit_logs" in sql:
            st.audit_logs.append(p)
            return _FakeResult([])

        if "outbox_events" in sql:
            st.outbox.append(p)
            return _FakeResult([])

        return _FakeResult([])


# ---------------------------------------------------------------------------
# Unit & Schema Invariant Tests
# ---------------------------------------------------------------------------
def test_schema_trigger_rls_and_alembic_revision(monkeypatch):
    """Verify PostgreSQL trigger 23P01 conflict protection, RLS, and Alembic chain."""
    ddl_sql = "\n".join(PHASE16_R1_DDL)
    assert "trg_enforce_dormitory_hall_bed_conflict" in ddl_sql
    assert "res.fn_enforce_dormitory_hall_bed_conflict()" in ddl_sql
    assert "ERRCODE = '23P01'" in ddl_sql
    assert "CHECK ((category <> 'dormitory_bed') OR parent_unit_id IS NOT NULL)" in ddl_sql
    for tbl in ("prop.facilities", "prop.room_type_facilities", "prop.room_unit_facilities", "prop.accommodation_photos"):
        assert "ENABLE ROW LEVEL SECURITY" in ddl_sql
        assert tbl in ddl_sql

    executed_ops: list[str] = []
    monkeypatch.setitem(
        sys.modules,
        "alembic",
        SimpleNamespace(op=SimpleNamespace(execute=lambda stmt: executed_ops.append(str(stmt)))),
    )

    mig_path = ROOT / "migrations" / "versions" / "20261218_01_r1_accommodation_inventory.py"
    assert mig_path.is_file()
    spec = importlib.util.spec_from_file_location("r1_migration", mig_path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert mod.revision == "20261218_01"
    assert mod.down_revision == "20261214_01"
    assert callable(mod.upgrade) and callable(mod.downgrade)
    mod.upgrade()
    assert len(executed_ops) == len(PHASE16_R1_DDL)


def test_operational_status_normalization_and_derivation():
    """All 8 required R2 statuses + legacy Out of Order normalization derive accurately."""
    assert set(VALID_OPERATIONAL_STATUSES) == {
        "Available",
        "Reserved",
        "Occupied",
        "Dirty",
        "Cleaning",
        "Inspected",
        "Maintenance",
        "Blocked",
    }
    assert operational_status_to_flags("Available") == ("Available", "Available", "Inspected")
    assert operational_status_to_flags("Occupied") == ("Occupied", "Occupied", "Clean")
    assert operational_status_to_flags("Reserved") == ("Reserved", "Reserved", "Inspected")
    assert operational_status_to_flags("Dirty") == ("Dirty", "Available", "Dirty")
    assert operational_status_to_flags("Cleaning") == ("Cleaning", "Available", "Cleaning")
    assert operational_status_to_flags("Inspected") == ("Inspected", "Available", "Inspected")
    assert operational_status_to_flags("Maintenance") == ("Maintenance", "Maintenance", "Maintenance")
    assert operational_status_to_flags("Blocked") == ("Blocked", "Blocked", "Maintenance")
    assert operational_status_to_flags("Out of Order") == ("Blocked", "Blocked", "Maintenance")

    with pytest.raises(HTTPException) as exc:
        operational_status_to_flags("InvalidState")
    assert exc.value.status_code == 422

    # Precedence checks
    assert derive_effective_operational_status("Blocked", "Inspected", "Available") == "Blocked"
    assert derive_effective_operational_status("Out of Order", "Inspected", "Available") == "Blocked"
    assert derive_effective_operational_status("Available", "Maintenance", "Available") == "Maintenance"
    assert derive_effective_operational_status("Occupied", "Clean", "Available") == "Occupied"
    assert derive_effective_operational_status("Available", "Cleaning", "Available") == "Cleaning"
    assert derive_effective_operational_status("Available", "Dirty", "Available") == "Dirty"
    assert derive_effective_operational_status("Available", "Inspected", "Inspected") == "Inspected"
    assert derive_effective_operational_status("Available", "Inspected", "Reserved") == "Reserved"


def test_expand_unavailable_dormitory_units_symmetric_matrix():
    """Mode 1 vs Mode 2 unavailability expansion across dorm halls, beds, rooms, and villas."""
    hall_id = "hall-a-uuid"
    units = [
        {"id": hall_id, "room_number": "HALL-A", "category": "dormitory_hall", "parent_unit_id": None, "occupancy": "Available", "housekeeping": "Inspected", "operational_status": "Available"},
        {"id": "bed-a1", "room_number": "Bed A1", "category": "dormitory_bed", "parent_unit_id": hall_id, "occupancy": "Available", "housekeeping": "Inspected", "operational_status": "Available"},
        {"id": "bed-a2", "room_number": "Bed A2", "category": "dormitory_bed", "parent_unit_id": hall_id, "occupancy": "Available", "housekeeping": "Inspected", "operational_status": "Available"},
        {"id": "bed-a3", "room_number": "Bed A3", "category": "dormitory_bed", "parent_unit_id": hall_id, "occupancy": "Out of Order", "housekeeping": "Maintenance", "operational_status": "Out of Order"},
        {"id": "bed-a4", "room_number": "Bed A4", "category": "dormitory_bed", "parent_unit_id": hall_id, "occupancy": "Available", "housekeeping": "Inspected", "operational_status": "Available"},
        {"id": "rm-101", "room_number": "101", "category": "standard_room", "parent_unit_id": None, "occupancy": "Available", "housekeeping": "Inspected", "operational_status": "Available"},
        {"id": "villa-lh", "room_number": "VILLA-LH", "category": "villa", "parent_unit_id": None, "occupancy": "Available", "housekeeping": "Inspected", "operational_status": "Available"},
    ]

    # Case 1: Bed A1 reserved + Bed A3 OOO -> Whole Hall blocked, A1/A3 unavailable, A2/A4/101/VILLA-LH available!
    unavail = expand_unavailable_dormitory_units(units, ["Bed A1"], date(2027, 4, 1), date(2027, 4, 4))
    assert "Bed A1" in unavail
    assert "Bed A3" in unavail
    assert "HALL-A" in unavail
    assert "Bed A2" not in unavail
    assert "Bed A4" not in unavail
    assert "101" not in unavail
    assert "VILLA-LH" not in unavail

    # Case 2: Whole Hall reserved or under Maintenance -> ALL child beds A1..A4 become unavailable
    unavail_hall = expand_unavailable_dormitory_units(units, ["HALL-A"], date(2027, 5, 1), date(2027, 5, 3))
    for k in ("HALL-A", "Bed A1", "Bed A2", "Bed A3", "Bed A4"):
        assert k in unavail_hall
    assert "101" not in unavail_hall
    assert "VILLA-LH" not in unavail_hall


def test_concurrent_dormitory_hall_and_bed_advisory_locking():
    """Verify mutual exclusion, concurrent race safety, maintenance blocks, and cancellation release."""
    state = SharedR1State()
    org_id = str(uuid4())
    prop_id = str(uuid4())
    hall_id = str(uuid4())
    bed1_id = str(uuid4())
    bed2_id = str(uuid4())
    villa_id = str(uuid4())

    state.rooms.extend(
        [
            {"id": hall_id, "organization_id": org_id, "property_id": prop_id, "room_key": "HALLA", "room_number": "HALL-A", "unit_name": "Dormitory Hall A", "category": "dormitory_hall", "parent_unit_id": None, "occupancy": "Available", "housekeeping": "Inspected", "operational_status": "Available", "is_active": True},
            {"id": bed1_id, "organization_id": org_id, "property_id": prop_id, "room_key": "BEDA1", "room_number": "Bed A1", "unit_name": "Bed A1", "category": "dormitory_bed", "parent_unit_id": hall_id, "occupancy": "Available", "housekeeping": "Inspected", "operational_status": "Available", "is_active": True},
            {"id": bed2_id, "organization_id": org_id, "property_id": prop_id, "room_key": "BEDA2", "room_number": "Bed A2", "unit_name": "Bed A2", "category": "dormitory_bed", "parent_unit_id": hall_id, "occupancy": "Available", "housekeeping": "Inspected", "operational_status": "Available", "is_active": True},
            {"id": villa_id, "organization_id": org_id, "property_id": prop_id, "room_key": "VILLALH", "room_number": "VILLA-LH", "unit_name": "Lighthouse Villa", "category": "villa", "parent_unit_id": None, "occupancy": "Available", "housekeeping": "Inspected", "operational_status": "Available", "is_active": True},
        ]
    )

    async def _try_reserve(unit_rn: str, ci: date, co: date, guest: str) -> str:
        # Distinct per-coroutine transaction session sharing the DB store & advisory lock table!
        tx = StatefulR1Session(state)
        try:
            await validate_unit_and_hierarchy_availability(tx, prop_id, unit_rn, ci, co)
            await asyncio.sleep(0.02)  # Force interleaving window under lock protection
            res_code = f"VRV-{len(state.reservations) + 100}"
            state.reservations.append(
                {
                    "id": str(uuid4()),
                    "code": res_code,
                    "organization_id": org_id,
                    "property_id": prop_id,
                    "guest_name": guest,
                    "room_number": unit_rn,
                    "check_in_date": ci,
                    "check_out_date": co,
                    "booking_status": "Confirmed",
                    "payment_status": "Pending",
                    "total_amount": Decimal("100.00"),
                }
            )
            await tx.commit()
            return "OK"
        except HTTPException as exc:
            await tx.rollback()
            return f"CONFLICT:{exc.status_code}:{exc.detail}"

    async def _scenario():
        # 1a. Simultaneous race (Hall first vs Bed): Whole Hall A vs Bed A1 for exact same dates -> ONLY ONE wins!
        r_hall, r_bed = await asyncio.gather(
            _try_reserve("HALL-A", date(2027, 6, 10), date(2027, 6, 12), "Group Alpha"),
            _try_reserve("Bed A1", date(2027, 6, 10), date(2027, 6, 12), "Solo Guest"),
        )
        assert sorted([r_hall == "OK", r_bed == "OK"]) == [False, True], f"Expected strict mutual exclusion, got: {r_hall}, {r_bed}"

        # 1b. Simultaneous race in reverse order (Bed first vs Hall): canonical hall lock order prevents deadlock & conflict!
        state.reservations.clear()
        r_bed2, r_hall2 = await asyncio.gather(
            _try_reserve("Bed A2", date(2027, 6, 15), date(2027, 6, 17), "Solo Beta"),
            _try_reserve("HALL-A", date(2027, 6, 15), date(2027, 6, 17), "Group Beta"),
        )
        assert sorted([r_bed2 == "OK", r_hall2 == "OK"]) == [False, True], f"Expected reverse mutual exclusion, got: {r_bed2}, {r_hall2}"

        # Reset reservations for deterministic directional checks
        state.reservations.clear()

        # 2. Mode 1 individual bed booking leaves sibling Bed A2 open, but blocks Whole Hall A
        assert await _try_reserve("Bed A1", date(2027, 7, 1), date(2027, 7, 5), "Alice") == "OK"
        assert await _try_reserve("Bed A2", date(2027, 7, 2), date(2027, 7, 4), "Bob") == "OK"
        hall_attempt = await _try_reserve("HALL-A", date(2027, 7, 3), date(2027, 7, 6), "Retreat")
        assert hall_attempt.startswith("CONFLICT:409:")

        # Adjacent back-to-back Whole Hall starting on checkout day succeeds
        assert await _try_reserve("HALL-A", date(2027, 7, 5), date(2027, 7, 8), "BackToBack") == "OK"

        # 3. Exclusive whole-hall blocks new individual bed bookings on overlapping dates
        bed_attempt = await _try_reserve("Bed A2", date(2027, 7, 6), date(2027, 7, 7), "Late")
        assert bed_attempt.startswith("CONFLICT:409:")

        # Cancelling the whole-hall reservation immediately frees beds!
        for res in state.reservations:
            if res["room_number"] == "HALL-A":
                res["booking_status"] = "Cancelled"
        assert await _try_reserve("Bed A2", date(2027, 7, 6), date(2027, 7, 7), "Reopened") == "OK"

        # 4. Hall Maintenance restricts child beds even on empty dates
        state.rooms[0]["occupancy"] = "Maintenance"
        state.rooms[0]["operational_status"] = "Maintenance"
        maint_attempt = await _try_reserve("Bed A1", date(2027, 8, 1), date(2027, 8, 3), "Blocked")
        assert maint_attempt.startswith("CONFLICT:409:")

        # Reset Hall operational, mark Bed A1 Out of Order -> Bed A2 still bookable!
        state.rooms[0]["occupancy"] = "Available"
        state.rooms[0]["operational_status"] = "Available"
        state.rooms[1]["occupancy"] = "Out of Order"
        state.rooms[1]["operational_status"] = "Out of Order"
        assert (await _try_reserve("Bed A1", date(2027, 8, 10), date(2027, 8, 12), "Broken")).startswith("CONFLICT:409:")
        assert await _try_reserve("Bed A2", date(2027, 8, 10), date(2027, 8, 12), "Working") == "OK"

        # 5. Lighthouse Villa: booked as whole unit & respects Maintenance/OOO lock
        assert await _try_reserve("VILLA-LH", date(2027, 9, 1), date(2027, 9, 4), "VIP Family") == "OK"
        assert (await _try_reserve("VILLA-LH", date(2027, 9, 2), date(2027, 9, 5), "Overlap")).startswith("CONFLICT:409:")
        state.rooms[3]["operational_status"] = "Out of Order"
        state.rooms[3]["occupancy"] = "Out of Order"
        assert (await _try_reserve("VILLA-LH", date(2027, 10, 1), date(2027, 10, 3), "Blocked")).startswith("CONFLICT:409:")

    asyncio.run(_scenario())


def test_villa_rate_plan_pricing_compatibility():
    """Verify Lighthouse Villa integrates with existing seasonal/weekend Decimal pricing engine."""
    villa_rt_id = "rt-lighthouse-villa"
    plan = RatePlanRule(
        id="rp-peak",
        name="Coastal Weekend Uplift",
        room_type_id=villa_rt_id,
        start_date=date(2027, 1, 1),
        end_date=date(2027, 12, 31),
        days_of_week=(4, 5),  # Fri, Sat
        modifier_type="percent",
        modifier_value=Decimal("25"),
        priority=10,
    )
    quote = calculate_stay_quote(
        base_rate=Decimal("45000.00"),
        check_in=date(2027, 4, 9),   # Friday
        check_out=date(2027, 4, 11),  # Sunday (Fri + Sat)
        room_type_id=villa_rt_id,
        rate_plans=[plan],
        tax_rate_pct=Decimal("10.00"),
        tax_mode="exclusive",
    )
    assert quote.nights == 2
    assert quote.room_subtotal == Decimal("112500.00")  # 2 * (45000 * 1.25)
    assert quote.tax_amount == Decimal("11250.00")
    assert quote.total_amount == Decimal("123750.00")


def test_media_validation_signed_urls_and_local_storage_isolation(tmp_path, monkeypatch):
    """Test MIME sniffing, 5 MB limit, disk storage without DB blobs, and HMAC tamper checks."""
    monkeypatch.setenv("VORWIK_MEDIA_DIR", str(tmp_path))
    monkeypatch.setenv("VORWIK_DISABLE_S3_MEDIA", "1")

    raw_png, mime, ext = decode_and_validate_image_payload(data_uri=TINY_PNG_DATA_URI)
    assert raw_png == TINY_PNG_BYTES and mime == "image/png" and ext == "png"

    raw_jpg, mime_j, ext_j = decode_and_validate_image_payload(raw_bytes=TINY_JPEG_BYTES, declared_mime="image/jpeg")
    assert mime_j == "image/jpeg" and ext_j == "jpg"

    # Reject non-image / SVG script injection
    with pytest.raises(HTTPException) as bad_mime:
        decode_and_validate_image_payload(raw_bytes=b"<svg onload=alert(1)>", declared_mime="image/svg+xml")
    assert bad_mime.value.status_code == 415

    # Reject oversized payload (> 5 MB)
    with pytest.raises(HTTPException) as too_big:
        decode_and_validate_image_payload(raw_bytes=b"\x89PNG\r\n\x1a\n" + b"0" * (MAX_UPLOAD_BYTES + 10))
    assert too_big.value.status_code == 413

    async def _exercise_storage():
        pid = str(uuid4())
        org = str(uuid4())
        prop = str(uuid4())
        backend, key, signed_url = await store_accommodation_image(
            photo_id=pid,
            organization_id=org,
            property_id=prop,
            raw_bytes=TINY_PNG_BYTES,
            mime_type="image/png",
            ext="png",
        )
        assert backend == "local"
        assert (tmp_path / key).is_file()
        assert await load_accommodation_image(backend, key) == TINY_PNG_BYTES

        parsed = urlparse(signed_url)
        qs = parse_qs(parsed.query)
        exp = int(qs["exp"][0])
        sig = qs["sig"][0]
        assert verify_photo_signature(pid, org, prop, exp, sig) is True
        # Cross-tenant / wrong-property / expired tamper rejection
        assert verify_photo_signature(pid, "other-org", prop, exp, sig) is False
        assert verify_photo_signature(pid, org, "other-prop", exp, sig) is False
        assert verify_photo_signature(pid, org, prop, int(time.time()) - 10, sig) is False

        await delete_accommodation_image(backend, key)
        assert not (tmp_path / key).exists()

    asyncio.run(_exercise_storage())


def test_r1_router_endpoints_dormitory_crud_facilities_photos_and_tenant_isolation(tmp_path, monkeypatch):
    """Exercise real FastAPI r1_accommodations endpoints via HTTPX ASGITransport across two tenants."""
    monkeypatch.setenv("VORWIK_MEDIA_DIR", str(tmp_path))
    monkeypatch.setenv("VORWIK_DISABLE_S3_MEDIA", "1")

    r1_path = ROOT / "services" / "property-service" / "app" / "r1_accommodations.py"
    spec = importlib.util.spec_from_file_location("vorvik_test_r1_router", r1_path)
    assert spec and spec.loader
    r1_mod = importlib.util.module_from_spec(spec)
    sys.modules["vorvik_test_r1_router"] = r1_mod
    spec.loader.exec_module(r1_mod)

    async def _noop_cache(*_a, **_kw):
        return 0

    monkeypatch.setattr(r1_mod, "cache_delete_prefix", _noop_cache)

    state = SharedR1State()
    org_a = str(uuid4())
    prop_a = str(uuid4())
    org_b = str(uuid4())
    prop_b = str(uuid4())

    rt_std_id = str(uuid4())
    rt_hall_id = str(uuid4())
    rt_bed_id = str(uuid4())
    rt_villa_id = str(uuid4())
    std_room_id = str(uuid4())
    villa_room_id = str(uuid4())

    state.properties.extend(
        [
            {"id": prop_a, "organization_id": org_a, "slug": "thalsewana", "name": "Thalsewana Resort", "rooms_count": 2},
            {"id": prop_b, "organization_id": org_b, "slug": "other-hotel", "name": "Competitor Hotel", "rooms_count": 0},
        ]
    )
    state.room_types.extend(
        [
            {"id": rt_std_id, "organization_id": org_a, "property_id": prop_a, "code": "STD", "name": "Standard Room", "category": "standard_room", "base_rate": Decimal("12000"), "max_adults": 2, "max_children": 1, "bedroom_count": 1, "bed_config": "Queen Bed", "description": "Standard room"},
            {"id": rt_hall_id, "organization_id": org_a, "property_id": prop_a, "code": "DORM_HALL", "name": "Dormitory Hall", "category": "dormitory_hall", "base_rate": Decimal("25000"), "max_adults": 12, "max_children": 0, "bedroom_count": 1, "bed_config": "Shared Bunk Hall", "description": "Whole hall"},
            {"id": rt_bed_id, "organization_id": org_a, "property_id": prop_a, "code": "DORM_BED", "name": "Dormitory Bed", "category": "dormitory_bed", "base_rate": Decimal("3000"), "max_adults": 1, "max_children": 0, "bedroom_count": 1, "bed_config": "Single Bunk Bed", "description": "Single bed"},
            {"id": rt_villa_id, "organization_id": org_a, "property_id": prop_a, "code": "VILLA", "name": "Luxury Villa", "category": "villa", "base_rate": Decimal("48000"), "max_adults": 6, "max_children": 2, "bedroom_count": 3, "bed_config": "3 King Beds", "description": "Oceanfront villa"},
        ]
    )
    state.rooms.extend(
        [
            {"id": std_room_id, "organization_id": org_a, "property_id": prop_a, "room_type_id": rt_std_id, "room_key": "101", "room_number": "Room 101", "room_type": "Standard Room", "category": "standard_room", "parent_unit_id": None, "unit_name": "Room 101", "description": "", "floor": 1, "location_label": "Main Wing", "details": "", "occupancy": "Available", "housekeeping": "Inspected", "operational_status": "Available", "occupant_or_note": "Ready", "max_adults": 2, "max_children": 1, "total_capacity": 3, "bedroom_count": 1, "bed_config": "Queen Bed", "base_rate_override": None, "is_active": True},
            {"id": villa_room_id, "organization_id": org_a, "property_id": prop_a, "room_type_id": rt_villa_id, "room_key": "VILLALH", "room_number": "VILLA-LH", "room_type": "Luxury Villa", "category": "villa", "parent_unit_id": None, "unit_name": "Lighthouse Villa", "description": "3BR independent coastal villa", "floor": 1, "location_label": "Lighthouse Point", "details": "", "occupancy": "Available", "housekeeping": "Inspected", "operational_status": "Available", "occupant_or_note": "Ready", "max_adults": 6, "max_children": 2, "total_capacity": 8, "bedroom_count": 3, "bed_config": "3 King Beds", "base_rate_override": Decimal("50000"), "is_active": True},
        ]
    )

    test_app = FastAPI()
    test_app.include_router(r1_mod.router)

    async def _override_db():
        tx = StatefulR1Session(state)
        try:
            yield tx
        finally:
            tx._release_locks()

    test_app.dependency_overrides[r1_mod.get_db_session] = _override_db

    tok_a = create_access_token(
        user_id=str(uuid4()),
        email="mgr@thalsewana.lk",
        full_name="Resort Manager",
        organization_id=org_a,
        role="Manager",
        property_ids=[prop_a],
    )
    tok_b = create_access_token(
        user_id=str(uuid4()),
        email="intruder@other.lk",
        full_name="Other Manager",
        organization_id=org_b,
        role="Manager",
        property_ids=[prop_b],
    )
    headers_a = {"Authorization": f"Bearer {tok_a}", "X-Property-ID": prop_a}
    headers_b = {"Authorization": f"Bearer {tok_b}", "X-Property-ID": prop_b}

    async def _run_http():
        transport = httpx.ASGITransport(app=test_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            # 1. Configurable Dormitory Hall + 7 initial beds -> add 2 more (9 beds, never hardcoded to 5!)
            hall_resp = await client.post(
                "/api/v1/rooms/dormitories",
                headers=headers_a,
                json={
                    "hallNumber": "HALL-A",
                    "hallName": "Dormitory Hall A",
                    "hallRoomTypeId": rt_hall_id,
                    "bedRoomTypeId": rt_bed_id,
                    "bedCount": 7,
                    "bedPrefix": "Bed A",
                    "defaultBedType": "Bunk Bed",
                    "floor": 1,
                },
            )
            assert hall_resp.status_code == 201, hall_resp.text
            hall_data = hall_resp.json()
            assert hall_data["bedCount"] == 7

            add_beds = await client.post(
                "/api/v1/rooms/HALL-A/beds",
                headers=headers_a,
                json={"bedCount": 2, "bedPrefix": "Bed A"},
            )
            assert add_beds.status_code == 201, add_beds.text
            list_beds = await client.get("/api/v1/rooms/HALL-A/beds", headers=headers_a)
            assert list_beds.status_code == 200
            beds = list_beds.json()["beds"]
            assert len(beds) == 9

            # Edit bed name & operational status
            bed0 = beds[0]
            upd_bed = await client.patch(
                f"/api/v1/rooms/HALL-A/beds/{bed0['id']}",
                headers=headers_a,
                json={"bedName": "Bed A1 Window", "operationalStatus": "Cleaning"},
            )
            assert upd_bed.status_code == 200, upd_bed.text
            assert upd_bed.json()["operationalStatus"] == "Cleaning"

            # Deleting bed referenced by reservation must fail 409; deleting unreserved bed succeeds!
            state.reservations.append(
                {
                    "id": str(uuid4()),
                    "code": "VRV-9001",
                    "organization_id": org_a,
                    "property_id": prop_a,
                    "room_number": bed0["number"],
                    "guest_name": "Dorm Guest",
                    "check_in_date": date(2027, 11, 1),
                    "check_out_date": date(2027, 11, 3),
                    "dates_full": "Nov 01 - Nov 03",
                    "booking_status": "Confirmed",
                    "payment_status": "Paid",
                    "total_amount": Decimal("6000"),
                }
            )
            del_blocked = await client.delete(f"/api/v1/rooms/HALL-A/beds/{bed0['id']}", headers=headers_a)
            assert del_blocked.status_code == 409
            bed8 = beds[8]
            del_ok = await client.delete(f"/api/v1/rooms/HALL-A/beds/{bed8['id']}", headers=headers_a)
            assert del_ok.status_code == 200

            # 2. Facilities: seed defaults + create custom + inherit from type + exclude/include unit overrides
            facs_resp = await client.get("/api/v1/facilities", headers=headers_a)
            assert facs_resp.status_code == 200
            fac_list = facs_resp.json()
            assert len(fac_list) == len(DEFAULT_FACILITY_PRESETS)

            custom_fac = await client.post(
                "/api/v1/facilities",
                headers=headers_a,
                json={"name": "Lighthouse Rooftop Deck", "category": "Outdoor", "icon": "balcony"},
            )
            assert custom_fac.status_code == 201, custom_fac.text
            custom_fid = custom_fac.json()["id"]
            wifi_fid = next(f["id"] for f in fac_list if f["code"] == "WIFI")
            ac_fid = next(f["id"] for f in fac_list if f["code"] == "AIR_CONDITIONING")

            # Assign Wi-Fi + AC to Luxury Villa type, then exclude AC & add Rooftop Deck on Lighthouse Villa unit
            rt_fac_resp = await client.put(
                f"/api/v1/room-types/{rt_villa_id}/facilities",
                headers=headers_a,
                json={"facilityIds": [wifi_fid, ac_fid]},
            )
            assert rt_fac_resp.status_code == 200
            unit_fac_resp = await client.put(
                "/api/v1/rooms/VILLALH/facilities",
                headers=headers_a,
                json={"includeFacilityIds": [custom_fid], "excludeFacilityIds": [ac_fid]},
            )
            assert unit_fac_resp.status_code == 200

            details_resp = await client.get("/api/v1/accommodations/VILLALH/details", headers=headers_a)
            assert details_resp.status_code == 200
            details_json = details_resp.json()
            effective_names = {f["name"] for f in details_json["facilities"]}
            assert "Wi-Fi" in effective_names
            assert "Lighthouse Rooftop Deck" in effective_names
            assert "Air Conditioning" not in effective_names

            # Dormitory hall details include child beds & child reservations
            hall_details = await client.get("/api/v1/accommodations/HALL-A/details", headers=headers_a)
            assert hall_details.status_code == 200
            assert len(hall_details.json()["beds"]) == 8
            assert any(r["code"] == "VRV-9001" for r in hall_details.json()["reservations"])

            # 3. Operational status update + audit history
            st_resp = await client.patch(
                "/api/v1/rooms/101/status",
                headers=headers_a,
                json={"operationalStatus": "Cleaning"},
            )
            assert st_resp.status_code == 200
            assert len(state.status_history) >= 2  # Bed A1 + Room 101

            # 4. Overview Summary counts match dynamically (1 std room, 1 hall, 8 beds remaining, 1 villa)
            sum_resp = await client.get("/api/v1/accommodations/summary", headers=headers_a)
            assert sum_resp.status_code == 200
            summary = sum_resp.json()
            assert summary["totalStandardRooms"] == 1
            assert summary["totalDormitoryHalls"] == 1
            assert summary["totalDormitoryBeds"] == 8
            assert summary["totalVillas"] == 1

            # 4b. Marking Dormitory Hall A Blocked (OOO) must cascade Blocked to ALL its beds & summary metrics!
            hall_ooo = await client.patch(
                "/api/v1/rooms/HALL-A/status",
                headers=headers_a,
                json={"operationalStatus": "Out of Order"},
            )
            assert hall_ooo.status_code == 200

            beds_when_hall_ooo = await client.get("/api/v1/rooms/HALL-A/beds", headers=headers_a)
            assert beds_when_hall_ooo.status_code == 200
            assert all(b["operationalStatus"] == "Blocked" for b in beds_when_hall_ooo.json()["beds"])

            bed1_details = await client.get(f"/api/v1/accommodations/{beds[1]['id']}/details", headers=headers_a)
            assert bed1_details.status_code == 200
            assert bed1_details.json()["operationalStatus"] == "Blocked"

            sum_ooo = (await client.get("/api/v1/accommodations/summary", headers=headers_a)).json()
            assert sum_ooo["maintenanceOrOooUnits"] == 9  # 1 hall + 8 beds
            assert sum_ooo["availableUnits"] == 1  # only Lighthouse Villa (Room 101 is Cleaning)

            # Cannot mark a single bed Available while its parent hall is Out of Order
            blocked_bed_avail = await client.patch(
                f"/api/v1/rooms/HALL-A/beds/{beds[1]['id']}",
                headers=headers_a,
                json={"operationalStatus": "Available"},
            )
            assert blocked_bed_avail.status_code == 409

            # Returning Hall-A to Available restores non-restricted child beds cleanly
            hall_restore = await client.patch(
                "/api/v1/rooms/HALL-A/status",
                headers=headers_a,
                json={"operationalStatus": "Available"},
            )
            assert hall_restore.status_code == 200
            beds_restored = (await client.get("/api/v1/rooms/HALL-A/beds", headers=headers_a)).json()["beds"]
            assert beds_restored[1]["operationalStatus"] == "Available"
            assert beds_restored[0]["operationalStatus"] == "Cleaning"  # preserved Bed A1's own Cleaning status!

            # 5. Photo upload validation (415 invalid MIME), valid upload, reorder, primary toggle, signed fetch & cross-tenant isolation
            bad_upload = await client.post(
                "/api/v1/accommodations/photos",
                headers=headers_a,
                json={
                    "roomId": villa_room_id,
                    "dataUri": "data:image/svg+xml;base64," + base64.b64encode(b"<svg/>").decode("ascii"),
                    "caption": "Bad SVG",
                },
            )
            assert bad_upload.status_code == 415

            p1 = await client.post(
                "/api/v1/accommodations/photos",
                headers=headers_a,
                json={"roomId": villa_room_id, "dataUri": TINY_PNG_DATA_URI, "caption": "Exterior", "isPrimary": False},
            )
            p2 = await client.post(
                "/api/v1/accommodations/photos",
                headers=headers_a,
                json={"roomId": villa_room_id, "dataUri": TINY_PNG_DATA_URI, "caption": "Sunset Deck", "isPrimary": True},
            )
            assert p1.status_code == 201 and p2.status_code == 201
            p1_id = p1.json()["id"]
            p2_id = p2.json()["id"]

            # Reorder
            ro = await client.put(
                "/api/v1/accommodations/photos/reorder",
                headers=headers_a,
                json={"photoIds": [p1_id, p2_id]},
            )
            assert ro.status_code == 200

            # Fetch via HMAC signed URL works without Bearer header; tampered signature is rejected 403!
            signed_path = p2.json()["url"]
            ok_img = await client.get(signed_path)
            assert ok_img.status_code == 200
            assert ok_img.content == TINY_PNG_BYTES

            tampered = await client.get(signed_path[:-4] + "0000")
            assert tampered.status_code == 403

            # Cross-tenant isolation: Org B cannot read/update/delete Org A's photos or room details!
            b_get_file = await client.get(f"/api/v1/accommodations/photos/{p1_id}/file", headers=headers_b)
            assert b_get_file.status_code in (403, 404)

            b_patch = await client.patch(
                f"/api/v1/accommodations/photos/{p1_id}",
                headers=headers_b,
                json={"caption": "Hacked"},
            )
            assert b_patch.status_code in (403, 404)

            b_del = await client.delete(f"/api/v1/accommodations/photos/{p1_id}", headers=headers_b)
            assert b_del.status_code in (403, 404)

            b_details = await client.get("/api/v1/accommodations/VILLALH/details", headers=headers_b)
            assert b_details.status_code in (403, 404)

            # Owner can cleanly delete photo & remove stored disk file
            del_photo = await client.delete(f"/api/v1/accommodations/photos/{p1_id}", headers=headers_a)
            assert del_photo.status_code == 200

    asyncio.run(_run_http())
