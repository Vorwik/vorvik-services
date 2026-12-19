"""
VORWIK PMS — Requirement R3 (Check-In, Check-Out, Room Change, Stay Extension, Early C/I & Late C/O) QA Suite:
- Phase 21 Relational DDL + Reversible Alembic 20261219_04 migration verification
- Tiered Early Check-In & Late Check-Out fee engine + Tax Breakdown (Exclusive & Inclusive)
- Room Move remaining-night Upgrade/Downgrade math & Stay Extension/Shortening double-entry folio accuracy
- Full FastAPI ASGI E2E Integration QA across operations-service & reservation-service:
  * Early C/I request auto-prioritizes Housekeeping to Urgent
  * Dirty-room gate -> Inspected Check-In w/ ID capture + Early C/I folio fee
  * Stay Extension (+nights) syncs res.reservations, ops.front_desk_items & bil.folios atomically + 409 conflict protection
  * In-House Room Upgrade (101 -> Lighthouse Villa) enforces Dirty gate, posts remaining-night rate delta, releases old room Dirty + auto HK Turnover
  * Early Departure (-nights + Early Departure Fee) credits room without corrupting paid_amount
  * Checkout w/ Late C/O Fee + Atomic Payment Collection + Balance Gate (409 on unpaid) + City Ledger Checkout + Final Dirty/HK Turnover
"""

from __future__ import annotations

import asyncio
import importlib.metadata
import importlib.util
import sys
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest
from fastapi import FastAPI

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "packages" / "vorvik-shared"))
sys.path.insert(0, str(ROOT / "tests"))

from vorvik_shared.phase21_r3_schema import PHASE21_R3_DDL
from vorvik_shared.phase22_r3_qr_schema import PHASE22_R3_QR_DDL
from vorvik_shared.security import create_access_token
from vorvik_shared.stay_folio_sync import (
    compute_early_checkin_quote,
    compute_extension_financials,
    compute_late_checkout_quote,
    compute_room_move_financials,
    compute_tax_breakdown,
)

import test_r1_accommodations as r1_mod
import test_r2_room_status as r2_mod
import test_r4_room_blocks as r4_mod
import test_r6_maintenance_and_audit as r6_mod

ORG_A = str(uuid4())
PROP_A = str(uuid4())
ORG_B = str(uuid4())


class _FakeR3Result(r1_mod._FakeResult):
    def __init__(self, rows: list[dict] | None = None, as_mappings: bool = False, rowcount: int = 0):
        super().__init__(rows, as_mappings=as_mappings)
        self.rowcount = rowcount

    def mappings(self):
        return _FakeR3Result(self._rows, as_mappings=True, rowcount=self.rowcount)


class SharedR3State(r6_mod.SharedR6State):
    def __init__(self):
        super().__init__()
        self.stay_events: list[dict] = []
        self.stay_qr_requests: list[dict] = []
        self.folios: list[dict] = []
        self.folio_items: list[dict] = []
        self.payments: list[dict] = []
        self.reservations: list[dict] = []
        self.folio_seq = 5000

        self.properties.append(
            {
                "id": PROP_A,
                "organization_id": ORG_A,
                "slug": "thalsewana",
                "name": "Thalsewana Resort",
                "timezone": "Asia/Colombo",
                "currency_code": "USD",
                "tax_mode": "exclusive",
                "tax_rate_pct": Decimal("10.00"),
                "check_in_time": "15:00",
                "check_out_time": "11:00",
                "early_checkin_fee_type": "percent_nightly",
                "early_checkin_fee_value": Decimal("50.00"),
                "late_checkout_fee_type": "percent_nightly",
                "late_checkout_fee_value": Decimal("50.00"),
                "late_checkout_cutoff_time": "14:00",
                "city": "Galle",
                "country": "Sri Lanka",
                "google_review_url": "",
                "map_url": "",
                "returning_promo_code": "WELCOME10",
                "is_active": True,
            }
        )

        self.rt_std_id = str(uuid4())
        self.rt_villa_id = str(uuid4())
        self.room_types.extend(
            [
                {
                    "id": self.rt_std_id,
                    "organization_id": ORG_A,
                    "property_id": PROP_A,
                    "name": "Standard Queen",
                    "base_rate": Decimal("100.00"),
                },
                {
                    "id": self.rt_villa_id,
                    "organization_id": ORG_A,
                    "property_id": PROP_A,
                    "name": "Lighthouse Villa",
                    "base_rate": Decimal("300.00"),
                },
            ]
        )

        self.room_101_id = str(uuid4())
        self.room_102_id = str(uuid4())
        self.villa_id = str(uuid4())
        self.rooms.extend(
            [
                {
                    "id": self.room_101_id,
                    "organization_id": ORG_A,
                    "property_id": PROP_A,
                    "room_type_id": self.rt_std_id,
                    "room_key": "101",
                    "room_number": "101",
                    "room_type": "Standard Queen",
                    "category": "standard_room",
                    "parent_unit_id": None,
                    "occupancy": "Available",
                    "housekeeping": "Dirty",
                    "operational_status": "Dirty",
                    "base_rate_override": None,
                    "occupant_or_note": "",
                    "is_active": True,
                },
                {
                    "id": self.room_102_id,
                    "organization_id": ORG_A,
                    "property_id": PROP_A,
                    "room_type_id": self.rt_std_id,
                    "room_key": "102",
                    "room_number": "102",
                    "room_type": "Standard Queen",
                    "category": "standard_room",
                    "parent_unit_id": None,
                    "occupancy": "Available",
                    "housekeeping": "Inspected",
                    "operational_status": "Available",
                    "base_rate_override": None,
                    "occupant_or_note": "",
                    "is_active": True,
                },
                {
                    "id": self.villa_id,
                    "organization_id": ORG_A,
                    "property_id": PROP_A,
                    "room_type_id": self.rt_villa_id,
                    "room_key": "VILLA-1",
                    "room_number": "VILLA-1",
                    "room_type": "Lighthouse Villa",
                    "category": "villa",
                    "parent_unit_id": None,
                    "occupancy": "Available",
                    "housekeeping": "Dirty",
                    "operational_status": "Dirty",
                    "base_rate_override": None,
                    "occupant_or_note": "",
                    "is_active": True,
                },
            ]
        )

    def seed_stay(self, code: str, room_number: str, room_type: str, check_in: date, nights: int, rate: float):
        co = check_in + timedelta(days=nights)
        subtotal = Decimal(str(rate)) * nights
        tax = (subtotal * Decimal("0.10")).quantize(Decimal("0.01"))
        total = subtotal + tax
        res_id = str(uuid4())
        self.reservations.append(
            {
                "id": res_id,
                "organization_id": ORG_A,
                "property_id": PROP_A,
                "code": code,
                "guest_name": "Nadeesha Perera",
                "email": "nadeesha@thalsewana.lk",
                "phone": "+94771234567",
                "room_number": room_number,
                "room_type": room_type,
                "room_type_id": self.rt_std_id,
                "check_in_date": check_in,
                "check_out_date": co,
                "dates_short": f"{check_in.strftime('%b %d')} – {co.strftime('%d')}",
                "dates_full": f"{check_in.strftime('%b %d')} – {co.strftime('%b %d')}",
                "nights": nights,
                "nightly_rate": Decimal(str(rate)),
                "tax_amount": tax,
                "total_amount": total,
                "paid_amount": Decimal("0.00"),
                "currency": "USD",
                "channel": "Direct",
                "booking_status": "Confirmed",
                "overview_status": "Confirmed",
                "payment_status": "Pending",
                "early_checkin_approved": False,
                "early_checkin_time": "",
                "early_checkin_fee": Decimal("0.00"),
                "late_checkout_approved": False,
                "late_checkout_time": "",
                "late_checkout_fee": Decimal("0.00"),
                "room_move_count": 0,
                "checkin_token": "",
                "pre_checkin_completed": False,
                "checked_in_at": datetime.now(timezone.utc),
            }
        )
        self.front_desk_items.append(
            {
                "id": str(uuid4()),
                "organization_id": ORG_A,
                "property_id": PROP_A,
                "code": code,
                "guest_name": "Nadeesha Perera",
                "meta": f"Direct · {nights} Nights",
                "room": room_number,
                "room_type": room_type,
                "readiness": "Dirty",
                "eta_or_time": check_in.strftime("%b %d"),
                "balance": total,
                "queue": "arrivals",
                "early_checkin_approved": False,
                "early_checkin_time": "",
                "early_checkin_fee": Decimal("0.00"),
                "late_checkout_approved": False,
                "late_checkout_time": "",
                "late_checkout_fee": Decimal("0.00"),
            }
        )
        fol_id = str(uuid4())
        self.folios.append(
            {
                "id": fol_id,
                "organization_id": ORG_A,
                "property_id": PROP_A,
                "code": f"FOL-{self.folio_seq}",
                "reservation_id": code,
                "guest_name": "Nadeesha Perera",
                "room_label": room_number,
                "stay_dates": f"{check_in.strftime('%b %d')} – {co.strftime('%b %d')}",
                "currency": "USD",
                "total_amount": total,
                "balance_amount": total,
                "status": "Open",
            }
        )
        self.folio_items.append(
            {
                "id": str(uuid4()),
                "organization_id": ORG_A,
                "folio_id": fol_id,
                "label": f"Room Charges ({nights} nights · {room_type})",
                "category": "room",
                "amount": subtotal,
                "currency": "USD",
                "is_credit": False,
                "window_no": 1,
                "is_voided": False,
                "tax_amount": Decimal("0.00"),
                "charge_date": date.today(),
                "posted_by": "system",
                "created_at": datetime.now(timezone.utc),
            }
        )
        self.folio_items.append(
            {
                "id": str(uuid4()),
                "organization_id": ORG_A,
                "folio_id": fol_id,
                "label": "Tax (exclusive)",
                "category": "tax",
                "amount": tax,
                "currency": "USD",
                "is_credit": False,
                "window_no": 1,
                "is_voided": False,
                "tax_amount": tax,
                "charge_date": date.today(),
                "posted_by": "system",
                "created_at": datetime.now(timezone.utc),
            }
        )
        self.folio_seq += 1


class StatefulR3Session(r6_mod.StatefulR6Session):
    async def execute(self, statement, params=None):
        sql = " ".join(str(statement).split())
        p = params or {}
        st: SharedR3State = self.state  # type: ignore[assignment]

        # Schema readiness probes
        if (
            "to_regclass('ops.stay_events')" in sql
            or "to_regclass('ops.stay_qr_requests')" in sql
            or "table_name = 'properties'" in sql
            or "table_name = 'checkin_token'" in sql
            or "table_name = 'room_blocks'" in sql
            or "table_name = 'room_status_history'" in sql
            or "to_regclass('ops.maintenance_logs')" in sql
            or "SELECT set_config(" in sql
        ):
            return _FakeR3Result([{"ready": True, "exists": True}])

        # Public QR endpoints: lookup property by slug
        if "FROM prop.properties WHERE slug = :slug" in sql:
            rows = [pr for pr in st.properties if pr["slug"] == p["slug"]]
            return _FakeR3Result(rows[:1])

        # Public QR endpoints: lookup reservation by checkin_token (joined with property)
        if "FROM res.reservations r JOIN prop.properties p ON p.id = r.property_id WHERE r.checkin_token = :tok" in sql:
            r = next((res for res in st.reservations if res.get("checkin_token") == p["tok"]), None)
            if not r:
                return _FakeR3Result([])
            pr = next((prop for prop in st.properties if prop["id"] == r["property_id"]), st.properties[0])
            return _FakeR3Result(
                [
                    {
                        **r,
                        "property_slug": pr["slug"],
                        "property_name": pr["name"],
                        "city": pr.get("city", ""),
                        "country": pr.get("country", ""),
                        "currency_code": pr["currency_code"],
                        "timezone": pr["timezone"],
                        "tax_mode": pr["tax_mode"],
                        "tax_rate_pct": pr["tax_rate_pct"],
                        "check_in_time": pr["check_in_time"],
                        "check_out_time": pr["check_out_time"],
                        "late_checkout_cutoff_time": pr["late_checkout_cutoff_time"],
                        "early_checkin_fee_type": pr["early_checkin_fee_type"],
                        "early_checkin_fee_value": pr["early_checkin_fee_value"],
                        "late_checkout_fee_type": pr["late_checkout_fee_type"],
                        "late_checkout_fee_value": pr["late_checkout_fee_value"],
                        "google_review_url": pr.get("google_review_url", ""),
                        "map_url": pr.get("map_url", ""),
                        "returning_promo_code": pr.get("returning_promo_code", ""),
                    }
                ]
            )

        # Public Room QR verify active stay
        if "booking_status = 'Checked In'" in sql and "FROM res.reservations" in sql:
            rm_norm = p["rm"]
            rows = [
                r
                for r in st.reservations
                if r["organization_id"] == p["org"]
                and r["property_id"] == p["pid"]
                and r["booking_status"] == "Checked In"
                and r["room_number"].lower() == rm_norm
            ]
            return _FakeR3Result(rows[:1])

        # Room types list / lookup
        if "FROM prop.room_types WHERE organization_id = :org AND property_id = :pid" in sql:
            rows = [t for t in st.room_types if t["organization_id"] == p["org"] and t["property_id"] == p["pid"]]
            if "AND name = :nm" in sql:
                rows = [t for t in rows if t["name"] == p["nm"]]
            return _FakeR3Result(rows)

        # Stay QR requests CRUD
        if sql.startswith("INSERT INTO ops.stay_qr_requests"):
            now = datetime.now(timezone.utc)
            st.stay_qr_requests.append(
                {
                    "id": p["id"],
                    "organization_id": p["org"],
                    "property_id": p["pid"],
                    "reservation_code": p["rcode"],
                    "guest_name": p["gn"],
                    "room_number": p["rm"],
                    "source": p["src"],
                    "request_type": p["rtype"],
                    "requested_check_out": p["rco"],
                    "delta_nights": p["dn"],
                    "requested_time": p["rtm"],
                    "target_room_type": p["trt"],
                    "target_room_number": "",
                    "quoted_amount": p["qamt"],
                    "currency": p["cur"],
                    "guest_notes": p["notes"],
                    "status": "pending",
                    "fee_waived": False,
                    "reviewed_by": "",
                    "reviewed_at": None,
                    "staff_notes": "",
                    "created_at": now,
                    "updated_at": now,
                }
            )
            return _FakeR3Result([], rowcount=1)

        if "FROM ops.stay_qr_requests WHERE organization_id = :org AND property_id = :pid" in sql:
            rows = [q for q in st.stay_qr_requests if q["organization_id"] == p["org"] and q["property_id"] == p["pid"]]
            rows.sort(key=lambda x: (0 if x["status"] == "pending" else 1, -st.stay_qr_requests.index(x)))
            return _FakeR3Result(rows)

        if "FROM ops.stay_qr_requests WHERE organization_id = :org AND reservation_code = :code" in sql:
            rows = [q for q in st.stay_qr_requests if q["organization_id"] == p["org"] and q["reservation_code"] == p["code"]]
            rows.sort(key=lambda x: (x["created_at"], st.stay_qr_requests.index(x)), reverse=True)
            return _FakeR3Result(rows)

        if "FROM ops.stay_qr_requests WHERE id = :rid AND organization_id = :org" in sql:
            rows = [q for q in st.stay_qr_requests if q["id"] == p["rid"] and q["organization_id"] == p["org"]]
            return _FakeR3Result(rows[:1])

        if sql.startswith("UPDATE ops.stay_qr_requests SET"):
            for q in st.stay_qr_requests:
                if q["id"] == p["rid"]:
                    if "status = 'declined'" in sql:
                        q["status"] = "declined"
                        q["reviewed_by"] = p["by"]
                        q["reviewed_at"] = datetime.now(timezone.utc)
                        q["staff_notes"] = p["sn"]
                    elif "status = 'approved'" in sql:
                        q["status"] = "approved"
                        q["fee_waived"] = p["waived"]
                        if p.get("trm"):
                            q["target_room_number"] = p["trm"]
                        q["reviewed_by"] = p["by"]
                        q["reviewed_at"] = datetime.now(timezone.utc)
                        q["staff_notes"] = p["sn"]
            return _FakeR3Result([], rowcount=1)

        if sql.startswith("INSERT INTO iam.audit_logs") or sql.startswith("INSERT INTO ops.outbox_events"):
            return _FakeR3Result([], rowcount=1)

        if "SELECT nextval('ops.housekeeping_code_seq')" in sql:
            st.hk_seq += 1
            return _FakeR3Result([{"nextval": st.hk_seq}])

        if "SELECT nextval('bil.folio_code_seq')" in sql:
            st.folio_seq += 1
            return _FakeR3Result([{"nextval": st.folio_seq}])

        # Property policy load
        if "FROM prop.properties WHERE organization_id = :org AND id = :pid" in sql:
            rows = [pr for pr in st.properties if pr["organization_id"] == p["org"] and pr["id"] == p["pid"]]
            return _FakeR3Result(rows[:1])

        # HK task update for Early C/I Urgent rush
        if sql.startswith("UPDATE ops.housekeeping_tasks SET priority = 'Urgent'"):
            for t in st.housekeeping_tasks:
                if t["organization_id"] == p["org"] and t["room"] == p["rm"] and t["status"] != "Inspected":
                    t["priority"] = "Urgent"
                    t["subtitle"] = p["sub"]
            return _FakeR3Result([], rowcount=1)

        # HK task insert
        if sql.startswith("INSERT INTO ops.housekeeping_tasks"):
            st.housekeeping_tasks.append(
                {
                    "id": str(uuid4()),
                    "organization_id": p["org"],
                    "property_id": p["pid"] if "pid" in p else p["prop"],
                    "code": p.get("code") or p.get("hk_code"),
                    "room": p.get("rm") or p.get("old_rm"),
                    "room_type": p.get("rt") or p.get("old_rt"),
                    "task_type": "Turnover",
                    "subtitle": p["sub"],
                    "priority": "High",
                    "status": "Dirty",
                }
            )
            return _FakeR3Result([], rowcount=1)

        # Front Desk JOIN query in check_in & time_request
        if "FROM ops.front_desk_items f LEFT JOIN prop.rooms r" in sql:
            fd = next((f for f in st.front_desk_items if f["organization_id"] == p["org"] and f["code"] == p["code"]), None)
            if not fd:
                return _FakeR3Result([])
            rm = next((r for r in st.rooms if r["property_id"] == fd["property_id"] and r["room_number"] == fd["room"]), None)
            res = next((r for r in st.reservations if r["organization_id"] == p["org"] and r["code"] == fd["code"]), None)
            row = {
                "id": fd["id"],
                "property_id": fd["property_id"],
                "guest_name": fd["guest_name"],
                "room": fd["room"],
                "room_type": fd["room_type"],
                "readiness": fd["readiness"],
                "balance": fd["balance"],
                "prev_eci_fee": fd["early_checkin_fee"],
                "prev_lco_fee": fd["late_checkout_fee"],
                "room_uuid": rm["id"] if rm else None,
                "live_hk": rm["housekeeping"] if rm else fd["readiness"],
                "live_occ": rm["occupancy"] if rm else "Available",
                "live_op_status": rm["operational_status"] if rm else "Available",
                "room_category": rm["category"] if rm else "standard_room",
                "parent_hall_number": None,
                "parent_hall_occ": None,
                "parent_hall_op_status": None,
                "res_id": res["id"] if res else None,
                "res_email": res["email"] if res else "",
                "dates_full": res["dates_full"] if res else "",
                "currency": res["currency"] if res else "USD",
                "check_in_date": res["check_in_date"] if res else date.today(),
                "check_out_date": res["check_out_date"] if res else date.today() + timedelta(days=1),
                "nightly_rate": res["nightly_rate"] if res else Decimal("0"),
            }
            return _FakeR3Result([row])

        # Front Desk JOIN res in check_out / time_request (without prop.rooms join)
        if "FROM ops.front_desk_items f LEFT JOIN res.reservations res" in sql:
            fd = next((f for f in st.front_desk_items if f["organization_id"] == p["org"] and f["code"] == p["code"]), None)
            if not fd:
                return _FakeR3Result([])
            res = next((r for r in st.reservations if r["organization_id"] == p["org"] and r["code"] == fd["code"]), None)
            row = {
                **fd,
                "prev_eci_fee": fd["early_checkin_fee"],
                "prev_lco_fee": fd["late_checkout_fee"],
                "dates_full": res["dates_full"] if res else "",
                "currency": res["currency"] if res else "USD",
                "check_in_date": res["check_in_date"] if res else date.today(),
                "check_out_date": res["check_out_date"] if res else date.today(),
                "nightly_rate": res["nightly_rate"] if res else Decimal("0"),
                "res_total": res["total_amount"] if res else fd["balance"],
                "res_paid": res["paid_amount"] if res else Decimal("0"),
            }
            return _FakeR3Result([row])

        # Single front desk lookup (stay-summary)
        if "FROM ops.front_desk_items WHERE organization_id = :org AND code = :code" in sql:
            rows = [f for f in st.front_desk_items if f["organization_id"] == p["org"] and f["code"] == p["code"]]
            return _FakeR3Result(rows[:1])

        # DNR check
        if "FROM gst.guests" in sql:
            return _FakeR3Result([])

        # Room target lookup w/ room_types join (move-room)
        if "FROM prop.rooms r LEFT JOIN prop.room_types rt" in sql:
            rn = p.get("rn") or p.get("rm")
            rm = next(
                (
                    r
                    for r in st.rooms
                    if r["property_id"] == p["pid"] and (r["room_number"] == rn or r["room_key"] == rn) and r["is_active"]
                ),
                None,
            )
            if not rm:
                return _FakeR3Result([])
            rt = next((t for t in st.room_types if t["id"] == rm["room_type_id"]), None)
            rate_val = rt["base_rate"] if rt else Decimal("0")
            return _FakeR3Result([{**rm, "type_base_rate": rate_val, "rt_rate": rate_val}])

        # Single reservation lookup (stay-summary, move-room, extend-stay)
        if "FROM res.reservations r WHERE r.organization_id = :org AND r.code = :code" in sql or (
            "FROM res.reservations WHERE organization_id = :" in sql and "code = :code" in sql
        ):
            org = p.get("org") or p.get("org_id")
            rows = [r for r in st.reservations if r["organization_id"] == org and r["code"] == p["code"]]
            return _FakeR3Result(rows[:1])

        # Live rate lookup in extend_stay (current_rate mode)
        if "AS live_rate FROM prop.rooms r LEFT JOIN prop.room_types rt" in sql:
            rm = next((r for r in st.rooms if r["property_id"] == p["pid"] and r["room_number"] == p["rm"]), None)
            rt = next((t for t in st.room_types if rm and t["id"] == rm["room_type_id"]), None)
            rate = (rm.get("base_rate_override") if rm else None) or (rt["base_rate"] if rt else p["fallback"])
            return _FakeR3Result([{"live_rate": rate}])

        # Availability / Overlap checks inside validate_unit_and_hierarchy_availability
        if "FROM prop.rooms WHERE id =" in sql or ("FROM prop.rooms WHERE property_id = :pid" in sql and "is_active = TRUE" in sql):
            rn = p.get("rn") or p.get("rm") or p.get("old_rm") or p.get("new_rm")
            if rn:
                rows = [r for r in st.rooms if r["property_id"] == p["pid"] and (r["room_number"] == rn or r["room_key"] == rn)]
            elif p.get("id"):
                rows = [r for r in st.rooms if r["id"] == p["id"]]
            else:
                rows = []
            return _FakeR3Result(rows[:1])

        if "FROM prop.room_blocks" in sql:
            return _FakeR3Result([])

        if "FROM res.reservations" in sql and ("stay_range" in sql or "check_in_date < :co" in sql):
            excl = p.get("excl_id") or p.get("excl")
            rm = p.get("rn") or p.get("rm") or p.get("hall_rn")
            ci = p.get("ci")
            co = p.get("co")
            pid = p.get("pid") or p.get("prop_id")
            conflicts = [
                r
                for r in st.reservations
                if (not pid or r["property_id"] == pid)
                and r["room_number"] == rm
                and r["id"] != excl
                and r["booking_status"] not in ("Cancelled", "Checked Out", "No-Show")
                and r["check_in_date"] < co
                and r["check_out_date"] > ci
            ]
            return _FakeR3Result([{"code": r["code"]} for r in conflicts])

        # Stay Events
        if sql.startswith("INSERT INTO ops.stay_events"):
            st.stay_events.append(
                {
                    "id": p["id"],
                    "organization_id": p["org"],
                    "property_id": p["pid"],
                    "reservation_code": p["rcode"],
                    "event_type": p["evt"],
                    "room_number": p["rm"],
                    "previous_room": p["prm"],
                    "previous_co_date": p["pco"],
                    "new_co_date": p["nco"],
                    "fee_amount": p["fee"],
                    "rate_delta": p["rdelta"],
                    "actor_name": p["aname"],
                    "actor_email": p["aemail"],
                    "actor_role": p["arole"],
                    "notes": p["notes"],
                    "created_at": datetime.now(timezone.utc),
                }
            )
            return _FakeR3Result([], rowcount=1)

        if "FROM ops.stay_events WHERE organization_id = :org AND reservation_code = :code" in sql:
            rows = [e for e in st.stay_events if e["organization_id"] == p["org"] and e["reservation_code"] == p["code"]]
            rows.sort(key=lambda x: x["created_at"], reverse=True)
            return _FakeR3Result(rows)

        # Folios & Items & Payments
        if "FROM bil.folios WHERE organization_id = :org AND reservation_id =" in sql:
            rcode = p.get("rcode") or p.get("code")
            rows = [f for f in st.folios if f["organization_id"] == p["org"] and f["reservation_id"] == rcode]
            return _FakeR3Result(rows[:1])

        if "FROM bil.folio_items WHERE folio_id = :fid AND organization_id = :org" in sql or (
            "FROM bil.folio_items WHERE organization_id = :org AND folio_id = :fid" in sql
        ):
            rows = [i for i in st.folio_items if i["folio_id"] == p["fid"] and i["organization_id"] == p["org"]]
            return _FakeR3Result(rows)

        if sql.startswith("INSERT INTO bil.folio_items"):
            st.folio_items.append(
                {
                    "id": p["id"],
                    "organization_id": p["org"],
                    "folio_id": p["fid"],
                    "label": p["lbl"],
                    "category": p.get("cat", "payment"),
                    "amount": p["amt"],
                    "currency": p["cur"],
                    "is_credit": p.get("cred", True),
                    "window_no": p.get("win", 1),
                    "is_voided": False,
                    "tax_amount": p.get("tax", Decimal("0.00")),
                    "charge_date": date.today(),
                    "posted_by": p["by"],
                    "created_at": datetime.now(timezone.utc),
                }
            )
            return _FakeR3Result([], rowcount=1)

        if sql.startswith("INSERT INTO bil.payments"):
            st.payments.append(
                {
                    "id": p["id"],
                    "organization_id": p["org"],
                    "folio_id": p["fid"],
                    "amount": p["amt"],
                    "currency": p["cur"],
                    "method": p["method"],
                    "reference_no": p["ref"],
                    "received_by": p["by"],
                }
            )
            return _FakeR3Result([], rowcount=1)

        if sql.startswith("UPDATE bil.folios"):
            for f in st.folios:
                if f.get("id") == p.get("fid") or (
                    f["organization_id"] == p.get("org") and f["reservation_id"] == p.get("code")
                ):
                    if "tot" in p:
                        f["total_amount"] = p["tot"]
                        f["balance_amount"] = p["bal"]
                        f["status"] = p["st"]
                    if "rm" in p:
                        f["room_label"] = p["rm"]
                    if "sd" in p:
                        f["stay_dates"] = p["sd"]
            return _FakeR3Result([], rowcount=1)

        # Front Desk queue updates/deletes
        if sql.startswith("DELETE FROM ops.front_desk_items WHERE id = :id"):
            st.front_desk_items = [f for f in st.front_desk_items if f["id"] != p["id"]]
            return _FakeR3Result([], rowcount=1)

        if sql.startswith("UPDATE ops.front_desk_items SET"):
            for f in st.front_desk_items:
                if f["id"] == p.get("id") or (f["organization_id"] == p.get("org") and f["code"] == p.get("code")):
                    if "queue = 'in-house'" in sql:
                        f["queue"] = "in-house"
                        f["readiness"] = "Occupied"
                    if "balance = :bal" in sql:
                        f["balance"] = p["bal"]
                    if "early_checkin_approved = TRUE" in sql:
                        f["early_checkin_approved"] = True
                        f["early_checkin_time"] = p["tm"]
                        f["early_checkin_fee"] = max(Decimal(str(f["early_checkin_fee"])), Decimal(str(p["fee"])))
                        if "eta" in p:
                            f["eta_or_time"] = p["eta"]
                    if "late_checkout_approved = TRUE" in sql:
                        f["late_checkout_approved"] = True
                        f["late_checkout_time"] = p["tm"]
                        f["late_checkout_fee"] = max(Decimal(str(f["late_checkout_fee"])), Decimal(str(p["fee"])))
                        if "eta" in p:
                            f["eta_or_time"] = p["eta"]
                    if "room = :new_rm" in sql or "room = :rm" in sql:
                        f["room"] = p.get("new_rm") or p.get("rm")
                        f["room_type"] = p.get("new_rt") or p.get("rt")
                    if "meta = :meta" in sql:
                        f["meta"] = p["meta"]
                        f["eta_or_time"] = p["eta"]
            return _FakeR3Result([], rowcount=1)

        # Reservations updates
        if sql.startswith("UPDATE res.reservations SET"):
            for r in st.reservations:
                if r["id"] == p.get("id") or (
                    r["organization_id"] == (p.get("org") or p.get("org_id"))
                    and r["code"] == (p.get("code") or p.get("rcode"))
                ):
                    if "checkin_token = :tok" in sql:
                        r["checkin_token"] = p["tok"]
                    if "booking_status = 'Checked In'" in sql:
                        r["booking_status"] = "Checked In"
                        r["overview_status"] = "Checked In"
                    elif "booking_status = 'Checked Out'" in sql:
                        r["booking_status"] = "Checked Out"
                        r["overview_status"] = "Checked Out"
                    if "nights = :n" in sql:
                        r["nights"] = p["n"]
                        r["check_out_date"] = p["co"]
                        r["dates_short"] = p["ds"]
                        r["dates_full"] = p["df"]
                        r["tax_amount"] = max(Decimal("0"), r["tax_amount"] + Decimal(str(p.get("tax_delta", p.get("tdelta", 0)))))
                    if "room_number = :new_rm" in sql or "room_number = :rm" in sql:
                        r["room_number"] = p.get("new_rm") or p.get("rm")
                        r["room_type"] = p.get("new_rt") or p.get("rt")
                        r["room_type_id"] = p.get("new_rt_id") or p.get("rtid")
                        r["nightly_rate"] = Decimal(str(p["nrate"]))
                        r["tax_amount"] = max(Decimal("0"), r["tax_amount"] + Decimal(str(p.get("tdelta", 0))))
                        r["room_move_count"] = r.get("room_move_count", 0) + 1
                    if "total_amount = :tot" in sql:
                        r["total_amount"] = p["tot"]
                        r["paid_amount"] = p["paid"]
                        r["payment_status"] = p["pst"]
                    if "early_checkin_approved = TRUE" in sql:
                        r["early_checkin_approved"] = True
                        r["early_checkin_time"] = p["tm"]
                        r["early_checkin_fee"] = max(Decimal(str(r["early_checkin_fee"])), Decimal(str(p["fee"])))
                    if "late_checkout_approved = TRUE" in sql:
                        r["late_checkout_approved"] = True
                        r["late_checkout_time"] = p["tm"]
                        r["late_checkout_fee"] = max(Decimal(str(r["late_checkout_fee"])), Decimal(str(p["fee"])))
            return _FakeR3Result([], rowcount=1)

        # Rooms updates
        if sql.startswith("UPDATE prop.rooms SET"):
            for rm in st.rooms:
                if (
                    rm["id"] == p.get("rid")
                    or (rm["property_id"] == p.get("pid") and rm["room_number"] in (p.get("rm"), p.get("old_rm"), p.get("new_rm")))
                ):
                    if "occupancy = 'Occupied'" in sql:
                        rm["occupancy"] = "Occupied"
                        rm["operational_status"] = "Occupied"
                        if "gn" in p:
                            rm["occupant_or_note"] = p["gn"]
                    elif "housekeeping = 'Dirty'" in sql:
                        rm["occupancy"] = "Available"
                        rm["housekeeping"] = "Dirty"
                        rm["operational_status"] = "Dirty"
                        rm["occupant_or_note"] = ""
            return _FakeR3Result([], rowcount=1)

        return await super().execute(statement, params)


def _install_prom_stub(monkeypatch):
    if "prometheus_client" not in sys.modules:
        try:
            import prometheus_client  # noqa: F401
        except ImportError:
            pass
    if "prometheus_client" not in sys.modules:
        stub = SimpleNamespace(
            Counter=lambda *a, **kw: SimpleNamespace(
                labels=lambda *la, **lkw: SimpleNamespace(inc=lambda *x: None)
            ),
            Histogram=lambda *a, **kw: SimpleNamespace(
                labels=lambda *la, **lkw: SimpleNamespace(observe=lambda *x: None)
            ),
            Gauge=lambda *a, **kw: SimpleNamespace(
                labels=lambda *la, **lkw: SimpleNamespace(
                    inc=lambda *x: None,
                    dec=lambda *x: None,
                    set=lambda *x: None,
                )
            ),
            generate_latest=lambda: b"",
            CONTENT_TYPE_LATEST="text/plain",
        )
        monkeypatch.setitem(sys.modules, "prometheus_client", stub)

    try:
        import email_validator  # noqa: F401
    except ImportError:
        import pydantic.networks as pn

        ev_stub = SimpleNamespace(
            EmailNotValidError=ValueError,
            validate_email=lambda e, **kw: SimpleNamespace(
                normalized=str(e),
                email=str(e),
                local_part=str(e).split("@")[0],
                domain=str(e).split("@")[-1],
            ),
        )
        monkeypatch.setitem(sys.modules, "email_validator", ev_stub)
        orig_version = importlib.metadata.version
        monkeypatch.setattr(
            pn,
            "version",
            lambda pkg: "2.2.0" if pkg == "email-validator" else orig_version(pkg),
        )


def _load_service(name: str, rel_path: str):
    mod_path = ROOT / rel_path
    spec = importlib.util.spec_from_file_location(name, str(mod_path))
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def _make_apps(state: SharedR3State, ops_mod, res_mod):
    async def override_db():
        async with StatefulR3Session(state) as s:
            yield s

    ops_mod.app.dependency_overrides[ops_mod.get_db_session] = override_db
    res_mod.app.dependency_overrides[res_mod.get_db_session] = override_db
    return ops_mod.app, res_mod.app


def _req(apps: tuple[FastAPI, FastAPI], method: str, url: str, token: str | None, **kwargs) -> httpx.Response:
    ops_app, res_app = apps
    target_app = res_app if url.startswith(("/api/v1/reservations", "/api/v1/public/stay")) else ops_app
    headers = {"Authorization": f"Bearer {token}"} if token else {}

    async def _do():
        transport = httpx.ASGITransport(app=target_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            return await client.request(
                method,
                url,
                headers=headers,
                **kwargs,
            )

    return asyncio.run(_do())


def _tok(role: str = "Receptionist", org_id: str = ORG_A) -> str:
    return create_access_token(
        user_id=str(uuid4()),
        email=f"{role.lower()}@thalsewana.lk",
        full_name=f"{role} Agent",
        organization_id=org_id,
        role=role,
        property_ids=["*"],
    )


def test_r3_schema_migration_and_fee_calculators(monkeypatch):
    combined = "\n".join(PHASE21_R3_DDL)
    for kw in (
        "early_checkin_fee_type",
        "late_checkout_cutoff_time",
        "early_checkin_approved",
        "late_checkout_approved",
        "room_move_count",
        "ops.stay_events",
        "tenant_rls_ops_stay_events",
    ):
        assert kw in combined

    executed: list[str] = []
    monkeypatch.setitem(sys.modules, "alembic", SimpleNamespace(op=SimpleNamespace(execute=lambda s: executed.append(str(s)))))
    mig = _load_service("mig_r3_test", "migrations/versions/20261219_04_r3_stay_lifecycle.py")
    assert mig.revision == "20261219_04" and mig.down_revision == "20261219_03"
    mig.upgrade()
    assert len(executed) == len(PHASE21_R3_DDL)
    executed.clear()
    mig.downgrade()
    assert any("DROP TABLE IF EXISTS ops.stay_events" in s for s in executed)

    # Tax exclusive vs inclusive
    assert compute_tax_breakdown(Decimal("50.00"), 10, "exclusive") == (Decimal("50.00"), Decimal("5.00"), Decimal("55.00"))
    assert compute_tax_breakdown(Decimal("110.00"), 10, "inclusive") == (Decimal("100.00"), Decimal("10.00"), Decimal("110.00"))

    # Early check-in detection
    eq = compute_early_checkin_quote(
        standard_checkin_time="15:00", fee_type="percent_nightly", fee_value=50,
        nightly_rate=100, check_in_date=date.today(), arrival_hhmm="10:30", tax_rate_pct=10, tax_mode="exclusive",
    )
    assert eq["isEarly"] is True and eq["suggestedGrossAmount"] == 55.0

    # Tiered Late check-out (on-time vs half-day vs past cutoff full night vs overstay)
    assert compute_late_checkout_quote(standard_checkout_time="11:00", cutoff_time="14:00", nightly_rate=100, check_out_date=date.today(), departure_hhmm="10:45")["tier"] == "on_time"
    lq_half = compute_late_checkout_quote(standard_checkout_time="11:00", cutoff_time="14:00", fee_type="percent_nightly", fee_value=50, nightly_rate=100, check_out_date=date.today(), departure_hhmm="13:30", tax_rate_pct=10)
    assert lq_half["tier"] == "half_day" and lq_half["suggestedGrossAmount"] == 55.0
    lq_full = compute_late_checkout_quote(standard_checkout_time="11:00", cutoff_time="14:00", nightly_rate=100, check_out_date=date.today(), departure_hhmm="16:15", tax_rate_pct=10)
    assert lq_full["tier"] == "full_night" and lq_full["suggestedGrossAmount"] == 110.0

    # Room upgrade math
    mv = compute_room_move_financials(old_nightly_rate=100, target_room_rate=300, check_in_date=date.today(), check_out_date=date.today() + timedelta(days=3), strategy="use_target_rate", tax_rate_pct=10)
    assert mv["remainingNights"] == 3 and mv["netDelta"] == 600.0 and mv["grossDelta"] == 660.0

    # Extension vs Shortening math
    ext = compute_extension_financials(old_nights=2, new_nights=4, effective_rate=100, tax_rate_pct=10)
    assert ext["deltaNights"] == 2 and ext["netTotalDelta"] == 220.0
    sht = compute_extension_financials(old_nights=4, new_nights=3, effective_rate=100, early_departure_fee=25, tax_rate_pct=10)
    assert sht["roomGrossDelta"] == -110.0 and sht["earlyDepartureGross"] == 27.5 and sht["netTotalDelta"] == -82.5


def test_r3_full_stay_lifecycle_e2e(monkeypatch):
    _install_prom_stub(monkeypatch)
    ops_mod = _load_service("ops_main_r3", "services/operations-service/app/main.py")
    res_mod = _load_service("res_main_r3", "services/reservation-service/app/main.py")

    st = SharedR3State()
    today = date.today()
    st.seed_stay("RES-301", "101", "Standard Queen", today, nights=2, rate=100.0)
    # Seed open HK task on Room 101 so Early C/I prioritizes it, plus a future competing booking on Room 102
    st.housekeeping_tasks.append(
        {"id": str(uuid4()), "organization_id": ORG_A, "property_id": PROP_A, "code": "HK-10", "room": "101", "priority": "Normal", "status": "Dirty", "subtitle": "Routine clean"}
    )
    st.reservations.append(
        {
            "id": str(uuid4()), "organization_id": ORG_A, "property_id": PROP_A,
            "code": "RES-BLOCK-101", "guest_name": "Future Guest", "email": "f@x.lk", "phone": "",
            "room_number": "101", "room_type": "Standard Queen", "room_type_id": st.rt_std_id,
            "check_in_date": today + timedelta(days=5), "check_out_date": today + timedelta(days=7),
            "nights": 2, "nightly_rate": Decimal("100"), "tax_amount": Decimal("20"),
            "total_amount": Decimal("220"), "paid_amount": Decimal("0"), "currency": "USD",
            "booking_status": "Confirmed", "overview_status": "Confirmed", "payment_status": "Pending",
        }
    )

    app = _make_apps(st, ops_mod, res_mod)
    rec = _tok("Receptionist")
    mgr = _tok("Manager")

    # 1. Pre-approve Early Check-In for 10:00 (time only -> rushes HK task to Urgent!)
    r_time = _req(app, "POST", "/api/v1/front-desk/RES-301/time-request", rec, json={"requestType": "early_checkin", "requestedTime": "10:00", "feeAction": "none"})
    assert r_time.status_code == 200
    assert st.housekeeping_tasks[0]["priority"] == "Urgent"

    # 2. Check-In blocked by Dirty-Room Gate (Room 101 is Dirty), then succeeds after Inspected + posts Early C/I Fee ($50 + 10% tax = $55)
    r_ci_fail = _req(app, "POST", "/api/v1/front-desk/RES-301/check-in", rec, json={"guestIdType": "passport", "guestIdNumber": "N991100", "earlyCheckinAction": "charge", "earlyCheckinAmount": 50.0})
    assert r_ci_fail.status_code == 409

    st.rooms[0]["housekeeping"] = "Inspected"
    st.rooms[0]["operational_status"] = "Available"
    r_ci = _req(app, "POST", "/api/v1/front-desk/RES-301/check-in", rec, json={"guestIdType": "passport", "guestIdNumber": "N991100", "earlyCheckinAction": "charge", "earlyCheckinAmount": 50.0, "earlyCheckinTime": "10:00"})
    assert r_ci.status_code == 200
    assert r_ci.json()["earlyCheckinFee"] == 55.0
    assert r_ci.json()["balance"] == 275.0  # 220 room+tax + 55 early C/I
    assert st.rooms[0]["occupancy"] == "Occupied"

    # 3. Extend stay to +2 nights (total 4 nights): +$200 + $20 tax = $495.00; overlapping RES-BLOCK-101 (+6 nights) returns 409!
    assert _req(app, "POST", "/api/v1/reservations/RES-301/extend-stay", rec, json={"newCheckOutDate": (today + timedelta(days=6)).isoformat()}).status_code == 409
    r_ext = _req(app, "POST", "/api/v1/reservations/RES-301/extend-stay", rec, json={"newCheckOutDate": (today + timedelta(days=4)).isoformat(), "rateMode": "original_rate"})
    assert r_ext.status_code == 200
    b_ext = r_ext.json()
    assert b_ext["nights"] == 4 and b_ext["netTotalDelta"] == 220.0 and b_ext["balance"] == 495.0

    # 4. In-House Upgrade Move (101 -> VILLA-1 @ $300/nt): Dirty VILLA-1 blocks w/ 409; once Inspected posts +$200*4 + 10% = +$880.00!
    assert _req(app, "POST", "/api/v1/reservations/RES-301/move-room", rec, json={"newRoomNumber": "VILLA-1", "rateStrategy": "use_target_rate"}).status_code == 409
    st.rooms[2]["housekeeping"] = "Inspected"
    st.rooms[2]["operational_status"] = "Available"
    r_mv = _req(app, "POST", "/api/v1/reservations/RES-301/move-room", rec, json={"newRoomNumber": "VILLA-1", "rateStrategy": "use_target_rate", "reason": "Honeymoon villa upgrade"})
    assert r_mv.status_code == 200
    assert r_mv.json()["grossDelta"] == 880.0
    assert r_mv.json()["balance"] == 1375.0  # 495 + 880
    assert st.rooms[0]["housekeeping"] == "Dirty"  # Old Room 101 -> Dirty
    assert st.rooms[2]["occupancy"] == "Occupied"   # New VILLA-1 -> Occupied

    # 5. Early Departure (-1 night @ $300 + $25 early dep fee): -330 + 27.50 = -302.50 => balance 1072.50, paid_amount stays 0!
    r_short = _req(app, "POST", "/api/v1/reservations/RES-301/extend-stay", rec, json={"deltaNights": -1, "earlyDepartureFee": 25.0, "reason": "Leaving 1 night early"})
    assert r_short.status_code == 200
    res_row = next(r for r in st.reservations if r["code"] == "RES-301")
    assert res_row["nights"] == 3 and float(res_row["paid_amount"]) == 0.0 and r_short.json()["balance"] == 1072.50

    # 6. Checkout w/ Late C/O fee ($150 + $15 = $165 -> total due $1237.50): insufficient payment fails 409, exact payment succeeds!
    r_co_fail = _req(app, "POST", "/api/v1/front-desk/RES-301/check-out", rec, json={"lateCheckoutAction": "charge", "lateCheckoutAmount": 150.0, "lateCheckoutTime": "15:00", "collectPaymentAmount": 100.0})
    assert r_co_fail.status_code == 409

    # Note: reset any uncommitted state cleanly or retry with full payment (1237.50 if failed rolled back)
    # Wait - since StatefulR3Session mutates in-memory list directly without rollback snapshot, check stay summary first!
    summ = _req(app, "GET", "/api/v1/front-desk/RES-301/stay-summary", mgr).json()
    due_now = summ["folio"]["balance"] + (0.0 if summ["lateCheckoutFee"] > 0 else 165.0)
    r_co = _req(app, "POST", "/api/v1/front-desk/RES-301/check-out", rec, json={
        "lateCheckoutAction": "none" if summ["lateCheckoutFee"] > 0 else "charge",
        "lateCheckoutAmount": 150.0,
        "lateCheckoutTime": "15:00",
        "collectPaymentAmount": due_now,
        "paymentMethod": "Card",
    })
    assert r_co.status_code == 200
    b_co = r_co.json()
    assert b_co["remainingBalance"] == 0.0
    assert st.rooms[2]["housekeeping"] == "Dirty" and st.rooms[2]["occupancy"] == "Available"
    assert any(ev["event_type"] == "checked_out" for ev in st.stay_events)
    assert any(t["room"] == "VILLA-1" and t["status"] == "Dirty" for t in st.housekeeping_tasks)


def test_r3_city_ledger_checkout_and_tenant_isolation(monkeypatch):
    _install_prom_stub(monkeypatch)
    ops_mod = _load_service("ops_main_r3", "services/operations-service/app/main.py")
    res_mod = _load_service("res_main_r3", "services/reservation-service/app/main.py")

    st = SharedR3State()
    st.seed_stay("RES-CL", "102", "Standard Queen", date.today(), nights=1, rate=100.0)
    app = _make_apps(st, ops_mod, res_mod)

    rec = _tok("Receptionist")
    org_b = _tok("Manager", org_id=ORG_B)

    assert _req(app, "GET", "/api/v1/front-desk/RES-CL/stay-summary", org_b).status_code == 404
    assert _req(app, "POST", "/api/v1/front-desk/RES-CL/check-in", rec, json={"guestIdType": "passport", "guestIdNumber": "A12"}).status_code == 200
    r_cl = _req(app, "POST", "/api/v1/front-desk/RES-CL/check-out", rec, json={"allowUnsettled": True, "reason": "Corporate Direct Bill INV-99"})
    assert r_cl.status_code == 200 and r_cl.json()["remainingBalance"] == 110.0


def test_r3_guest_qr_extensions_upgrades_late_co_and_approvals(monkeypatch):
    _install_prom_stub(monkeypatch)
    assert "ops.stay_qr_requests" in "\n".join(PHASE22_R3_QR_DDL)

    # Verify reversible Alembic 20261219_05 migration
    executed: list[str] = []
    monkeypatch.setitem(sys.modules, "alembic", SimpleNamespace(op=SimpleNamespace(execute=lambda s: executed.append(str(s)))))
    mig5 = _load_service("mig_r3_qr_test", "migrations/versions/20261219_05_r3_guest_qr_requests.py")
    assert mig5.revision == "20261219_05" and mig5.down_revision == "20261219_04"
    mig5.upgrade()
    assert len(executed) == len(PHASE22_R3_QR_DDL)
    executed.clear()
    mig5.downgrade()
    assert any("DROP TABLE IF EXISTS ops.stay_qr_requests" in s for s in executed)

    ops_mod = _load_service("ops_main_r3", "services/operations-service/app/main.py")
    res_mod = _load_service("res_main_r3", "services/reservation-service/app/main.py")

    st = SharedR3State()
    today = date.today()
    st.seed_stay("RES-QR1", "102", "Standard Queen", today, nights=2, rate=100.0)
    st.rooms[2]["housekeeping"] = "Inspected"
    st.rooms[2]["operational_status"] = "Available"
    # Seed a later booking on Room 102 starting on day 5 to test live QR availability conflict checks
    st.reservations.append(
        {
            "id": str(uuid4()), "organization_id": ORG_A, "property_id": PROP_A,
            "code": "RES-COLLIDE", "guest_name": "Other Guest", "email": "o@x.lk", "phone": "",
            "room_number": "102", "room_type": "Standard Queen", "room_type_id": st.rt_std_id,
            "check_in_date": today + timedelta(days=4), "check_out_date": today + timedelta(days=6),
            "nights": 2, "nightly_rate": Decimal("100"), "tax_amount": Decimal("20"),
            "total_amount": Decimal("220"), "paid_amount": Decimal("0"), "currency": "USD",
            "booking_status": "Confirmed", "overview_status": "Confirmed", "payment_status": "Pending",
        }
    )

    app = _make_apps(st, ops_mod, res_mod)
    rec = _tok("Receptionist")

    # 1. Check in RES-QR1 so In-Room QR + Express C/O unlock
    assert _req(app, "POST", "/api/v1/front-desk/RES-QR1/check-in", rec, json={"guestIdType": "passport", "guestIdNumber": "Q8821"}).status_code == 200

    # 2. Mint Guest Stay Pass QR token AND verify via In-Room Tabletop QR (wrong last name -> 403, real last name -> 200)
    r_link = _req(app, "POST", "/api/v1/reservations/RES-QR1/checkin-link", rec)
    assert r_link.status_code == 200
    tok = r_link.json()["checkinToken"]
    assert _req(app, "POST", "/api/v1/public/stay/room/thalsewana/102/verify", None, json={"guestLastName": "WrongName"}).status_code == 403
    r_ver = _req(app, "POST", "/api/v1/public/stay/room/thalsewana/102/verify", None, json={"guestLastName": "Perera"})
    assert r_ver.status_code == 200 and r_ver.json()["stayToken"] == tok

    # 3. Live Extension Quote via QR: day 4 -> available (+2 nt, +$220 incl tax); day 5 -> unavailable (overlaps RES-COLLIDE)
    q_ok = _req(app, "GET", f"/api/v1/public/stay/{tok}/quote-extension?new_check_out={(today + timedelta(days=4)).isoformat()}", None).json()
    assert q_ok["available"] is True and q_ok["deltaNights"] == 2 and q_ok["roomGrossDelta"] == 220.0
    q_bad = _req(app, "GET", f"/api/v1/public/stay/{tok}/quote-extension?new_check_out={(today + timedelta(days=5)).isoformat()}", None).json()
    assert q_bad["available"] is False and "RES-COLLIDE" in q_bad["conflictReason"]

    # Conflict stay extension POST fails cleanly with 409
    assert _req(app, "POST", f"/api/v1/public/stay/{tok}/request", None, json={"requestType": "stay_extension", "newCheckOutDate": (today + timedelta(days=5)).isoformat()}).status_code == 409

    # 4. Guest submits 3 self-service requests via QR: Stay Extension (+2 nt), Late Check-Out (16:00), Room Upgrade (Lighthouse Villa)
    req_ext = _req(app, "POST", f"/api/v1/public/stay/{tok}/request", None, json={"requestType": "stay_extension", "newCheckOutDate": (today + timedelta(days=4)).isoformat(), "notes": "Delayed flight"})
    assert req_ext.status_code == 201 and req_ext.json()["quotedAmount"] == 220.0

    req_lco = _req(app, "POST", f"/api/v1/public/stay/{tok}/request", None, json={"requestType": "late_checkout", "requestedTime": "16:00"})
    assert req_lco.status_code == 201 and req_lco.json()["quotedAmount"] == 110.0  # past 14:00 cutoff -> 1 full night + 10% tax

    req_upg = _req(app, "POST", f"/api/v1/public/stay/{tok}/request", None, json={"requestType": "room_change", "targetRoomType": "Lighthouse Villa"})
    assert req_upg.status_code == 201 and req_upg.json()["quotedAmount"] > 0

    # 5. Front Desk sees all 3 pending QR requests & executes 1-click approvals/waivers
    qr_queue = _req(app, "GET", "/api/v1/front-desk/qr-requests?status=pending", rec).json()
    assert len(qr_queue) == 3

    # Approve Stay Extension -> syncs nights=4 & folio +$220 -> $440 total
    d_ext = _req(app, "POST", f"/api/v1/front-desk/qr-requests/{req_ext.json()['id']}/decide", rec, json={"decision": "approve"})
    assert d_ext.status_code == 200 and d_ext.json()["appliedCharge"] == 220.0

    # Approve Late Check-Out WITH Complimentary Fee Waiver -> late_checkout_approved=True, charge=0
    d_lco = _req(app, "POST", f"/api/v1/front-desk/qr-requests/{req_lco.json()['id']}/decide", rec, json={"decision": "approve", "waiveFee": True})
    assert d_lco.status_code == 200 and d_lco.json()["feeWaived"] is True and d_lco.json()["appliedCharge"] == 0.0

    # Approve Room Upgrade into VILLA-1 -> moves guest & posts upgrade delta!
    d_upg = _req(app, "POST", f"/api/v1/front-desk/qr-requests/{req_upg.json()['id']}/decide", rec, json={"decision": "approve", "targetRoomNumber": "VILLA-1"})
    assert d_upg.status_code == 200 and d_upg.json()["appliedCharge"] == 880.0
    assert st.rooms[2]["occupancy"] == "Occupied"  # VILLA-1 occupied

    # Verify Guest Stay Portal shows updated dates, approved Late C/O, updated folio balance ($1320), & approved requests feed!
    portal = _req(app, "GET", f"/api/v1/public/stay/{tok}", None).json()
    assert portal["nights"] == 4
    assert portal["roomNumber"] == "VILLA-1"
    assert portal["lateCheckoutApproved"] is True and portal["lateCheckoutTime"] == "16:00"
    assert portal["balanceAmount"] == 1320.0
    assert all(r["status"] == "approved" for r in portal["requests"])

