"""
VORWIK Hospitality — Requirement 4.7 Reports & Dashboard Acceptance & Unit Suite.

Verifies:
17.1 Owner Dashboard KPIs, comparisons, zero-baseline handling, pending payment slips & drill-downs
17.2 Occupancy, ADR & RevPAR with OOO/Blocked room exclusions & zero-available denominator safety
17.3 Department & Item Sales (Rooms, Kitchen, Bar, Other, Misc) with zero F&B-to-folio double counting
17.4 Expense Reports & partial-month equivalent comparison + category drill-down
17.5 Booking Source breakdown (Website, Phone, Walk-In, Unknown)
17.6 Cancellations vs modifications, No-Shows, Advances & Corporate Receivables Ageing
17.7 Staff Attribution vs Cashier Collections, Shifts & Immutable Voids/Discounts Audit
17.8 Executive PDF & multi-sheet XLSX Export Integrity (numeric cells, freeze panes) & Tenant Isolation
17.9 Scheduled Daily Owner Summary (idempotency, duplicate prevention, Email, WhatsApp honest state, RBAC)
"""

from __future__ import annotations

import asyncio
import io
import json
import sys
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import httpx
from openpyxl import load_workbook
from sqlalchemy import text
from sqlalchemy.dialects import postgresql

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "packages" / "vorvik-shared"))
sys.path.insert(0, str(ROOT / "tests"))

import test_b4_rate_management as b4_mod  # noqa: E402
import test_r3_stay_lifecycle as r3_mod  # noqa: E402
from test_r3_stay_lifecycle import _FakeR3Result, _install_prom_stub, _tok  # noqa: E402
from vorvik_shared.finance_domain import build_xlsx_bytes  # noqa: E402
from vorvik_shared.phase31_reports_schema import PHASE31_REPORTS_DDL  # noqa: E402
from vorvik_shared.reporting_domain import (  # noqa: E402
    classify_ageing_bucket,
    compute_comparison,
    compute_room_kpis,
    normalize_booking_source,
    render_executive_report_pdf,
    resolve_report_date_range,
)
from vorvik_shared.security import ROLE_PERMISSIONS  # noqa: E402


class _FakeReportingSession:
    """Stateful async DB stub modeling realistic PMS, Folio, Payment, F&B, Expense, AR, Shift & Schedule rows."""

    def __init__(self, state: dict):
        self.s = state
        self.committed = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    async def commit(self):
        self.committed = True

    async def rollback(self):
        pass

    async def execute(self, statement, params=None):
        sql = " ".join(str(statement).split())
        p = dict(params or {})
        st = self.s

        if "set_config('app.current_org_id'" in sql or "pg_advisory_xact_lock" in sql or "to_regclass('ana." in sql:
            return _FakeR3Result([{"v": True}])

        # Property resolution & cron sweep
        if "FROM ana.scheduled_report_configs c JOIN prop.properties p" in sql:
            rows = []
            for c in st["schedules"]:
                if not c["enabled"]:
                    continue
                if p.get("aorg") and str(c["organization_id"]) != str(p["aorg"]):
                    continue
                pr = next((x for x in st["properties"] if str(x["id"]) == str(c["property_id"])), None)
                if pr:
                    rows.append({**c, "prop_id": pr["id"], "slug": pr["slug"], "name": pr["name"], "legal_name": pr.get("legal_name", pr["name"]), "currency_code": pr["currency_code"], "business_date": pr["business_date"], "prop_timezone": pr["timezone"], "rooms_count": pr["rooms_count"]})
            return _FakeR3Result(rows)

        if "FROM prop.properties" in sql:
            org = str(p.get("org", ""))
            cand = str(p.get("cand", ""))
            rows = [
                x for x in st["properties"]
                if str(x["organization_id"]) == org and (not cand or str(x["id"]) == cand or x["slug"] == cand)
            ]
            return _FakeR3Result(rows[:1])

        # Physical rooms & blocks & reservations for Occupancy / Drilldown
        if "FROM prop.rooms" in sql:
            org, pid = str(p["org"]), str(p["pid"])
            rows = [r for r in st["rooms"] if str(r["organization_id"]) == org and str(r["property_id"]) == pid and r.get("is_active", True)]
            if p.get("rtid"):
                rows = [r for r in rows if str(r["room_type_id"]) == str(p["rtid"])]
            if "NOT IN" in sql and "Available" in sql:
                rows = [r for r in rows if r["operational_status"] not in ("Maintenance", "Blocked", "Out of Order")]
            elif "IN ('Maintenance'" in sql or "IN ('Maintenance', 'Blocked', 'Out of Order')" in sql:
                rows = [r for r in rows if r["operational_status"] in ("Maintenance", "Blocked", "Out of Order")]
            return _FakeR3Result(rows)

        if "FROM prop.room_blocks" in sql:
            org, pid, df, dt = str(p["org"]), str(p["pid"]), p["df"], p["dt"]
            rows = [b for b in st["room_blocks"] if str(b["organization_id"]) == org and str(b["property_id"]) == pid and b["start_date"] <= dt and b["end_date"] > df]
            return _FakeR3Result(rows)

        if "FROM res.reservations" in sql:
            org, pid = str(p["org"]), str(p["pid"])
            res_list = [r for r in st["reservations"] if str(r["organization_id"]) == org and str(r["property_id"]) == pid]
            bd = p.get("bd")
            # Ops aggregate query
            if "arrivals_today" in sql:
                arr = sum(1 for r in res_list if r["check_in_date"] == bd and r["booking_status"] not in ("Cancelled", "No-Show"))
                dep = sum(1 for r in res_list if r["check_out_date"] == bd and r["booking_status"] in ("Checked In", "Checked Out"))
                ih_rms = sum(1 for r in res_list if r["booking_status"] == "Checked In")
                ih_g = sum((r.get("adults", 1) + r.get("children", 0)) for r in res_list if r["booking_status"] == "Checked In")
                pend_in = sum(1 for r in res_list if r["booking_status"] in ("Confirmed", "Pending", "Awaiting payment") and r["check_in_date"] <= bd)
                pend_out = sum(1 for r in res_list if r["booking_status"] == "Checked In" and r["check_out_date"] <= bd)
                ms = p["ms"]
                new_t = sum(1 for r in res_list if r["created_at"].date() == bd)
                new_m = sum(1 for r in res_list if ms <= r["created_at"].date() <= bd)
                canc_m = sum(1 for r in res_list if r["booking_status"] == "Cancelled" and ms <= (r.get("cancelled_at") or r["check_in_date"]) <= bd)
                ns_m = sum(1 for r in res_list if r["booking_status"] == "No-Show" and ms <= r["check_in_date"] <= bd)
                return _FakeR3Result([{
                    "arrivals_today": arr, "departures_today": dep, "in_house_rooms": ih_rms,
                    "in_house_guests": ih_g, "pending_checkins": pend_in, "pending_checkouts": pend_out,
                    "new_bookings_today": new_t, "new_bookings_month": new_m,
                    "cancellations_month": canc_m, "noshows_month": ns_m,
                }])
            # Cancellations / No-shows report
            if "booking_status IN ('Cancelled', 'No-Show')" in sql:
                df, dt = p["df"], p["dt"]
                out = [
                    {**r, "event_date": r.get("cancelled_at") or r["check_in_date"]}
                    for r in res_list
                    if r["booking_status"] in ("Cancelled", "No-Show")
                    and (df <= (r.get("cancelled_at") or r["check_in_date"]) <= dt or df <= r["check_in_date"] <= dt)
                ]
                return _FakeR3Result(out)
            # Booking sources report
            if "COALESCE(channel, '') AS raw_channel" in sql:
                df, dt = p["df"], p["dt"]
                return _FakeR3Result([
                    {**r, "raw_channel": r.get("channel", ""), "room_rev": r["subtotal_amount"]}
                    for r in res_list
                    if df <= r["check_in_date"] <= dt or df <= r["created_at"].date() <= dt
                ])
            # Drilldowns on res.reservations
            if "LIMIT :lim OFFSET :off" in sql:
                if "NOT IN ('Cancelled', 'No-Show')" in sql:
                    return _FakeR3Result([r for r in res_list if r["check_in_date"] == bd and r["booking_status"] not in ("Cancelled", "No-Show")])
                if "booking_status = 'Checked In' AND check_out_date" in sql:
                    return _FakeR3Result([r for r in res_list if r["booking_status"] == "Checked In" and r["check_out_date"] <= bd])
                if "booking_status = 'Checked In'" in sql:
                    return _FakeR3Result([r for r in res_list if r["booking_status"] == "Checked In"])
                return _FakeR3Result(res_list)
            # Occupancy reservations overlapping window
            df, dt = p["df"], p["dt"]
            out = [
                {**r, "room_subtotal": r["subtotal_amount"]}
                for r in res_list
                if r["booking_status"] not in ("Cancelled", "No-Show") and r["check_in_date"] <= dt and r["check_out_date"] > df
            ]
            return _FakeR3Result(out)

        # Folio items (Department revenue + occupancy room posted rev + voided charges)
        if "FROM bil.folio_items fi" in sql:
            org, pid = str(p["org"]), str(p["pid"])
            folios_by_id = {str(f["id"]): f for f in st["folios"] if str(f["property_id"]) == pid}
            df, dt = p.get("df"), p.get("dt")
            if "fi.is_voided = TRUE" in sql:
                return _FakeR3Result([
                    {**fi, "folio_code": folios_by_id[str(fi["folio_id"])]["code"], "reservation_id": folios_by_id[str(fi["folio_id"])]["reservation_id"]}
                    for fi in st["folio_items"]
                    if str(fi["organization_id"]) == org and str(fi["folio_id"]) in folios_by_id and fi.get("is_voided") and df <= fi["created_at"].date() <= dt
                ])
            if "GROUP BY COALESCE(fi.service_date" in sql:
                by_d: dict[date, Decimal] = {}
                for fi in st["folio_items"]:
                    if str(fi["organization_id"]) == org and str(fi["folio_id"]) in folios_by_id and not fi.get("is_voided"):
                        if str(fi.get("category", "")).lower() in ("room", "stay", "accommodation", "early_checkin", "late_checkout", "extra_bed", "package"):
                            dt_v = fi["service_date"]
                            if df <= dt_v <= dt:
                                by_d[dt_v] = by_d.get(dt_v, Decimal("0.00")) + (Decimal(str(fi["amount"])) if not fi.get("is_credit") else -abs(Decimal(str(fi["amount"]))))
                return _FakeR3Result([{"dt": k, "amt": v} for k, v in by_d.items()])
            out = []
            for fi in st["folio_items"]:
                if str(fi["organization_id"]) == org and str(fi["folio_id"]) in folios_by_id and not fi.get("is_voided"):
                    svc_d = fi["service_date"]
                    if df <= svc_d <= dt:
                        fol = folios_by_id[str(fi["folio_id"])]
                        out.append({**fi, "svc_dt": svc_d, "subtotal_amt": fi["subtotal_amount"], "disc_amt": fi.get("discount_amount", 0), "tax_amt": fi.get("tax_amount", 0), "total_amt": fi["amount"], "folio_code": fol["code"], "reservation_id": fol["reservation_id"], "guest_name": fol["guest_name"], "dt": svc_d})
            return _FakeR3Result(out)

        if "FROM fnb.orders o" in sql and "primary_dept" in sql:
            org, pid, df, dt = str(p["org"]), str(p["pid"]), p["df"], p["dt"]
            return _FakeR3Result([
                {"id": o["id"], "discount_total": o.get("discount_total", 0), "refunded_amount": o.get("refunded_amount", 0), "primary_dept": o.get("primary_dept", "kitchen")}
                for o in st["fnb_orders"]
                if str(o["organization_id"]) == org and str(o["property_id"]) == pid and o["order_status"] != "CANCELLED" and df <= o["created_at"].date() <= dt
            ])

        # F&B order_items & orders
        if "FROM fnb.order_items oi" in sql:
            org, pid, df, dt = str(p["org"]), str(p["pid"]), p["df"], p["dt"]
            orders_by_id = {str(o["id"]): o for o in st["fnb_orders"] if str(o["organization_id"]) == org and str(o["property_id"]) == pid and o["order_status"] != "CANCELLED" and df <= o["created_at"].date() <= dt}
            out = []
            for oi in st["fnb_order_items"]:
                o = orders_by_id.get(str(oi["order_id"]))
                if not o:
                    continue
                if p.get("cat") and oi["category_name"].lower() != str(p["cat"]):
                    continue
                if p.get("inm") and oi["item_name"] != str(p["inm"]):
                    continue
                dept_nm = "Bar" if oi.get("ticket_prefix") == "BOT" else "Kitchen"
                out.append({**oi, "station_type": "bar" if oi.get("ticket_prefix") == "BOT" else "kitchen", "order_number": o["order_number"], "source": o["source"], "order_type": o["order_type"], "order_status": o["order_status"], "target_label": o.get("room_number") or "T1", "department_name": dept_nm, "discount_total": o.get("discount_total", 0), "order_subtotal": o["subtotal"], "tax_total": o.get("tax_total", 0), "service_charge_total": o.get("service_charge_total", 0), "refunded_amount": o.get("refunded_amount", 0), "created_at": o["created_at"]})
            return _FakeR3Result(out)

        if "FROM fnb.orders" in sql and "created_by" in sql:
            org, pid, df, dt = str(p["org"]), str(p["pid"]), p["df"], p["dt"]
            return _FakeR3Result([
                {**o, "actor": o.get("created_by") or "pos@system"}
                for o in st["fnb_orders"]
                if str(o["organization_id"]) == org and str(o["property_id"]) == pid and df <= o["created_at"].date() <= dt
            ])

        # Payments & Folios & Corporate Receivables
        if "pms_collected_today" in sql:
            org, pid, bd = str(p["org"]), str(p["pid"]), p["bd"]
            pays = [x for x in st["payments"] if str(x["organization_id"]) == org and str(x["property_id"]) == pid]
            confirmed = ("Confirmed", "Completed", "Successful", "Paid", "PAID")
            pending = ("Pending", "Awaiting Confirmation", "Submitted", "Under Review", "PENDING")
            return _FakeR3Result([{
                "pms_collected_today": sum(Decimal(str(x["amount"])) for x in pays if not x.get("is_advance") and x["status"] in confirmed and x["created_at"].date() == bd),
                "advances_today": sum(Decimal(str(x["amount"])) for x in pays if x.get("is_advance") and x["status"] in confirmed and x["created_at"].date() == bd),
                "unallocated_advances": sum(Decimal(str(x.get("unallocated_amount", 0))) for x in pays if x.get("is_advance") and x["status"] in confirmed),
                "pending_slips_count": sum(1 for x in pays if x["status"] in pending),
                "pending_slips_amount": sum(Decimal(str(x["amount"])) for x in pays if x["status"] in pending),
            }])

        if "FROM bil.payments" in sql:
            org, pid = str(p["org"]), str(p["pid"])
            folios_map = {str(f["id"]): f for f in st["folios"]}
            pays = [x for x in st["payments"] if str(x["organization_id"]) == org and str(x["property_id"]) == pid]
            if "p.is_advance = TRUE" in sql:
                df, dt = p["df"], p["dt"]
                return _FakeR3Result([
                    {**x, "pay_date": x["created_at"].date(), "folio_code": folios_map.get(str(x.get("folio_id")), {}).get("code", ""), "reservation_code": folios_map.get(str(x.get("folio_id")), {}).get("reservation_id", ""), "guest_name": x.get("payer_name", "")}
                    for x in pays if x.get("is_advance") and x["status"] in ("Confirmed", "Completed", "Successful", "Paid", "PAID") and df <= x["created_at"].date() <= dt
                ])
            if "IN ('Pending'" in sql:
                return _FakeR3Result([
                    {**x, "folio_code": folios_map.get(str(x.get("folio_id")), {}).get("code", ""), "payer_name": x.get("payer_name", "")}
                    for x in pays if x["status"] in ("Pending", "Awaiting Confirmation", "Submitted", "Under Review", "PENDING")
                ])
            df, dt = p["df"], p["dt"]
            return _FakeR3Result([
                {**x, "actor": x.get("received_by") or "cashier@system", "refunded_amount": x.get("refunded_amount", Decimal("0.00"))}
                for x in pays if x["status"] in ("Confirmed", "Completed", "Successful", "Paid", "PAID") and df <= x["created_at"].date() <= dt
            ])

        if "FROM fnb.payments" in sql:
            org, pid = str(p["org"]), str(p["pid"])
            fps = [x for x in st["fnb_payments"] if str(x["organization_id"]) == org and str(x["property_id"]) == pid and x["payment_method"] != "Room Charge"]
            if "SUM(" in sql:
                bd = p["bd"]
                return _FakeR3Result([{"v": sum(Decimal(str(x["amount"])) - Decimal(str(x.get("refunded_amount", 0))) for x in fps if x["created_at"].date() == bd)}])
            df, dt = p["df"], p["dt"]
            return _FakeR3Result([{**x, "actor": x.get("processed_by") or "cashier@system"} for x in fps if df <= x["created_at"].date() <= dt])

        if "FROM bil.corporate_payments" in sql:
            return _FakeR3Result([{"v": Decimal("0.00")}])

        if "FROM bil.folios" in sql:
            org, pid = str(p["org"]), str(p["pid"])
            fols = [f for f in st["folios"] if str(f["organization_id"]) == org and str(f["property_id"]) == pid]
            if "SUM(" in sql:
                return _FakeR3Result([{"v": sum(max(Decimal("0"), Decimal(str(f["balance_amount"]))) for f in fols)}])
            return _FakeR3Result([{**f, "folio_code": f["code"], "ref_date": f.get("business_date")} for f in fols if Decimal(str(f["balance_amount"])) > 0])

        if "FROM bil.corporate_invoices" in sql:
            org, pid = str(p["org"]), str(p["pid"])
            cinvs = [c for c in st["corporate_invoices"] if str(c["organization_id"]) == org and str(c["property_id"]) == pid and c["status"] not in ("VOID", "CANCELLED", "PAID")]
            if "total_ar" in sql:
                bd = p["bd"]
                return _FakeR3Result([{
                    "total_ar": sum(Decimal(str(c["balance_amount"])) for c in cinvs),
                    "overdue_ar": sum(Decimal(str(c["balance_amount"])) for c in cinvs if c.get("due_date") and c["due_date"] < bd),
                }])
            return _FakeR3Result(cinvs)

        # Expenses
        if "FROM bil.expenses e" in sql:
            org, pid = str(p["org"]), str(p["pid"])
            if "df" in p:
                df, dt = p["df"], p["dt"]
            else:
                df, dt = p["cf"], p["ct"]
            exps = [
                e for e in st["expenses"]
                if str(e["organization_id"]) == org and str(e["property_id"]) == pid
                and df <= e["expense_date"] <= dt
                and (not p.get("ecat") or e["category"].lower() == str(p["ecat"]))
            ]
            return _FakeR3Result(exps)

        # Shifts, Discounts, Refunds, Approvals
        if "FROM fnb.cashier_shifts cs" in sql:
            org, pid, df, dt = str(p["org"]), str(p["pid"]), p["df"], p["dt"]
            return _FakeR3Result([s for s in st["cashier_shifts"] if str(s["organization_id"]) == org and str(s["property_id"]) == pid and df <= s["opened_at"].date() <= dt])

        if "FROM fnb.cashier_shifts" in sql and "COUNT(*)" in sql:
            org, pid, ms, bd = str(p["org"]), str(p["pid"]), p["ms"], p["bd"]
            cnt = sum(1 for s in st["cashier_shifts"] if str(s["organization_id"]) == org and str(s["property_id"]) == pid and abs(float(s.get("variance") or 0)) > 0.01 and ms <= s["opened_at"].date() <= bd)
            return _FakeR3Result([{"v": cnt}])

        if "FROM bil.discount_requests dr" in sql:
            return _FakeR3Result(st["discount_requests"])

        if "FROM bil.refund_requests rr" in sql:
            return _FakeR3Result(st["refund_requests"])

        if "FROM fnb.approvals a" in sql:
            return _FakeR3Result(st["fnb_approvals"])

        # Export Jobs
        if "INSERT INTO ana.report_export_jobs" in sql:
            st["exports"].append({
                "id": p["id"], "organization_id": p["org"], "property_id": p["pid"],
                "export_code": p["ec"], "report_type": p["rt"], "export_format": p["ef"],
                "status": "COMPLETED" if "COMPLETED" in sql else "PENDING",
                "filters_json": json.loads(p["fj"]),
                "summary_json": json.loads(p["sj"]) if "sj" in p else {},
                "row_count": p.get("rc", 0), "file_name": p.get("fn", ""),
                "mime_type": p.get("mt", "application/pdf"), "storage_backend": p.get("sb", "local"),
                "object_key": p.get("ok", ""), "error_message": "", "requested_by": p["by"],
                "created_at": datetime.now(timezone.utc), "completed_at": datetime.now(timezone.utc) if "COMPLETED" in sql else None,
            })
            return _FakeR3Result([], rowcount=1)

        if "FROM ana.report_export_jobs" in sql:
            org = str(p["org"])
            if p.get("eid"):
                eid = str(p["eid"])
                return _FakeR3Result([x for x in st["exports"] if str(x["organization_id"]) == org and (str(x["id"]) == eid or x["export_code"] == eid)][:1])
            pid = str(p["pid"])
            return _FakeR3Result([x for x in reversed(st["exports"]) if str(x["organization_id"]) == org and str(x["property_id"]) == pid])

        # Schedules & Deliveries
        if "INSERT INTO ana.scheduled_report_configs" in sql:
            row = {
                "id": p["id"], "organization_id": p["org"], "property_id": p["pid"],
                "schedule_name": p["sn"], "enabled": p["en"], "delivery_channel": p["dc"],
                "recipient_emails": json.loads(p["re"]), "recipient_whatsapp": p["rw"],
                "whatsapp_consent": p["wc"], "delivery_time": p["dt"], "timezone": p["tz"],
                "include_pdf": p["ipdf"], "currency_code": p["cc"],
                "sections_config": json.loads(p["sc"]), "last_dispatched_date": None,
                "created_by": p["by"], "updated_by": p["by"],
                "created_at": datetime.now(timezone.utc), "updated_at": datetime.now(timezone.utc),
            }
            st["schedules"].append(row)
            return _FakeR3Result([], rowcount=1)

        if "SELECT * FROM ana.scheduled_report_configs WHERE id = CAST(:id" in sql:
            return _FakeR3Result([x for x in st["schedules"] if str(x["id"]) == str(p["id"])][:1])

        if "FROM ana.scheduled_report_configs" in sql and "UPDATE" not in sql and "DELETE" not in sql:
            org = str(p["org"])
            if p.get("sid"):
                return _FakeR3Result([x for x in st["schedules"] if str(x["organization_id"]) == org and str(x["id"]) == str(p["sid"])][:1])
            pid = str(p["pid"])
            return _FakeR3Result([x for x in st["schedules"] if str(x["organization_id"]) == org and str(x["property_id"]) == pid])

        if "UPDATE ana.scheduled_report_configs SET last_dispatched_date" in sql:
            for c in st["schedules"]:
                if str(c["id"]) == str(p["sid"]):
                    c["last_dispatched_date"] = p["bd"]
            return _FakeR3Result([], rowcount=1)

        if "UPDATE ana.scheduled_report_configs" in sql:
            for c in st["schedules"]:
                if str(c["id"]) == str(p["id"]):
                    if p.get("en") is not None:
                        c["enabled"] = p["en"]
                    if p.get("sn"):
                        c["schedule_name"] = p["sn"]
            return _FakeR3Result([], rowcount=1)

        if "DELETE FROM ana.scheduled_report_configs" in sql:
            st["schedules"] = [c for c in st["schedules"] if str(c["id"]) != str(p["sid"])]
            return _FakeR3Result([], rowcount=1)

        if "INSERT INTO ana.scheduled_report_deliveries" in sql:
            st["deliveries"].append({
                "id": p["id"], "organization_id": p["org"], "property_id": p["pid"],
                "schedule_id": p["sid"], "business_date": p["bd"], "delivery_key": p["dkey"],
                "channel": p["ch"], "recipient": p["rec"], "status": p["st"],
                "attempt_count": 1, "provider_name": p["pn"], "provider_message_id": p["pmid"],
                "error_message": p["em"], "summary_snapshot": json.loads(p["ss"]),
                "triggered_by": p["tb"], "sent_at": p["sat"], "created_at": datetime.now(timezone.utc),
            })
            return _FakeR3Result([], rowcount=1)

        if "UPDATE ana.scheduled_report_deliveries" in sql:
            for d in st["deliveries"]:
                if str(d["id"]) == str(p["id"]):
                    d["status"] = p["st"]
                    d["attempt_count"] += 1
                    d["provider_message_id"] = p["pmid"]
                    d["error_message"] = p["em"]
                    d["triggered_by"] = p["tb"]
            return _FakeR3Result([], rowcount=1)

        if "FROM ana.scheduled_report_deliveries d" in sql:
            org, pid = str(p["org"]), str(p["pid"])
            return _FakeR3Result([
                {**d, "schedule_name": "Daily Owner Summary"}
                for d in reversed(st["deliveries"])
                if str(d["organization_id"]) == org and str(d["property_id"]) == pid
            ])

        if "FROM ana.scheduled_report_deliveries" in sql:
            org, sid, bd, ch, rec = str(p["org"]), str(p["sid"]), p["bd"], p["ch"], p["rec"]
            return _FakeR3Result([
                d for d in st["deliveries"]
                if str(d["organization_id"]) == org and str(d["schedule_id"]) == sid and d["business_date"] == bd and d["channel"] == ch and d["recipient"] == rec
            ][:1])

        return _FakeR3Result([])


def test_reports_domain_math_exports_and_schema():
    """Verify DDL hygiene, date window fairness, zero-baseline comparison, KPI math, PDF & XLSX generation."""
    pg_dialect = postgresql.dialect()
    for idx, stmt in enumerate(PHASE31_REPORTS_DDL):
        params = text(stmt).compile(dialect=pg_dialect).params
        assert not params, f"PHASE31_REPORTS_DDL[{idx}] unexpectedly binds params: {list(params.keys())}"

    assert (ROOT / "migrations" / "versions" / "20261220_01_reports_dashboard_4_7.py").exists()

    # Partial month MTD comparison matches equivalent prior-month days
    win = resolve_report_date_range(preset="this_month", business_date=date(2026, 3, 15))
    assert win["dateFrom"] == date(2026, 3, 1) and win["dateTo"] == date(2026, 3, 15)
    assert win["compareFrom"] == date(2026, 2, 1) and win["compareTo"] == date(2026, 2, 15)
    assert win["isPartialMonth"] is True

    # Zero baseline never returns infinity
    cmp_zero = compute_comparison(Decimal("500.00"), Decimal("0.00"))
    assert cmp_zero["comparable"] is False and cmp_zero["pctChange"] is None and cmp_zero["delta"] == 500.0

    # Normal comparison
    cmp_ok = compute_comparison(Decimal("150.00"), Decimal("100.00"))
    assert cmp_ok["comparable"] is True and cmp_ok["pctChange"] == 50.0

    # Occupancy / ADR / RevPAR including zero eligible room safety
    kpis = compute_room_kpis(room_revenue=Decimal("1200.00"), sold_room_nights=6, eligible_available_room_nights=8)
    assert kpis["occupancyPct"] == 75.0 and kpis["adr"] == 200.0 and kpis["revpar"] == 150.0
    kpis_zero = compute_room_kpis(room_revenue=Decimal("0.00"), sold_room_nights=0, eligible_available_room_nights=0)
    assert kpis_zero["occupancyPct"] == 0.0 and kpis_zero["adr"] == 0.0 and kpis_zero["revpar"] == 0.0

    # Explicit booking sources
    assert normalize_booking_source("Direct Website") == "Website"
    assert normalize_booking_source("Phone Inquiry") == "Phone"
    assert normalize_booking_source("Walk-In") == "Walk-In"
    assert normalize_booking_source("Booking.com") == "OTA / Partner"
    assert normalize_booking_source("") == "Unknown / Not Recorded"
    assert classify_ageing_bucket(45) == "31-60 Days"

    # RBAC coverage
    assert "reports:schedule:manage" in ROLE_PERMISSIONS["General Manager"]
    assert "reports:finance:read" not in ROLE_PERMISSIONS["Receptionist"]
    assert "reports:occupancy:read" in ROLE_PERMISSIONS["Receptionist"]

    # Real PDF & XLSX bytes verification
    pdf_bytes = render_executive_report_pdf(
        property_name="Thalsewana Resort",
        report_title="Owner Executive Summary",
        period_label="2026-12-01 to 2026-12-20",
        filters_label="None",
        currency="LKR",
        kpis=[("Occupancy", "75.0%"), ("Revenue", "LKR 250,000.00")],
        sections=[{"title": "Departments", "headers": ["Department", "Net"], "rows": [["Rooms", Decimal("200000.00")], ["Kitchen", Decimal("50000.00")]], "rightAlignCols": {1}, "totalsRow": ["TOTAL", Decimal("250000.00")]}],
    )
    assert pdf_bytes.startswith(b"%PDF-") and len(pdf_bytes) > 1200

    xlsx_bytes = build_xlsx_bytes(
        property_name="Thalsewana Resort",
        sheets=[{"name": "Sales", "title": "Sales", "subtitle": "Period", "headers": ["Dept", "Amount"], "rows": [["Rooms", Decimal("12345.67")]]}],
    )
    wb = load_workbook(io.BytesIO(xlsx_bytes))
    ws = wb["Sales"]
    assert ws.cell(row=5, column=2).value == 12345.67  # numeric cell, not formatted text
    assert ws.freeze_panes == "A5"


def test_reports_4_7_end_to_end_workflows(monkeypatch, tmp_path):
    """Run Sections 17.1-17.9 end-to-end against analytics-service ASGI routes."""
    _install_prom_stub(monkeypatch)
    monkeypatch.setenv("VORWIK_ALLOW_INSECURE_DEFAULTS", "1")
    monkeypatch.setenv("VORWIK_REDIS_DISABLED", "1")
    monkeypatch.setenv("VORWIK_LOCAL_STORAGE_DIR", str(tmp_path / "media"))
    monkeypatch.setenv("CRON_SECRET", "vorvik-cron-test-secret")
    monkeypatch.delenv("WHATSAPP_ACCESS_TOKEN", raising=False)
    monkeypatch.delenv("WHATSAPP_PHONE_NUMBER_ID", raising=False)

    ana_mod = r3_mod._load_service("vorvik_ana_47_qa", "services/analytics-service/app/main.py")
    eng_mod = sys.modules["reporting_engine"]
    exp_mod = sys.modules["reporting_exports_schedules"]

    async def _noop(*args, **kwargs):
        return None

    monkeypatch.setattr(eng_mod, "ensure_phase31_reports_schema", _noop)
    monkeypatch.setattr(exp_mod, "ensure_phase31_reports_schema", _noop)

    sent_emails: list[dict] = []

    def _fake_send_email(*, to, subject, html_body, attachments=None, reply_to=None):
        sent_emails.append({"to": to, "subject": subject, "attachments": attachments})
        return {"status": "sent", "provider": "test_smtp", "messageId": f"msg-{len(sent_emails)}"}

    monkeypatch.setattr(exp_mod, "send_email", _fake_send_email)

    org_id = str(uuid4())
    prop_id = str(uuid4())
    other_org = str(uuid4())
    other_prop = str(uuid4())
    rt_std_id = str(uuid4())
    rt_ooo_id = str(uuid4())
    bdate = date(2026, 12, 15)
    yday = bdate - timedelta(days=1)
    now_dt = datetime(2026, 12, 15, 10, 0, tzinfo=timezone.utc)

    fol1_id, fol2_id = str(uuid4()), str(uuid4())
    ord1_id, ord2_id = str(uuid4()), str(uuid4())

    state = {
        "properties": [
            {"id": prop_id, "organization_id": org_id, "slug": "thalsewana", "name": "Thalsewana Beach Resort", "legal_name": "Thalsewana Pvt Ltd", "currency_code": "LKR", "business_date": bdate, "timezone": "Asia/Colombo", "rooms_count": 4},
            {"id": other_prop, "organization_id": other_org, "slug": "other-hotel", "name": "Other Hotel", "legal_name": "Other Pvt Ltd", "currency_code": "USD", "business_date": bdate, "timezone": "UTC", "rooms_count": 2},
        ],
        "rooms": [
            {"id": str(uuid4()), "organization_id": org_id, "property_id": prop_id, "room_type_id": rt_std_id, "room_number": "101", "room_type": "Deluxe Room", "category": "standard_room", "operational_status": "Occupied", "housekeeping": "Inspected", "note": "", "created_date": bdate - timedelta(days=40)},
            {"id": str(uuid4()), "organization_id": org_id, "property_id": prop_id, "room_type_id": rt_std_id, "room_number": "102", "room_type": "Deluxe Room", "category": "standard_room", "operational_status": "Available", "housekeeping": "Inspected", "note": "", "created_date": bdate - timedelta(days=40)},
            {"id": str(uuid4()), "organization_id": org_id, "property_id": prop_id, "room_type_id": rt_std_id, "room_number": "103", "room_type": "Deluxe Room", "category": "standard_room", "operational_status": "Available", "housekeeping": "Clean", "note": "", "created_date": bdate - timedelta(days=40)},
            {"id": str(uuid4()), "organization_id": org_id, "property_id": prop_id, "room_type_id": rt_ooo_id, "room_number": "104", "room_type": "Villa Suite", "category": "villa", "operational_status": "Maintenance", "housekeeping": "Clean", "note": "AC repair", "created_date": bdate - timedelta(days=40)},
        ],
        "room_blocks": [
            {"organization_id": org_id, "property_id": prop_id, "room_number": "104", "block_type": "MAINTENANCE", "start_date": bdate - timedelta(days=1), "end_date": bdate + timedelta(days=3)},
        ],
        "reservations": [
            {"code": "RES-1", "organization_id": org_id, "property_id": prop_id, "room_type_id": rt_std_id, "room_number": "101", "room_type": "Deluxe Room", "guest_name": "Nimal Silva", "adults": 2, "children": 1, "check_in_date": bdate, "check_out_date": bdate + timedelta(days=2), "nights": 2, "nightly_rate": Decimal("25000.00"), "subtotal_amount": Decimal("50000.00"), "total_amount": Decimal("50000.00"), "paid_amount": Decimal("20000.00"), "booking_status": "Checked In", "channel": "Direct Website", "stay_type": "standard", "created_at": now_dt},
            {"code": "RES-2", "organization_id": org_id, "property_id": prop_id, "room_type_id": rt_std_id, "room_number": "102", "room_type": "Deluxe Room", "guest_name": "Kamal Fernando", "adults": 1, "children": 0, "check_in_date": bdate - timedelta(days=1), "check_out_date": bdate, "nights": 1, "nightly_rate": Decimal("20000.00"), "subtotal_amount": Decimal("20000.00"), "total_amount": Decimal("20000.00"), "paid_amount": Decimal("20000.00"), "booking_status": "Checked Out", "channel": "Phone", "stay_type": "standard", "created_at": now_dt - timedelta(days=2)},
            {"code": "RES-3", "organization_id": org_id, "property_id": prop_id, "room_type_id": rt_std_id, "room_number": "103", "room_type": "Deluxe Room", "guest_name": "Maya Jayawardena", "adults": 2, "children": 0, "check_in_date": bdate, "check_out_date": bdate + timedelta(days=2), "nights": 2, "nightly_rate": Decimal("20000.00"), "subtotal_amount": Decimal("40000.00"), "total_amount": Decimal("40000.00"), "paid_amount": Decimal("0.00"), "booking_status": "Cancelled", "channel": "Walk-In", "cancellation_reason": "Flight delayed", "cancellation_fee_amount": Decimal("5000.00"), "refund_amount": Decimal("10000.00"), "cancelled_at": bdate, "stay_type": "standard", "created_at": now_dt - timedelta(days=3)},
            {"code": "RES-4", "organization_id": org_id, "property_id": prop_id, "room_type_id": rt_std_id, "room_number": "103", "room_type": "Deluxe Room", "guest_name": "Late Guest", "adults": 1, "children": 0, "check_in_date": bdate, "check_out_date": bdate + timedelta(days=1), "nights": 1, "nightly_rate": Decimal("15000.00"), "subtotal_amount": Decimal("15000.00"), "total_amount": Decimal("15000.00"), "paid_amount": Decimal("0.00"), "no_show_fee": Decimal("15000.00"), "booking_status": "No-Show", "channel": "", "stay_type": "standard", "created_at": now_dt - timedelta(days=1)},
        ],
        "folios": [
            {"id": fol1_id, "organization_id": org_id, "property_id": prop_id, "code": "FOL-1", "reservation_id": "RES-1", "guest_name": "Nimal Silva", "room_label": "101", "total_amount": Decimal("29500.00"), "balance_amount": Decimal("9500.00"), "business_date": bdate},
            {"id": fol2_id, "organization_id": org_id, "property_id": prop_id, "code": "FOL-2", "reservation_id": "RES-2", "guest_name": "Kamal Fernando", "room_label": "102", "total_amount": Decimal("20000.00"), "balance_amount": Decimal("0.00"), "business_date": yday},
        ],
        "folio_items": [
            # Room revenue today
            {"id": str(uuid4()), "organization_id": org_id, "folio_id": fol1_id, "service_date": bdate, "category": "room", "source_module": "pms", "label": "Room Night 101", "subtotal_amount": Decimal("25000.00"), "discount_amount": Decimal("0.00"), "tax_amount": Decimal("0.00"), "amount": Decimal("25000.00"), "is_credit": False, "is_voided": False, "posted_by": "frontdesk@thalsewana.lk", "created_at": now_dt},
            # F&B order transferred to guest folio — MUST NOT be double-counted in department sales!
            {"id": str(uuid4()), "organization_id": org_id, "folio_id": fol1_id, "service_date": bdate, "category": "fnb", "source_module": "fnb", "label": "F&B Order ORD-1", "subtotal_amount": Decimal("4500.00"), "discount_amount": Decimal("0.00"), "tax_amount": Decimal("0.00"), "amount": Decimal("4500.00"), "is_credit": False, "is_voided": False, "posted_by": "waiter@thalsewana.lk", "created_at": now_dt},
            # Other service (Laundry)
            {"id": str(uuid4()), "organization_id": org_id, "folio_id": fol2_id, "service_date": yday, "category": "laundry", "source_module": "manual", "label": "Laundry Express", "subtotal_amount": Decimal("1200.00"), "discount_amount": Decimal("0.00"), "tax_amount": Decimal("0.00"), "amount": Decimal("1200.00"), "is_credit": False, "is_voided": False, "posted_by": "frontdesk@thalsewana.lk", "created_at": now_dt - timedelta(days=1)},
            # Voided folio charge for immutable audit log
            {"id": str(uuid4()), "organization_id": org_id, "folio_id": fol1_id, "service_date": bdate, "category": "misc", "source_module": "manual", "label": "Wrong MiniBar Entry", "subtotal_amount": Decimal("800.00"), "discount_amount": Decimal("0.00"), "tax_amount": Decimal("0.00"), "amount": Decimal("800.00"), "is_credit": False, "is_voided": True, "void_reason": "Posted to wrong room", "posted_by": "rec@thalsewana.lk", "created_at": now_dt},
        ],
        "fnb_orders": [
            {"id": ord1_id, "organization_id": org_id, "property_id": prop_id, "order_number": "ORD-1", "source": "room_service", "order_type": "room_service", "order_status": "SERVED", "room_number": "101", "subtotal": Decimal("4500.00"), "discount_total": Decimal("0.00"), "tax_total": Decimal("0.00"), "service_charge_total": Decimal("0.00"), "refunded_amount": Decimal("0.00"), "total_amount": Decimal("4500.00"), "created_by": "waiter@thalsewana.lk", "primary_dept": "kitchen", "created_at": now_dt},
            {"id": ord2_id, "organization_id": org_id, "property_id": prop_id, "order_number": "ORD-2", "source": "pos", "order_type": "dine_in", "order_status": "COMPLETED", "room_number": "", "subtotal": Decimal("3000.00"), "discount_total": Decimal("300.00"), "tax_total": Decimal("0.00"), "service_charge_total": Decimal("0.00"), "refunded_amount": Decimal("0.00"), "total_amount": Decimal("2700.00"), "created_by": "bartender@thalsewana.lk", "primary_dept": "bar", "created_at": now_dt},
        ],
        "fnb_order_items": [
            {"id": str(uuid4()), "order_id": ord1_id, "item_name": "Seafood Rice & Curry", "variant_name": "", "category_name": "Mains", "ticket_prefix": "KOT", "quantity": Decimal("2"), "unit_price": Decimal("2250.00"), "line_subtotal": Decimal("4500.00"), "tax_amount": Decimal("0.00"), "service_charge_amount": Decimal("0.00"), "line_total": Decimal("4500.00"), "item_status": "SERVED"},
            {"id": str(uuid4()), "order_id": ord2_id, "item_name": "Arrack Lion Cocktail", "variant_name": "", "category_name": "Cocktails", "ticket_prefix": "BOT", "quantity": Decimal("2"), "unit_price": Decimal("1500.00"), "line_subtotal": Decimal("3000.00"), "tax_amount": Decimal("0.00"), "service_charge_amount": Decimal("0.00"), "line_total": Decimal("3000.00"), "item_status": "SERVED"},
        ],
        "payments": [
            {"id": str(uuid4()), "organization_id": org_id, "property_id": prop_id, "folio_id": fol1_id, "payment_code": "PAY-1", "amount": Decimal("20000.00"), "currency": "LKR", "method": "Cash", "status": "Confirmed", "is_advance": False, "unallocated_amount": Decimal("0.00"), "payer_name": "Nimal Silva", "received_by": "cashier@thalsewana.lk", "created_at": now_dt},
            {"id": str(uuid4()), "organization_id": org_id, "property_id": prop_id, "folio_id": fol1_id, "payment_code": "ADV-1", "amount": Decimal("10000.00"), "currency": "LKR", "method": "Bank Transfer", "status": "Confirmed", "is_advance": True, "allocated_amount": Decimal("0.00"), "unallocated_amount": Decimal("10000.00"), "refunded_amount": Decimal("0.00"), "payer_name": "Nimal Silva", "received_by": "cashier@thalsewana.lk", "created_at": now_dt},
            {"id": str(uuid4()), "organization_id": org_id, "property_id": prop_id, "folio_id": fol1_id, "payment_code": "SLIP-1", "amount": Decimal("7500.00"), "currency": "LKR", "method": "Bank Transfer", "status": "Pending", "is_advance": False, "unallocated_amount": Decimal("0.00"), "reference_no": "BOC-9981", "payer_name": "Nimal Silva", "received_by": "rec@thalsewana.lk", "created_at": now_dt},
        ],
        "fnb_payments": [
            {"id": str(uuid4()), "organization_id": org_id, "property_id": prop_id, "payment_method": "Card", "amount": Decimal("2700.00"), "refunded_amount": Decimal("0.00"), "status": "PAID", "processed_by": "cashier@thalsewana.lk", "created_at": now_dt},
        ],
        "corporate_invoices": [
            {"id": str(uuid4()), "organization_id": org_id, "property_id": prop_id, "invoice_number": "CORP-001", "company_name": "Ceylon Travels Ltd", "status": "ISSUED", "issue_date": bdate - timedelta(days=45), "due_date": bdate - timedelta(days=15), "total_amount": Decimal("50000.00"), "paid_amount": Decimal("10000.00"), "credited_amount": Decimal("0.00"), "balance_amount": Decimal("40000.00")},
        ],
        "expenses": [
            {"id": str(uuid4()), "organization_id": org_id, "property_id": prop_id, "code": "EXP-1", "title": "Electricity CEB", "description": "Monthly power", "category": "Electricity", "department": "Maintenance", "supplier_name": "CEB", "payment_method": "Bank Transfer", "approval_status": "APPROVED", "payment_status": "PAID", "expense_date": bdate, "amount": Decimal("12000.00"), "paid_amount": Decimal("12000.00"), "reference_no": "CEB-1"},
            {"id": str(uuid4()), "organization_id": org_id, "property_id": prop_id, "code": "EXP-2", "title": "Fresh Seafood", "description": "Pending seafood bill", "category": "Food Supplies", "department": "F&B", "supplier_name": "Galle Fisheries", "payment_method": "Cash", "approval_status": "PENDING_APPROVAL", "payment_status": "UNPAID", "expense_date": bdate, "amount": Decimal("5000.00"), "paid_amount": Decimal("0.00"), "reference_no": ""},
        ],
        "cashier_shifts": [
            {"organization_id": org_id, "property_id": prop_id, "shift_code": "SHF-01", "cashier_email": "cashier@thalsewana.lk", "cashier_name": "Kasun", "department": "Front Desk", "status": "CLOSED", "reconciliation_status": "SHORTAGE", "opening_balance": Decimal("5000.00"), "cash_sales": Decimal("20000.00"), "card_sales": Decimal("2700.00"), "cash_paid_out": Decimal("0.00"), "cash_refunds": Decimal("0.00"), "expected_cash": Decimal("25000.00"), "actual_cash": Decimal("24800.00"), "variance": Decimal("-200.00"), "opened_at": now_dt, "closed_at": now_dt},
        ],
        "discount_requests": [
            {"id": str(uuid4()), "folio_code": "FOL-1", "reservation_code": "RES-1", "scope": "bill", "discount_type": "fixed", "original_amount": Decimal("3000.00"), "discount_amount": Decimal("300.00"), "reason": "VIP welcome", "requested_by": "bartender@thalsewana.lk", "reviewed_by": "gm@thalsewana.lk", "status": "APPROVED", "created_at": now_dt},
        ],
        "refund_requests": [],
        "fnb_approvals": [],
        "exports": [],
        "schedules": [],
        "deliveries": [],
    }

    async def override_db():
        async with _FakeReportingSession(state) as s:
            yield s

    ana_mod.app.dependency_overrides[ana_mod.get_db_session] = override_db
    owner_h = {"Authorization": f"Bearer {_tok('Owner', org_id)}", "X-Property-ID": prop_id}
    rec_h = {"Authorization": f"Bearer {_tok('Receptionist', org_id)}", "X-Property-ID": prop_id}
    other_h = {"Authorization": f"Bearer {_tok('Owner', other_org)}", "X-Property-ID": other_prop}

    async def _run():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=ana_mod.app), base_url="http://test") as cli:
            # 17.1 Owner Dashboard
            dash_r = await cli.get("/api/v1/reports/owner-dashboard", headers=owner_h)
            assert dash_r.status_code == 200, dash_r.text
            dash = dash_r.json()
            assert dash["operations"]["arrivalsToday"] == 1
            assert dash["operations"]["departuresToday"] == 1
            assert dash["operations"]["inHouseGuests"] == 3
            assert dash["operations"]["eligibleAvailableRooms"] == 3  # room 104 under maintenance excluded
            assert dash["collectionsAndBalances"]["pendingPaymentSlipsCount"] == 1
            assert dash["collectionsAndBalances"]["pendingPaymentSlipsAmount"] == 7500.0
            assert dash["collectionsAndBalances"]["unallocatedAdvancesTotal"] == 10000.0
            assert dash["collectionsAndBalances"]["outstandingGuestBalances"] == 9500.0
            assert dash["collectionsAndBalances"]["corporateReceivables"] == 40000.0
            # Earned revenue today = Room (25000) + Kitchen (4500) + Bar (2700 net) = 32200.0 — NO double count of FOL-1's 4500 F&B transfer!
            assert dash["revenue"]["revenueToday"] == 32200.0
            assert dash["reconciliation"]["fnbFolioTransfersExcludedFromMisc"] == 4500.0
            # Payments collected today = Cash 20000 + Card F&B 2700 = 22700.0 (Advances 10000 & Pending slip 7500 kept strictly separate!)
            assert dash["collectionsAndBalances"]["paymentsReceivedToday"] == 22700.0

            # 17.2 Occupancy / ADR / RevPAR + zero available denominator safety
            occ_r = await cli.get("/api/v1/reports/occupancy?preset=today", headers=owner_h)
            assert occ_r.status_code == 200
            occ = occ_r.json()
            assert occ["summary"]["soldRoomNights"] == 1
            assert occ["summary"]["eligibleAvailableRoomNights"] == 3
            assert occ["summary"]["adr"] == 25000.0
            occ_ooo = await cli.get(f"/api/v1/reports/occupancy?preset=today&room_type_id={rt_ooo_id}", headers=owner_h)
            assert occ_ooo.status_code == 200 and occ_ooo.json()["summary"]["occupancyPct"] == 0.0

            # 17.3 Sales Report & Drill-down
            sales_r = await cli.get("/api/v1/reports/sales?preset=today", headers=owner_h)
            assert sales_r.status_code == 200
            sales = sales_r.json()
            assert sales["departmentTotals"]["netSales"] == 32200.0
            assert sales["bestSellersByRevenue"][0]["itemName"] == "Seafood Rice & Curry"
            drill_item = await cli.get("/api/v1/reports/drilldown?metric=item_orders&preset=today&filter_value=Seafood+Rice+%26+Curry", headers=owner_h)
            assert drill_item.status_code == 200 and drill_item.json()["count"] == 1

            # 17.4 Expenses & Drill-down
            exp_r = await cli.get("/api/v1/reports/expenses?preset=this_month", headers=owner_h)
            assert exp_r.status_code == 200
            exp = exp_r.json()
            assert exp["summary"]["totalApprovedExpenses"] == 12000.0
            assert exp["summary"]["pendingApprovalExpenses"] == 5000.0
            drill_exp = await cli.get("/api/v1/reports/drilldown?metric=expense_items&preset=this_month&filter_value=Electricity", headers=owner_h)
            assert drill_exp.status_code == 200 and len(drill_exp.json()["items"]) == 1

            # 17.5 & 17.6 Booking Sources + Cancellations/No-Shows/Advances/Receivables
            src_r = await cli.get("/api/v1/reports/booking-sources?preset=last_30d", headers=owner_h)
            assert src_r.status_code == 200
            src_names = {x["source"] for x in src_r.json()["sources"]}
            assert {"Website", "Phone", "Walk-In", "Unknown / Not Recorded"}.issubset(src_names)

            act_r = await cli.get("/api/v1/reports/activity-receivables?preset=last_30d", headers=owner_h)
            assert act_r.status_code == 200
            act = act_r.json()
            assert act["cancellations"]["count"] == 1 and act["noShows"]["count"] == 1
            assert act["advances"]["unallocatedBalance"] == 10000.0
            assert act["receivables"]["totalOutstanding"] == 49500.0

            # 17.7 Staff Attribution vs Cashier Collections & Voids/Discounts Audit
            st_r = await cli.get("/api/v1/reports/staff-audit?preset=last_30d", headers=owner_h)
            assert st_r.status_code == 200
            st_data = st_r.json()
            assert any(x["staffEmail"] == "waiter@thalsewana.lk" and x["attributedSales"] == 4500.0 and x["totalCollected"] == 0.0 for x in st_data["staffAttributionVsCollections"])
            assert any(
                x["staffEmail"] == "cashier@thalsewana.lk"
                and x["cashCollected"] == 20000.0
                and x["cardCollected"] == 2700.0
                and x["otherCollected"] == 10000.0
                and x["totalCollected"] == 32700.0
                for x in st_data["staffAttributionVsCollections"]
            )
            assert len(st_data["voidsAndDiscountsAudit"]) == 2  # 1 discount + 1 voided folio item

            # 17.8 PDF + XLSX Exports + Cross-Property Isolation
            pdf_exp = await cli.post("/api/v1/reports/exports", headers=owner_h, json={"reportType": "sales", "exportFormat": "pdf", "preset": "today"})
            assert pdf_exp.status_code == 201
            dl_pdf = await cli.get(pdf_exp.json()["downloadUrl"], headers=owner_h)
            assert dl_pdf.status_code == 200 and dl_pdf.content.startswith(b"%PDF-")

            xlsx_exp = await cli.post("/api/v1/reports/exports", headers=owner_h, json={"reportType": "owner_summary", "exportFormat": "xlsx", "preset": "today"})
            assert xlsx_exp.status_code == 201
            dl_xlsx = await cli.get(xlsx_exp.json()["downloadUrl"], headers=owner_h)
            assert dl_xlsx.status_code == 200
            wb = load_workbook(io.BytesIO(dl_xlsx.content))
            assert "Owner Summary" in wb.sheetnames and "Department MTD" in wb.sheetnames

            # Tenant Isolation: Another org/property cannot download our export
            iso_dl = await cli.get(xlsx_exp.json()["downloadUrl"], headers=other_h)
            assert iso_dl.status_code in (403, 404)

            # RBAC: Receptionist allowed occupancy, blocked from finance/schedules
            assert (await cli.get("/api/v1/reports/occupancy?preset=today", headers=rec_h)).status_code == 200
            assert (await cli.get("/api/v1/reports/expenses", headers=rec_h)).status_code == 403
            assert (await cli.get("/api/v1/reports/schedules", headers=rec_h)).status_code == 403

            # 17.9 Scheduled Daily Owner Summaries (Email + WhatsApp honest state + Idempotency)
            sc = await cli.post("/api/v1/reports/schedules", headers=owner_h, json={
                "scheduleName": "Owner Morning Brief",
                "deliveryChannel": "both",
                "recipientEmails": ["owner@thalsewana.lk"],
                "recipientWhatsapp": "+94771234567",
                "deliveryTime": "08:00",
                "includePdf": True,
            })
            assert sc.status_code == 201
            sid = sc.json()["id"]

            # First cron run sends Email (with PDF attachment) + records WhatsApp FAILED honestly
            cron1 = await cli.post("/api/v1/reports/schedules/cron-run", headers={"X-Cron-Secret": "vorvik-cron-test-secret"})
            assert cron1.status_code == 200
            assert len(sent_emails) == 1 and sent_emails[0]["attachments"][0]["filename"].endswith(".pdf")
            wa_res = next(r for r in cron1.json()["dispatched"][0]["results"] if r["channel"] == "whatsapp")
            assert wa_res["status"] == "FAILED" and "not configured" in wa_res["errorMessage"].lower()

            # Second cron run on same business_date MUST NOT send duplicate email
            cron2 = await cli.post("/api/v1/reports/schedules/cron-run", headers={"X-Cron-Secret": "vorvik-cron-test-secret"})
            assert cron2.status_code == 200 and len(sent_emails) == 1
            em_res2 = next(r for r in cron2.json()["dispatched"][0]["results"] if r["channel"] == "email")
            assert em_res2.get("idempotentSkipped") is True

            # Manual resend forces fresh delivery; disabled schedule is skipped by cron
            resend = await cli.post(f"/api/v1/reports/schedules/{sid}/send-now?force_resend=true", headers=owner_h)
            assert resend.status_code == 200 and len(sent_emails) == 2

            pause = await cli.patch(f"/api/v1/reports/schedules/{sid}", headers=owner_h, json={"enabled": False})
            assert pause.status_code == 200 and pause.json()["enabled"] is False
            cron3 = await cli.post("/api/v1/reports/schedules/cron-run", headers={"X-Cron-Secret": "vorvik-cron-test-secret"})
            assert cron3.status_code == 200 and cron3.json()["processed"] == 0

            logs = await cli.get("/api/v1/reports/schedules/deliveries", headers=owner_h)
            assert logs.status_code == 200 and len(logs.json()) >= 2

    asyncio.run(_run())
