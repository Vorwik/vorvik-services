"""SaaS Plan Entitlements & Capability Gatekeeper shared across all VORWIK microservices."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from fastapi import HTTPException
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from .cache import cache_delete, cache_delete_prefix, cache_get_json, cache_set_json
from .phase6_schema import ensure_phase6_schema

DEFAULT_PLATFORM_ORG_ID = "00000000-0000-0000-0000-000000000000"

FEATURE_LABELS: dict[str, str] = {
    "direct_booking": "Commission-Free Direct Booking Engine (/book)",
    "ota_ical_sync": "Two-Way OTA iCal Channel Sync (Booking.com / Airbnb)",
    "night_audit": "One-Click Night Audit & Cash Shift Drawer",
    "split_folios": "Split Folios (Guest/Corporate) & Multi-Window Accounting",
    "advanced_analytics": "Accountant & Compliance CSV Exports",
    "maintenance_ooo": "Maintenance Work Orders & OOO Room Blocking",
    "rate_plans_promos": "Seasonal Rate Plans & Promo Codes",
    "audit_log": "Immutable Anti-Fraud Audit Trail",
    "owner_watchdog": "Owner Anti-Theft & Cash Leakage Watchdog",
    "qr_concierge": "In-Room QR Digital Concierge & Upsell Menu",
    "expenses_payroll": "Staff Payroll, Utility Bills & Live Hotel P&L",
    "hotel_website": "Personal Boutique Hotel Website, Photo Gallery & Reviews",
    "reputation_intelligence": "AI Reputation Intelligence & Review-to-Recovery Engine",
    "kitchen_ai": "AI Kitchen Management, Supplier Bill Scanner & Stock Watchdog",
    "ai_passport_ocr": "AI Passport & National ID OCR Check-In",
    "linen_tracker": "Linen Inventory & WhatsApp Laundry Vendor Tracker",
    "multi_property_analytics": "Multi-Property Portfolio Analytics & Switching",
    "cross_property_vip": "Cross-Property Guest VIP Recognition",
    "custom_caps": "Custom Room & Property Caps",
    "dedicated_onboarding": "Dedicated Guided Onboarding & Staff Training",
}

ENTERPRISE_ONLY_FEATURES: set[str] = {
    "multi_property_analytics",
    "cross_property_vip",
    "custom_caps",
    "dedicated_onboarding",
}
DEFAULT_STARTER_FEATURES: dict[str, bool] = {
    k: (k == "maintenance_ooo") for k in FEATURE_LABELS
}
DEFAULT_PRO_FEATURES: dict[str, bool] = {
    k: (k not in ENTERPRISE_ONLY_FEATURES) for k in FEATURE_LABELS
}
DEFAULT_FULL_FEATURES: dict[str, bool] = {k: True for k in FEATURE_LABELS}


async def invalidate_org_entitlements(organization_id: str) -> None:
    await cache_delete(f"entitlements:v2:{organization_id}")
    await cache_delete(f"entitlements:{organization_id}")
    await cache_delete_prefix("pub:hotel:")


async def invalidate_all_entitlements() -> None:
    await cache_delete_prefix("entitlements:")
    await cache_delete_prefix("pub:hotel:")


async def get_org_entitlements(session: AsyncSession, organization_id: str) -> dict[str, Any]:
    """Resolve effective plan limits & capability flags for an organization (cached 30s in Redis)."""
    org_id = str(organization_id)
    if org_id == DEFAULT_PLATFORM_ORG_ID:
        return {
            "organizationId": org_id,
            "packageCode": "enterprise",
            "packageName": "Collection / Enterprise",
            "effectivePackageCode": "enterprise",
            "status": "Active",
            "trialExpired": False,
            "trialEndsAt": None,
            "trialDaysLeft": None,
            "currentPeriodEnd": None,
            "monthlyPriceUsd": 0.0,
            "maxProperties": 999,
            "maxRooms": 9999,
            "maxStaff": 999,
            "features": DEFAULT_FULL_FEATURES.copy(),
        }

    cache_key = f"entitlements:v2:{org_id}"
    cached = await cache_get_json(cache_key)
    if cached is not None:
        return cached

    try:
        sub = (
            await session.execute(
                text(
                    """
                    SELECT organization_id, package_code, status, custom_monthly_price,
                           custom_max_properties, custom_max_rooms, custom_max_staff,
                           trial_ends_at, current_period_end, billing_notes
                    FROM iam.org_subscriptions
                    WHERE organization_id = :org
                    """
                ),
                {"org": org_id},
            )
        ).mappings().first()
    except Exception:
        # Ensure Phase 6 tables exist on first cold start of non-identity microservices
        await session.rollback()
        await ensure_phase6_schema(session)
        await session.commit()
        sub = (
            await session.execute(
                text(
                    """
                    SELECT organization_id, package_code, status, custom_monthly_price,
                           custom_max_properties, custom_max_rooms, custom_max_staff,
                           trial_ends_at, current_period_end, billing_notes
                    FROM iam.org_subscriptions
                    WHERE organization_id = :org
                    """
                ),
                {"org": org_id},
            )
        ).mappings().first()

    now = datetime.now(timezone.utc)
    if not sub:
        # Legacy orgs created before Phase 6 default to Pro Active until Superadmin adjusts
        pkg_code = "pro"
        status_val = "Active"
        trial_ends = None
        period_end = None
        custom_price = None
        custom_props = None
        custom_rooms = None
        custom_staff = None
    else:
        pkg_code = sub["package_code"] or "starter"
        status_val = sub["status"] or "Active"
        trial_ends = sub["trial_ends_at"]
        period_end = sub["current_period_end"]
        custom_price = sub["custom_monthly_price"]
        custom_props = sub["custom_max_properties"]
        custom_rooms = sub["custom_max_rooms"]
        custom_staff = sub["custom_max_staff"]

    trial_expired = bool(status_val == "Trial" and trial_ends is not None and trial_ends < now)
    trial_days_left: int | None = None
    if status_val == "Trial" and trial_ends is not None:
        delta_secs = (trial_ends - now).total_seconds()
        trial_days_left = max(0, int((delta_secs + 86399) // 86400)) if delta_secs > 0 else 0
    effective_code = "starter" if trial_expired else pkg_code

    pkg = (
        await session.execute(
            text(
                """
                SELECT code, name, monthly_price_usd, max_properties, max_rooms, max_staff, features
                FROM iam.billing_packages
                WHERE code = :code
                """
            ),
            {"code": effective_code},
        )
    ).mappings().first()

    if not pkg:
        result = {
            "organizationId": org_id,
            "packageCode": pkg_code,
            "packageName": effective_code.title(),
            "effectivePackageCode": effective_code,
            "status": status_val,
            "trialExpired": trial_expired,
            "trialEndsAt": trial_ends.isoformat() if trial_ends else None,
            "trialDaysLeft": trial_days_left,
            "currentPeriodEnd": period_end.isoformat() if period_end else None,
            "monthlyPriceUsd": float(custom_price) if custom_price is not None else 0.0,
            "maxProperties": int(custom_props or 1),
            "maxRooms": int(custom_rooms or 10),
            "maxStaff": int(custom_staff or 3),
            "features": DEFAULT_STARTER_FEATURES.copy(),
        }
    else:
        raw_feats = dict(pkg["features"] or {})
        if effective_code == "enterprise":
            features = DEFAULT_FULL_FEATURES.copy()
        elif effective_code == "pro":
            features = DEFAULT_PRO_FEATURES.copy()
        else:
            features = {
                k: bool(raw_feats.get(k, False)) or (k == "maintenance_ooo")
                for k in FEATURE_LABELS
            }
        result = {
            "organizationId": org_id,
            "packageCode": pkg_code,
            "packageName": pkg["name"],
            "effectivePackageCode": effective_code,
            "status": status_val,
            "trialExpired": trial_expired,
            "trialEndsAt": trial_ends.isoformat() if trial_ends else None,
            "trialDaysLeft": trial_days_left,
            "currentPeriodEnd": period_end.isoformat() if period_end else None,
            "monthlyPriceUsd": float(custom_price if custom_price is not None else pkg["monthly_price_usd"]),
            "maxProperties": int(custom_props if custom_props is not None else pkg["max_properties"]),
            "maxRooms": int(custom_rooms if custom_rooms is not None else pkg["max_rooms"]),
            "maxStaff": int(custom_staff if custom_staff is not None else pkg["max_staff"]),
            "features": features,
        }

    await cache_set_json(cache_key, result, ttl_seconds=30)
    return result


async def require_feature(session: AsyncSession, organization_id: str, feature_key: str) -> dict[str, Any]:
    """Enforce subscription active status and capability flag at API layer (HTTP 402 Payment Required)."""
    ent = await get_org_entitlements(session, organization_id)
    if ent["status"] == "Suspended":
        raise HTTPException(
            status_code=402,
            detail="Your VORWIK subscription is currently suspended. Please contact our billing team to reactivate your account.",
        )
    if not ent["features"].get(feature_key, False):
        feat_name = FEATURE_LABELS.get(feature_key, feature_key)
        raise HTTPException(
            status_code=402,
            detail=(
                f"{feat_name} is not included in your current {ent['packageName']} plan. "
                "Contact VORWIK Sales to upgrade your package."
            ),
        )
    return ent


async def require_quota(
    session: AsyncSession,
    organization_id: str,
    *,
    quota_key: str,
    current_count: int,
    increment: int = 1,
) -> dict[str, Any]:
    """Enforce maxRooms / maxProperties / maxStaff package limits (HTTP 402 Payment Required)."""
    ent = await get_org_entitlements(session, organization_id)
    if ent["status"] == "Suspended":
        raise HTTPException(
            status_code=402,
            detail="Your VORWIK subscription is currently suspended. Please contact our billing team.",
        )
    limit = int(ent.get(quota_key, 0))
    if current_count + increment > limit:
        friendly = {
            "maxRooms": "rooms",
            "maxProperties": "properties",
            "maxStaff": "staff members",
        }.get(quota_key, quota_key)
        raise HTTPException(
            status_code=402,
            detail=(
                f"Plan limit reached: your {ent['packageName']} plan allows up to {limit} {friendly} "
                f"(currently {current_count}). Talk to VORWIK Sales to upgrade your capacity."
            ),
        )
    return ent
