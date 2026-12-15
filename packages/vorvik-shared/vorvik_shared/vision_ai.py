"""Pluggable Vision & Document AI Extractor for VORWIK Menus and Kitchen Supplier Bills.

Supports:
1. Google Gemini 2.5 Flash (`GEMINI_API_KEY`) — recommended for photo/PDF OCR & structured JSON.
2. OpenAI-compatible Vision (`OPENAI_API_KEY` + optional `AI_API_BASE`) — optional alternative.
3. Built-in deterministic text parser fallback — works at $0 when pasting menu/bill text or when
   no external Vision API key is configured. Never fabricates data.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
from datetime import date
from typing import Any

import httpx


ALLOWED_VISION_MIME_TYPES = frozenset(
    {"image/jpeg", "image/jpg", "image/png", "image/webp", "image/gif", "application/pdf"}
)
MAX_VISION_BASE64_CHARS = 8_500_000  # ~6.2 MB raw decoded ceiling for serverless memory safety


def _strip_data_url_prefix(data: str) -> tuple[str, str]:
    """Return (raw_base64, mime_type) from a data URL or raw base64 string."""
    s = (data or "").strip()
    if len(s) > MAX_VISION_BASE64_CHARS:
        raise ValueError("Uploaded document exceeds maximum allowed size (6 MB limit).")
    if s.startswith("data:") and "," in s:
        header, b64 = s.split(",", 1)
        mime = header[5:].split(";")[0].strip().lower() or "image/jpeg"
        if mime not in ALLOWED_VISION_MIME_TYPES:
            raise ValueError(f"Unsupported document MIME type: {mime}")
        return b64.strip(), mime
    return s, "image/jpeg"


def _extract_json_block(text_val: str) -> dict[str, Any]:
    s = (text_val or "").strip()
    if s.startswith("```"):
        s = re.sub(r"^```(?:json)?\s*", "", s)
        s = re.sub(r"\s*```$", "", s)
    try:
        return json.loads(s)
    except Exception:
        m = re.search(r"\{.*\}", s, flags=re.DOTALL)
        if m:
            try:
                return json.loads(m.group(0))
            except Exception:
                pass
    return {}


_DISCOVERED_FLASH_MODELS: list[str] = []


async def _discover_gemini_flash_models(client: httpx.AsyncClient, api_key: str) -> list[str]:
    """Query Google's live /v1beta/models endpoint so VORWIK never breaks when Gemini rotates model IDs."""
    global _DISCOVERED_FLASH_MODELS
    if _DISCOVERED_FLASH_MODELS:
        return _DISCOVERED_FLASH_MODELS
    try:
        resp = await client.get(
            "https://generativelanguage.googleapis.com/v1beta/models",
            headers={"x-goog-api-key": api_key},
            timeout=10.0,
        )
        if resp.status_code != 200:
            return []
        models = resp.json().get("models") or []
        flash_ids: list[str] = []
        for m in models:
            methods = m.get("supportedGenerationMethods") or []
            name = str(m.get("name") or "").replace("models/", "").strip()
            if "generateContent" not in methods or not name:
                continue
            low = name.lower()
            if "flash" in low and not any(bad in low for bad in ("tts", "audio", "image-generation", "exp-image", "embedding")):
                flash_ids.append(name)
        # Prefer newest version strings first (e.g. gemini-3.8-flash > gemini-3.5-flash-lite)
        flash_ids.sort(reverse=True)
        _DISCOVERED_FLASH_MODELS = flash_ids[:6]
        return _DISCOVERED_FLASH_MODELS
    except Exception:
        return []


async def _call_gemini_json(
    *,
    prompt: str,
    image_base64: str | None = None,
    mime_type: str = "image/jpeg",
    raw_text: str = "",
) -> tuple[dict[str, Any] | None, str]:
    api_key = os.getenv("GEMINI_API_KEY", "").strip()
    if not api_key:
        return None, ""

    primary_model = os.getenv("GEMINI_VISION_MODEL", "gemini-3.8-flash").strip() or "gemini-3.8-flash"
    parts: list[dict[str, Any]] = [{"text": prompt}]
    if raw_text.strip():
        parts.append({"text": f"\n--- SOURCE TEXT ---\n{raw_text[:8000]}"})
    if image_base64:
        b64, detected_mime = _strip_data_url_prefix(image_base64)
        resolved_mime = (
            detected_mime
            if (image_base64.strip().startswith("data:") and detected_mime)
            else (mime_type or detected_mime or "image/jpeg")
        ).strip().lower()
        if resolved_mime not in ALLOWED_VISION_MIME_TYPES:
            raise ValueError(f"Unsupported document MIME type: {resolved_mime}")
        parts.append(
            {
                "inlineData": {
                    "mimeType": resolved_mime,
                    "data": b64,
                }
            }
        )

    payload = {
        "contents": [{"role": "user", "parts": parts}],
        "generationConfig": {
            "temperature": 0.1,
            "responseMimeType": "application/json",
        },
    }
    errors: list[str] = []
    async with httpx.AsyncClient(timeout=45.0) as client:
        discovered = await _discover_gemini_flash_models(client, api_key)
        candidate_models = list(
            dict.fromkeys([primary_model, *discovered, "gemini-3.8-flash", "gemini-3.5-flash-lite", "gemini-3.5-flash"])
        )[:5]

        for model in candidate_models:
            url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
            for attempt in range(2):
                try:
                    resp = await client.post(url, headers={"x-goog-api-key": api_key}, json=payload)
                    if resp.status_code in (429, 503) and attempt == 0:
                        await asyncio.sleep(1.5)
                        continue
                    if resp.status_code != 200:
                        err_detail = ""
                        try:
                            err_detail = str((resp.json().get("error") or {}).get("message") or "")[:90]
                        except Exception:
                            err_detail = resp.text[:90]
                        errors.append(f"{model}:HTTP_{resp.status_code}:{err_detail}")
                        break
                    body = resp.json()
                    text_out = (
                        body.get("candidates", [{}])[0]
                        .get("content", {})
                        .get("parts", [{}])[0]
                        .get("text", "")
                    )
                    parsed = _extract_json_block(text_out)
                    if parsed:
                        return parsed, model
                    errors.append(f"{model}:empty_json")
                    break
                except Exception as exc:
                    errors.append(f"{model}:{type(exc).__name__}")
                    break
    return None, " | ".join(errors) if errors else "gemini_empty"


async def _call_openai_json(
    *,
    prompt: str,
    image_base64: str | None = None,
    mime_type: str = "image/jpeg",
    raw_text: str = "",
) -> tuple[dict[str, Any] | None, str]:
    api_key = os.getenv("OPENAI_API_KEY", "").strip() or os.getenv("AI_API_KEY", "").strip()
    if not api_key:
        return None, ""
    api_base = os.getenv("AI_API_BASE", "https://api.openai.com/v1").rstrip("/")
    model = os.getenv("OPENAI_VISION_MODEL", "gpt-4o-mini").strip() or "gpt-4o-mini"

    content: list[dict[str, Any]] = [{"type": "text", "text": prompt + (f"\n\n{raw_text[:8000]}" if raw_text else "")}]
    if image_base64:
        b64, detected_mime = _strip_data_url_prefix(image_base64)
        data_uri = f"data:{mime_type or detected_mime};base64,{b64}"
        content.append({"type": "image_url", "image_url": {"url": data_uri}})

    try:
        async with httpx.AsyncClient(timeout=28.0) as client:
            resp = await client.post(
                f"{api_base}/chat/completions",
                headers={"Authorization": f"Bearer {api_key}"},
                json={
                    "model": model,
                    "response_format": {"type": "json_object"},
                    "messages": [{"role": "user", "content": content}],
                    "temperature": 0.1,
                },
            )
            if resp.status_code != 200:
                return None, f"openai_http_{resp.status_code}"
            txt = resp.json()["choices"][0]["message"]["content"]
            parsed = _extract_json_block(txt)
            if parsed:
                return parsed, model
    except Exception as exc:
        return None, f"openai_err:{type(exc).__name__}"
    return None, "openai_empty"


def _fallback_parse_menu_text(raw_text: str, default_session: str = "breakfast") -> list[dict[str, Any]]:
    """Deterministic parser for pasted menu text when no Vision AI key is configured."""
    dishes: list[dict[str, Any]] = []
    cur_session = default_session
    cur_cat = "Main"
    for raw_line in (raw_text or "").splitlines():
        line = raw_line.strip(" \t•-*·")
        if len(line) < 3:
            continue
        low = line.lower()
        if any(k in low for k in ("breakfast", "morning buffet")):
            cur_session = "breakfast"
            if len(line) < 30:
                continue
        elif "lunch" in low and len(line) < 30:
            cur_session = "lunch"
            continue
        elif "dinner" in low and len(line) < 30:
            cur_session = "dinner"
            continue

        price_match = re.search(r"((?:USD|LKR|EUR|Rs\.?|\$|€)\s*\d+(?:[.,]\d{1,2})?|\d+(?:[.,]\d{1,2})?\s*(?:USD|LKR))", line, flags=re.I)
        price_label = price_match.group(1).strip() if price_match else "Included"
        name = re.sub(r"[-–—|:.]+\s*$", "", line.replace(price_match.group(0), "") if price_match else line).strip()
        if len(name) < 3 or len(name) > 140:
            continue

        tags: list[str] = []
        if any(w in low for w in ("vegan", "plant")):
            tags.append("Vegan")
        elif any(w in low for w in ("veg", "vegetarian", "paneer")):
            tags.append("Vegetarian")
        if any(w in low for w in ("spicy", "chilli", "chili", "devilled", "curry")):
            tags.append("Spicy")
        if "gluten" in low or "gf" in low:
            tags.append("GF")

        dishes.append(
            {
                "name": name,
                "mealSession": cur_session,
                "category": cur_cat,
                "priceLabel": price_label,
                "dietaryTags": tags,
                "confidence": 0.85,
            }
        )
    return dishes[:60]


def _fallback_parse_bill_text(raw_text: str) -> dict[str, Any]:
    """Deterministic parser for pasted bill/receipt text when no Vision AI key is configured."""
    lines = [ln.strip() for ln in (raw_text or "").splitlines() if ln.strip()]
    supplier = lines[0][:120] if lines else "Kitchen Supplier"
    items: list[dict[str, Any]] = []
    total = 0.0
    for ln in lines[1:]:
        # Match patterns like: "Chicken 5 kg 8.50 42.50" or "Tomatoes 10kg - 25.00"
        m = re.match(
            r"^([A-Za-z0-9\u0D80-\u0DFF\u0B80-\u0BFF &/()-]{2,80}?)\s+(\d+(?:\.\d+)?)\s*(kg|g|l|ml|pcs|pkt|box|btl|nos|lb)?\b.*?(\d+(?:\.\d{1,2})?)\s*$",
            ln,
            flags=re.I,
        )
        if m:
            ing = m.group(1).strip(" -:")
            qty = float(m.group(2))
            unit = (m.group(3) or "pcs").lower()
            line_tot = float(m.group(4))
            unit_p = round(line_tot / qty, 2) if qty > 0 else line_tot
            total += line_tot
            items.append(
                {
                    "ingredientName": ing,
                    "quantity": qty,
                    "unit": unit,
                    "unitPrice": unit_p,
                    "lineTotal": round(line_tot, 2),
                    "confidence": 0.80,
                    "needsVerify": True,
                }
            )
    return {
        "supplierName": supplier,
        "invoiceNumber": "",
        "invoiceDate": date.today().isoformat(),
        "category": "Kitchen & F&B Supplies",
        "subtotal": round(total, 2),
        "taxAmount": 0.0,
        "grandTotal": round(total, 2),
        "items": items,
    }


async def extract_menu_dishes(
    *,
    image_base64: str | None = None,
    mime_type: str = "image/jpeg",
    raw_text: str = "",
    default_session: str = "breakfast",
) -> dict[str, Any]:
    """Extract structured hotel menu dishes from photo, PDF, or text."""
    prompt = (
        "You are a hotel F&B menu parser. Extract every real dish from the provided hotel menu image/PDF/text. "
        "Do NOT invent dishes that are not present. Return STRICT JSON with key `dishes` (array of objects): "
        "{ \"dishes\": [ { \"name\": string, \"mealSession\": \"breakfast\"|\"lunch\"|\"dinner\", "
        "\"category\": string, \"priceLabel\": string (e.g. \"$14.00\" or \"Included\"), "
        "\"dietaryTags\": [string], \"confidence\": number (0.0 to 1.0) } ] }. "
        f"Default mealSession to \"{default_session}\" if not explicitly stated."
    )

    parsed, model_info = await _call_gemini_json(
        prompt=prompt, image_base64=image_base64, mime_type=mime_type, raw_text=raw_text
    )
    provider = "gemini"
    if not parsed:
        oai_parsed, oai_info = await _call_openai_json(
            prompt=prompt, image_base64=image_base64, mime_type=mime_type, raw_text=raw_text
        )
        if oai_parsed:
            parsed, model_info = oai_parsed, oai_info
            provider = "openai"
        elif oai_info and not model_info:
            model_info = oai_info

    if parsed and isinstance(parsed.get("dishes"), list):
        clean_dishes = []
        for d in parsed["dishes"][:80]:
            if not isinstance(d, dict) or not str(d.get("name", "")).strip():
                continue
            sess = str(d.get("mealSession", default_session)).lower()
            if sess not in ("breakfast", "lunch", "dinner"):
                sess = default_session
            conf = float(d.get("confidence", 0.92))
            clean_dishes.append(
                {
                    "name": str(d["name"]).strip()[:175],
                    "mealSession": sess,
                    "category": str(d.get("category", "Main")).strip()[:75] or "Main",
                    "priceLabel": str(d.get("priceLabel", "Included")).strip()[:30] or "Included",
                    "dietaryTags": [str(t).strip()[:30] for t in (d.get("dietaryTags") or []) if str(t).strip()][:5],
                    "confidence": round(max(0.0, min(1.0, conf)), 2),
                }
            )
        avg_conf = round(sum(x["confidence"] for x in clean_dishes) / max(1, len(clean_dishes)), 2)
        return {
            "provider": provider,
            "model": model_info,
            "confidence": avg_conf,
            "dishes": clean_dishes,
            "warning": "",
        }

    # Built-in text fallback
    fallback_dishes = _fallback_parse_menu_text(raw_text, default_session=default_session)
    warning = ""
    if image_base64 and not fallback_dishes:
        detail_hint = f" [{model_info}]" if model_info else ""
        warning = (
            f"Could not extract dishes from this menu file{detail_hint}. "
            "Try a clearer JPG/PNG photo (under 4 MB), or paste menu text / add dishes manually."
        )
    return {
        "provider": "builtin_text",
        "model": "vorwik-menu-parser-v1",
        "confidence": 0.85 if fallback_dishes else 0.0,
        "dishes": fallback_dishes,
        "warning": warning,
    }


async def extract_supplier_bill(
    *,
    image_base64: str | None = None,
    mime_type: str = "image/jpeg",
    raw_text: str = "",
) -> dict[str, Any]:
    """Extract structured supplier bill & line items from receipt photo, PDF, or text."""
    prompt = (
        "You are a hotel kitchen procurement & accounting OCR assistant. Extract the supplier invoice/receipt "
        "from the provided image/PDF/text. Do NOT invent items. Flag uncertain quantities/prices with needsVerify=true. "
        "Return STRICT JSON: { \"supplierName\": string, \"invoiceNumber\": string, \"invoiceDate\": \"YYYY-MM-DD\", "
        "\"category\": \"Produce & Vegetables\"|\"Meat & Seafood\"|\"Dairy & Eggs\"|\"Dry Goods\"|\"Beverages\"|\"Cooking Gas & Fuel\"|\"Kitchen & F&B Supplies\", "
        "\"subtotal\": number, \"taxAmount\": number, \"grandTotal\": number, \"overallConfidence\": number (0..1), "
        "\"items\": [ { \"ingredientName\": string, \"quantity\": number, \"unit\": string, \"unitPrice\": number, "
        "\"lineTotal\": number, \"confidence\": number (0..1), \"needsVerify\": boolean } ] }."
    )

    parsed, model_info = await _call_gemini_json(
        prompt=prompt, image_base64=image_base64, mime_type=mime_type, raw_text=raw_text
    )
    provider = "gemini"
    if not parsed:
        oai_parsed, oai_info = await _call_openai_json(
            prompt=prompt, image_base64=image_base64, mime_type=mime_type, raw_text=raw_text
        )
        if oai_parsed:
            parsed, model_info = oai_parsed, oai_info
            provider = "openai"
        elif oai_info and not model_info:
            model_info = oai_info

    if parsed and (parsed.get("supplierName") or parsed.get("items")):
        clean_items: list[dict[str, Any]] = []
        for it in (parsed.get("items") or [])[:100]:
            if not isinstance(it, dict) or not str(it.get("ingredientName", "")).strip():
                continue
            qty = max(0.001, float(it.get("quantity", 1) or 1))
            uprice = max(0.0, float(it.get("unitPrice", 0) or 0))
            ltot = float(it.get("lineTotal", round(qty * uprice, 2)) or round(qty * uprice, 2))
            if uprice == 0 and ltot > 0:
                uprice = round(ltot / qty, 2)
            conf = max(0.0, min(1.0, float(it.get("confidence", 0.90) or 0.90)))
            clean_items.append(
                {
                    "ingredientName": str(it["ingredientName"]).strip()[:155],
                    "quantity": round(qty, 3),
                    "unit": str(it.get("unit", "kg")).strip()[:20] or "kg",
                    "unitPrice": round(uprice, 2),
                    "lineTotal": round(ltot, 2),
                    "confidence": round(conf, 2),
                    "needsVerify": bool(it.get("needsVerify", conf < 0.80)),
                }
            )
        calc_sub = round(sum(x["lineTotal"] for x in clean_items), 2)
        sub = float(parsed.get("subtotal", calc_sub) or calc_sub)
        tax = float(parsed.get("taxAmount", 0) or 0)
        grand = float(parsed.get("grandTotal", round(sub + tax, 2)) or round(sub + tax, 2))
        inv_date = str(parsed.get("invoiceDate", date.today().isoformat()))[:10]
        try:
            date.fromisoformat(inv_date)
        except ValueError:
            inv_date = date.today().isoformat()

        return {
            "provider": provider,
            "model": model_info,
            "overallConfidence": round(float(parsed.get("overallConfidence", 0.92) or 0.92), 2),
            "supplierName": str(parsed.get("supplierName", "Kitchen Supplier")).strip()[:155],
            "invoiceNumber": str(parsed.get("invoiceNumber", "")).strip()[:75],
            "invoiceDate": inv_date,
            "category": str(parsed.get("category", "Kitchen & F&B Supplies")).strip()[:60],
            "subtotal": round(sub, 2),
            "taxAmount": round(tax, 2),
            "grandTotal": round(grand, 2),
            "items": clean_items,
            "warning": "",
        }

    fb = _fallback_parse_bill_text(raw_text)
    warning = ""
    if image_base64 and not fb["items"]:
        warning = (
            "Vision AI key is not active or returned an error. Set GEMINI_API_KEY in server environment "
            "to scan receipt photos automatically, or switch to Manual Bill Entry."
        )
    return {
        "provider": "builtin_text",
        "model": "vorwik-bill-parser-v1",
        "overallConfidence": 0.80 if fb["items"] else 0.0,
        **fb,
        "warning": warning,
    }


def _fallback_parse_id_text(raw_text: str) -> dict[str, Any]:
    """Deterministic fallback for pasted passport/NIC text when no Vision AI key is active."""
    txt = (raw_text or "").strip()
    id_num = ""
    m_num = re.search(r"\b([A-Z]{1,2}\d{6,9}|\d{9}[VXvx]|\d{12})\b", txt)
    if m_num:
        id_num = m_num.group(1).upper()
    id_type = "National ID" if re.match(r"^(\d{9}[VX]|\d{12})$", id_num) else "Passport"
    lines = [ln.strip() for ln in txt.splitlines() if ln.strip()]
    full_name = ""
    for ln in lines:
        if any(k in ln.lower() for k in ("name:", "surname:", "full name:")):
            full_name = ln.split(":", 1)[1].strip()
            break
    if not full_name and lines:
        full_name = lines[0][:120]
    return {
        "fullName": full_name,
        "idType": id_type,
        "idNumber": id_num,
        "nationality": "",
        "dateOfBirth": "",
        "expiryDate": "",
        "address": "",
    }


async def extract_identity_document(
    *,
    image_base64: str | None = None,
    mime_type: str = "image/jpeg",
    raw_text: str = "",
) -> dict[str, Any]:
    """Privacy-first Passport / National ID / Driving License OCR (never persists raw image)."""
    prompt = (
        "You are a hotel front-desk check-in compliance OCR assistant. Extract guest identity fields "
        "from the provided Passport, National ID (NIC), or Driving License image/text. "
        "Do NOT invent fields that are not clearly visible; leave unreadable fields as empty string \"\". "
        "Return STRICT JSON: { \"fullName\": string, \"idType\": \"Passport\"|\"National ID\"|\"Driving License\", "
        "\"idNumber\": string, \"nationality\": string, \"dateOfBirth\": \"YYYY-MM-DD or empty\", "
        "\"expiryDate\": \"YYYY-MM-DD or empty\", \"address\": string, \"confidence\": number (0..1), "
        "\"needsVerify\": boolean }."
    )

    parsed, model_info = await _call_gemini_json(
        prompt=prompt, image_base64=image_base64, mime_type=mime_type, raw_text=raw_text
    )
    provider = "gemini"
    if not parsed:
        oai_parsed, oai_info = await _call_openai_json(
            prompt=prompt, image_base64=image_base64, mime_type=mime_type, raw_text=raw_text
        )
        if oai_parsed:
            parsed, model_info = oai_parsed, oai_info
            provider = "openai"
        elif oai_info and not model_info:
            model_info = oai_info

    if parsed and (parsed.get("fullName") or parsed.get("idNumber")):
        conf = max(0.0, min(1.0, float(parsed.get("confidence", 0.90) or 0.90)))
        id_type = str(parsed.get("idType", "Passport")).strip()
        if id_type not in ("Passport", "National ID", "Driving License"):
            id_type = "Passport"
        return {
            "provider": provider,
            "model": model_info,
            "fullName": str(parsed.get("fullName", "")).strip()[:160],
            "idType": id_type,
            "idNumber": str(parsed.get("idNumber", "")).strip()[:64],
            "nationality": str(parsed.get("nationality", "")).strip()[:80],
            "dateOfBirth": str(parsed.get("dateOfBirth", "")).strip()[:20],
            "expiryDate": str(parsed.get("expiryDate", "")).strip()[:20],
            "address": str(parsed.get("address", "")).strip()[:240],
            "confidence": round(conf, 2),
            "needsVerify": bool(parsed.get("needsVerify", conf < 0.85)),
            "warning": "",
        }

    fb = _fallback_parse_id_text(raw_text)
    warning = ""
    if image_base64 and not fb["idNumber"]:
        warning = (
            "Vision AI could not read the ID image automatically. Please verify GEMINI_API_KEY "
            "or enter guest ID details manually."
        )
    return {
        "provider": "builtin_text",
        "model": "vorwik-id-parser-v1",
        **fb,
        "confidence": 0.75 if fb["idNumber"] else 0.0,
        "needsVerify": True,
        "warning": warning,
    }
