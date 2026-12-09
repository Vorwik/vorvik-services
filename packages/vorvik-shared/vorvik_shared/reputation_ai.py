"""VORWIK Reputation Intelligence — Pluggable Multilingual Hotel ABSA & Recovery Engine.

Architecture:
- Default provider (`AI_PROVIDER=builtin`): Zero-cost ($0/mo), zero-heavy-dependency,
  sub-5ms multilingual hotel Aspect-Based Sentiment Analysis (ABSA) supporting:
    * English (en)
    * Sinhala Unicode & Romanized Singlish (si)
    * Tamil Unicode & Romanized Tanglish (ta)
- Optional self-hosted local LLM provider (`AI_PROVIDER=ollama`, e.g., Qwen2.5-3B / Llama3.2)
  via `OLLAMA_BASE_URL` + `OLLAMA_MODEL`.
- Optional OpenAI-compatible provider (`AI_PROVIDER=openai`) via `AI_API_KEY` + `AI_API_BASE`.
- Automatic graceful fallback to `builtin` if an optional provider times out or errors.
"""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass, field
from typing import Any

import httpx

ASPECTS: tuple[str, ...] = (
    "cleanliness",
    "staff",
    "food",
    "wifi",
    "room_comfort",
    "facilities",
    "location",
    "pricing",
    "service",
)

ASPECT_TO_DEPARTMENT: dict[str, str] = {
    "cleanliness": "housekeeping",
    "room_comfort": "maintenance",
    "wifi": "maintenance",
    "facilities": "maintenance",
    "food": "fnb",
    "staff": "management",
    "service": "reception",
    "pricing": "management",
    "location": "management",
}

ASPECT_RECOMMENDATIONS: dict[str, str] = {
    "cleanliness": "Dispatch housekeeping supervisor to deep-clean the room, inspect linens and bathroom sanitation, and verify checklist sign-off.",
    "room_comfort": "Inspect AC/cooling, water pressure/hot water, bedding, and soundproofing; offer room move if guest is still in-house.",
    "wifi": "Run Wi-Fi signal and router health check on the affected floor/room and reset access point if packet loss is detected.",
    "facilities": "Inspect pool, elevator, gym, or parking equipment immediately and log preventive maintenance work order.",
    "food": "Review dish temperature, freshness, and breakfast replenishment cadence with Executive Chef / F&B supervisor.",
    "staff": "Review shift log with department head, coach staff on hospitality standards, and follow up personally with the guest.",
    "service": "Audit front-desk check-in/check-out wait time and service response SLA; issue courtesy follow-up to the guest.",
    "pricing": "Review folio charges for accuracy, verify rate transparency, and evaluate value-add amenities for this room category.",
    "location": "Update pre-arrival directions, shuttle/tuk-tuk partner options, and local access guidance for arriving guests.",
}

# Multilingual aspect lexicons (English + Sinhala Unicode + Singlish + Tamil Unicode + Tanglish)
ASPECT_KEYWORDS: dict[str, tuple[str, ...]] = {
    "cleanliness": (
        "clean", "cleanliness", "dirty", "filthy", "dust", "dusty", "stain", "stained",
        "smell", "smelly", "odor", "odour", "mold", "mould", "cockroach", "bug", "bugs",
        "housekeeping", "hygiene", "hygienic", "spotless", "towel", "towels", "linen",
        "sheets", "bathroom", "toilet", "hair", "trash", "garbage", "tidy", "untidy",
        # Sinhala & Singlish
        "පිරිසිදු", "අපිරිසිදු", "කුණු", "ගඳ", "නාන කාමරය", "pirisidu", "apirisidu", "kunu", "ganda",
        # Tamil & Tanglish
        "சுத்தம்", "சுத்தமாக", "அழுக்கு", "துர்நாற்றம்", "குளியலறை", "sutham", "azhukku", "alukku",
    ),
    "staff": (
        "staff", "receptionist", "manager", "host", "team", "employee", "waiter",
        "concierge", "bellboy", "front desk", "front-desk", "friendly", "helpful",
        "rude", "impolite", "arrogant", "unfriendly", "welcoming", "courteous", "polite",
        # Sinhala & Singlish
        "සේවකයන්", "කාර්ය මණ්ඩලය", "සුහදශීලී", "අවිනීත", "sewakayan", "suhadasheeli",
        # Tamil & Tanglish
        "ஊழியர்கள்", "பணியாளர்கள்", "அன்பான", "மரியாதை", "oozhiyargal", "anbana",
    ),
    "food": (
        "food", "breakfast", "dinner", "lunch", "buffet", "restaurant", "meal", "meals",
        "coffee", "tea", "curry", "delicious", "tasty", "bland", "stale", "cold food",
        "menu", "chef", "kitchen", "dining", "cuisine", "drinks", "fresh", "yummy",
        # Sinhala & Singlish
        "කෑම", "ආහාර", "උදේ කෑම", "රසවත්", "රසයි", "කෑම රස", "kaema", "kema", "rasai", "rasawath",
        # Tamil & Tanglish
        "உணவு", "காலை உணவு", "சுவை", "சுவையான", "சுவையாக", "unavu", "suvai", "saapadu", "sapadu",
    ),
    "wifi": (
        "wifi", "wi-fi", "internet", "connection", "signal", "router", "network",
        "broadband", "mbps", "disconnect", "disconnected", "laggy", "online",
        # Sinhala & Singlish
        "වයිෆයි", "අන්තර්ජාලය", "ඉන්ටර්නෙට්", "neth",
        # Tamil & Tanglish
        "வைஃபை", "இணையம்", "இன்டர்நெட்", "net",
    ),
    "room_comfort": (
        "room", "bed", "mattress", "pillow", "ac", "a/c", "air conditioning", "aircon",
        "hot water", "shower", "water pressure", "noise", "noisy", "quiet", "comfortable",
        "comfy", "spacious", "cramped", "small room", "leak", "leaking", "broken",
        "lighting", "balcony", "view", "mosquito", "mosquitoes", "fan", "temp", "cold room",
        # Sinhala & Singlish
        "කාමරය", "කාමර", "ඇඳ", "සුවපහසු", "උණු වතුර", "ශබ්දය", "kamaraya", "suwapahasu", "unu wathura",
        # Tamil & Tanglish
        "அறை", "படுக்கை", "வசதி", "வசதியான", "ஏசி", "சத்தம்", "சுடுநீர்", "arai", "vasathi", "satham",
    ),
    "facilities": (
        "pool", "swimming", "gym", "spa", "parking", "elevator", "lift", "garden",
        "lobby", "lounge", "amenities", "facility", "facilities", "sauna", "terrace",
        # Sinhala & Singlish
        "පිහිනුම් තටාකය", "පහසුකම්", "වාහන නැවැත්වීම", "pahasukan", "pahasugam",
        # Tamil & Tanglish
        "நீச்சல் குளம்", "வசதிகள்", "பார்க்கிங்", "neechal kulam",
    ),
    "location": (
        "location", "beach", "walking distance", "central", "nearby", "close to",
        "far from", "remote", "neighborhood", "neighbourhood", "area", "airport", "town",
        "convenient", "access", "accessible", "street", "city center",
        # Sinhala & Singlish
        "ස්ථානය", "වෙරළ", "පිහිටීම", "sthanaya", "pihitima",
        # Tamil & Tanglish
        "இடம்", "கடற்கரை", "அருகில்", "idam", "kadarkarai",
    ),
    "pricing": (
        "price", "pricing", "expensive", "overpriced", "cheap", "affordable", "value",
        "worth", "cost", "money", "charge", "charged", "billing", "bill", "refund",
        "hidden fee", "rate", "rates", "budget",
        # Sinhala & Singlish
        "මිල", "ගාස්තු", "වැඩි මිල", "වටිනවා", "mila", "gaasthu", "watinawa",
        # Tamil & Tanglish
        "விலை", "கட்டணம்", "அதிகம்", "மதிப்பு", "vilai", "adhigam",
    ),
    "service": (
        "service", "check-in", "checkin", "check in", "check-out", "checkout", "check out",
        "wait", "waited", "waiting", "slow", "fast", "quick", "responsive", "delay",
        "delayed", "room service", "laundry", "pickup", "transfer", "hospitality", "booking",
        # Sinhala & Singlish
        "සේවාව", "ප්‍රමාද", "ඉක්මන්", "sewawa", "pramada",
        # Tamil & Tanglish
        "சேவை", "தாமதம்", "விரைவான", "sevai", "thamadham",
    ),
}

POSITIVE_WORDS: dict[str, float] = {
    # English
    "excellent": 1.0, "amazing": 1.0, "wonderful": 0.95, "fantastic": 0.95,
    "outstanding": 1.0, "superb": 0.95, "perfect": 1.0, "spotless": 0.95,
    "great": 0.85, "good": 0.7, "nice": 0.65, "lovely": 0.8, "friendly": 0.85,
    "helpful": 0.85, "clean": 0.75, "comfortable": 0.8, "comfy": 0.75,
    "delicious": 0.9, "tasty": 0.85, "fresh": 0.7, "fast": 0.75, "quick": 0.75,
    "quiet": 0.7, "peaceful": 0.8, "spacious": 0.8, "welcoming": 0.85,
    "courteous": 0.8, "polite": 0.75, "affordable": 0.75, "worth": 0.7,
    "recommend": 0.85, "recommended": 0.85, "loved": 0.9, "love": 0.85,
    "enjoyed": 0.8, "happy": 0.8, "best": 0.95, "beautiful": 0.85, "stunning": 0.95,
    "convenient": 0.75, "smooth": 0.75, "responsive": 0.8, "warm": 0.7, "yummy": 0.8,
    "modern": 0.65, "tidy": 0.7, "hygienic": 0.8,
    # Sinhala & Singlish
    "හොඳයි": 0.8, "හොඳ": 0.75, "ඉතා හොඳයි": 0.95, "සුපිරි": 0.95, "ලස්සනයි": 0.85,
    "ලස්සන": 0.8, "පිරිසිදු": 0.85, "රසවත්": 0.9, "රසයි": 0.85, "සුහදශීලී": 0.9,
    "සුවපහසු": 0.85, "වටිනවා": 0.8, "ඉක්මන්": 0.75, "සතුටුයි": 0.85, "කැමතියි": 0.8,
    "hondai": 0.8, "hodai": 0.8, "supiri": 0.95, "lassanai": 0.85, "pirisidu": 0.8,
    "rasai": 0.85, "rasawath": 0.9, "suhadasheeli": 0.9, "suwapahasu": 0.85, "maru": 0.85,
    # Tamil & Tanglish
    "நல்ல": 0.75, "நன்றாக": 0.8, "மிக நல்ல": 0.95, "அருமை": 0.95, "அருமையான": 0.95,
    "சிறப்பு": 0.9, "சிறப்பான": 0.9, "சுத்தம்": 0.8, "சுத்தமாக": 0.85, "சுவையான": 0.9,
    "சுவையாக": 0.9, "அன்பான": 0.85, "வசதியான": 0.85, "விரைவான": 0.8, "மகிழ்ச்சி": 0.85,
    "நன்று": 0.8, "arumai": 0.95, "nalla": 0.75, "nandru": 0.8, "sutham": 0.8,
    "suvai": 0.85, "anbana": 0.85, "super": 0.9,
}

NEGATIVE_WORDS: dict[str, float] = {
    # English
    "terrible": 1.0, "horrible": 1.0, "awful": 0.95, "worst": 1.0, "disgusting": 1.0,
    "dirty": 0.9, "filthy": 1.0, "stained": 0.85, "stain": 0.8, "dusty": 0.75,
    "smelly": 0.85, "smell": 0.65, "odor": 0.75, "odour": 0.75, "mold": 0.95, "mould": 0.95,
    "cockroach": 1.0, "bugs": 0.95, "bug": 0.85, "rude": 0.95, "impolite": 0.9,
    "arrogant": 0.9, "unfriendly": 0.85, "slow": 0.75, "delayed": 0.8, "delay": 0.75,
    "broken": 0.9, "leaking": 0.9, "leak": 0.85, "noisy": 0.8, "noise": 0.7,
    "bad": 0.8, "poor": 0.8, "weak": 0.7, "unusable": 0.95, "disconnected": 0.85,
    "disconnect": 0.8, "laggy": 0.75, "cold": 0.6, "stale": 0.85, "bland": 0.7,
    "overpriced": 0.85, "expensive": 0.7, "cramped": 0.75, "uncomfortable": 0.85,
    "disappointed": 0.85, "disappointing": 0.85, "frustrating": 0.85, "pathetic": 0.95,
    "never": 0.5, "avoid": 0.9, "complaint": 0.75, "problem": 0.7, "issue": 0.65,
    "issues": 0.7, "missing": 0.7, "failed": 0.85, "mosquitoes": 0.8, "mosquito": 0.75,
    "untidy": 0.8, "waited": 0.65, "hidden fee": 0.9, "unacceptable": 0.95,
    # Sinhala & Singlish
    "නරකයි": 0.9, "නරක": 0.85, "අපිරිසිදු": 0.95, "කුණු": 0.9, "ගඳ": 0.9, "ගඳයි": 0.9,
    "අවිනීත": 0.95, "ප්‍රමාද": 0.8, "ප්‍රමාදයි": 0.8, "කැඩිලා": 0.9, "වැඩ නෑ": 0.9,
    "වැඩ කරන්නේ නෑ": 0.95, "වැඩි මිල": 0.85, "දුර්වල": 0.85, "දුර්වලයි": 0.85,
    "අසතුටුයි": 0.9, "ශබ්දය": 0.75, "නැහැ": 0.55, "නෑ": 0.55,
    "narakai": 0.9, "apirisidu": 0.95, "kunu": 0.9, "ganda": 0.9, "wada na": 0.9,
    "wada ne": 0.9, "pramada": 0.8, "kadila": 0.9,
    # Tamil & Tanglish
    "மோசம்": 0.95, "மோசமான": 0.95, "மிக மோசம்": 1.0, "அழுக்கு": 0.95, "துர்நாற்றம்": 0.95,
    "தாமதம்": 0.85, "வேலை செய்யவில்லை": 0.95, "பழுதான": 0.9, "சத்தம்": 0.8,
    "அதிகம்": 0.7, "பிடிக்கவில்லை": 0.9, "இல்லை": 0.55, "மெதுவாக": 0.8,
    "mosam": 0.95, "azhukku": 0.95, "alukku": 0.95, "thamadham": 0.85, "satham": 0.8,
    "velai seiyavillai": 0.95,
}

NEGATORS: tuple[str, ...] = (
    "not", "no", "never", "neither", "hardly", "barely", "without", "didn't", "didnt",
    "wasn't", "wasnt", "weren't", "werent", "isn't", "isnt", "doesn't", "doesnt",
    "can't", "cant", "couldn't", "couldnt", "won't", "wont",
    "නෑ", "නැහැ", "නැත", "නොවේ", "na", "ne",
    "இல்லை", "அல்ல", "illa", "illai",
)

INTENSIFIERS: tuple[str, ...] = (
    "very", "extremely", "really", "super", "totally", "absolutely", "so", "too",
    "ඉතා", "ගොඩක්", "godak", "மிக", "மிகவும்", "romba",
)

COMPLAINT_PATTERNS: list[tuple[str, str, str, tuple[str, ...]]] = [
    ("wifi_connectivity", "wifi", "Slow or unstable Wi-Fi connectivity", ("wifi", "wi-fi", "internet", "signal", "router", "වයිෆයි", "අන්තර්ජාලය", "வைஃபை", "இணையம்")),
    ("bathroom_cleanliness", "cleanliness", "Bathroom cleanliness or hygiene issue", ("bathroom", "toilet", "mold", "mould", "stain", "smell", "smelly", "නාන කාමරය", "අපිරිසිදු", "குளியலறை", "அழுக்கு")),
    ("room_odor_pests", "cleanliness", "Room odor or pest sighting", ("odor", "odour", "cockroach", "bug", "bugs", "mosquito", "mosquitoes", "ගඳ", "துர்நாற்றம்")),
    ("ac_cooling", "room_comfort", "Air conditioning or room temperature issue", ("ac", "a/c", "air conditioning", "aircon", "ஏசி", "cold room")),
    ("hot_water_plumbing", "room_comfort", "Hot water or shower plumbing issue", ("hot water", "shower", "water pressure", "leak", "leaking", "උණු වතුර", "சுடுநீர்")),
    ("noise_disturbance", "room_comfort", "Noise disturbance affecting sleep", ("noise", "noisy", "ශබ්දය", "சத்தம்", "satham")),
    ("breakfast_food_quality", "food", "Food freshness, temperature, or breakfast quality", ("breakfast", "food", "buffet", "dinner", "cold food", "stale", "bland", "කෑම", "ආහාර", "உணவு")),
    ("checkin_service_delay", "service", "Slow check-in/check-out or delayed service", ("check-in", "checkin", "check-out", "wait", "waited", "slow", "delay", "delayed", "ප්‍රමාද", "தாமதம்")),
    ("staff_attitude", "staff", "Staff courtesy or hospitality concern", ("rude", "impolite", "arrogant", "unfriendly", "අවිනීත")),
    ("pricing_transparency", "pricing", "Pricing value or unexpected billing charge", ("overpriced", "expensive", "hidden fee", "charge", "charged", "refund", "වැඩි මිල", "விலை")),
    ("facility_maintenance", "facilities", "Pool, lift, or facility maintenance needed", ("pool", "lift", "elevator", "gym", "parking", "broken", "කැඩිලා", "பழுதான")),
]

POSITIVE_HIGHLIGHT_MAP: dict[str, str] = {
    "cleanliness": "Spotless rooms & hygiene",
    "staff": "Warm, helpful staff",
    "food": "Memorable food & breakfast",
    "wifi": "Fast, reliable Wi-Fi",
    "room_comfort": "Comfortable, restful rooms",
    "facilities": "Great hotel facilities",
    "location": "Convenient location",
    "pricing": "Strong value for money",
    "service": "Smooth, attentive service",
}


@dataclass
class AspectResult:
    aspect: str
    sentiment: str  # positive | negative | neutral
    score: float
    confidence: float
    evidence_snippet: str
    department: str


@dataclass
class RecoveryProposal:
    department: str
    aspect: str
    complaint_slug: str
    title: str
    recommended_action: str
    priority: str  # low | medium | high | urgent
    severity_score: int  # 1..4


@dataclass
class AnalysisResult:
    detected_language: str  # en | si | ta | mixed
    overall_sentiment: str  # positive | negative | neutral | mixed
    sentiment_score: float  # -1.0 .. 1.0
    confidence: float  # 0.0 .. 1.0
    needs_human_review: bool
    review_reason: str
    aspects: list[AspectResult] = field(default_factory=list)
    topics: list[str] = field(default_factory=list)
    positive_highlights: list[str] = field(default_factory=list)
    complaint_slugs: list[str] = field(default_factory=list)
    recovery_proposals: list[RecoveryProposal] = field(default_factory=list)
    ai_provider: str = "builtin"
    ai_model: str = "vorwik-absa-v1"


def detect_language(text_val: str) -> str:
    """Detect English, Sinhala (Unicode or Singlish), Tamil (Unicode or Tanglish), or mixed."""
    if not text_val or not text_val.strip():
        return "en"
    has_si_script = bool(re.search(r"[\u0D80-\u0DFF]", text_val))
    has_ta_script = bool(re.search(r"[\u0B80-\u0BFF]", text_val))
    has_latin = bool(re.search(r"[A-Za-z]{3,}", text_val))

    if has_si_script and has_ta_script:
        return "mixed"
    if has_si_script:
        return "si"
    if has_ta_script:
        return "ta"

    lower = text_val.lower()
    singlish_hits = sum(
        1 for w in ("hondai", "hodai", "supiri", "lassanai", "pirisidu", "apirisidu", "rasai", "kamaraya", "narakai", "wada na", "wada ne", "kunu", "ganda")
        if w in lower
    )
    tanglish_hits = sum(
        1 for w in ("arumai", "nalla", "nandru", "mosam", "azhukku", "alukku", "thamadham", "suvai", "anbana", "saapadu", "velai seiyavillai")
        if w in lower
    )
    if singlish_hits >= 1 and tanglish_hits == 0:
        return "si"
    if tanglish_hits >= 1 and singlish_hits == 0:
        return "ta"
    return "en" if has_latin else "en"


def _split_clauses(comment: str) -> list[str]:
    """Split review into sentiment-bearing clauses around punctuation & contrast conjunctions."""
    if not comment.strip():
        return []
    # Split on sentence boundaries and contrast words (EN / SI / TA)
    parts = re.split(
        r"(?:[.!?;,\n]+|\b(?:but|however|although|though|except|yet|unfortunately|whereas)\b|නමුත්|හැබැයි|ஆனால்)",
        comment,
        flags=re.IGNORECASE,
    )
    return [p.strip() for p in parts if p and p.strip()]


def _score_clause(clause: str) -> tuple[float, int]:
    """Return (polarity_score in [-1, 1], lexical_hits) for a single clause."""
    lower = clause.lower()
    tokens = re.findall(r"[\u0D80-\u0DFF]+|[\u0B80-\u0BFF]+|[a-z0-9'-]+", lower)

    pos_sum = 0.0
    neg_sum = 0.0
    hits = 0

    # Multi-word phrase checks first (covers Sinhala/Tamil/EN phrases like "වැඩ නෑ", "cold food", "hidden fee")
    for phrase, weight in POSITIVE_WORDS.items():
        if " " in phrase and phrase in lower:
            pos_sum += weight
            hits += 1
    for phrase, weight in NEGATIVE_WORDS.items():
        if " " in phrase and phrase in lower:
            neg_sum += weight
            hits += 1

    pre_neg_set = {
        "not", "no", "never", "neither", "hardly", "barely", "without", "didn't", "didnt",
        "wasn't", "wasnt", "weren't", "werent", "isn't", "isnt", "doesn't", "doesnt",
        "can't", "cant", "couldn't", "couldnt", "won't", "wont",
    }
    post_neg_set = {"නෑ", "නැහැ", "නැත", "නොවේ", "na", "ne", "இல்லை", "அல்ல", "illa", "illai"}
    int_set = set(INTENSIFIERS)

    for idx, tok in enumerate(tokens):
        prev_window = tokens[max(0, idx - 2):idx]
        next_window = tokens[idx + 1:min(len(tokens), idx + 3)]
        negated = any(w in pre_neg_set for w in prev_window) or any(w in post_neg_set for w in next_window)
        boost = 1.25 if any(w in int_set for w in prev_window) else 1.0

        if tok in POSITIVE_WORDS and " " not in tok:
            w = POSITIVE_WORDS[tok] * boost
            if negated:
                neg_sum += w * 0.9
            else:
                pos_sum += w
            hits += 1
        elif tok in NEGATIVE_WORDS and " " not in tok:
            w = NEGATIVE_WORDS[tok] * boost
            if negated and tok not in ("නෑ", "නැහැ", "இல்லை"):
                pos_sum += w * 0.65
            else:
                neg_sum += w
            hits += 1

    if hits == 0:
        return 0.0, 0
    raw = (pos_sum - neg_sum) / max(1.0, pos_sum + neg_sum)
    return max(-1.0, min(1.0, raw)), hits


def _contains_keyword(clause_lower: str, kw: str) -> bool:
    if " " in kw or any(ord(c) > 127 for c in kw):
        return kw in clause_lower
    return bool(re.search(rf"\b{re.escape(kw)}\b", clause_lower))


def compute_priority(severity: int, recurrence_count: int, rating: int, has_room: bool) -> str:
    """Priority from severity (1-4), recurrence, rating, and live guest impact."""
    score = severity
    if recurrence_count >= 3:
        score += 2
    elif recurrence_count >= 2:
        score += 1
    if rating <= 2:
        score += 1
    if has_room:
        score += 1
    if score >= 5:
        return "urgent"
    if score >= 4:
        return "high"
    if score >= 3:
        return "medium"
    return "low"


def analyze_builtin(
    *,
    rating: int,
    comment: str,
    room_number: str = "",
    prior_recurrence: dict[str, int] | None = None,
) -> AnalysisResult:
    """Fast, deterministic, zero-cost multilingual hotel ABSA engine."""
    prior_recurrence = prior_recurrence or {}
    clean_comment = (comment or "").strip()
    lang = detect_language(clean_comment)
    clauses = _split_clauses(clean_comment)

    aspect_scores: dict[str, list[tuple[float, str, int]]] = {}
    clause_polarities: list[float] = []
    total_lex_hits = 0

    for clause in clauses:
        cl_lower = clause.lower()
        pol, hits = _score_clause(clause)
        if hits > 0:
            clause_polarities.append(pol)
            total_lex_hits += hits

        matched_aspects: list[str] = []
        for aspect, kws in ASPECT_KEYWORDS.items():
            if any(_contains_keyword(cl_lower, kw) for kw in kws):
                matched_aspects.append(aspect)

        for aspect in matched_aspects:
            # If clause had no sentiment word itself, infer mild direction from rating
            eff_pol = pol if hits > 0 else ((rating - 3) / 2.5)
            aspect_scores.setdefault(aspect, []).append((eff_pol, clause[:180], hits))

    aspect_results: list[AspectResult] = []
    positive_highlights: list[str] = []
    negative_aspects: list[AspectResult] = []

    for aspect, entries in aspect_scores.items():
        avg_pol = sum(e[0] for e in entries) / len(entries)
        lex_support = sum(e[2] for e in entries)
        if avg_pol >= 0.18:
            sent = "positive"
        elif avg_pol <= -0.18:
            sent = "negative"
        else:
            sent = "neutral"

        conf = min(0.95, 0.52 + 0.12 * min(3, lex_support) + 0.18 * abs(avg_pol))
        snippet = entries[0][1]
        ar = AspectResult(
            aspect=aspect,
            sentiment=sent,
            score=round(avg_pol, 3),
            confidence=round(conf, 3),
            evidence_snippet=snippet,
            department=ASPECT_TO_DEPARTMENT[aspect],
        )
        aspect_results.append(ar)
        if sent == "positive":
            positive_highlights.append(POSITIVE_HIGHLIGHT_MAP[aspect])
        elif sent == "negative":
            negative_aspects.append(ar)

    # Combine rating signal and text polarity
    rating_signal = (rating - 3) / 2.0  # 1->-1.0, 2->-0.5, 3->0.0, 4->+0.5, 5->+1.0
    text_signal = (sum(clause_polarities) / len(clause_polarities)) if clause_polarities else 0.0

    has_pos_aspect = any(a.sentiment == "positive" for a in aspect_results)
    has_neg_aspect = any(a.sentiment == "negative" for a in aspect_results)
    has_pos_clause = any(p >= 0.25 for p in clause_polarities)
    has_neg_clause = any(p <= -0.25 for p in clause_polarities)

    # Detect rating/text contradiction (e.g., sarcasm or accidental 5-star with angry comment)
    contradiction = (
        (rating >= 4 and text_signal <= -0.35 and total_lex_hits >= 1)
        or (rating <= 2 and text_signal >= 0.45 and total_lex_hits >= 2)
    )

    if total_lex_hits > 0:
        if contradiction and text_signal <= -0.35:
            # Trust explicit negative text over accidental 5-star click, while still flagging human review
            combined = round(0.15 * rating_signal + 0.85 * text_signal, 3)
        else:
            combined = round(0.45 * rating_signal + 0.55 * text_signal, 3)
    else:
        combined = round(rating_signal, 3)

    is_mixed = (has_pos_aspect and has_neg_aspect) or (has_pos_clause and has_neg_clause)

    if is_mixed and -0.45 <= combined <= 0.45:
        overall = "mixed"
    elif combined >= 0.2:
        overall = "positive"
    elif combined <= -0.2:
        overall = "negative"
    elif is_mixed:
        overall = "mixed"
    else:
        overall = "neutral"

    # Confidence calculation & human-review flagging
    review_reasons: list[str] = []
    if not clean_comment:
        conf = 0.60
        review_reasons.append("rating_only_no_comment")
    elif contradiction:
        conf = 0.42
        review_reasons.append("rating_text_mismatch")
    elif total_lex_hits == 0:
        conf = 0.50
        review_reasons.append("low_lexical_signal")
    elif overall == "mixed":
        conf = min(0.78, 0.58 + 0.05 * min(4, total_lex_hits))
        if abs(combined) < 0.15:
            review_reasons.append("conflicting_mixed_signals")
    else:
        conf = min(0.96, 0.62 + 0.08 * min(3, total_lex_hits) + 0.15 * abs(combined))

    if len(clean_comment) > 0 and len(clean_comment) < 12 and total_lex_hits == 0:
        conf = min(conf, 0.48)
        review_reasons.append("very_short_ambiguous_text")

    needs_review = conf < 0.65 or contradiction or ("conflicting_mixed_signals" in review_reasons)

    # Extract complaint slugs & recovery proposals
    lower_full = clean_comment.lower()
    complaint_slugs: list[str] = []
    recovery_proposals: list[RecoveryProposal] = []
    seen_slugs: set[str] = set()

    if overall in ("negative", "mixed") or negative_aspects or rating <= 2:
        neg_aspect_names = {a.aspect for a in negative_aspects}
        for slug, aspect, title, kws in COMPLAINT_PATTERNS:
            if any(_contains_keyword(lower_full, kw) for kw in kws):
                # Only treat as complaint if overall negative/low rating or this aspect is negative
                if aspect in neg_aspect_names or overall == "negative" or rating <= 2:
                    if slug not in seen_slugs:
                        seen_slugs.add(slug)
                        complaint_slugs.append(slug)
                        sev = 3 if rating <= 2 else 2
                        if slug in ("bathroom_cleanliness", "room_odor_pests", "hot_water_plumbing", "ac_cooling"):
                            sev = min(4, sev + 1)
                        rec_cnt = prior_recurrence.get(slug, 0) + 1
                        prio = compute_priority(sev, rec_cnt, rating, bool(room_number))
                        recovery_proposals.append(
                            RecoveryProposal(
                                department=ASPECT_TO_DEPARTMENT[aspect],
                                aspect=aspect,
                                complaint_slug=slug,
                                title=title,
                                recommended_action=ASPECT_RECOMMENDATIONS[aspect],
                                priority=prio,
                                severity_score=sev,
                            )
                        )

        # Fallback: if negative aspect detected without a specific pattern slug
        for neg_a in negative_aspects:
            fallback_slug = f"{neg_a.aspect}_issue"
            if not any(p.aspect == neg_a.aspect for p in recovery_proposals):
                complaint_slugs.append(fallback_slug)
                sev = 3 if rating <= 2 else 2
                rec_cnt = prior_recurrence.get(fallback_slug, 0) + 1
                recovery_proposals.append(
                    RecoveryProposal(
                        department=neg_a.department,
                        aspect=neg_a.aspect,
                        complaint_slug=fallback_slug,
                        title=f"{neg_a.aspect.replace('_', ' ').title()} complaint reported",
                        recommended_action=ASPECT_RECOMMENDATIONS[neg_a.aspect],
                        priority=compute_priority(sev, rec_cnt, rating, bool(room_number)),
                        severity_score=sev,
                    )
                )

        # Fallback: 1-2 star review with no matched aspect -> management follow-up
        if not recovery_proposals and rating <= 2:
            complaint_slugs.append("general_dissatisfaction")
            rec_cnt = prior_recurrence.get("general_dissatisfaction", 0) + 1
            recovery_proposals.append(
                RecoveryProposal(
                    department="management",
                    aspect="service",
                    complaint_slug="general_dissatisfaction",
                    title="Low-rated stay requires manager follow-up",
                    recommended_action="Contact guest directly to understand the stay experience and offer a recovery gesture.",
                    priority=compute_priority(3, rec_cnt, rating, bool(room_number)),
                    severity_score=3,
                )
            )

    topics = list(dict.fromkeys([a.aspect for a in aspect_results] + complaint_slugs))

    return AnalysisResult(
        detected_language=lang,
        overall_sentiment=overall,
        sentiment_score=combined,
        confidence=round(conf, 3),
        needs_human_review=needs_review,
        review_reason=", ".join(review_reasons),
        aspects=aspect_results,
        topics=topics,
        positive_highlights=list(dict.fromkeys(positive_highlights)),
        complaint_slugs=complaint_slugs,
        recovery_proposals=recovery_proposals,
        ai_provider="builtin",
        ai_model="vorwik-absa-v1",
    )


def draft_guest_response(
    *,
    property_name: str,
    guest_name: str,
    rating: int,
    overall_sentiment: str,
    detected_language: str,
    positive_highlights: list[str],
    complaint_slugs: list[str],
    tone: str = "warm_professional",
) -> str:
    """Generate a personalized multilingual guest response draft (NEVER auto-published)."""
    guest = guest_name.strip() if guest_name and guest_name.strip().lower() != "anonymous guest" else ""
    pos_text = ", ".join(h.lower() for h in positive_highlights[:2]) if positive_highlights else ""
    neg_labels = [s.replace("_", " ") for s in complaint_slugs[:2]]
    neg_text = " and ".join(neg_labels) if neg_labels else ""

    if detected_language == "si":
        greeting = f"හිතවත් {guest} මහත්මිය/මහත්මාණෙනි," if guest else "හිතවත් අමුත්තනි,"
        if overall_sentiment == "positive" and rating >= 4:
            return (
                f"{greeting}\n\n"
                f"{property_name} හි ඔබගේ නවාතැන් අත්දැකීම පිළිබඳව අප සමඟ බෙදා ගත් වටිනා අදහස් වලට බොහොම ස්තූතියි. "
                f"ඔබගේ සතුට අපගේ කාර්ය මණ්ඩලයට විශාල ශක්තියකි. නැවතත් ඔබව සාදරයෙන් පිළිගැනීමට අපි බලාපොරොත්තු වෙමු.\n\n"
                f"සුභ පැතුම් සමඟ,\n{property_name} කළමනාකාරීත්වය"
            )
        return (
            f"{greeting}\n\n"
            f"{property_name} වෙත පැමිණීම සහ ඔබගේ අවංක ප්‍රතිචාරය ලබා දීම ගැන ස්තූතියි. "
            f"ඔබට ඇති වූ අපහසුතාවය පිළිබඳව අපි අවංකවම කණගාටු වෙමු. අදාළ අංශය වෙත මෙය දැනටමත් යොමු කර ඇති අතර "
            f"ඉක්මනින්ම නිවැරදි කිරීමට කටයුතු කරමින් සිටිමු.\n\n"
            f"කණගාටුව ප්‍රකාශ කරමින්,\n{property_name} කළමනාකාරීත්වය"
        )

    if detected_language == "ta":
        greeting = f"அன்புள்ள {guest} அவர்களே," if guest else "அன்புள்ள விருந்தினரே,"
        if overall_sentiment == "positive" and rating >= 4:
            return (
                f"{greeting}\n\n"
                f"{property_name} இல் உங்கள் தங்குமிட அனுபவத்தைப் பகிர்ந்தமைக்கு மிக்க நன்றி. "
                f"உங்கள் பாராட்டு எங்கள் குழுவினருக்கு பெரும் ஊக்கத்தை அளிக்கிறது. மீண்டும் உங்களை வரவேற்க ஆவலுடன் காத்திருக்கிறோம்.\n\n"
                f"அன்புடன்,\n{property_name} நிர்வாகம்"
            )
        return (
            f"{greeting}\n\n"
            f"{property_name} இல் உங்கள் கருத்துக்களைப் பகிர்ந்தமைக்கு நன்றி. "
            f"உங்களுக்கு ஏற்பட்ட சிரமத்திற்கு மனமார்ந்த வருத்தத்தைத் தெரிவித்துக்கொள்கிறோம். "
            f"சம்பந்தப்பட்ட துறையினரிடம் இது உடனடியாகத் தெரிவிக்கப்பட்டு சரிசெய்யப்பட்டு வருகிறது.\n\n"
            f"வருத்தத்துடன்,\n{property_name} நிர்வாகம்"
        )

    # Default English
    greeting = f"Dear {guest}," if guest else "Dear Guest,"
    if overall_sentiment == "positive" and rating >= 4:
        appreciation = (
            f"We are delighted to hear you enjoyed our {pos_text}. "
            if pos_text
            else "We are delighted to hear you had a wonderful stay with us. "
        )
        return (
            f"{greeting}\n\n"
            f"Thank you so much for sharing your kind feedback about your stay at {property_name}. "
            f"{appreciation}I will gladly share your compliments with our team. "
            f"We look forward to welcoming you back soon.\n\n"
            f"Warm regards,\nManagement Team, {property_name}"
        )

    if overall_sentiment == "mixed":
        praise = f"We are glad you appreciated our {pos_text}, " if pos_text else "Thank you for sharing both what worked well and where we fell short, "
        apology = f"regarding {neg_text}" if neg_text else "during your stay"
        return (
            f"{greeting}\n\n"
            f"Thank you for taking the time to review {property_name}. {praise}"
            f"and we sincerely apologize for the inconvenience you experienced {apology}. "
            f"We have already assigned our team to address this immediately so your next visit is seamless.\n\n"
            f"Warm regards,\nManagement Team, {property_name}"
        )

    apology_detail = f" regarding {neg_text}" if neg_text else ""
    return (
        f"{greeting}\n\n"
        f"Thank you for bringing your experience at {property_name} to our attention. "
        f"We sincerely apologize that your stay fell short of expectations{apology_detail}. "
        f"Our department head has been notified and a corrective action task is already underway. "
        f"We would welcome the opportunity to speak with you directly and make this right.\n\n"
        f"Sincerely,\nGeneral Manager, {property_name}"
    )


async def analyze_feedback(
    *,
    rating: int,
    comment: str,
    room_number: str = "",
    prior_recurrence: dict[str, int] | None = None,
) -> AnalysisResult:
    """Pluggable entry point: uses AI_PROVIDER=builtin|ollama|openai with safe fallback."""
    base = analyze_builtin(
        rating=rating,
        comment=comment,
        room_number=room_number,
        prior_recurrence=prior_recurrence,
    )
    provider = os.getenv("AI_PROVIDER", "builtin").strip().lower()
    if provider == "builtin" or not comment.strip():
        return base

    # Optional self-hosted Ollama or OpenAI-compatible enrichment
    prompt = (
        "Analyze this hotel guest review and return strict JSON with keys: "
        "overall_sentiment (positive|negative|neutral|mixed), confidence (0..1), "
        "aspects (list of {aspect, sentiment, score}), summary_complaint_slugs (list of short snake_case strings). "
        f"Allowed aspects: {', '.join(ASPECTS)}. Rating: {rating}/5. Review: {comment[:800]}"
    )

    try:
        if provider == "ollama":
            ollama_url = os.getenv("OLLAMA_BASE_URL", "http://localhost:11434").rstrip("/")
            model = os.getenv("OLLAMA_MODEL", "qwen2.5:3b")
            async with httpx.AsyncClient(timeout=8.0) as client:
                resp = await client.post(
                    f"{ollama_url}/api/generate",
                    json={"model": model, "prompt": prompt, "format": "json", "stream": False},
                )
                resp.raise_for_status()
                raw_json = json.loads(resp.json().get("response", "{}"))
            return _merge_llm_enrichment(base, raw_json, provider="ollama", model=model)

        if provider == "openai" and os.getenv("AI_API_KEY"):
            api_base = os.getenv("AI_API_BASE", "https://api.openai.com/v1").rstrip("/")
            model = os.getenv("AI_MODEL", "gpt-4o-mini")
            async with httpx.AsyncClient(timeout=8.0) as client:
                resp = await client.post(
                    f"{api_base}/chat/completions",
                    headers={"Authorization": f"Bearer {os.getenv('AI_API_KEY')}"},
                    json={
                        "model": model,
                        "response_format": {"type": "json_object"},
                        "messages": [{"role": "user", "content": prompt}],
                        "temperature": 0.1,
                    },
                )
                resp.raise_for_status()
                content = resp.json()["choices"][0]["message"]["content"]
                raw_json = json.loads(content)
            return _merge_llm_enrichment(base, raw_json, provider="openai", model=model)
    except Exception:
        # Guaranteed graceful fallback to builtin engine — zero downtime, zero hard external dependency
        return base

    return base


def _merge_llm_enrichment(
    base: AnalysisResult, payload: dict[str, Any], *, provider: str, model: str
) -> AnalysisResult:
    """Safely merge structured JSON from an optional LLM provider onto builtin analysis."""
    sent = str(payload.get("overall_sentiment", "")).lower()
    if sent in ("positive", "negative", "neutral", "mixed"):
        base.overall_sentiment = sent
    try:
        c = float(payload.get("confidence", base.confidence))
        if 0.0 <= c <= 1.0:
            base.confidence = round(c, 3)
            base.needs_human_review = base.confidence < 0.65
    except (TypeError, ValueError):
        pass
    base.ai_provider = provider
    base.ai_model = model
    return base
