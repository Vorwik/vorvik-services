"""Phase 5 Validation: Synthetic Multilingual (EN / Sinhala / Tamil / Mixed) AI Evaluation Suite.

Runs completely offline against `vorvik_shared.reputation_ai.analyze_builtin` and measures:
- Language detection accuracy
- Overall sentiment classification accuracy & macro-F1
- Aspect-based extraction & polarity precision / recall / F1
- Uncertain / mismatch human-review flagging rate
- Department recovery routing accuracy
- Latency per review (ms)
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "packages" / "vorvik-shared"))

from vorvik_shared.reputation_ai import analyze_builtin, draft_guest_response

DATASET: list[dict] = [
    # --- ENGLISH POSITIVE ---
    {
        "id": "EN-01",
        "lang": "en",
        "rating": 5,
        "comment": "Spotless room, super friendly staff, and delicious breakfast every morning. Best location near the beach!",
        "expected_sentiment": "positive",
        "expected_aspects": {"cleanliness": "positive", "staff": "positive", "food": "positive", "location": "positive"},
        "expect_recovery": False,
    },
    {
        "id": "EN-02",
        "lang": "en",
        "rating": 5,
        "comment": "Fast wifi for remote work, quiet comfortable bed, and smooth check-in service.",
        "expected_sentiment": "positive",
        "expected_aspects": {"wifi": "positive", "room_comfort": "positive", "service": "positive"},
        "expect_recovery": False,
    },
    {
        "id": "EN-03",
        "lang": "en",
        "rating": 4,
        "comment": "Lovely pool and spa facilities, very affordable rates and great value for money.",
        "expected_sentiment": "positive",
        "expected_aspects": {"facilities": "positive", "pricing": "positive"},
        "expect_recovery": False,
    },
    {
        "id": "EN-04",
        "lang": "en",
        "rating": 5,
        "comment": "Warm welcoming receptionist, clean towels, and peaceful garden terrace.",
        "expected_sentiment": "positive",
        "expected_aspects": {"staff": "positive", "cleanliness": "positive", "facilities": "positive"},
        "expect_recovery": False,
    },
    # --- ENGLISH NEGATIVE ---
    {
        "id": "EN-05",
        "lang": "en",
        "rating": 1,
        "comment": "Dirty bathroom with a terrible smell and stained sheets. Housekeeping never cleaned our room.",
        "expected_sentiment": "negative",
        "expected_aspects": {"cleanliness": "negative"},
        "expect_recovery": True,
        "expected_dept": "housekeeping",
    },
    {
        "id": "EN-06",
        "lang": "en",
        "rating": 2,
        "comment": "Wi-Fi kept disconnecting all day and the AC was broken with no hot water in the shower.",
        "expected_sentiment": "negative",
        "expected_aspects": {"wifi": "negative", "room_comfort": "negative"},
        "expect_recovery": True,
        "expected_dept": "maintenance",
    },
    {
        "id": "EN-07",
        "lang": "en",
        "rating": 1,
        "comment": "Extremely rude receptionist and we waited 45 minutes for check-in. Horrible service.",
        "expected_sentiment": "negative",
        "expected_aspects": {"staff": "negative", "service": "negative"},
        "expect_recovery": True,
        "expected_dept": "reception",
    },
    {
        "id": "EN-08",
        "lang": "en",
        "rating": 2,
        "comment": "Breakfast buffet was cold and stale, and the restaurant menu was completely overpriced.",
        "expected_sentiment": "negative",
        "expected_aspects": {"food": "negative", "pricing": "negative"},
        "expect_recovery": True,
        "expected_dept": "fnb",
    },
    {
        "id": "EN-09",
        "lang": "en",
        "rating": 2,
        "comment": "The elevator was broken and the swimming pool was dirty and closed.",
        "expected_sentiment": "negative",
        "expected_aspects": {"facilities": "negative", "cleanliness": "negative"},
        "expect_recovery": True,
        "expected_dept": "maintenance",
    },
    {
        "id": "EN-10",
        "lang": "en",
        "rating": 1,
        "comment": "Room was not clean at all and there were cockroaches in the bathroom. Unacceptable.",
        "expected_sentiment": "negative",
        "expected_aspects": {"cleanliness": "negative"},
        "expect_recovery": True,
        "expected_dept": "housekeeping",
    },
    # --- ENGLISH MIXED ---
    {
        "id": "EN-11",
        "lang": "en",
        "rating": 3,
        "comment": "Friendly staff and delicious breakfast, but the wifi signal was terrible and slow.",
        "expected_sentiment": "mixed",
        "expected_aspects": {"staff": "positive", "food": "positive", "wifi": "negative"},
        "expect_recovery": True,
        "expected_dept": "maintenance",
    },
    {
        "id": "EN-12",
        "lang": "en",
        "rating": 3,
        "comment": "Great beach location and spacious room, however the bathroom smelled bad and towels were dusty.",
        "expected_sentiment": "mixed",
        "expected_aspects": {"location": "positive", "room_comfort": "positive", "cleanliness": "negative"},
        "expect_recovery": True,
        "expected_dept": "housekeeping",
    },
    {
        "id": "EN-13",
        "lang": "en",
        "rating": 3,
        "comment": "Comfortable bed and nice pool, although check-in was very slow and delayed.",
        "expected_sentiment": "mixed",
        "expected_aspects": {"room_comfort": "positive", "facilities": "positive", "service": "negative"},
        "expect_recovery": True,
        "expected_dept": "reception",
    },
    # --- ENGLISH NEUTRAL / AMBIGUOUS / SARCASM / MISMATCH ---
    {
        "id": "EN-14",
        "lang": "en",
        "rating": 3,
        "comment": "Stayed two nights for a business trip. Standard hotel.",
        "expected_sentiment": "neutral",
        "expected_aspects": {},
        "expect_recovery": False,
        "expect_uncertain": True,
    },
    {
        "id": "EN-15",
        "lang": "en",
        "rating": 5,
        "comment": "Terrible dirty bathroom and broken AC, awful stay.",
        "expected_sentiment": "negative",
        "expected_aspects": {"cleanliness": "negative", "room_comfort": "negative"},
        "expect_recovery": True,
        "expect_uncertain": True,  # Rating-text contradiction!
    },
    {
        "id": "EN-16",
        "lang": "en",
        "rating": 3,
        "comment": "",
        "expected_sentiment": "neutral",
        "expected_aspects": {},
        "expect_recovery": False,
        "expect_uncertain": True,
    },
    # --- SINHALA UNICODE ---
    {
        "id": "SI-01",
        "lang": "si",
        "rating": 5,
        "comment": "කාමරය ඉතා පිරිසිදු සහ සුවපහසුයි. සේවකයන් හරිම සුහදශීලී, උදේ කෑම ඉතා රසවත්!",
        "expected_sentiment": "positive",
        "expected_aspects": {"cleanliness": "positive", "room_comfort": "positive", "staff": "positive", "food": "positive"},
        "expect_recovery": False,
    },
    {
        "id": "SI-02",
        "lang": "si",
        "rating": 1,
        "comment": "නාන කාමරය අපිරිසිදු සහ ගඳයි. වයිෆයි වැඩ කරන්නේ නෑ.",
        "expected_sentiment": "negative",
        "expected_aspects": {"cleanliness": "negative", "wifi": "negative"},
        "expect_recovery": True,
        "expected_dept": "housekeeping",
    },
    {
        "id": "SI-03",
        "lang": "si",
        "rating": 3,
        "comment": "සේවකයන් සුහදශීලී සහ කෑම රසයි, නමුත් කාමරයේ උණු වතුර නැහැ සහ ශබ්දය වැඩියි.",
        "expected_sentiment": "mixed",
        "expected_aspects": {"staff": "positive", "food": "positive", "room_comfort": "negative"},
        "expect_recovery": True,
        "expected_dept": "maintenance",
    },
    {
        "id": "SI-04",
        "lang": "si",
        "rating": 2,
        "comment": "සේවාව ඉතා ප්‍රමාදයි සහ මිල වැඩි මිලක්.",
        "expected_sentiment": "negative",
        "expected_aspects": {"service": "negative", "pricing": "negative"},
        "expect_recovery": True,
        "expected_dept": "reception",
    },
    # --- SINGLISH (ROMANIZED SINHALA) ---
    {
        "id": "SI-05",
        "lang": "si",
        "rating": 5,
        "comment": "Kamaraya godak pirisidu, kaema supiri rasai, staff hondai!",
        "expected_sentiment": "positive",
        "expected_aspects": {"room_comfort": "positive", "cleanliness": "positive", "food": "positive", "staff": "positive"},
        "expect_recovery": False,
    },
    {
        "id": "SI-06",
        "lang": "si",
        "rating": 2,
        "comment": "Bathroom apirisidu ganda, wifi wada na.",
        "expected_sentiment": "negative",
        "expected_aspects": {"cleanliness": "negative", "wifi": "negative"},
        "expect_recovery": True,
        "expected_dept": "housekeeping",
    },
    # --- TAMIL UNICODE ---
    {
        "id": "TA-01",
        "lang": "ta",
        "rating": 5,
        "comment": "அறை மிகவும் சுத்தமாக மற்றும் வசதியான இருந்தது. ஊழியர்கள் அன்பான, காலை உணவு சுவையானது!",
        "expected_sentiment": "positive",
        "expected_aspects": {"room_comfort": "positive", "cleanliness": "positive", "staff": "positive", "food": "positive"},
        "expect_recovery": False,
    },
    {
        "id": "TA-02",
        "lang": "ta",
        "rating": 1,
        "comment": "குளியலறை அழுக்கு மற்றும் துர்நாற்றம். வைஃபை வேலை செய்யவில்லை.",
        "expected_sentiment": "negative",
        "expected_aspects": {"cleanliness": "negative", "wifi": "negative"},
        "expect_recovery": True,
        "expected_dept": "housekeeping",
    },
    {
        "id": "TA-03",
        "lang": "ta",
        "rating": 3,
        "comment": "ஊழியர்கள் அன்பான மற்றும் உணவு சுவையாக இருந்தது, ஆனால் அறை ஏசி வேலை செய்யவில்லை.",
        "expected_sentiment": "mixed",
        "expected_aspects": {"staff": "positive", "food": "positive", "room_comfort": "negative"},
        "expect_recovery": True,
        "expected_dept": "maintenance",
    },
    {
        "id": "TA-04",
        "lang": "ta",
        "rating": 2,
        "comment": "சேவை மிக மோசம் மற்றும் தாமதம்.",
        "expected_sentiment": "negative",
        "expected_aspects": {"service": "negative"},
        "expect_recovery": True,
        "expected_dept": "reception",
    },
    # --- TANGLISH (ROMANIZED TAMIL) ---
    {
        "id": "TA-05",
        "lang": "ta",
        "rating": 5,
        "comment": "Room sutham, saapadu arumai suvai, staff romba anbana!",
        "expected_sentiment": "positive",
        "expected_aspects": {"cleanliness": "positive", "food": "positive", "staff": "positive"},
        "expect_recovery": False,
    },
    {
        "id": "TA-06",
        "lang": "ta",
        "rating": 1,
        "comment": "Bathroom romba azhukku, wifi velai seiyavillai, service thamadham.",
        "expected_sentiment": "negative",
        "expected_aspects": {"cleanliness": "negative", "wifi": "negative", "service": "negative"},
        "expect_recovery": True,
        "expected_dept": "housekeeping",
    },
    # --- ADDITIONAL EDGE CASES ---
    {
        "id": "EN-17",
        "lang": "en",
        "rating": 4,
        "comment": "Not bad at all! Very clean room and quick room service.",
        "expected_sentiment": "positive",
        "expected_aspects": {"cleanliness": "positive", "service": "positive"},
        "expect_recovery": False,
    },
    {
        "id": "EN-18",
        "lang": "en",
        "rating": 2,
        "comment": "The breakfast was not fresh and the staff was not helpful.",
        "expected_sentiment": "negative",
        "expected_aspects": {"food": "negative", "staff": "negative"},
        "expect_recovery": True,
        "expected_dept": "fnb",
    },
]


def main() -> None:
    t0 = time.perf_counter()
    lang_correct = 0
    sent_correct = 0
    rec_correct = 0
    dept_total = 0
    dept_correct = 0
    uncertain_total = 0
    uncertain_caught = 0

    asp_tp = 0
    asp_fp = 0
    asp_fn = 0
    failures: list[str] = []

    for row in DATASET:
        res = analyze_builtin(rating=row["rating"], comment=row["comment"], room_number="204")

        if res.detected_language == row["lang"]:
            lang_correct += 1
        else:
            failures.append(f"{row['id']}: lang expected={row['lang']} got={res.detected_language}")

        if res.overall_sentiment == row["expected_sentiment"]:
            sent_correct += 1
        else:
            failures.append(f"{row['id']}: sentiment expected={row['expected_sentiment']} got={res.overall_sentiment} (score={res.sentiment_score})")

        got_recovery = len(res.recovery_proposals) > 0
        if got_recovery == row["expect_recovery"]:
            rec_correct += 1
        else:
            failures.append(f"{row['id']}: recovery expected={row['expect_recovery']} got={got_recovery}")

        if "expected_dept" in row:
            dept_total += 1
            depts = {p.department for p in res.recovery_proposals}
            if row["expected_dept"] in depts:
                dept_correct += 1
            else:
                failures.append(f"{row['id']}: dept expected={row['expected_dept']} got={depts}")

        if row.get("expect_uncertain"):
            uncertain_total += 1
            if res.needs_human_review:
                uncertain_caught += 1
            else:
                failures.append(f"{row['id']}: expected needs_human_review=True got=False (conf={res.confidence})")

        pred_aspects = {a.aspect: a.sentiment for a in res.aspects}
        exp_aspects = row["expected_aspects"]
        for k, v in exp_aspects.items():
            if pred_aspects.get(k) == v:
                asp_tp += 1
            else:
                asp_fn += 1
                failures.append(f"{row['id']}: aspect '{k}' expected={v} got={pred_aspects.get(k)}")
        for k in pred_aspects:
            if k not in exp_aspects:
                asp_fp += 1

        # Verify multilingual response drafter produces non-empty output
        draft = draft_guest_response(
            property_name="Serene Bay Hotel",
            guest_name="Test Guest",
            rating=row["rating"],
            overall_sentiment=res.overall_sentiment,
            detected_language=res.detected_language,
            positive_highlights=res.positive_highlights,
            complaint_slugs=res.complaint_slugs,
        )
        assert len(draft) > 40, f"{row['id']}: empty draft response"

    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    n = len(DATASET)
    asp_prec = asp_tp / (asp_tp + asp_fp) if (asp_tp + asp_fp) else 0.0
    asp_rec = asp_tp / (asp_tp + asp_fn) if (asp_tp + asp_fn) else 0.0
    asp_f1 = (2 * asp_prec * asp_rec / (asp_prec + asp_rec)) if (asp_prec + asp_rec) else 0.0

    report = {
        "datasetSize": n,
        "languagesCovered": ["en", "si (Unicode + Singlish)", "ta (Unicode + Tanglish)"],
        "languageDetectionAccuracyPct": round(lang_correct / n * 100, 1),
        "overallSentimentAccuracyPct": round(sent_correct / n * 100, 1),
        "aspectPrecisionPct": round(asp_prec * 100, 1),
        "aspectRecallPct": round(asp_rec * 100, 1),
        "aspectF1Pct": round(asp_f1 * 100, 1),
        "recoveryTriggerAccuracyPct": round(rec_correct / n * 100, 1),
        "departmentRoutingAccuracyPct": round(dept_correct / max(1, dept_total) * 100, 1),
        "uncertainFlaggingRecallPct": round(uncertain_caught / max(1, uncertain_total) * 100, 1),
        "avgLatencyMsPerReview": round(elapsed_ms / n, 3),
        "failures": failures,
    }
    print(json.dumps(report, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
