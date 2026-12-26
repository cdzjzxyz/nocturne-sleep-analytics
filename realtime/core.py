"""Shared pure-Python telemetry parsing, region mapping, and alert rules for Nocturne real-time pipeline.

Aligned with Nocturne Screen 5 high-risk thresholds:
  - sleep_score < 50
  - spo2_min_pct < 93
  - apnea_risk_score >= 30
"""

from __future__ import annotations

import hashlib
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Iterable

LOW_SCORE_THRESHOLD = 50
LOW_SPO2_THRESHOLD = 93.0
HIGH_APNEA_THRESHOLD = 30

_TIMEZONE_REGION_MAP = {
    "asia": "亚洲",
    "europe": "欧洲",
    "america": "北美洲",
    "australia": "大洋洲",
    "pacific": "大洋洲",
    "africa": "非洲",
}


def map_timezone_to_region(tz: str | None) -> str:
    if not tz:
        return "其他"
    prefix = tz.split("/")[0].strip().lower()
    return _TIMEZONE_REGION_MAP.get(prefix, "其他")


def row_to_event(row: dict[str, str], event_time_iso: str | None = None) -> dict[str, Any]:
    """Convert a CSV row from smartwatch_sleep_dataset.csv into a Kafka sleep_events payload."""
    ts = event_time_iso or datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    return {
        "user_id": row["user_id"].strip(),
        "date_recorded": row["date_recorded"].strip(),
        "region": map_timezone_to_region(row.get("timezone")),
        "device_model": (row.get("device_model") or "Unknown").strip(),
        "sleep_score": int(float(row["sleep_score"])),
        "heart_rate_mean_bpm": round(float(row["heart_rate_mean_bpm"]), 2),
        "spo2_mean_pct": round(float(row["spo2_mean_pct"]), 2),
        "spo2_min_pct": round(float(row["spo2_min_pct"]), 2),
        "apnea_risk_score": int(float(row["apnea_risk_score"])),
        "stress_score": int(float(row["stress_score"])),
        "snore_events": int(float(row.get("snore_events") or 0)),
        "insomnia_flag": int(float(row.get("insomnia_flag") or 0)),
        "event_time": ts,
    }


def classify_sleep_alert(event: dict[str, Any]) -> dict[str, Any] | None:
    """Evaluate real-time alert rules mirroring Flink SQL filter logic."""
    reasons: list[str] = []
    score = int(event["sleep_score"])
    spo2_min = float(event["spo2_min_pct"])
    apnea = int(event["apnea_risk_score"])

    if spo2_min < LOW_SPO2_THRESHOLD:
        reasons.append(f"低血氧({spo2_min}%)")
    if apnea >= HIGH_APNEA_THRESHOLD:
        reasons.append(f"高呼吸暂停({apnea})")
    if score < LOW_SCORE_THRESHOLD:
        reasons.append(f"低睡眠得分({score})")

    if not reasons:
        return None

    # Critical if severe hypoxia/apnea OR multiple simultaneous triggers
    risk_level = "CRITICAL" if (spo2_min < 90.0 or apnea >= 40 or len(reasons) >= 2) else "WARNING"
    raw_key = f"{event['user_id']}|{event['event_time']}|{','.join(reasons)}"
    alert_id = hashlib.md5(raw_key.encode("utf-8")).hexdigest()[:16]

    return {
        "alert_id": alert_id,
        "user_id": event["user_id"],
        "region": event["region"],
        "device_model": event["device_model"],
        "sleep_score": score,
        "spo2_min_pct": spo2_min,
        "apnea_risk_score": apnea,
        "heart_rate_mean": float(event["heart_rate_mean_bpm"]),
        "risk_level": risk_level,
        "alert_reason": "; ".join(reasons),
        "event_time": event["event_time"],
    }


def aggregate_tumbling_window(
    events: Iterable[dict[str, Any]],
    window_minutes: int = 5,
) -> list[dict[str, Any]]:
    """Reference implementation of Flink 5-minute tumbling window by region (for unit tests / verification)."""
    buckets: dict[tuple[str, str, str], list[dict[str, Any]]] = defaultdict(list)
    sec = window_minutes * 60
    for ev in events:
        dt = datetime.strptime(ev["event_time"], "%Y-%m-%d %H:%M:%S")
        epoch = int(dt.replace(tzinfo=timezone.utc).timestamp())
        w_start = datetime.fromtimestamp((epoch // sec) * sec, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        w_end = datetime.fromtimestamp((epoch // sec + 1) * sec, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        buckets[(w_start, w_end, ev["region"])].append(ev)

    results: list[dict[str, Any]] = []
    for (w_start, w_end, region), items in sorted(buckets.items()):
        n = len(items)
        high_risk = sum(1 for it in items if classify_sleep_alert(it) is not None)
        results.append(
            {
                "window_start": w_start,
                "window_end": w_end,
                "region": region,
                "event_count": n,
                "avg_sleep_score": round(sum(float(i["sleep_score"]) for i in items) / n, 2),
                "avg_spo2_min": round(sum(float(i["spo2_min_pct"]) for i in items) / n, 2),
                "avg_stress_score": round(sum(float(i["stress_score"]) for i in items) / n, 2),
                "high_risk_count": high_risk,
            }
        )
    return results
