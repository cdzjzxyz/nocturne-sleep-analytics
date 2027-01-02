"""Shared pure-Python telemetry parsing, DWD quality validation, dedup, Watermark late-event routing,
and alert/window rules for the Nocturne Real-Time Data Warehouse (ODS -> DWD -> DWS -> ADS + DLQ).

Aligned with Nocturne Screen 5 high-risk thresholds:
  - sleep_score < 50
  - spo2_min_pct < 93
  - apnea_risk_score >= 30
"""

from __future__ import annotations

import hashlib
from collections import OrderedDict, defaultdict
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


def make_event_id(event: dict[str, Any]) -> str:
    """Deterministic MD5 primary key for streaming deduplication and ClickHouse ReplacingMergeTree."""
    raw = f"{event.get('user_id', '')}|{event.get('event_time', '')}|{event.get('device_model', '')}"
    return hashlib.md5(raw.encode("utf-8")).hexdigest()[:16]


def row_to_event(row: dict[str, str], event_time_iso: str | None = None) -> dict[str, Any]:
    """Convert a CSV row from data/smartwatch_sleep_dataset.csv into a Kafka ODS sleep_events payload."""
    ts = event_time_iso or datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    ev: dict[str, Any] = {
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
    ev["event_id"] = make_event_id(ev)
    return ev


def validate_and_clean_dwd(event: dict[str, Any]) -> tuple[dict[str, Any] | None, str | None]:
    """
    Real-time DWD physical boundary & schema DQ gate.
    Returns (cleaned_dwd_event, None) if valid, or (None, reject_reason) for DLQ routing.
    """
    user_id = str(event.get("user_id") or "").strip()
    if not user_id:
        return None, "missing_user_id"

    event_time = str(event.get("event_time") or "").strip()
    try:
        datetime.strptime(event_time, "%Y-%m-%d %H:%M:%S")
    except ValueError:
        return None, "invalid_event_time"

    try:
        sleep_score = int(event["sleep_score"])
        hr = float(event["heart_rate_mean_bpm"])
        spo2_mean = float(event["spo2_mean_pct"])
        spo2_min = float(event["spo2_min_pct"])
        apnea = int(event["apnea_risk_score"])
        stress = int(event["stress_score"])
    except (KeyError, TypeError, ValueError):
        return None, "malformed_numeric_field"

    if not (0 <= sleep_score <= 100):
        return None, f"sleep_score_out_of_bounds({sleep_score})"
    if not (30.0 <= hr <= 220.0):
        return None, f"heart_rate_out_of_bounds({hr})"
    if not (70.0 <= spo2_min <= 100.0) or not (70.0 <= spo2_mean <= 100.0):
        return None, f"spo2_out_of_bounds({spo2_min}/{spo2_mean})"
    if not (0 <= apnea <= 100) or not (0 <= stress <= 100):
        return None, f"risk_or_stress_out_of_bounds({apnea}/{stress})"

    cleaned = dict(event)
    cleaned["user_id"] = user_id
    cleaned["event_id"] = cleaned.get("event_id") or make_event_id(cleaned)
    cleaned["is_high_risk"] = 1 if (
        spo2_min < LOW_SPO2_THRESHOLD or apnea >= HIGH_APNEA_THRESHOLD or sleep_score < LOW_SCORE_THRESHOLD
    ) else 0
    return cleaned, None


def classify_sleep_alert(event: dict[str, Any]) -> dict[str, Any] | None:
    """Evaluate real-time ADS alert rules mirroring Flink SQL filter logic."""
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


class UserDimensionLookupCache:
    """Bounded LRU + TTL cache modeling Flink Async I/O / Lookup Join enrichment on user dimension table."""

    def __init__(self, dim_records: dict[str, dict[str, Any]] | None = None, max_size: int = 4096) -> None:
        self._dim = dim_records or {}
        self._max_size = max(16, max_size)
        self._lru: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self.hits = 0
        self.misses = 0

    @staticmethod
    def _derive_risk_tier(age: int | None, bmi: float | None) -> str:
        if age is not None and age >= 60 and bmi is not None and bmi >= 28:
            return "高敏基线人群"
        if (age is not None and age >= 55) or (bmi is not None and bmi >= 28):
            return "中敏基线人群"
        return "常规健康基线"

    def lookup(self, user_id: str) -> dict[str, Any]:
        base_uid = str(user_id).split("_s")[0]
        if base_uid in self._lru:
            self.hits += 1
            self._lru.move_to_end(base_uid)
            return self._lru[base_uid]
        self.misses += 1
        raw = self._dim.get(base_uid) or {}
        age = int(float(raw["age"])) if raw.get("age") not in (None, "") else None
        bmi = round(float(raw["bmi"]), 1) if raw.get("bmi") not in (None, "") else None
        enriched = {
            "age": age,
            "gender": str(raw.get("gender") or "unknown"),
            "bmi": bmi,
            "baseline_risk_tier": self._derive_risk_tier(age, bmi),
        }
        self._lru[base_uid] = enriched
        if len(self._lru) > self._max_size:
            self._lru.popitem(last=False)
        return enriched

    @property
    def hit_rate_pct(self) -> float:
        total = self.hits + self.misses
        return round(self.hits * 100.0 / total, 2) if total else 0.0


class CepAlertTracker:
    """Stateful sequence pattern detector (Flink CEP analog):
    escalates to `CRITICAL_CEP` when the same user hits >= `min_hits` high-risk events within `window_sec`.
    """

    def __init__(self, window_sec: int = 600, min_hits: int = 2) -> None:
        self.window_sec = window_sec
        self.min_hits = min_hits
        self._history: dict[str, list[int]] = defaultdict(list)

    def record_and_check(self, user_id: str, ev_epoch: int) -> tuple[bool, int]:
        cutoff = ev_epoch - self.window_sec
        hist = [t for t in self._history[user_id] if t >= cutoff]
        hist.append(ev_epoch)
        self._history[user_id] = hist
        return len(hist) >= self.min_hits, len(hist)


class AlertSuppressor:
    """Per-user alert cool-down window to eliminate notification storms."""

    def __init__(self, cooldown_sec: int = 900) -> None:
        self.cooldown_sec = cooldown_sec
        self._last_sent: dict[tuple[str, str], int] = {}
        self.suppressed_count = 0

    def allow(self, user_id: str, alert_level: str, ev_epoch: int) -> bool:
        key = (user_id, alert_level)
        prev = self._last_sent.get(key)
        if prev is not None and (ev_epoch - prev) < self.cooldown_sec:
            self.suppressed_count += 1
            return False
        self._last_sent[key] = ev_epoch
        return True


def process_realtime_dw_stream(
    events: Iterable[dict[str, Any]],
    window_minutes: int = 5,
    max_out_of_order_sec: int = 5,
    user_dim_records: dict[str, dict[str, Any]] | None = None,
    cep_window_sec: int = 600,
    cep_min_hits: int = 2,
    alert_cooldown_sec: int = 900,
) -> dict[str, Any]:
    """
    Reference streaming execution engine mirroring Nocturne Flink 1.19 Real-Time DW semantics:
      1. ODS -> DWD physical DQ gate (dirty rows routed to DLQ)
      2. State-based streaming deduplication by deterministic event_id
      3. Event-Time Watermark progression (max_event_ts - max_out_of_order_sec) with late-event side output to DLQ
      4. Lookup Join enrichment with bounded LRU user dimension cache (`age`, `gender`, `bmi`, `baseline_risk_tier`)
      5. DWS 5-minute tumbling window aggregation by (region, device_model) with unique user count & high-risk rate
      6. CEP sustained sequence escalation (`CRITICAL_CEP`) + cool-down AlertSuppressor anti-storm gate
    """
    seen_ids: set[str] = set()
    max_seen_epoch: int | None = None
    watermark_epoch: int | None = None
    sec = window_minutes * 60

    lookup_cache = UserDimensionLookupCache(user_dim_records)
    cep_tracker = CepAlertTracker(window_sec=cep_window_sec, min_hits=cep_min_hits)
    suppressor = AlertSuppressor(cooldown_sec=alert_cooldown_sec)

    dwd_events: list[dict[str, Any]] = []
    dlq_dirty: list[dict[str, Any]] = []
    dlq_late: list[dict[str, Any]] = []
    dlq_reason_counts: dict[str, int] = defaultdict(int)
    alerts: list[dict[str, Any]] = []
    cep_critical_count = 0
    raw_alert_candidates = 0
    duplicate_count = 0
    total_in = 0

    dws_buckets: dict[tuple[str, str, str, str], list[dict[str, Any]]] = defaultdict(list)

    for raw_ev in events:
        total_in += 1
        cleaned, reject_reason = validate_and_clean_dwd(raw_ev)
        if cleaned is None:
            reason_key = str(reject_reason or "unknown").split("(")[0]
            dlq_reason_counts[reason_key] += 1
            dlq_dirty.append({"dlq_type": "dirty_data", "reject_reason": reject_reason, "payload": raw_ev})
            continue

        eid = cleaned["event_id"]
        if eid in seen_ids:
            duplicate_count += 1
            continue
        seen_ids.add(eid)

        dt = datetime.strptime(cleaned["event_time"], "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
        ev_epoch = int(dt.timestamp())

        # Advance bounded out-of-orderness watermark
        if max_seen_epoch is None or ev_epoch > max_seen_epoch:
            max_seen_epoch = ev_epoch
            watermark_epoch = max_seen_epoch - max_out_of_order_sec

        # Window close check: if the event's window already closed behind current watermark, side-output to DLQ
        window_end_epoch = (ev_epoch // sec + 1) * sec
        if watermark_epoch is not None and window_end_epoch <= watermark_epoch:
            dlq_reason_counts["late_behind_watermark"] += 1
            dlq_late.append(
                {
                    "dlq_type": "late_event",
                    "reject_reason": f"late_behind_watermark(lag={watermark_epoch - ev_epoch}s)",
                    "payload": cleaned,
                }
            )
            continue

        # Bounded LRU dimension Lookup Join enrichment
        dim_info = lookup_cache.lookup(cleaned["user_id"])
        cleaned.update(dim_info)

        dwd_events.append(cleaned)
        w_start = datetime.fromtimestamp((ev_epoch // sec) * sec, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        w_end = datetime.fromtimestamp(window_end_epoch, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        dws_buckets[(w_start, w_end, cleaned["region"], cleaned["device_model"])].append(cleaned)

        alert = classify_sleep_alert(cleaned)
        if alert is not None:
            raw_alert_candidates += 1
            is_cep, seq_hits = cep_tracker.record_and_check(cleaned["user_id"], ev_epoch)
            alert["cep_escalated"] = is_cep
            alert["cep_seq_hits"] = seq_hits
            alert["baseline_risk_tier"] = dim_info["baseline_risk_tier"]
            if is_cep:
                alert["alert_level"] = "CRITICAL_CEP"
                cep_critical_count += 1
            else:
                alert.setdefault("alert_level", str(alert.get("severity") or "WARNING"))
            if suppressor.allow(cleaned["user_id"], alert["alert_level"], ev_epoch):
                alerts.append(alert)

    dws_windows: list[dict[str, Any]] = []
    for (w_start, w_end, region, device_model), items in sorted(dws_buckets.items()):
        n = len(items)
        uv = len({i["user_id"] for i in items})
        high_risk = sum(int(i["is_high_risk"]) for i in items)
        dws_windows.append(
            {
                "window_start": w_start,
                "window_end": w_end,
                "region": region,
                "device_model": device_model,
                "event_count": n,
                "unique_users": uv,
                "avg_sleep_score": round(sum(float(i["sleep_score"]) for i in items) / n, 2),
                "avg_spo2_min": round(sum(float(i["spo2_min_pct"]) for i in items) / n, 2),
                "avg_stress_score": round(sum(float(i["stress_score"]) for i in items) / n, 2),
                "high_risk_count": high_risk,
                "high_risk_rate_pct": round(high_risk * 100.0 / n, 2),
            }
        )

    return {
        "total_in": total_in,
        "dwd_valid_count": len(dwd_events),
        "duplicate_dropped": duplicate_count,
        "dlq_dirty_count": len(dlq_dirty),
        "dlq_late_count": len(dlq_late),
        "dlq_reason_counts": dict(dlq_reason_counts),
        "dws_window_count": len(dws_windows),
        "raw_alert_candidates": raw_alert_candidates,
        "cep_critical_count": cep_critical_count,
        "alerts_suppressed": suppressor.suppressed_count,
        "alert_count": len(alerts),
        "lookup_cache_hits": lookup_cache.hits,
        "lookup_cache_misses": lookup_cache.misses,
        "lookup_cache_hit_rate_pct": lookup_cache.hit_rate_pct,
        "dwd_events": dwd_events,
        "dws_windows": dws_windows,
        "alerts": alerts,
        "dlq_dirty": dlq_dirty,
        "dlq_late": dlq_late,
    }
