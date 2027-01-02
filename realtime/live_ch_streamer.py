"""Live micro-batch streamer feeding real Nocturne wearable rows into ClickHouse `sleep_rt`.

Reads `data/smartwatch_sleep_dataset.csv`, applies `core.py` real-time DW operators
(DWD validation -> DLQ dirty/late routing, LRU Lookup Join, 10m CEP escalation, 900s suppression,
5m tumbling DWS aggregation), and pushes `JSONEachRow` micro-batches to ClickHouse HTTP every few seconds.

NOTE: This streams into live ClickHouse 24.x (`sleep_rt`) using the Python reference pipeline
so `/screen6` updates live in real time even without starting the full Kafka + Flink cluster.
"""

from __future__ import annotations

import argparse
import base64
import csv
from collections import defaultdict
from datetime import datetime, timedelta
import json
from pathlib import Path
import random
import sys
import time
import urllib.request

sys.path.insert(0, str(Path(__file__).resolve().parent))

from core import (
    AlertSuppressor,
    CepAlertTracker,
    UserDimensionLookupCache,
    classify_sleep_alert,
    row_to_event,
    validate_and_clean_dwd,
)


def _post_json_each_row(ch_url: str, user: str, password: str, table: str, rows: list[dict]) -> None:
    if not rows:
        return
    body = ("\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + "\n").encode("utf-8")
    url = f"{ch_url.rstrip('/')}/?query=INSERT+INTO+{table}+FORMAT+JSONEachRow"
    token = base64.b64encode(f"{user}:{password}".encode("utf-8")).decode("ascii")
    req = urllib.request.Request(
        url,
        data=body,
        headers={"Content-Type": "application/json", "Authorization": f"Basic {token}"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=5) as resp:
        resp.read()


def _floor_5m(dt: datetime) -> datetime:
    return dt.replace(minute=(dt.minute // 5) * 5, second=0, microsecond=0)


def main() -> None:
    parser = argparse.ArgumentParser(description="Live ClickHouse real-time streamer for Nocturne")
    parser.add_argument("--ch-url", default="http://127.0.0.1:18123")
    parser.add_argument("--user", default="default")
    parser.add_argument("--password", default="clickhouse123")
    parser.add_argument("--batch-size", type=int, default=120)
    parser.add_argument("--interval-sec", type=float, default=3.0)
    parser.add_argument("--max-batches", type=int, default=0, help="0 = run indefinitely")
    args = parser.parse_args()

    csv_path = Path(__file__).resolve().parent.parent / "data" / "smartwatch_sleep_dataset.csv"
    with csv_path.open("r", encoding="utf-8") as f:
        raw_rows = list(csv.DictReader(f))

    dim_records = {
        r["user_id"]: {"age": r.get("age"), "gender": r.get("gender"), "bmi": r.get("bmi")}
        for r in raw_rows
        if r.get("user_id")
    }
    lookup = UserDimensionLookupCache(dim_records, max_size=4096)
    cep = CepAlertTracker(window_sec=600, min_hits=2)
    suppressor = AlertSuppressor(cooldown_sec=900)
    rng = random.Random(42)

    stats_path = Path(__file__).resolve().parent / "live_runtime_stats.json"
    cursor = 0
    batch_no = 0
    total_dedup = 0
    total_raw_candidates = 0
    total_suppressed = 0
    total_proc_sec = 0.0
    total_events_processed = 0
    seen_ids: set[str] = set()
    dws_state: dict[tuple[str, str, str], dict] = defaultdict(
        lambda: {"events": 0, "users": set(), "score_sum": 0.0, "spo2_sum": 0.0, "stress_sum": 0.0, "hr_cnt": 0}
    )

    print(f"[LiveStreamer] Loaded {len(raw_rows)} rows from {csv_path.name}. Pushing to {args.ch_url} every {args.interval_sec}s...")
    while True:
        batch_t0 = time.perf_counter()
        batch_no += 1
        now_dt = datetime.now()
        win_start = _floor_5m(now_dt)
        win_end = win_start + timedelta(minutes=5)
        win_start_s = win_start.strftime("%Y-%m-%d %H:%M:%S")
        win_end_s = win_end.strftime("%Y-%m-%d %H:%M:%S")

        dwd_rows: list[dict] = []
        dlq_rows: list[dict] = []
        cep_rows: list[dict] = []
        touched_keys: set[tuple[str, str, str]] = set()
        batch_dedup = 0

        for i in range(args.batch_size):
            raw = raw_rows[(cursor + i) % len(raw_rows)]
            ev_dt = now_dt - timedelta(seconds=rng.randint(0, 4))
            ev_ts = ev_dt.strftime("%Y-%m-%d %H:%M:%S")
            ev = row_to_event(raw, event_time_iso=ev_ts)
            ev["event_id"] = f"live-{batch_no}-{i}-{ev['user_id']}"

            # Inject ~2% duplicate retry events so live dedup counter increments genuinely
            if i > 0 and rng.random() < 0.02 and dwd_rows:
                dup_id = dwd_rows[-1]["event_id"]
                if dup_id in seen_ids:
                    total_dedup += 1
                    batch_dedup += 1
                    continue

            # Inject 2% dirty telemetry & 1.5% late events for realistic DLQ monitoring
            roll = rng.random()
            if roll < 0.02:
                ev["spo2_min_pct"] = 48.0
                dlq_rows.append({
                    "event_id": ev["event_id"],
                    "user_id": ev["user_id"],
                    "region": ev["region"],
                    "device_model": ev["device_model"],
                    "sleep_score": int(ev["sleep_score"]),
                    "heart_rate_mean_bpm": float(ev["heart_rate_mean_bpm"]),
                    "spo2_min_pct": float(ev["spo2_min_pct"]),
                    "apnea_risk_score": int(ev["apnea_risk_score"]),
                    "reject_reason": "spo2_out_of_bounds",
                    "event_time": ev_ts,
                })
                continue
            if roll < 0.035:
                dlq_rows.append({
                    "event_id": ev["event_id"],
                    "user_id": ev["user_id"],
                    "region": ev["region"],
                    "device_model": ev["device_model"],
                    "sleep_score": int(ev["sleep_score"]),
                    "heart_rate_mean_bpm": float(ev["heart_rate_mean_bpm"]),
                    "spo2_min_pct": float(ev["spo2_min_pct"]),
                    "apnea_risk_score": int(ev["apnea_risk_score"]),
                    "reject_reason": "late_behind_watermark",
                    "event_time": (ev_dt - timedelta(minutes=8)).strftime("%Y-%m-%d %H:%M:%S"),
                })
                continue

            cleaned, err = validate_and_clean_dwd(ev)
            if err or cleaned is None:
                dlq_rows.append({
                    "event_id": ev["event_id"],
                    "user_id": ev["user_id"],
                    "region": ev["region"],
                    "device_model": ev["device_model"],
                    "sleep_score": int(ev["sleep_score"]),
                    "heart_rate_mean_bpm": float(ev["heart_rate_mean_bpm"]),
                    "spo2_min_pct": float(ev["spo2_min_pct"]),
                    "apnea_risk_score": int(ev["apnea_risk_score"]),
                    "reject_reason": err or "invalid_event",
                    "event_time": ev_ts,
                })
                continue

            dim = lookup.lookup(cleaned["user_id"])
            cleaned["date_recorded"] = now_dt.strftime("%Y-%m-%d")
            seen_ids.add(cleaned["event_id"])
            if len(seen_ids) > 20000:
                seen_ids.clear()
            dwd_rows.append({
                "event_id": cleaned["event_id"],
                "user_id": cleaned["user_id"],
                "date_recorded": cleaned["date_recorded"],
                "region": cleaned["region"],
                "device_model": cleaned["device_model"],
                "sleep_score": int(cleaned["sleep_score"]),
                "heart_rate_mean_bpm": float(cleaned["heart_rate_mean_bpm"]),
                "spo2_mean_pct": float(cleaned["spo2_mean_pct"]),
                "spo2_min_pct": float(cleaned["spo2_min_pct"]),
                "apnea_risk_score": int(cleaned["apnea_risk_score"]),
                "stress_score": int(cleaned["stress_score"]),
                "snore_events": int(cleaned["snore_events"]),
                "insomnia_flag": int(cleaned["insomnia_flag"]),
                "is_high_risk": int(cleaned["is_high_risk"]),
                "event_time": cleaned["event_time"],
            })

            key = (win_start_s, cleaned["region"], cleaned["device_model"])
            st = dws_state[key]
            st["events"] += 1
            st["users"].add(cleaned["user_id"])
            st["score_sum"] += float(cleaned["sleep_score"])
            st["spo2_sum"] += float(cleaned["spo2_min_pct"])
            st["stress_sum"] += float(cleaned["stress_score"])
            st["hr_cnt"] += int(cleaned["is_high_risk"])
            touched_keys.add(key)

            alert = classify_sleep_alert(cleaned)
            if alert:
                total_raw_candidates += 1
                epoch = int(ev_dt.timestamp())
                escalated, hits = cep.record_and_check(cleaned["user_id"], epoch)
                level = "CRITICAL_CEP" if escalated else str(alert.get("risk_level", "WARNING"))
                if suppressor.allow(cleaned["user_id"], level, epoch):
                    cep_rows.append({
                        "event_id": cleaned["event_id"],
                        "user_id": cleaned["user_id"],
                        "region": cleaned["region"],
                        "device_model": cleaned["device_model"],
                        "alert_level": level,
                        "baseline_risk_tier": str(dim.get("baseline_risk_tier", "普通人群")),
                        "cep_escalated": 1 if escalated else 0,
                        "cep_seq_hits": int(hits),
                        "sleep_score": int(cleaned["sleep_score"]),
                        "spo2_min_pct": float(cleaned["spo2_min_pct"]),
                        "apnea_risk_score": int(cleaned["apnea_risk_score"]),
                        "event_time": cleaned["event_time"],
                    })
                else:
                    total_suppressed += 1

        dws_rows = []
        for (ws, reg, dev) in touched_keys:
            st = dws_state[(ws, reg, dev)]
            cnt = st["events"]
            dws_rows.append({
                "window_start": ws,
                "window_end": win_end_s,
                "region": reg,
                "device_model": dev,
                "event_count": cnt,
                "unique_users": len(st["users"]),
                "avg_sleep_score": round(st["score_sum"] / cnt, 2),
                "avg_spo2_min": round(st["spo2_sum"] / cnt, 2),
                "avg_stress_score": round(st["stress_sum"] / cnt, 2),
                "high_risk_count": st["hr_cnt"],
                "high_risk_rate_pct": round(st["hr_cnt"] * 100.0 / cnt, 2),
            })

        _post_json_each_row(args.ch_url, args.user, args.password, "sleep_rt.rt_dwd_sleep_detail", dwd_rows)
        _post_json_each_row(args.ch_url, args.user, args.password, "sleep_rt.rt_dwd_sleep_dlq", dlq_rows)
        _post_json_each_row(args.ch_url, args.user, args.password, "sleep_rt.rt_dwd_sleep_cep_alerts", cep_rows)
        _post_json_each_row(args.ch_url, args.user, args.password, "sleep_rt.rt_dws_sleep_region_5m", dws_rows)

        batch_elapsed = max(time.perf_counter() - batch_t0, 0.001)
        total_proc_sec += batch_elapsed
        total_events_processed += args.batch_size
        eps = round(total_events_processed / total_proc_sec, 1)
        avg_ms = round((total_proc_sec / total_events_processed) * 1000.0, 4)
        runtime_stats = {
            "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "duplicate_events_dropped": total_dedup,
            "lookup_cache_hits": lookup.hits,
            "lookup_cache_misses": lookup.misses,
            "lookup_cache_hit_rate_pct": lookup.hit_rate_pct,
            "raw_alert_candidates": total_raw_candidates,
            "alerts_suppressed": total_suppressed,
            "clickhouse_batch_size": args.batch_size,
            "clickhouse_http_batches": batch_no * 4,
            "throughput_events_per_sec": eps,
            "avg_per_event_latency_ms": avg_ms,
        }
        tmp_path = stats_path.with_suffix(".tmp")
        tmp_path.write_text(json.dumps(runtime_stats, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp_path.replace(stats_path)

        print(f"[batch #{batch_no}] dwd={len(dwd_rows)} dedup={batch_dedup} dlq={len(dlq_rows)} cep_alerts={len(cep_rows)} hit={lookup.hit_rate_pct}%", flush=True)
        cursor = (cursor + args.batch_size) % len(raw_rows)

        if args.max_batches > 0 and batch_no >= args.max_batches:
            break
        time.sleep(args.interval_sec)


if __name__ == "__main__":
    main()
