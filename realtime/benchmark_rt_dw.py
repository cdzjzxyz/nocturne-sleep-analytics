"""Reproducible throughput, deduplication, DQ DLQ, and out-of-order late-event benchmark
for the Nocturne Real-Time Data Warehouse (ODS -> DWD -> DWS -> ADS + DLQ + ClickHouse Micro-Batching).

Usage:
    python realtime/benchmark_rt_dw.py --scale 5 --save-report
"""

from __future__ import annotations

import argparse
import csv
import json
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from clickhouse_sink import MicroBatchClickHouseBuffer
from core import process_realtime_dw_stream, row_to_event

DEFAULT_CSV = Path(__file__).resolve().parent.parent / "data" / "smartwatch_sleep_dataset.csv"
DEFAULT_REPORT = Path(__file__).resolve().parent / "benchmark_report.json"


def build_benchmark_stream(
    csv_path: Path,
    scale: int = 5,
    dup_rate: float = 0.03,
    dirty_rate: float = 0.02,
    late_rate: float = 0.02,
    seed: int = 42,
) -> list[dict[str, Any]]:
    """
    Replay real wearable CSV records scaled by `scale` across a simulated 30-minute window,
    injecting controlled duplicate, dirty-boundary, and late-behind-watermark events.
    """
    rng = random.Random(seed)
    with csv_path.open("r", encoding="utf-8", newline="") as f:
        base_rows = list(csv.DictReader(f))

    base_start = datetime(2026, 6, 1, 22, 0, 0, tzinfo=timezone.utc)
    stream: list[dict[str, Any]] = []
    total_base = len(base_rows) * max(1, scale)
    span_seconds = 1800  # 30-minute simulated night monitoring stream (6 tumbling 5m windows)

    seq = 0
    for s_idx in range(max(1, scale)):
        for r in base_rows:
            offset_sec = int((seq / max(1, total_base)) * span_seconds)
            # Mild natural network jitter (0-3s within 5s watermark allowance)
            ev_dt = base_start + timedelta(seconds=max(0, offset_sec - rng.randint(0, 3)))
            ev = row_to_event(r, event_time_iso=ev_dt.strftime("%Y-%m-%d %H:%M:%S"))
            if s_idx > 0:
                ev["user_id"] = f"{ev['user_id']}_s{s_idx}"
                ev["event_id"] = f"{ev['event_id']}_{s_idx}"

            roll = rng.random()
            if roll < dirty_rate:
                # Inject physical-boundary anomaly (e.g. sensor glitch SpO2=45% or score=150)
                ev["spo2_min_pct"] = 45.0
                stream.append(ev)
            elif roll < dirty_rate + late_rate and offset_sec >= 420:
                # Inject severe weak-network late packet (>6 min behind current watermark -> closed window)
                late_dt = base_start + timedelta(seconds=offset_sec - 400)
                ev["event_time"] = late_dt.strftime("%Y-%m-%d %H:%M:%S")
                ev["event_id"] = f"late_{seq}"
                stream.append(ev)
            else:
                stream.append(ev)
                if rng.random() < dup_rate:
                    # Simulate at-least-once producer retry producing exact duplicate event_id
                    stream.append(dict(ev))
            seq += 1

    return stream


def run_benchmark(csv_path: Path = DEFAULT_CSV, scale: int = 5, batch_size: int = 500) -> dict[str, Any]:
    t_gen0 = time.perf_counter()
    with csv_path.open("r", encoding="utf-8", newline="") as f:
        dim_records = {
            r["user_id"].strip(): {"age": r.get("age"), "gender": r.get("gender"), "bmi": r.get("bmi")}
            for r in csv.DictReader(f)
        }
    stream = build_benchmark_stream(csv_path, scale=scale)
    gen_sec = round(time.perf_counter() - t_gen0, 3)

    t0 = time.perf_counter()
    res = process_realtime_dw_stream(
        stream,
        window_minutes=5,
        max_out_of_order_sec=5,
        user_dim_records=dim_records,
        cep_window_sec=600,
        cep_min_hits=2,
        alert_cooldown_sec=900,
    )
    elapsed_sec = max(time.perf_counter() - t0, 1e-6)

    # Simulate ClickHouse micro-batching to measure batch consolidation factor
    ch_buf = MicroBatchClickHouseBuffer(batch_size=batch_size, flush_interval_sec=2.0)
    ch_batches = 0
    ch_bytes = 0
    for ev in res["dwd_events"]:
        flushed = ch_buf.add("sleep_rt.rt_dwd_sleep_detail", ev, now=0.0)
        if flushed is not None:
            ch_batches += 1
            ch_bytes += len(flushed[1])
    for ev in res["dws_windows"]:
        flushed = ch_buf.add("sleep_rt.rt_dws_sleep_region_5m", ev, now=0.0)
        if flushed is not None:
            ch_batches += 1
            ch_bytes += len(flushed[1])
    for flushed in ch_buf.flush_all():
        ch_batches += 1
        ch_bytes += len(flushed[1])

    throughput = round(res["total_in"] / elapsed_sec, 1)
    avg_latency_ms = round((elapsed_sec * 1000.0) / max(1, res["total_in"]), 4)
    return {
        "engine": "python_reference_pipeline",
        "engine_note": "单机 Python 参考流算子压测（镜像 Flink 1.19 Watermark/CEP/Lookup Join 语义）；集群吞吐需在 Kafka+Flink+ClickHouse 容器环境实测",
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        "scale_factor": scale,
        "stream_build_seconds": gen_sec,
        "total_events_in": res["total_in"],
        "dwd_valid_events": res["dwd_valid_count"],
        "duplicate_events_dropped": res["duplicate_dropped"],
        "dlq_dirty_intercepted": res["dlq_dirty_count"],
        "dlq_late_intercepted": res["dlq_late_count"],
        "dlq_reason_counts": res["dlq_reason_counts"],
        "dws_5min_windows_emitted": res["dws_window_count"],
        "raw_alert_candidates": res["raw_alert_candidates"],
        "cep_critical_alerts": res["cep_critical_count"],
        "alerts_suppressed": res["alerts_suppressed"],
        "ads_high_risk_alerts": res["alert_count"],
        "lookup_cache_hits": res["lookup_cache_hits"],
        "lookup_cache_misses": res["lookup_cache_misses"],
        "lookup_cache_hit_rate_pct": res["lookup_cache_hit_rate_pct"],
        "dws_sample_windows": res["dws_windows"][:30],
        "processing_seconds": round(elapsed_sec, 3),
        "throughput_events_per_sec": throughput,
        "avg_per_event_latency_ms": avg_latency_ms,
        "clickhouse_batch_size": batch_size,
        "clickhouse_http_batches": ch_batches,
        "clickhouse_payload_mb": round(ch_bytes / (1024 * 1024), 2),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Nocturne Real-Time DW benchmark")
    parser.add_argument("--csv", type=Path, default=DEFAULT_CSV)
    parser.add_argument("--scale", type=int, default=5, help="Scale multiplier on 19,962 real CSV rows (5 ≈ 100k events)")
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--save-report", action="store_true")
    args = parser.parse_args()

    report = run_benchmark(csv_path=args.csv, scale=args.scale, batch_size=args.batch_size)
    print(json.dumps(report, ensure_ascii=False, indent=2))
    if args.save_report:
        DEFAULT_REPORT.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"[SAVED] {DEFAULT_REPORT}")


if __name__ == "__main__":
    main()
