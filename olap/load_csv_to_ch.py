# -*- coding: utf-8 -*-
"""
Load smartwatch_sleep_dataset.csv into ClickHouse dwd_sleep_detail_ch over HTTP.
Supports --dry-run for offline schema & data validation without a running container.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import urllib.request
from pathlib import Path

CH_COLUMNS = [
    "user_id",
    "date_recorded",
    "duration_minutes",
    "sleep_latency_minutes",
    "wake_after_sleep_onset_minutes",
    "sleep_efficiency_pct",
    "sleep_score",
    "daily_label",
    "sleep_stage_deep_pct",
    "sleep_stage_light_pct",
    "sleep_stage_rem_pct",
    "sleep_stage_awake_pct",
    "heart_rate_mean_bpm",
    "hrv_rmssd_ms",
    "spo2_mean_pct",
    "spo2_min_pct",
    "snore_events",
    "ambient_noise_db",
    "room_temperature_c",
    "room_humidity_pct",
    "caffeine_mg",
    "stress_score",
    "activity_before_bed_min",
    "screen_time_before_bed_min",
    "insomnia_flag",
    "apnea_risk_score",
    "timezone",
    "age",
    "gender",
    "device_model",
]


def prepare_tsv_payload(csv_path: Path, limit: int = 0) -> tuple[bytes, int]:
    buf = io.StringIO()
    count = 0
    with csv_path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        missing = [c for c in CH_COLUMNS if c not in (reader.fieldnames or [])]
        if missing:
            raise ValueError(f"CSV missing columns for ClickHouse load: {missing}")

        for row in reader:
            buf.write("\t".join((row[c] or "").strip() for c in CH_COLUMNS) + "\n")
            count += 1
            if limit and count >= limit:
                break
    return buf.getvalue().encode("utf-8"), count


def main() -> None:
    parser = argparse.ArgumentParser(description="Load Nocturne CSV into ClickHouse")
    parser.add_argument(
        "--csv",
        type=Path,
        default=Path(__file__).resolve().parent.parent / "data" / "smartwatch_sleep_dataset.csv",
    )
    parser.add_argument(
        "--url",
        default=os.environ.get("CLICKHOUSE_HTTP_URL", "http://localhost:18123"),
    )
    parser.add_argument("--user", default=os.environ.get("CLICKHOUSE_USER", "default"))
    parser.add_argument(
        "--password", default=os.environ.get("CLICKHOUSE_PASSWORD", "clickhouse123")
    )
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    payload, rows = prepare_tsv_payload(args.csv, limit=args.limit)
    if args.dry_run:
        print(
            json.dumps(
                {
                    "mode": "dry-run",
                    "rows": rows,
                    "columns": len(CH_COLUMNS),
                    "payload_bytes": len(payload),
                },
                ensure_ascii=False,
            )
        )
        return

    col_list = ",".join(CH_COLUMNS)
    query = f"INSERT INTO sleep_olap.dwd_sleep_detail_ch ({col_list}) FORMAT TabSeparated"
    req_url = (
        f"{args.url.rstrip('/')}/?query={urllib.parse.quote(query)}"
        f"&user={urllib.parse.quote(args.user)}&password={urllib.parse.quote(args.password)}"
    )
    req = urllib.request.Request(req_url, data=payload, method="POST")
    with urllib.request.urlopen(req, timeout=30) as resp:
        print(f"Loaded {rows} rows -> HTTP {resp.status}")


if __name__ == "__main__":
    import urllib.parse

    main()
