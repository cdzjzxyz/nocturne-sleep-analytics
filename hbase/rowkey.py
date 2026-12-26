# -*- coding: utf-8 -*-
"""
HBase RowKey codec and mutation builder for Nocturne user sleep profiles.

RowKey layout:
    <salt:02d>_<user_id>_<rev_yyyymmdd:08d>
where:
    - salt = crc32(user_id) % num_buckets (default 8 -> 00..07, matching pre-split regions)
    - rev_yyyymmdd = 99999999 - int(YYYYMMDD) (so prefix scans return newest records first)
"""

from __future__ import annotations

import zlib
from typing import Dict, Tuple

DEFAULT_BUCKETS = 8
MAX_DATE_INT = 99999999


def compute_salt(user_id: str, num_buckets: int = DEFAULT_BUCKETS) -> int:
    if not user_id:
        raise ValueError("user_id must be non-empty")
    return zlib.crc32(user_id.encode("utf-8")) % num_buckets


def reverse_date(date_recorded: str) -> int:
    digits = date_recorded.strip().replace("-", "")
    if len(digits) != 8 or not digits.isdigit():
        raise ValueError(f"Invalid date_recorded: {date_recorded!r}")
    return MAX_DATE_INT - int(digits)


def build_user_scan_prefix(user_id: str, num_buckets: int = DEFAULT_BUCKETS) -> str:
    salt = compute_salt(user_id, num_buckets=num_buckets)
    return f"{salt:02d}_{user_id}_"


def build_rowkey(
    user_id: str, date_recorded: str, num_buckets: int = DEFAULT_BUCKETS
) -> str:
    prefix = build_user_scan_prefix(user_id, num_buckets=num_buckets)
    rev_dt = reverse_date(date_recorded)
    return f"{prefix}{rev_dt:08d}"


def parse_rowkey(rowkey: str) -> Dict[str, object]:
    salt_str, rest = rowkey.split("_", 1)
    user_id, rev_str = rest.rsplit("_", 1)
    raw_date = str(MAX_DATE_INT - int(rev_str))
    return {
        "salt": int(salt_str),
        "user_id": user_id,
        "date_recorded": f"{raw_date[0:4]}-{raw_date[4:6]}-{raw_date[6:8]}",
    }


def row_to_hbase_mutation(
    row: Dict[str, str], num_buckets: int = DEFAULT_BUCKETS
) -> Tuple[str, Dict[str, str]]:
    """Map a smartwatch_sleep_dataset.csv row into (rowkey, column_family:qualifier dict)."""
    rowkey = build_rowkey(
        row["user_id"], row["date_recorded"], num_buckets=num_buckets
    )
    cells = {
        "cf_metric:duration_minutes": row.get("duration_minutes", ""),
        "cf_metric:sleep_efficiency_pct": row.get("sleep_efficiency_pct", ""),
        "cf_metric:sleep_score": row.get("sleep_score", ""),
        "cf_metric:daily_label": row.get("daily_label", ""),
        "cf_physio:heart_rate_mean_bpm": row.get("heart_rate_mean_bpm", ""),
        "cf_physio:hrv_rmssd_ms": row.get("hrv_rmssd_ms", ""),
        "cf_physio:spo2_min_pct": row.get("spo2_min_pct", ""),
        "cf_physio:apnea_risk_score": row.get("apnea_risk_score", ""),
        "cf_env:ambient_noise_db": row.get("ambient_noise_db", ""),
        "cf_env:room_temperature_c": row.get("room_temperature_c", ""),
        "cf_env:room_humidity_pct": row.get("room_humidity_pct", ""),
        "cf_env:stress_score": row.get("stress_score", ""),
    }
    return rowkey, cells
