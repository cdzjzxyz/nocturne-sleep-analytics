# -*- coding: utf-8 -*-
"""Offline unit tests for HBase RowKey design, pre-split balance, and column-family mapping."""

import csv
import sys
from collections import Counter
from pathlib import Path

HBASE_DIR = Path(__file__).resolve().parent
if str(HBASE_DIR) not in sys.path:
    sys.path.insert(0, str(HBASE_DIR))

from rowkey import (
    DEFAULT_BUCKETS,
    build_rowkey,
    build_user_scan_prefix,
    parse_rowkey,
    row_to_hbase_mutation,
)

ROOT = HBASE_DIR.parent


def test_rowkey_roundtrip_and_reverse_date_order():
    rk_old = build_rowkey("user_00332", "2024-04-03")
    rk_new = build_rowkey("user_00332", "2025-10-21")
    # Lexicographical order puts newer record first
    assert rk_new < rk_old
    prefix = build_user_scan_prefix("user_00332")
    assert rk_new.startswith(prefix)
    assert rk_old.startswith(prefix)
    assert parse_rowkey(rk_new)["user_id"] == "user_00332"
    assert parse_rowkey(rk_new)["date_recorded"] == "2025-10-21"


def test_salting_balances_real_users_across_8_regions():
    csv_path = ROOT / "data" / "smartwatch_sleep_dataset.csv"
    users = set()
    with csv_path.open("r", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            users.add(row["user_id"])

    buckets = Counter(int(build_rowkey(u, "2025-01-01")[:2]) for u in users)
    assert len(buckets) == DEFAULT_BUCKETS
    ratio = max(buckets.values()) / min(buckets.values())
    assert ratio < 1.5, f"Unbalanced salt distribution: {buckets}"


def test_schema_hbase_has_presplits_and_3_column_families():
    ddl = (HBASE_DIR / "schema.hbase").read_text(encoding="utf-8")
    assert "sleep_ns:user_sleep_profile" in ddl
    for token in ["cf_metric", "cf_physio", "cf_env", "SNAPPY", "SPLITS =>"]:
        assert token in ddl


def test_csv_row_maps_to_all_three_column_families():
    csv_path = ROOT / "data" / "smartwatch_sleep_dataset.csv"
    with csv_path.open("r", encoding="utf-8", newline="") as f:
        first_row = next(csv.DictReader(f))
    rk, cells = row_to_hbase_mutation(first_row)
    assert rk.startswith(build_user_scan_prefix(first_row["user_id"]))
    families = {k.split(":", 1)[0] for k in cells}
    assert families == {"cf_metric", "cf_physio", "cf_env"}
