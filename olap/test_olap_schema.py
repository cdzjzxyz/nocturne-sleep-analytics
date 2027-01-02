# -*- coding: utf-8 -*-
"""Offline unit tests validating ClickHouse OLAP DDL, queries, and CSV alignment."""

import csv
from pathlib import Path
import sys

OLAP_DIR = Path(__file__).resolve().parent
if str(OLAP_DIR) not in sys.path:
    sys.path.insert(0, str(OLAP_DIR))

from load_csv_to_ch import CH_COLUMNS, prepare_tsv_payload

ROOT = OLAP_DIR.parent


def test_ch_columns_match_real_csv_header():
    csv_path = ROOT / "data" / "smartwatch_sleep_dataset.csv"
    with csv_path.open("r", encoding="utf-8", newline="") as f:
        header = set(csv.DictReader(f).fieldnames or [])
    missing = set(CH_COLUMNS) - header
    assert not missing, f"Missing columns in CSV: {sorted(missing)}"


def test_clickhouse_ddl_best_practices():
    ddl = (OLAP_DIR / "sql" / "clickhouse_ddl.sql").read_text(encoding="utf-8")
    for token in [
        "ReplacingMergeTree",
        "AggregatingMergeTree",
        "MATERIALIZED VIEW",
        "LowCardinality(String)",
        "PARTITION BY toYYYYMM(date_recorded)",
        "ORDER BY (timezone, device_model, date_recorded, user_id)",
    ]:
        assert token in ddl, f"Expected token missing from DDL: {token}"


def test_olap_queries_reference_defined_tables():
    queries = (OLAP_DIR / "sql" / "olap_queries.sql").read_text(encoding="utf-8")
    assert "sleep_olap.dwd_sleep_detail_ch" in queries
    assert "sleep_olap.dws_sleep_region_daily_ch" in queries
    assert "quantile(" in queries
    assert "uniqExactMerge(" in queries
    assert "spo2_min_pct < 93" in queries


def test_compose_avoids_hdfs_9000_collision():
    compose = (ROOT / "docker" / "docker-compose.clickhouse.yml").read_text(
        encoding="utf-8"
    )
    assert '"18123:8123"' in compose
    assert '"19000:9000"' in compose


def test_tsv_loader_dry_run_on_real_csv():
    payload, rows = prepare_tsv_payload(ROOT / "data" / "smartwatch_sleep_dataset.csv", limit=2000)
    assert rows == 2000
    assert len(payload) > 0
