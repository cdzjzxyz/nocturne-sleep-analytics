"""Micro-batched ClickHouse HTTP Sink for Nocturne Real-Time Data Warehouse.

Consumes Flink-produced Kafka topics (dwd_sleep_detail / dws_sleep_region_5m / dwd_sleep_dlq)
and flushes JSONEachRow micro-batches (batch_size=500 or flush_interval=2.0s) into ClickHouse
to prevent high-frequency single-row inserts from triggering ClickHouse 'Too many parts' errors.
"""

from __future__ import annotations

import argparse
import json
import os
import time
import urllib.parse
import urllib.request
from typing import Any

TOPIC_TABLE_MAP = {
    "dwd_sleep_detail": "sleep_rt.rt_dwd_sleep_detail",
    "dws_sleep_region_5m": "sleep_rt.rt_dws_sleep_region_5m",
    "dwd_sleep_dlq": "sleep_rt.rt_dwd_sleep_dlq",
}


class MicroBatchClickHouseBuffer:
    """Buffers streaming records by target table and flushes on batch_size or max_wait_sec."""

    def __init__(self, batch_size: int = 500, flush_interval_sec: float = 2.0) -> None:
        self.batch_size = max(1, batch_size)
        self.flush_interval_sec = max(0.1, flush_interval_sec)
        self._buffers: dict[str, list[dict[str, Any]]] = {}
        self._last_flush: dict[str, float] = {}

    def add(self, table: str, record: dict[str, Any], now: float | None = None) -> tuple[str, bytes, int] | None:
        ts = time.monotonic() if now is None else now
        buf = self._buffers.setdefault(table, [])
        if table not in self._last_flush:
            self._last_flush[table] = ts
        buf.append(record)
        if len(buf) >= self.batch_size or (ts - self._last_flush[table]) >= self.flush_interval_sec:
            return self.flush_table(table, now=ts)
        return None

    def flush_table(self, table: str, now: float | None = None) -> tuple[str, bytes, int] | None:
        buf = self._buffers.get(table)
        if not buf:
            return None
        payload = ("\n".join(json.dumps(r, ensure_ascii=False) for r in buf) + "\n").encode("utf-8")
        count = len(buf)
        self._buffers[table] = []
        self._last_flush[table] = time.monotonic() if now is None else now
        return table, payload, count

    def flush_all(self) -> list[tuple[str, bytes, int]]:
        flushed: list[tuple[str, bytes, int]] = []
        for table in list(self._buffers.keys()):
            res = self.flush_table(table)
            if res is not None:
                flushed.append(res)
        return flushed


def post_json_each_row(
    table: str,
    payload: bytes,
    url: str = "http://localhost:18123",
    user: str = "default",
    password: str = "clickhouse123",
) -> int:
    query = f"INSERT INTO {table} FORMAT JSONEachRow"
    req_url = (
        f"{url.rstrip('/')}/?query={urllib.parse.quote(query)}"
        f"&user={urllib.parse.quote(user)}&password={urllib.parse.quote(password)}"
    )
    req = urllib.request.Request(req_url, data=payload, method="POST")
    with urllib.request.urlopen(req, timeout=15) as resp:
        return int(resp.status)


def consume_to_clickhouse(
    bootstrap_servers: str,
    topics: list[str],
    group_id: str,
    ch_url: str,
    ch_user: str,
    ch_password: str,
    batch_size: int,
    flush_interval: float,
    dry_run: bool,
) -> None:
    from kafka import KafkaConsumer  # pip install kafka-python

    consumer = KafkaConsumer(
        *topics,
        bootstrap_servers=bootstrap_servers.split(","),
        group_id=group_id,
        auto_offset_reset="latest",
        consumer_timeout_ms=int(flush_interval * 1000),
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    buffer = MicroBatchClickHouseBuffer(batch_size=batch_size, flush_interval_sec=flush_interval)
    print(f"[RT-DW SINK] topics={topics} -> clickhouse={ch_url} (batch={batch_size}, interval={flush_interval}s, dry_run={dry_run})")

    def _emit(batch: tuple[str, bytes, int]) -> None:
        tbl, body, cnt = batch
        if dry_run:
            print(f"[DRY-RUN FLUSH] table={tbl} rows={cnt} bytes={len(body)}")
        else:
            status = post_json_each_row(tbl, body, url=ch_url, user=ch_user, password=ch_password)
            print(f"[FLUSHED] table={tbl} rows={cnt} bytes={len(body)} http={status}")

    try:
        while True:
            for msg in consumer:
                tbl = TOPIC_TABLE_MAP.get(msg.topic)
                if not tbl:
                    continue
                ready = buffer.add(tbl, msg.value)
                if ready is not None:
                    _emit(ready)
            for ready in buffer.flush_all():
                _emit(ready)
    except KeyboardInterrupt:
        for ready in buffer.flush_all():
            _emit(ready)
        print("\n[STOPPED]")
    finally:
        consumer.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Nocturne micro-batched ClickHouse real-time DW sink")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topics", nargs="+", default=list(TOPIC_TABLE_MAP.keys()))
    parser.add_argument("--group-id", default="nocturne-ch-rt-sink")
    parser.add_argument("--ch-url", default=os.environ.get("CLICKHOUSE_HTTP_URL", "http://localhost:18123"))
    parser.add_argument("--ch-user", default=os.environ.get("CLICKHOUSE_USER", "default"))
    parser.add_argument("--ch-password", default=os.environ.get("CLICKHOUSE_PASSWORD", "clickhouse123"))
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--flush-interval", type=float, default=2.0)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    consume_to_clickhouse(
        args.bootstrap_servers,
        args.topics,
        args.group_id,
        args.ch_url,
        args.ch_user,
        args.ch_password,
        args.batch_size,
        args.flush_interval,
        args.dry_run,
    )


if __name__ == "__main__":
    main()
