"""Kafka telemetry producer simulating wearable devices streaming into Nocturne.

Usage:
    # Dry-run without Kafka (verify serialization & alert rate):
    python realtime/producer.py --dry-run --limit 20

    # Stream to local Kafka (KRaft compose):
    python realtime/producer.py --bootstrap-servers localhost:9092 --rate 50 --limit 500
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
import time
from pathlib import Path

from core import classify_sleep_alert, row_to_event

DEFAULT_CSV = Path(__file__).resolve().parent.parent / "data" / "smartwatch_sleep_dataset.csv"


def stream_events(
    csv_path: Path,
    bootstrap_servers: str,
    topic: str,
    rate: float,
    limit: int,
    dry_run: bool,
) -> None:
    if not csv_path.exists():
        print(f"[ERROR] CSV not found: {csv_path}", file=sys.stderr)
        sys.exit(1)

    producer = None
    if not dry_run:
        from kafka import KafkaProducer  # pip install kafka-python

        producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers.split(","),
            key_serializer=lambda k: k.encode("utf-8"),
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
            acks="all",
            retries=3,
        )

    sent = 0
    alert_hits = 0
    delay = 1.0 / rate if rate > 0 else 0.0

    try:
        with csv_path.open("r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                event = row_to_event(row)
                if classify_sleep_alert(event) is not None:
                    alert_hits += 1

                if dry_run:
                    if sent < 5:
                        print(json.dumps(event, ensure_ascii=False))
                else:
                    producer.send(topic, key=event["user_id"], value=event)

                sent += 1
                if limit > 0 and sent >= limit:
                    break
                if delay > 0:
                    time.sleep(delay)

        if producer is not None:
            producer.flush()
    finally:
        if producer is not None:
            producer.close()

    print(
        f"[DONE] mode={'dry-run' if dry_run else 'kafka'} topic={topic} "
        f"sent={sent} predicted_high_risk={alert_hits} ({alert_hits / max(sent, 1) * 100:.2f}%)"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Nocturne wearable telemetry Kafka producer")
    parser.add_argument("--csv", type=Path, default=DEFAULT_CSV)
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="sleep_events")
    parser.add_argument("--rate", type=float, default=50.0, help="Events per second (0 = max speed)")
    parser.add_argument("--limit", type=int, default=200, help="Max events to emit (0 = full CSV)")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    stream_events(args.csv, args.bootstrap_servers, args.topic, args.rate, args.limit, args.dry_run)


if __name__ == "__main__":
    main()
