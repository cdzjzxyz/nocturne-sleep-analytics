"""Kafka alert sink consumer: reads sleep_alerts topic and prints or persists idempotently to MySQL.

Usage:
    python realtime/alert_sink.py --bootstrap-servers localhost:9092 --mysql-url ""
"""

from __future__ import annotations

import argparse
import hashlib
import json


def make_alert_id(alert: dict) -> str:
    raw = f"{alert['user_id']}|{alert['event_time']}|{alert['alert_reason']}"
    return hashlib.md5(raw.encode("utf-8")).hexdigest()[:16]


def consume_alerts(bootstrap_servers: str, topic: str, group_id: str, mysql_host: str, mysql_port: int, mysql_user: str, mysql_password: str, mysql_db: str) -> None:
    from kafka import KafkaConsumer  # pip install kafka-python

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers.split(","),
        group_id=group_id,
        auto_offset_reset="latest",
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )

    conn = None
    if mysql_host:
        import pymysql  # pip install pymysql

        conn = pymysql.connect(
            host=mysql_host,
            port=mysql_port,
            user=mysql_user,
            password=mysql_password,
            database=mysql_db,
            charset="utf8mb4",
            autocommit=True,
        )

    upsert_sql = """
        INSERT INTO rt_sleep_alert (
            alert_id, user_id, region, device_model, sleep_score,
            spo2_min_pct, apnea_risk_score, heart_rate_mean,
            risk_level, alert_reason, event_time
        ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        ON DUPLICATE KEY UPDATE
            risk_level = VALUES(risk_level),
            alert_reason = VALUES(alert_reason)
    """

    print(f"[LISTENING] topic={topic} bootstrap={bootstrap_servers} mysql={'enabled' if conn else 'stdout-only'}")
    try:
        for msg in consumer:
            alert = msg.value
            aid = alert.get("alert_id") or make_alert_id(alert)
            print(f"[{alert['risk_level']}] user={alert['user_id']} region={alert['region']} reason={alert['alert_reason']} ts={alert['event_time']}")
            if conn is not None:
                with conn.cursor() as cur:
                    cur.execute(
                        upsert_sql,
                        (
                            aid,
                            alert["user_id"],
                            alert["region"],
                            alert.get("device_model"),
                            int(alert["sleep_score"]),
                            float(alert["spo2_min_pct"]),
                            int(alert["apnea_risk_score"]),
                            float(alert.get("heart_rate_mean") or 0.0),
                            alert["risk_level"],
                            alert["alert_reason"],
                            alert["event_time"],
                        ),
                    )
    except KeyboardInterrupt:
        print("\n[STOPPED]")
    finally:
        consumer.close()
        if conn is not None:
            conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Nocturne Kafka alert sink consumer")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="sleep_alerts")
    parser.add_argument("--group-id", default="nocturne-alert-sink")
    parser.add_argument("--mysql-host", default="")
    parser.add_argument("--mysql-port", type=int, default=3306)
    parser.add_argument("--mysql-user", default="root")
    parser.add_argument("--mysql-password", default="")
    parser.add_argument("--mysql-db", default="sleep_dashboard")
    args = parser.parse_args()
    consume_alerts(
        args.bootstrap_servers,
        args.topic,
        args.group_id,
        args.mysql_host,
        args.mysql_port,
        args.mysql_user,
        args.mysql_password,
        args.mysql_db,
    )


if __name__ == "__main__":
    main()
