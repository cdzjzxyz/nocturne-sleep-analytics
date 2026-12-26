"""Apache Flink 1.19 (PyFlink Table API / SQL) real-time sleep monitoring & alert job.

Topology:
  Kafka(sleep_events) [Event-Time Watermark = 5s out-of-order]
      ├─► Filter high-risk (spo2_min_pct < 93 | apnea_risk_score >= 30 | sleep_score < 50)
      │      └─► Kafka(sleep_alerts)
      └─► TUMBLE(event_time, 5 min) GROUP BY region
             └─► Kafka(sleep_region_metrics)

Submit inside Flink container (with flink-sql-connector-kafka-3.2.0-1.19.jar in lib/):
    python realtime/flink_sleep_job.py --bootstrap-servers kafka:29092
"""

from __future__ import annotations

import argparse


def build_and_execute_job(bootstrap_servers: str) -> None:
    from pyflink.table import EnvironmentSettings, StatementSet, TableEnvironment

    env_settings = EnvironmentSettings.in_streaming_mode()
    t_env = TableEnvironment.create(env_settings)

    # Checkpoint every 30s for at-least-once fault tolerance
    t_env.get_config().set("execution.checkpointing.interval", "30s")
    t_env.get_config().set("parallelism.default", "2")

    # 1. Source table: wearable telemetry events from Kafka
    t_env.execute_sql(
        f"""
        CREATE TABLE sleep_events (
            user_id             STRING,
            date_recorded       STRING,
            region              STRING,
            device_model        STRING,
            sleep_score         INT,
            heart_rate_mean_bpm DOUBLE,
            spo2_mean_pct       DOUBLE,
            spo2_min_pct        DOUBLE,
            apnea_risk_score    INT,
            stress_score        INT,
            snore_events        INT,
            insomnia_flag       INT,
            event_time          TIMESTAMP(0),
            WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'sleep_events',
            'properties.bootstrap.servers' = '{bootstrap_servers}',
            'properties.group.id' = 'nocturne-flink-consumer',
            'scan.startup.mode' = 'latest-offset',
            'format' = 'json',
            'json.timestamp-format.standard' = 'SQL',
            'json.ignore-parse-errors' = 'true'
        )
        """
    )

    # 2. Sink 1: real-time high-risk alerts
    t_env.execute_sql(
        f"""
        CREATE TABLE sleep_alerts (
            user_id           STRING,
            region            STRING,
            device_model      STRING,
            sleep_score       INT,
            spo2_min_pct      DOUBLE,
            apnea_risk_score  INT,
            heart_rate_mean   DOUBLE,
            risk_level        STRING,
            alert_reason      STRING,
            event_time        TIMESTAMP(0)
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'sleep_alerts',
            'properties.bootstrap.servers' = '{bootstrap_servers}',
            'format' = 'json',
            'json.timestamp-format.standard' = 'SQL'
        )
        """
    )

    # 3. Sink 2: 5-minute tumbling window region KPI metrics
    t_env.execute_sql(
        f"""
        CREATE TABLE sleep_region_metrics (
            window_start      TIMESTAMP(0),
            window_end        TIMESTAMP(0),
            region            STRING,
            event_count       BIGINT,
            avg_sleep_score   DOUBLE,
            avg_spo2_min      DOUBLE,
            avg_stress_score  DOUBLE,
            high_risk_count   BIGINT
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'sleep_region_metrics',
            'properties.bootstrap.servers' = '{bootstrap_servers}',
            'format' = 'json',
            'json.timestamp-format.standard' = 'SQL'
        )
        """
    )

    stmt_set: StatementSet = t_env.create_statement_set()

    # Branch 1: High-risk event detection (mirrors Nocturne Screen 5 thresholds)
    stmt_set.add_insert_sql(
        """
        INSERT INTO sleep_alerts
        SELECT
            user_id,
            region,
            device_model,
            sleep_score,
            spo2_min_pct,
            apnea_risk_score,
            heart_rate_mean_bpm AS heart_rate_mean,
            CASE
                WHEN spo2_min_pct < 90.0 OR apnea_risk_score >= 40
                     OR (
                         (CASE WHEN spo2_min_pct < 93.0 THEN 1 ELSE 0 END) +
                         (CASE WHEN apnea_risk_score >= 30 THEN 1 ELSE 0 END) +
                         (CASE WHEN sleep_score < 50 THEN 1 ELSE 0 END)
                     ) >= 2
                THEN 'CRITICAL'
                ELSE 'WARNING'
            END AS risk_level,
            CONCAT_WS('; ',
                IF(spo2_min_pct < 93.0, CONCAT('低血氧(', CAST(spo2_min_pct AS STRING), '%)'), CAST(NULL AS STRING)),
                IF(apnea_risk_score >= 30, CONCAT('高呼吸暂停(', CAST(apnea_risk_score AS STRING), ')'), CAST(NULL AS STRING)),
                IF(sleep_score < 50, CONCAT('低睡眠得分(', CAST(sleep_score AS STRING), ')'), CAST(NULL AS STRING))
            ) AS alert_reason,
            event_time
        FROM sleep_events
        WHERE spo2_min_pct < 93.0
           OR apnea_risk_score >= 30
           OR sleep_score < 50
        """
    )

    # Branch 2: 5-minute tumbling window aggregation by region
    stmt_set.add_insert_sql(
        """
        INSERT INTO sleep_region_metrics
        SELECT
            window_start,
            window_end,
            region,
            COUNT(*) AS event_count,
            ROUND(AVG(CAST(sleep_score AS DOUBLE)), 2) AS avg_sleep_score,
            ROUND(AVG(spo2_min_pct), 2) AS avg_spo2_min,
            ROUND(AVG(CAST(stress_score AS DOUBLE)), 2) AS avg_stress_score,
            SUM(CASE WHEN spo2_min_pct < 93.0 OR apnea_risk_score >= 30 OR sleep_score < 50 THEN 1 ELSE 0 END) AS high_risk_count
        FROM TABLE(
            TUMBLE(TABLE sleep_events, DESCRIPTOR(event_time), INTERVAL '5' MINUTES)
        )
        GROUP BY window_start, window_end, region
        """
    )

    stmt_set.execute()


def main() -> None:
    parser = argparse.ArgumentParser(description="Nocturne PyFlink streaming job")
    parser.add_argument("--bootstrap-servers", default="kafka:29092")
    args = parser.parse_args()
    build_and_execute_job(args.bootstrap_servers)


if __name__ == "__main__":
    main()
