"""Apache Flink 1.19 (PyFlink Table API / SQL) Real-Time Data Warehouse Job for Nocturne.

Layered Streaming Data Warehouse Topology (ODS -> DWD -> DWS -> ADS + DLQ):
  Kafka ODS (sleep_events) [Event-Time Watermark = 5s, source.idle-timeout = 30s, EXACTLY_ONCE 30s Checkpoint]
      ├─► DWD DQ Gate & Cleaning
      │      ├─► Valid rows   -> Kafka DWD (dwd_sleep_detail) -> ClickHouse rt_dwd_sleep_detail + MV -> ADS
      │      └─► Invalid rows -> Kafka DLQ (dwd_sleep_dlq)    -> ClickHouse rt_dwd_sleep_dlq (DQ audit)
      ├─► DWS 5-Min Tumbling Window (region × device_model, UV + KPI + High-Risk Rate)
      │      ├─► Kafka DWS (dws_sleep_region_5m)              -> ClickHouse rt_dws_sleep_region_5m
      │      └─► Kafka Compat (sleep_region_metrics)          -> Region-level 5m summary
      └─► ADS Tiered High-Risk Alert Rules (CRITICAL / WARNING)
             └─► Kafka ADS (sleep_alerts)                     -> MySQL rt_sleep_alert (MD5 idempotent Upsert)

Submit inside Flink container (with flink-sql-connector-kafka-3.2.0-1.19.jar in lib/):
    python realtime/flink_sleep_job.py --bootstrap-servers kafka:29092
"""

from __future__ import annotations

import argparse


def build_realtime_dw_sql(bootstrap_servers: str = "kafka:29092") -> dict[str, list[str]]:
    """Return all Flink 1.19 SQL DDL statements and layered INSERT DML statements for verification & execution."""
    ddls = [
        # 1. ODS Source: raw wearable telemetry stream from Kafka
        f"""
        CREATE TABLE ods_sleep_events (
            event_id            STRING,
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
            'properties.group.id' = 'nocturne-flink-rt-dw',
            'scan.startup.mode' = 'latest-offset',
            'format' = 'json',
            'json.timestamp-format.standard' = 'SQL',
            'json.ignore-parse-errors' = 'true'
        )
        """,
        # 2. DWD Sink: cleaned, boundary-validated, enriched detail stream -> ClickHouse rt_dwd_sleep_detail
        f"""
        CREATE TABLE dwd_sleep_detail (
            event_id            STRING,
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
            is_high_risk        INT,
            event_time          TIMESTAMP(0)
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'dwd_sleep_detail',
            'properties.bootstrap.servers' = '{bootstrap_servers}',
            'format' = 'json',
            'json.timestamp-format.standard' = 'SQL'
        )
        """,
        # 3. DLQ Sink: physical-boundary violations & malformed records -> ClickHouse rt_dwd_sleep_dlq
        f"""
        CREATE TABLE dwd_sleep_dlq (
            event_id            STRING,
            user_id             STRING,
            region              STRING,
            device_model        STRING,
            sleep_score         INT,
            heart_rate_mean_bpm DOUBLE,
            spo2_min_pct        DOUBLE,
            apnea_risk_score    INT,
            reject_reason       STRING,
            event_time          TIMESTAMP(0)
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'dwd_sleep_dlq',
            'properties.bootstrap.servers' = '{bootstrap_servers}',
            'format' = 'json',
            'json.timestamp-format.standard' = 'SQL'
        )
        """,
        # 4. DWS Sink: 5-minute tumbling window by (region, device_model) -> ClickHouse rt_dws_sleep_region_5m
        f"""
        CREATE TABLE dws_sleep_region_5m (
            window_start       TIMESTAMP(0),
            window_end         TIMESTAMP(0),
            region             STRING,
            device_model       STRING,
            event_count        BIGINT,
            unique_users       BIGINT,
            avg_sleep_score    DOUBLE,
            avg_spo2_min       DOUBLE,
            avg_stress_score   DOUBLE,
            high_risk_count    BIGINT,
            high_risk_rate_pct DOUBLE
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'dws_sleep_region_5m',
            'properties.bootstrap.servers' = '{bootstrap_servers}',
            'format' = 'json',
            'json.timestamp-format.standard' = 'SQL'
        )
        """,
        # 5. Compat DWS Sink: region-level 5-minute metrics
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
        """,
        # 6. ADS Sink: tiered high-risk alerts -> MySQL rt_sleep_alert via idempotent sink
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
        """,
        # Reusable cleaned DWD temporary view (preserves event_time watermark for downstream TUMBLE)
        """
        CREATE TEMPORARY VIEW v_dwd_valid_sleep AS
        SELECT
            COALESCE(event_id, MD5(CONCAT_WS('|', user_id, CAST(event_time AS STRING), COALESCE(device_model, 'Unknown')))) AS event_id,
            user_id,
            date_recorded,
            COALESCE(region, '其他') AS region,
            COALESCE(device_model, 'Unknown') AS device_model,
            sleep_score,
            heart_rate_mean_bpm,
            spo2_mean_pct,
            spo2_min_pct,
            apnea_risk_score,
            stress_score,
            COALESCE(snore_events, 0) AS snore_events,
            COALESCE(insomnia_flag, 0) AS insomnia_flag,
            CASE
                WHEN spo2_min_pct < 93.0 OR apnea_risk_score >= 30 OR sleep_score < 50 THEN 1
                ELSE 0
            END AS is_high_risk,
            event_time
        FROM ods_sleep_events
        WHERE user_id IS NOT NULL
          AND TRIM(user_id) <> ''
          AND sleep_score BETWEEN 0 AND 100
          AND heart_rate_mean_bpm BETWEEN 30.0 AND 220.0
          AND spo2_min_pct BETWEEN 70.0 AND 100.0
          AND spo2_mean_pct BETWEEN 70.0 AND 100.0
          AND apnea_risk_score BETWEEN 0 AND 100
          AND stress_score BETWEEN 0 AND 100
        """,
    ]

    dmls = [
        # Branch 1 (ODS -> DWD): Persist validated detail stream
        """
        INSERT INTO dwd_sleep_detail
        SELECT
            event_id, user_id, date_recorded, region, device_model,
            sleep_score, heart_rate_mean_bpm, spo2_mean_pct, spo2_min_pct,
            apnea_risk_score, stress_score, snore_events, insomnia_flag,
            is_high_risk, event_time
        FROM v_dwd_valid_sleep
        """,
        # Branch 2 (ODS -> DLQ): Side-route invalid / out-of-bounds dirty telemetry for DQ audit
        """
        INSERT INTO dwd_sleep_dlq
        SELECT
            event_id,
            user_id,
            region,
            device_model,
            sleep_score,
            heart_rate_mean_bpm,
            spo2_min_pct,
            apnea_risk_score,
            CASE
                WHEN user_id IS NULL OR TRIM(user_id) = '' THEN 'missing_user_id'
                WHEN sleep_score NOT BETWEEN 0 AND 100 THEN 'sleep_score_out_of_bounds'
                WHEN heart_rate_mean_bpm NOT BETWEEN 30.0 AND 220.0 THEN 'heart_rate_out_of_bounds'
                WHEN spo2_min_pct NOT BETWEEN 70.0 AND 100.0 OR spo2_mean_pct NOT BETWEEN 70.0 AND 100.0 THEN 'spo2_out_of_bounds'
                ELSE 'risk_or_stress_out_of_bounds'
            END AS reject_reason,
            event_time
        FROM ods_sleep_events
        WHERE user_id IS NULL
           OR TRIM(user_id) = ''
           OR sleep_score NOT BETWEEN 0 AND 100
           OR heart_rate_mean_bpm NOT BETWEEN 30.0 AND 220.0
           OR spo2_min_pct NOT BETWEEN 70.0 AND 100.0
           OR spo2_mean_pct NOT BETWEEN 70.0 AND 100.0
           OR apnea_risk_score NOT BETWEEN 0 AND 100
           OR stress_score NOT BETWEEN 0 AND 100
        """,
        # Branch 3 (DWD -> DWS): 5-minute tumbling window by (region, device_model)
        """
        INSERT INTO dws_sleep_region_5m
        SELECT
            window_start,
            window_end,
            region,
            device_model,
            COUNT(*) AS event_count,
            COUNT(DISTINCT user_id) AS unique_users,
            ROUND(AVG(CAST(sleep_score AS DOUBLE)), 2) AS avg_sleep_score,
            ROUND(AVG(spo2_min_pct), 2) AS avg_spo2_min,
            ROUND(AVG(CAST(stress_score AS DOUBLE)), 2) AS avg_stress_score,
            SUM(CAST(is_high_risk AS BIGINT)) AS high_risk_count,
            ROUND(SUM(CAST(is_high_risk AS DOUBLE)) * 100.0 / COUNT(*), 2) AS high_risk_rate_pct
        FROM TABLE(
            TUMBLE(TABLE v_dwd_valid_sleep, DESCRIPTOR(event_time), INTERVAL '5' MINUTES)
        )
        GROUP BY window_start, window_end, region, device_model
        """,
        # Branch 4 (DWD -> Compat Region Metrics): 5-minute tumbling window by region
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
            SUM(CAST(is_high_risk AS BIGINT)) AS high_risk_count
        FROM TABLE(
            TUMBLE(TABLE v_dwd_valid_sleep, DESCRIPTOR(event_time), INTERVAL '5' MINUTES)
        )
        GROUP BY window_start, window_end, region
        """,
        # Branch 5 (DWD -> ADS): Tiered real-time high-risk alerts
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
        FROM v_dwd_valid_sleep
        WHERE is_high_risk = 1
        """,
    ]
    return {"ddls": ddls, "dmls": dmls}


def build_and_execute_job(bootstrap_servers: str) -> None:
    from pyflink.table import EnvironmentSettings, StatementSet, TableEnvironment

    env_settings = EnvironmentSettings.in_streaming_mode()
    t_env = TableEnvironment.create(env_settings)

    # Production Flink streaming configs: EXACTLY_ONCE checkpoint, idle-partition watermark advance, state TTL
    cfg = t_env.get_config()
    cfg.set("execution.checkpointing.interval", "30s")
    cfg.set("execution.checkpointing.mode", "EXACTLY_ONCE")
    cfg.set("table.exec.source.idle-timeout", "30s")
    cfg.set("table.exec.state.ttl", "1h")
    cfg.set("parallelism.default", "2")

    sql_bundle = build_realtime_dw_sql(bootstrap_servers)
    for ddl in sql_bundle["ddls"]:
        t_env.execute_sql(ddl)

    stmt_set: StatementSet = t_env.create_statement_set()
    for dml in sql_bundle["dmls"]:
        stmt_set.add_insert_sql(dml)

    stmt_set.execute()


def main() -> None:
    parser = argparse.ArgumentParser(description="Nocturne PyFlink 1.19 Real-Time Data Warehouse job")
    parser.add_argument("--bootstrap-servers", default="kafka:29092")
    args = parser.parse_args()
    build_and_execute_job(args.bootstrap_servers)


if __name__ == "__main__":
    main()
