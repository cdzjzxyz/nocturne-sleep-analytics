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
        # 1. ODS Source: raw wearable telemetry stream from Kafka (with PROCTIME for temporal Lookup Join)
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
            proc_time AS PROCTIME(),
            WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'sleep_events',
            'properties.bootstrap.servers' = '{bootstrap_servers}',
            'properties.group.id' = 'nocturne-flink-rt-dw',
            'properties.isolation.level' = 'read_committed',
            'scan.startup.mode' = 'latest-offset',
            'format' = 'json',
            'json.timestamp-format.standard' = 'SQL',
            'json.ignore-parse-errors' = 'true'
        )
        """,
        # 1b. Dimension Table for Temporal Lookup Join (MySQL + PARTIAL LRU Cache)
        """
        CREATE TABLE dim_user_profile (
            user_id            STRING,
            age                INT,
            gender             STRING,
            bmi                DOUBLE,
            baseline_risk_tier STRING,
            PRIMARY KEY (user_id) NOT ENFORCED
        ) WITH (
            'connector' = 'jdbc',
            'url' = 'jdbc:mysql://mysql:3306/sleep_dashboard?useSSL=false&serverTimezone=UTC',
            'table-name' = 'dim_user_profile',
            'username' = '${MYSQL_USER}',
            'password' = '${MYSQL_PASSWORD}',
            'lookup.cache' = 'PARTIAL',
            'lookup.partial-cache.max-rows' = '10000',
            'lookup.partial-cache.expire-after-write' = '10 min',
            'lookup.max-retries' = '3'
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
            baseline_risk_tier  STRING,
            event_time          TIMESTAMP(0)
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'dwd_sleep_detail',
            'properties.bootstrap.servers' = '{bootstrap_servers}',
            'format' = 'json',
            'json.timestamp-format.standard' = 'SQL',
            'sink.delivery-guarantee' = 'exactly-once',
            'sink.transactional-id-prefix' = 'nocturne-dwd-tx'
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
        # 6. ADS Sink: tiered high-risk alerts -> MySQL rt_sleep_alert via idempotent sink (2PC exactly-once)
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
            'json.timestamp-format.standard' = 'SQL',
            'sink.delivery-guarantee' = 'exactly-once',
            'sink.transactional-id-prefix' = 'nocturne-alerts-tx'
        )
        """,
        # 7. ADS CEP Sink: MATCH_RECOGNIZE sustained-anomaly critical alerts -> ClickHouse rt_dwd_sleep_cep_alerts
        f"""
        CREATE TABLE sleep_cep_alerts (
            user_id            STRING,
            region             STRING,
            device_model       STRING,
            first_event_time   TIMESTAMP(0),
            trigger_event_time TIMESTAMP(0),
            hit_count          BIGINT,
            min_spo2_pct       DOUBLE,
            max_apnea_risk     INT,
            alert_level        STRING
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'sleep_cep_alerts',
            'properties.bootstrap.servers' = '{bootstrap_servers}',
            'format' = 'json',
            'json.timestamp-format.standard' = 'SQL',
            'sink.delivery-guarantee' = 'exactly-once',
            'sink.transactional-id-prefix' = 'nocturne-cep-tx'
        )
        """,
        # Reusable cleaned & Lookup-enriched DWD temporary view (preserves event_time watermark for TUMBLE/CEP)
        """
        CREATE TEMPORARY VIEW v_dwd_valid_sleep AS
        SELECT
            COALESCE(ods.event_id, MD5(CONCAT_WS('|', ods.user_id, CAST(ods.event_time AS STRING), COALESCE(ods.device_model, 'Unknown')))) AS event_id,
            ods.user_id,
            ods.date_recorded,
            COALESCE(ods.region, '其他') AS region,
            COALESCE(ods.device_model, 'Unknown') AS device_model,
            ods.sleep_score,
            ods.heart_rate_mean_bpm,
            ods.spo2_mean_pct,
            ods.spo2_min_pct,
            ods.apnea_risk_score,
            ods.stress_score,
            COALESCE(ods.snore_events, 0) AS snore_events,
            COALESCE(ods.insomnia_flag, 0) AS insomnia_flag,
            CASE
                WHEN ods.spo2_min_pct < 93.0 OR ods.apnea_risk_score >= 30 OR ods.sleep_score < 50 THEN 1
                ELSE 0
            END AS is_high_risk,
            COALESCE(dim.baseline_risk_tier, '普通人群') AS baseline_risk_tier,
            ods.event_time
        FROM ods_sleep_events AS ods
        LEFT JOIN dim_user_profile FOR SYSTEM_TIME AS OF ods.proc_time AS dim
          ON ods.user_id = dim.user_id
        WHERE ods.user_id IS NOT NULL
          AND TRIM(ods.user_id) <> ''
          AND ods.sleep_score BETWEEN 0 AND 100
          AND ods.heart_rate_mean_bpm BETWEEN 30.0 AND 220.0
          AND ods.spo2_min_pct BETWEEN 70.0 AND 100.0
          AND ods.spo2_mean_pct BETWEEN 70.0 AND 100.0
          AND ods.apnea_risk_score BETWEEN 0 AND 100
          AND ods.stress_score BETWEEN 0 AND 100
        """,
    ]

    dmls = [
        # Branch 1 (ODS -> DWD): Persist validated & Lookup-enriched detail stream
        """
        INSERT INTO dwd_sleep_detail
        SELECT
            event_id, user_id, date_recorded, region, device_model,
            sleep_score, heart_rate_mean_bpm, spo2_mean_pct, spo2_min_pct,
            apnea_risk_score, stress_score, snore_events, insomnia_flag,
            is_high_risk, baseline_risk_tier, event_time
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
        # Branch 6 (DWD -> ADS CEP): Flink SQL MATCH_RECOGNIZE (>=2 high-risk events within 10 min -> CRITICAL_CEP)
        """
        INSERT INTO sleep_cep_alerts
        SELECT
            user_id,
            region,
            device_model,
            first_event_time,
            trigger_event_time,
            hit_count,
            min_spo2_pct,
            max_apnea_risk,
            'CRITICAL_CEP' AS alert_level
        FROM v_dwd_valid_sleep
        MATCH_RECOGNIZE (
            PARTITION BY user_id
            ORDER BY event_time
            MEASURES
                FIRST(HIGH.region) AS region,
                FIRST(HIGH.device_model) AS device_model,
                FIRST(HIGH.event_time) AS first_event_time,
                LAST(HIGH.event_time) AS trigger_event_time,
                COUNT(HIGH.event_id) AS hit_count,
                MIN(HIGH.spo2_min_pct) AS min_spo2_pct,
                MAX(HIGH.apnea_risk_score) AS max_apnea_risk
            ONE ROW PER MATCH
            AFTER MATCH SKIP PAST LAST ROW
            PATTERN (HIGH{2,}) WITHIN INTERVAL '10' MINUTE
            DEFINE
                HIGH AS HIGH.is_high_risk = 1
        )
        """,
    ]
    return {"ddls": ddls, "dmls": dmls}


def build_and_execute_job(bootstrap_servers: str) -> None:
    from pyflink.table import EnvironmentSettings, StatementSet, TableEnvironment

    env_settings = EnvironmentSettings.in_streaming_mode()
    t_env = TableEnvironment.create(env_settings)

    # Production Flink streaming configs: EXACTLY_ONCE 2PC checkpointing, idle-partition watermark advance, state TTL
    cfg = t_env.get_config()
    cfg.set("execution.checkpointing.interval", "30s")
    cfg.set("execution.checkpointing.mode", "EXACTLY_ONCE")
    cfg.set("execution.checkpointing.min-pause", "10s")
    cfg.set("execution.checkpointing.timeout", "120s")
    cfg.set("execution.checkpointing.max-concurrent-checkpoints", "1")
    cfg.set("execution.checkpointing.externalized-checkpoint-retention", "RETAIN_ON_CANCELLATION")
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
