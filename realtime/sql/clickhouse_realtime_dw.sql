-- Nocturne 实时数仓（ClickHouse 24.8 OLAP 落地层：rt_dwd -> rt_dws -> rt_ads + DLQ 审计）
-- 设计要点：
--   1. rt_dwd_sleep_detail：ReplacingMergeTree(ingested_at) + 按天分区 + 90 天 TTL 自动清理冷数据，
--      配合 event_id 幂等去重承接 Flink 清洗后的 DWD 明细流；
--   2. rt_dws_sleep_region_5m：承接 Flink 5 分钟滚动窗口聚合结果，支持窗口重算幂等覆盖；
--   3. rt_ads_region_realtime_kpi + mv_rt_dwd_to_ads：AggregatingMergeTree + 物化视图，
--      明细写入时自动增量预聚合小时级实时 UV、均分、P95 呼吸暂停风险与高危率，支撑毫秒级实时大屏；
--   4. rt_dwd_sleep_dlq：留存 Flink DQ 拦截的脏数据与迟到数据，支持实时数据质量监控。

CREATE DATABASE IF NOT EXISTS sleep_rt;

-- 1. 实时 DWD 明细表
CREATE TABLE IF NOT EXISTS sleep_rt.rt_dwd_sleep_detail
(
    event_id            String,
    user_id             String,
    date_recorded       Date,
    region              LowCardinality(String),
    device_model        LowCardinality(String),
    sleep_score         UInt8,
    heart_rate_mean_bpm Float32,
    spo2_mean_pct       Float32,
    spo2_min_pct        Float32,
    apnea_risk_score    UInt8,
    stress_score        UInt8,
    snore_events        UInt16,
    insomnia_flag       UInt8,
    is_high_risk        UInt8,
    event_time          DateTime,
    ingested_at         DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMMDD(event_time)
ORDER BY (region, device_model, event_time, event_id)
TTL event_time + INTERVAL 90 DAY
SETTINGS index_granularity = 8192;

-- 2. 实时 DWS 5 分钟窗口汇总表（承接 Flink TUMBLE 窗口产出）
CREATE TABLE IF NOT EXISTS sleep_rt.rt_dws_sleep_region_5m
(
    window_start       DateTime,
    window_end         DateTime,
    region             LowCardinality(String),
    device_model       LowCardinality(String),
    event_count        UInt64,
    unique_users       UInt64,
    avg_sleep_score    Float32,
    avg_spo2_min       Float32,
    avg_stress_score   Float32,
    high_risk_count    UInt64,
    high_risk_rate_pct Float32,
    ingested_at        DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMMDD(window_start)
ORDER BY (region, device_model, window_start, window_end)
TTL window_start + INTERVAL 180 DAY;

-- 3. 实时 ADS 小时级看板预聚合表（AggregatingMergeTree + 物化视图自动增量计算）
CREATE TABLE IF NOT EXISTS sleep_rt.rt_ads_region_realtime_kpi
(
    event_hour        DateTime,
    region            LowCardinality(String),
    device_model      LowCardinality(String),
    event_cnt_state   AggregateFunction(count),
    uv_state          AggregateFunction(uniqExact, String),
    avg_score_state   AggregateFunction(avg, UInt8),
    avg_spo2_state    AggregateFunction(avg, Float32),
    p95_apnea_state   AggregateFunction(quantile(0.95), UInt8),
    high_risk_state   AggregateFunction(sum, UInt8)
)
ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMMDD(event_hour)
ORDER BY (region, device_model, event_hour);

CREATE MATERIALIZED VIEW IF NOT EXISTS sleep_rt.mv_rt_dwd_to_ads
TO sleep_rt.rt_ads_region_realtime_kpi
AS
SELECT
    toStartOfHour(event_time)            AS event_hour,
    region,
    device_model,
    countState()                         AS event_cnt_state,
    uniqExactState(user_id)              AS uv_state,
    avgState(sleep_score)                AS avg_score_state,
    avgState(spo2_min_pct)               AS avg_spo2_state,
    quantileState(0.95)(apnea_risk_score) AS p95_apnea_state,
    sumState(is_high_risk)               AS high_risk_state
FROM sleep_rt.rt_dwd_sleep_detail
GROUP BY event_hour, region, device_model;

-- 4. 实时 DLQ 脏数据与迟到数据审计表
CREATE TABLE IF NOT EXISTS sleep_rt.rt_dwd_sleep_dlq
(
    event_id            String,
    user_id             String,
    region              LowCardinality(String),
    device_model        LowCardinality(String),
    sleep_score         Int32,
    heart_rate_mean_bpm Float32,
    spo2_min_pct        Float32,
    apnea_risk_score    Int32,
    reject_reason       LowCardinality(String),
    event_time          DateTime,
    ingested_at         DateTime DEFAULT now()
)
ENGINE = MergeTree()
PARTITION BY toYYYYMMDD(ingested_at)
ORDER BY (reject_reason, ingested_at)
TTL ingested_at + INTERVAL 30 DAY;

-- 5. CEP 连续异常升级与静默收敛告警表（承接 Flink CEP 10 分钟窗 + 15 分钟静默去重产出）
CREATE TABLE IF NOT EXISTS sleep_rt.rt_dwd_sleep_cep_alerts
(
    event_id            String,
    user_id             String,
    region              LowCardinality(String),
    device_model        LowCardinality(String),
    alert_level         LowCardinality(String),
    baseline_risk_tier  LowCardinality(String),
    cep_escalated       UInt8,
    cep_seq_hits        UInt16,
    sleep_score         UInt8,
    spo2_min_pct        Float32,
    apnea_risk_score    UInt8,
    event_time          DateTime,
    ingested_at         DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMMDD(event_time)
ORDER BY (alert_level, user_id, event_time, event_id)
TTL event_time + INTERVAL 90 DAY;
