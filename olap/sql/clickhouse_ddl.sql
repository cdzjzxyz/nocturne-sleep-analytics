-- Nocturne 睡眠健康数仓 - ClickHouse 24.x OLAP 建模 DDL
-- 设计要点：
--   1. 使用 LowCardinality(String) 字典编码压缩低基数维度（timezone / device_model / gender / daily_label）
--   2. DWD 层选用 ReplacingMergeTree(updated_at) 按月分区，支持 T+1 重跑幂等去重
--   3. DWS 层选用 AggregatingMergeTree + 物化视图，将高频看板聚合下沉至写入阶段

CREATE DATABASE IF NOT EXISTS sleep_olap;

CREATE TABLE IF NOT EXISTS sleep_olap.dwd_sleep_detail_ch
(
    user_id                        String,
    date_recorded                  Date,
    duration_minutes               Float32,
    sleep_latency_minutes          Float32,
    wake_after_sleep_onset_minutes Float32,
    sleep_efficiency_pct           Float32,
    sleep_score                    UInt8,
    daily_label                    LowCardinality(String),
    sleep_stage_deep_pct           Float32,
    sleep_stage_light_pct          Float32,
    sleep_stage_rem_pct            Float32,
    sleep_stage_awake_pct          Float32,
    heart_rate_mean_bpm            Float32,
    hrv_rmssd_ms                   Float32,
    spo2_mean_pct                  Float32,
    spo2_min_pct                   Float32,
    snore_events                   UInt16,
    ambient_noise_db               Float32,
    room_temperature_c             Float32,
    room_humidity_pct              Float32,
    caffeine_mg                    Float32,
    stress_score                   UInt8,
    activity_before_bed_min        Float32,
    screen_time_before_bed_min     Float32,
    insomnia_flag                  UInt8,
    apnea_risk_score               UInt8,
    timezone                       LowCardinality(String),
    age                            UInt8,
    gender                         LowCardinality(String),
    device_model                   LowCardinality(String),
    updated_at                     DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMM(date_recorded)
ORDER BY (timezone, device_model, date_recorded, user_id)
SETTINGS index_granularity = 8192;

-- DWS 预聚合状态表：存储中间聚合态，避免每次大屏查询全表扫描
CREATE TABLE IF NOT EXISTS sleep_olap.dws_sleep_region_daily_ch
(
    date_recorded   Date,
    timezone        LowCardinality(String),
    device_model    LowCardinality(String),
    record_cnt      AggregateFunction(count),
    uv_state        AggregateFunction(uniqExact, String),
    avg_score_state AggregateFunction(avg, UInt8),
    avg_eff_state   AggregateFunction(avg, Float32),
    p95_apnea_state AggregateFunction(quantile(0.95), UInt8)
)
ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(date_recorded)
ORDER BY (timezone, device_model, date_recorded);

-- 物化视图：写入 dwd_sleep_detail_ch 时实时增量汇总至 DWS
CREATE MATERIALIZED VIEW IF NOT EXISTS sleep_olap.mv_sleep_region_daily_ch
TO sleep_olap.dws_sleep_region_daily_ch
AS
SELECT
    date_recorded,
    timezone,
    device_model,
    countState()                      AS record_cnt,
    uniqExactState(user_id)           AS uv_state,
    avgState(sleep_score)             AS avg_score_state,
    avgState(sleep_efficiency_pct)    AS avg_eff_state,
    quantileState(0.95)(apnea_risk_score) AS p95_apnea_state
FROM sleep_olap.dwd_sleep_detail_ch
GROUP BY date_recorded, timezone, device_model;
