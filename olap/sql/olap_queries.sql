-- Nocturne ClickHouse OLAP 典型分析查询（对应前端 1/3/5 屏核心指标）

-- Q1: 分时区/设备人群核心 KPI 与睡眠得分分位数（P50 / P95）
SELECT
    timezone,
    device_model,
    count()                                  AS records,
    uniqExact(user_id)                       AS unique_users,
    round(avg(sleep_score), 2)               AS avg_sleep_score,
    round(quantile(0.5)(sleep_score), 1)     AS p50_sleep_score,
    round(quantile(0.95)(sleep_score), 1)    AS p95_sleep_score,
    round(avg(sleep_efficiency_pct), 2)      AS avg_efficiency_pct
FROM sleep_olap.dwd_sleep_detail_ch FINAL
GROUP BY timezone, device_model
ORDER BY records DESC
LIMIT 20;

-- Q2: 2D 温湿度舒适区聚合（对应屏 3 相关性分析热力图）
SELECT
    intDiv(toInt32(round(room_temperature_c)), 2) * 2 AS temp_bucket_c,
    intDiv(toInt32(round(room_humidity_pct)), 10) * 10 AS humidity_bucket_pct,
    count()                                            AS sample_cnt,
    round(avg(sleep_efficiency_pct), 2)                AS avg_eff_pct,
    round(avg(sleep_score), 2)                         AS avg_score
FROM sleep_olap.dwd_sleep_detail_ch FINAL
WHERE room_temperature_c BETWEEN 10 AND 35
  AND room_humidity_pct BETWEEN 10 AND 95
GROUP BY temp_bucket_c, humidity_bucket_pct
HAVING sample_cnt >= 20
ORDER BY temp_bucket_c, humidity_bucket_pct;

-- Q3: 直接读取 AggregatingMergeTree 物化视图预聚合态（亚秒级大屏响应）
SELECT
    toYYYYMM(date_recorded)            AS ym,
    timezone,
    countMerge(record_cnt)             AS records,
    uniqExactMerge(uv_state)           AS unique_users,
    round(avgMerge(avg_score_state), 2) AS avg_sleep_score,
    round(avgMerge(avg_eff_state), 2)   AS avg_eff_pct,
    round(quantileMerge(0.95)(p95_apnea_state), 1) AS p95_apnea_risk
FROM sleep_olap.dws_sleep_region_daily_ch
GROUP BY ym, timezone
ORDER BY ym DESC, records DESC
LIMIT 20;

-- Q4: 高危人群筛查（低血氧 / 高呼吸暂停风险 / 低评分，对应屏 5 告警阈值）
SELECT
    user_id,
    date_recorded,
    timezone,
    sleep_score,
    spo2_min_pct,
    apnea_risk_score,
    stress_score
FROM sleep_olap.dwd_sleep_detail_ch FINAL
WHERE spo2_min_pct < 93
   OR apnea_risk_score >= 30
   OR sleep_score < 50
ORDER BY spo2_min_pct ASC, apnea_risk_score DESC
LIMIT 50;
