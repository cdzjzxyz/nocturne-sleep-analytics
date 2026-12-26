-- Nocturne Real-Time Streaming Tables (Kafka -> Flink -> MySQL)
-- Matches Screen 5 high-risk thresholds: sleep_score < 50 | spo2_min_pct < 93 | apnea_risk_score >= 30

CREATE TABLE IF NOT EXISTS rt_sleep_alert (
    alert_id           VARCHAR(64)  NOT NULL PRIMARY KEY,
    user_id            VARCHAR(32)  NOT NULL,
    region             VARCHAR(32)  NOT NULL,
    device_model       VARCHAR(64)  DEFAULT NULL,
    sleep_score        INT          NOT NULL,
    spo2_min_pct       DOUBLE       NOT NULL,
    apnea_risk_score   INT          NOT NULL,
    heart_rate_mean    DOUBLE       DEFAULT NULL,
    risk_level         VARCHAR(16)  NOT NULL COMMENT 'CRITICAL or WARNING',
    alert_reason       VARCHAR(128) NOT NULL,
    event_time         DATETIME     NOT NULL,
    ingested_at        DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
    KEY idx_rt_alert_time (event_time),
    KEY idx_rt_alert_user (user_id),
    KEY idx_rt_alert_level (risk_level)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='Flink 实时高危睡眠告警流表';

CREATE TABLE IF NOT EXISTS rt_region_window_metrics (
    window_start       DATETIME     NOT NULL,
    window_end         DATETIME     NOT NULL,
    region             VARCHAR(32)  NOT NULL,
    event_count        BIGINT       NOT NULL,
    avg_sleep_score    DOUBLE       NOT NULL,
    avg_spo2_min       DOUBLE       NOT NULL,
    avg_stress_score   DOUBLE       NOT NULL,
    high_risk_count    BIGINT       NOT NULL,
    updated_at         DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (window_start, window_end, region)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='Flink 5 分钟滚动窗口区域睡眠实时指标';
