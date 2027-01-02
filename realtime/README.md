# Nocturne 实时数仓（Kafka 3.8 KRaft + Apache Flink 1.19 + ClickHouse 24.8）

独立轻量化实时数仓架构（**ODS → DWD → DWS → ADS + DLQ**），与离线批处理集群解耦，通过 `docker/docker-compose.realtime.yml` 一键启停。

## 实时数仓分层架构

```mermaid
flowchart LR
    CSV["data/smartwatch_sleep_dataset.csv<br/>可穿戴手环遥测事件流"] --> PROD["producer.py<br/>JSON Telemetry (含 event_id)"]
    PROD --> ODS[("Kafka ODS<br/>sleep_events (3分区)")]
    ODS --> FLINK["Flink 1.19 SQL / PyFlink<br/>5s Watermark · 30s EXACTLY_ONCE Checkpoint<br/>source.idle-timeout=30s · State TTL=1h"]
    FLINK -->|"DQ 物理边界拦截"| DLQ[("Kafka DLQ<br/>dwd_sleep_dlq")]
    FLINK -->|"合法明细流"| DWD[("Kafka DWD<br/>dwd_sleep_detail (3分区)")]
    FLINK -->|"TUMBLE 5min × (region, device)"| DWS[("Kafka DWS<br/>dws_sleep_region_5m")]
    FLINK -->|"CRITICAL / WARNING 规则"| ALERT[("Kafka ADS<br/>sleep_alerts")]
    DWD --> CHSINK["clickhouse_sink.py<br/>JSONEachRow 微批写入 (batch=500 / 2s)"]
    DWS --> CHSINK
    DLQ --> CHSINK
    CHSINK --> CH[("ClickHouse 24.8 (sleep_rt)<br/>rt_dwd / rt_dws / rt_dwd_sleep_dlq<br/>+ MV 自动增量物化 rt_ads_region_realtime_kpi")]
    ALERT --> MYSINK["alert_sink.py<br/>MD5 alert_id 幂等 Upsert"]
    MYSINK --> MYSQL[("MySQL 8.0<br/>rt_sleep_alert")]
```

## 核心设计要点

1. **严格实时数仓分层（ODS / DWD / DWS / ADS / DLQ）**：
   - **ODS (`sleep_events`)**：原始手环遥测 JSON 接入（3 分区）；
   - **DWD (`dwd_sleep_detail`) & DLQ (`dwd_sleep_dlq`)**：Flink 实时校验 `sleep_score (0–100)`、`heart_rate (30–220)`、`spo2 (70–100)` 物理边界，异常脏数据与超 Watermark 迟到数据分流至 DLQ 审计表，不污染下游指标；
   - **DWS (`dws_sleep_region_5m`)**：基于 5s Event-Time Watermark 执行 5 分钟滚动窗口聚合，按 `(region, device_model)` 实时计算事件数、去重 UV、平均睡眠分、最低血氧与高危率；
   - **ADS (`sleep_alerts` & ClickHouse `rt_ads_region_realtime_kpi`)**：高危分级告警经 MD5 `alert_id` 幂等 Upsert 入 MySQL；ClickHouse 物化视图 `mv_rt_dwd_to_ads` 在明细入库瞬间自动增量计算小时级实时 UV 与 P95 呼吸暂停风险。
2. **防生产踩坑配置**：
   - Flink 开启 `EXACTLY_ONCE` Checkpoint、`table.exec.source.idle-timeout = 30s`（防止空闲分区卡死全局 Watermark 推进）及 `table.exec.state.ttl = 1h`（防止状态无限膨胀）；
   - ClickHouse 写入侧采用 `MicroBatchClickHouseBuffer`（每 500 条或 2s 攒批 `JSONEachRow`），避免高频单条写触发 `Too many parts` 异常；DWD 表使用 `ReplacingMergeTree(ingested_at)` + `90 DAY TTL`。

## 快速体验与压测复现

### 1. 离线单测与 10 万级事件流压测（无需 Docker）
```bash
# 运行全部 9 项实时数仓单元测试（DQ 分流 / 去重 / Watermark 迟到侧输出 / Flink SQL / ClickHouse DDL & 攒批）
pytest realtime/test_realtime_logic.py -v

# 运行 10 万级可穿戴事件流压测（含 3% 重复 + 2% 脏数据 + 2% 迟到事件注入）
python realtime/benchmark_rt_dw.py --scale 5 --save-report
```

### 2. 一键启动实时数仓栈（Kafka KRaft + Flink 1.19 + ClickHouse 24.8）
```bash
docker compose -f docker/docker-compose.realtime.yml up -d
# Flink Web UI:      http://localhost:8081
# ClickHouse HTTP:   http://localhost:18123 (自动执行 realtime/sql/clickhouse_realtime_dw.sql)
# Kafka Host:        localhost:9092 (容器内: kafka:29092)
```

### 3. 提交 Flink 实时数仓作业并启动双下游 Sink
```bash
# 提交 Flink 1.19 多路实时数仓 SQL 作业（需将 flink-sql-connector-kafka-3.2.0-1.19.jar 放入 lib/）
docker exec -it nocturne-flink-jm flink run -py /opt/flink/usrlib/realtime/flink_sleep_job.py --bootstrap-servers kafka:29092

# 终端 1：发送手环实时事件流
python realtime/producer.py --bootstrap-servers localhost:9092 --rate 50 --limit 1000

# 终端 2：启动 ClickHouse 微批 Sink（写入 rt_dwd / rt_dws / rt_dwd_sleep_dlq）
python realtime/clickhouse_sink.py --bootstrap-servers localhost:9092 --ch-url http://localhost:18123

# 终端 3：启动 MySQL 幂等高危告警 Sink
python realtime/alert_sink.py --bootstrap-servers localhost:9092
```
