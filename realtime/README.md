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
    DWD --> OPS["core.py 实时算子增强<br/>LRU Lookup Join · CEP 10m 升级<br/>AlertSuppressor 900s 防风暴"]
    FLINK -->|"TUMBLE 5min × (region, device)"| DWS[("Kafka DWS<br/>dws_sleep_region_5m")]
    OPS -->|"CRITICAL_CEP / WARNING"| ALERT[("Kafka ADS<br/>sleep_alerts")]
    DWD --> CHSINK["clickhouse_sink.py<br/>JSONEachRow 微批写入 (batch=500 / 2s)"]
    OPS --> CHSINK
    DWS --> CHSINK
    DLQ --> CHSINK
    CHSINK --> CH[("ClickHouse 24.8 (sleep_rt)<br/>rt_dwd / rt_dwd_sleep_cep_alerts<br/>rt_dws / rt_dwd_sleep_dlq<br/>+ MV 自动增量物化 rt_ads_region_realtime_kpi")]
    ALERT --> MYSINK["alert_sink.py<br/>MD5 alert_id 幂等 Upsert"]
    MYSINK --> MYSQL[("MySQL 8.0<br/>rt_sleep_alert")]
    CH -.->|"200ms 存活探活 + 快照"| MON["Spring Boot /api/realtime/overview<br/>Vue 3 Screen6Realtime (/screen6)"]
```

## 核心设计要点

1. **严格实时数仓分层（ODS / DWD / DWS / ADS / DLQ）**：
   - **ODS (`sleep_events`)**：原始手环遥测 JSON 接入（3 分区）；
   - **DWD (`dwd_sleep_detail`) & DLQ (`dwd_sleep_dlq`)**：Flink 实时校验 `sleep_score (0–100)`、`heart_rate (30–220)`、`spo2 (70–100)` 物理边界，异常脏数据与超 Watermark 迟到数据分流至 DLQ 审计表，不污染下游指标；
   - **DWS (`dws_sleep_region_5m`)**：基于 5s Event-Time Watermark 执行 5 分钟滚动窗口聚合，按 `(region, device_model)` 实时计算事件数、去重 UV、平均睡眠分、最低血氧与高危率；
   - **ADS (`sleep_alerts` & ClickHouse `rt_ads_region_realtime_kpi`)**：高危分级告警经 MD5 `alert_id` 幂等 Upsert 入 MySQL；ClickHouse 物化视图 `mv_rt_dwd_to_ads` 在明细入库瞬间自动增量计算小时级实时 UV 与 P95 呼吸暂停风险。
2. **Flink 1.19 SQL 原生 CEP / Lookup Join / 2PC + Python 参考算子对齐**：
   - **`flink_sleep_job.py`（Flink SQL 层）**：
     - **`dim_user_profile` JDBC Temporal Lookup Join**：`FOR SYSTEM_TIME AS OF ods.proc_time`，开启 `'lookup.cache' = 'PARTIAL'`（`max-rows=10000`、`expire-after-write=10 min`、`max-retries=3`）实时补全 `baseline_risk_tier`；
     - **`MATCH_RECOGNIZE` CEP**：`PATTERN (HIGH{2}) WITHIN INTERVAL '10' MINUTE` 检测连续高危事件并输出 `CRITICAL_CEP` 至 `sleep_cep_alerts`（已于真实 Flink 1.19.3 + Kafka KRaft 集群实测端到端通过）；
     - **端到端 Exactly-Once / 2PC 配置**：Kafka Source `isolation.level=read_committed`，DWD / ADS / CEP Sink 配置 `sink.delivery-guarantee=exactly-once` + `sink.transactional-id-prefix`，并补充 `min-pause=10s`、`timeout=120s`、`RETAIN_ON_CANCELLATION` Checkpoint 调优。
   - **`core.py`（Python 参考流算子层）**：`UserDimensionLookupCache`（LRU 缓存命中率 **`97.9%`**）、`CepAlertTracker`（10m ≥2 次升级 `CRITICAL_CEP`）、`AlertSuppressor`（`900s` 冷却抑制，`13,950` 候选 → `8,181` 升级 / `5,792` 抑制 / `8,158` 推送）与 `dlq_reason_counts`（`spo2_out_of_bounds: 2,055`、`late_behind_watermark: 1,561`），明细落盘 **`sleep_rt.rt_dwd_sleep_cep_alerts`**。
3. **监控接口与前端视图**：
   - Spring Boot 新增 **`GET /api/realtime/overview`**（`RealtimeController.java`），支持 `200ms` ClickHouse 存活探活；在线且有数据时直查 `rt_dws_sleep_region_5m` / `rt_dwd_sleep_cep_alerts` / `rt_dwd_sleep_dlq`（`data_source_mode: clickhouse_live`），否则回退 [benchmark_report.json](benchmark_report.json) 快照；
   - Vue 3 新增 **`Screen6Realtime.vue`**（路由 `/screen6`，`实时监控`），支持 `自动刷新 10s` 轮询开关、6 项 KPI 带、CEP 告警收敛漏斗、DLQ 死信原因分布、DWS 5m 按区域/设备切换图与分页窗口明细（注：已通过 `vite build` 与 CI，尚未启 Docker/MySQL 做实机浏览器截图与 Kafka 2PC 集群压测）。
4. **防生产踩坑配置**：
   - Flink 开启 `EXACTLY_ONCE` Checkpoint、`table.exec.source.idle-timeout = 30s`（防止空闲分区卡死全局 Watermark 推进）及 `table.exec.state.ttl = 1h`（防止状态无限膨胀）；
   - ClickHouse 写入侧采用 `MicroBatchClickHouseBuffer`（每 500 条或 2s 攒批 `JSONEachRow`），避免高频单条写触发 `Too many parts` 异常；DWD 表使用 `ReplacingMergeTree(ingested_at)` + `90 DAY TTL`。

## 压测口径说明与实测结果

> **重要说明**：[benchmark_report.json](benchmark_report.json) 显式标记 **`engine: python_reference_pipeline`**，即**单机 Python 参考流算子压测**（镜像 Flink 1.19 Watermark / CEP / Lookup Join 语义），**不代表** Kafka + Flink + ClickHouse 分布式容器集群的真实 E2E 吞吐。

| 指标（`--scale 5`） | 实测值 |
| :--- | :--- |
| 总输入事件 | `102,875` |
| DWD 有效入仓 | `95,169` |
| 状态去重丢弃 | `4,090` |
| DLQ 脏数据 / 超 Watermark 迟到 | `2,055` / `1,561` |
| 单点候选 → CEP 重症升级 → 静默抑制 → 实际推送 | `13,950` → `8,181` → `5,792` → `8,158` |
| Lookup LRU 缓存命中率 | **`97.9%`**（`93,169` hits / `2,000` misses） |
| DWS 5m 窗口产出 / ClickHouse 攒批 | `150` 个 / `192` 次（`42.14 MB`，`batch=500`） |

## 快速体验与压测复现

### 1. 离线单测与 10 万级事件流压测（无需 Docker）
```bash
# 运行全部 10 项实时数仓单元测试（DQ 分流 / 去重 / Watermark 迟到侧输出 / CEP / 抑制 / Lookup Join / ClickHouse DDL & 攒批）
pytest realtime/test_realtime_logic.py -v

# 运行 10 万级可穿戴事件流压测（含 3% 重复 + 2% 脏数据 + 2% 迟到事件注入）
python realtime/benchmark_rt_dw.py --scale 5 --save-report
```

### 2. 一键启动实时数仓栈（Kafka KRaft + Flink 1.19 + ClickHouse 24.8）
```bash
docker compose -f docker/docker-compose.realtime.yml up -d
# Flink Web UI:      http://localhost:18081 (避开 Spark Worker 8081)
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

# 也可不启 Kafka/Flink，直接用参考流推送脚本持续写入 ClickHouse（配合 --max-batches 控制批次数，Ctrl+C 可随时停止）
python realtime/live_ch_streamer.py --ch-url http://127.0.0.1:18123 --batch-size 120 --interval-sec 3.0 --max-batches 20
```
