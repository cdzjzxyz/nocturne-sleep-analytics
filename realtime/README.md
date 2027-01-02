# Nocturne 实时流监控扩展（Kafka KRaft + Apache Flink 1.19）

独立轻量化实时链路，不干扰现有 HDFS/Hive/Spark 离线批处理集群（单独通过 `docker/docker-compose.realtime.yml` 启停，省内存）。

## 实时数据流向

```mermaid
flowchart LR
    CSV["data/smartwatch_sleep_dataset.csv<br/>模拟可穿戴手环上报"] --> PROD["producer.py<br/>JSON Telemetry"]
    PROD --> K1[("Kafka Topic<br/>sleep_events (3 分区)")]
    K1 --> FLINK["Flink 1.19 SQL / PyFlink<br/>Event-Time Watermark (5s) + 30s Checkpoint"]
    FLINK -->|"spo2<93 / apnea≥30 / score<50"| K2[("Kafka Topic<br/>sleep_alerts")]
    FLINK -->|"TUMBLE 5min × region"| K3[("Kafka Topic<br/>sleep_region_metrics")]
    K2 --> SINK["alert_sink.py<br/>幂等 Upsert (MD5 alert_id)"]
    SINK --> MYSQL[("MySQL<br/>rt_sleep_alert")]
```

## 快速体验

### 1. 离线自测（无需 Docker）
```bash
pytest realtime/test_realtime_logic.py -v
python realtime/producer.py --dry-run --limit 200
```

### 2. 一键启动轻量 Kafka（无 ZooKeeper）+ Flink 1.19
```bash
docker compose -f docker/docker-compose.realtime.yml up -d
# Flink Web UI: http://localhost:8081
# Kafka Host:   localhost:9092 (容器内: kafka:29092)
```

### 3. 运行模拟上报与告警消费
```bash
pip install kafka-python pymysql
# 初始化实时表（可选）
mysql -u root -p sleep_dashboard < realtime/sql/rt_sleep_alert.sql

# 终端 1：发送手环实时事件流
python realtime/producer.py --bootstrap-servers localhost:9092 --rate 50 --limit 500

# 终端 2：消费高危告警（不填 --mysql-host 时仅打印）
python realtime/alert_sink.py --bootstrap-servers localhost:9092
```

### 4. 提交 Flink SQL 流作业
将 `flink-sql-connector-kafka-3.2.0-1.19.jar` 放入 Flink `lib/` 后执行：
```bash
docker exec -it nocturne-flink-jm flink run -py /opt/flink/usrlib/realtime/flink_sleep_job.py --bootstrap-servers kafka:29092
```
