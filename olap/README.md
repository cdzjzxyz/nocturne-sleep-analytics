# Nocturne OLAP 加速层（ClickHouse 24.8）

本目录补充独立轻量化 **ClickHouse 24.8 OLAP** 建模与分析查询示例，用于演示**亚秒级多维聚合、分位数统计与高危筛查**，端口映射为 `18123`（HTTP）/ `19000`（Native），避免与 HDFS NameNode `9000` 冲突。

## 1. 核心设计点

- **`ReplacingMergeTree(updated_at)` + 按月分区**：`dwd_sleep_detail_ch` 支持 T+1 重跑幂等去重；排序键 `(timezone, device_model, date_recorded, user_id)` 契合大屏高频筛选条件。
- **`LowCardinality(String)` 字典编码**：对 `timezone`、`device_model`、`gender`、`daily_label` 等低基数维度压缩存储并加速过滤。
- **`AggregatingMergeTree` + 物化视图**：`mv_sleep_region_daily_ch` 在写入时预聚合 `countState` / `uniqExactState` / `avgState` / `quantileState(0.95)` 中间态，大屏直接调用 `*Merge` 读取。

## 2. 目录说明

| 文件 | 说明 |
|---|---|
| `sql/clickhouse_ddl.sql` | DWD 明细表、DWS 预聚合表与实时物化视图 DDL |
| `sql/olap_queries.sql` | 4 条典型 OLAP 查询（KPI 分位数、2D 温湿度热力桶、物化视图读取、高危筛查） |
| `load_csv_to_ch.py` | HTTP `TabSeparated` 批量导入脚本（支持 `--dry-run` 离线校验） |
| `../docker/docker-compose.clickhouse.yml` | 独立 ClickHouse 24.8 Compose 配置 |
| `test_olap_schema.py` | 离线单测（列名对齐、DDL 规范、端口冲突检查、真实 CSV 载荷校验） |

## 3. 离线校验与本地启动

```bash
# 离线单测（无需启动 ClickHouse 容器）
pytest olap/test_olap_schema.py -v
python olap/load_csv_to_ch.py --dry-run --limit 2000

# 可选：启动 ClickHouse 并导入数据
docker compose -f docker/docker-compose.clickhouse.yml up -d
python olap/load_csv_to_ch.py
```
