# Nocturne 离线数仓任务编排（Airflow 2.9 / DolphinScheduler 3.x）

本目录将原本单脚本顺序执行的 `spark-apps/run_pipeline.py`（8 步）抽象为标准的 **T+1 日调度有向无环图（DAG）**，同时提供 **Apache Airflow 2.9** 与 **DolphinScheduler 3.x** 两种同构定义，并内置 **DWD 数据质量门禁（DQ Gate）**、失败重试与告警钩子。

## 1. DAG 调度拓扑（每日 `02:00`）

```mermaid
flowchart LR
    S1["hdfs_upload (STEP 1)"] --> S2["hive_ddl_init (STEP 2)"]
    S2 --> S3["ods_to_dwd_clean (STEP 3)"]
    S3 --> DQ{"dq_dwd_gate (质量门禁)"}
    DQ --> S4["dws_ads_agg (STEP 4)"]
    DQ --> S5["rf_pmml_train (STEP 5)"]
    DQ --> S6["kmeans_pca_3d (STEP 6)"]
    S4 --> S7["es_bulk_sync (STEP 7)"]
    S4 --> S8["mysql_batch_sync (STEP 8)"]
    S6 --> S8
    S5 --> SYNC["pmml_sync_backend"]
```

- **质量门禁阻断**：`dq_dwd_gate` 校验行数 `>= 19,000`、`user_id` / `date_recorded` 非空、`sleep_score ∈ [0, 100]`、`spo2_min_pct ∈ [50, 100]`，异常直接阻断下游聚合、模型训练与服务层同步。
- **三路并行计算**：DWD 清洗通过门禁后，`dws_ads_agg`、`rf_pmml_train`、`kmeans_pca_3d` 可并行调度。
- **可靠性策略**：默认 `retries=2`、`retry_delay=5min`、`catchup=False`、`max_active_runs=1`，并预留 `on_failure_callback` Webhook 告警钩子。

## 2. 目录说明

| 文件 | 说明 |
|---|---|
| `dag_spec.py` | 唯一真值 DAG 拓扑定义、Kahn 拓扑排序无环校验与 CSV 数据质量门禁函数 |
| `dags/nocturne_dw_daily_dag.py` | Apache Airflow 2.9 DAG（`schedule="0 2 * * *"`） |
| `dolphinscheduler/nocturne_dw_workflow.json` | DolphinScheduler 3.x 工作流 JSON（cron `0 0 2 * * ? *`） |
| `../docker/docker-compose.airflow.yml` | 独立轻量化 Airflow 2.10（`SequentialExecutor` + SQLite）Compose 配置 |
| `test_orchestration.py` | 离线单元测试（拓扑无环、语法编译、DS 同构性、耗时报告对齐、真实 CSV DQ 校验） |

## 3. 离线验证与本地启动

```bash
# 离线单测（无需启动 Airflow / Docker）
pytest orchestration/test_orchestration.py -v

# 可选：启动独立 Airflow 2.10 Web UI（http://localhost:18080，默认 airflow / airflow）
docker compose -f docker/docker-compose.airflow.yml up -d
```

> **说明**：`run_pipeline.py` 目前为一体化单 SparkSession 入口，DAG 中的 `--only-step` 参数用于展示任务拆分后的标准 Airflow/DS 调度方式；如需在容器内直接按原脚本运行整条流水线，请使用根目录 `run_pipeline.ps1`。
