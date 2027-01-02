# Nocturne：睡眠健康大数据分析与 AI 智能诊断平台

[![Nocturne Sleep Platform CI](https://github.com/cdzjzxyz/nocturne-sleep-analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/cdzjzxyz/nocturne-sleep-analytics/actions/workflows/ci.yml)
[![Hadoop](https://img.shields.io/badge/Hadoop-3.2.1-red.svg)](https://hadoop.apache.org/)
[![Spark](https://img.shields.io/badge/Spark-3.5.6-orange.svg)](https://spark.apache.org/)
[![Hive](https://img.shields.io/badge/Hive-2.3.2-blue.svg)](https://hive.apache.org/)
[![Spring Boot](https://img.shields.io/badge/Spring_Boot-2.7.18-green.svg)](https://spring.io/projects/spring-boot)
[![Vue](https://img.shields.io/badge/Vue-3.4-brightgreen.svg)](https://vuejs.org/)
[![Docker](https://img.shields.io/badge/Docker-3_DN_+_2_Worker-blue.svg)](#)

全链路分布式睡眠健康大数据与 AI 智能诊断平台，完整覆盖 **HDFS 三副本分布式存储 → Hive 四层数仓（ODS / DWD / DWS / ADS）→ Spark 3.5 真实多节点集群计算与 MLlib/PMML 建模 → MySQL & Elasticsearch 双存储服务层 → Spring Boot 业务网关（JWT 鉴权 + PMML 毫秒推理 + Tool Calling & SSE 流式 AI 智能体）→ Vue 3 Obsidian Minimal 多屏可视化工作台**。

---

## 界面预览

### 1. 总体睡眠健康大屏（真实全量基线 19,962 条）
![Nocturne 总体睡眠健康大屏](docs/screenshots/nocturne-overview.png)

### 2. 真实 SQL 人群切片与 10×10 因子关联热力图（屏 3）
![Nocturne 因子关联分析](docs/screenshots/nocturne-correlation.png)

### 3. PMML 实时评分预测、因子敏感度曲线与 3D PCA 聚类
![Nocturne 智能预测与 3D PCA 聚类](docs/screenshots/nocturne-prediction.png)

### 4. Tool Calling + SSE 流式 AI 睡眠诊断抽屉
![Nocturne AI 智能诊断助手](docs/screenshots/nocturne-ai-drawer.png)

### 5. Spark 3.5.6 分布式计算集群实况（1 Master + 2 ALIVE Workers）
![Nocturne Spark 3.5 分布式集群](docs/screenshots/nocturne-spark-cluster.png)

### 6. 实时数仓流监测（ClickHouse 24.x 实时直查 · 全指标守恒自洽）
![Nocturne 实时数仓流监测](docs/screenshots/nocturne-realtime-live.png)

---

## 1. 系统架构与数据流向

```mermaid
graph TD
    subgraph DataSource [原始数据源]
        CSV["data/smartwatch_sleep_dataset.csv<br/>19,962 条有效可穿戴监测记录 / 2,000 用户"]
    end

    subgraph BigDataCluster [分布式大数据集群 · Docker]
        HDFS["HDFS 集群<br/>1 NameNode + 3 DataNode (三副本)"]
        Hive["Hive 2.3.2 四层数仓<br/>ODS / DWD / DWS / ADS"]
        Spark["Spark 3.5.6 Standalone<br/>1 Master + 2 Worker 并行计算"]
        ES["Elasticsearch 7.17.9<br/>sleep_records 强类型索引"]
    end

    subgraph AppService [业务网关与智能体服务 · Spring Boot :8888]
        MySQL[("MySQL 8.0<br/>14 张业务表 + sys_user")]
        SB["Spring Boot 2.7.18<br/>JWT 鉴权 · PBKDF2-SHA256 · 真实 SQL 人群切片"]
        PMML["JPMML Evaluator<br/>RandomForestRegressor 毫秒级内存推理"]
        Agent["Nocturne AI Agent<br/>Function Calling (3 工具) + 3 轮熔断 + SSE 流式"]
    end

    subgraph FrontendApp [Obsidian Minimal 前端工作台 · Vue 3]
        Vue["Vue 3 + Vite 5 + ECharts 5 / ECharts-GL<br/>6 大业务看板 + 420px AI 诊断抽屉"]
    end

    CSV -->|1. 上传 HDFS| HDFS
    HDFS -->|2. ODS/DWD 真实清洗| Hive
    Hive -->|3. 并行聚合 + KMeans/PCA + RF 训练| Spark
    Spark -->|4. 导出同步 PMML| PMML
    Spark -->|5. mapPartitions 分布式 Bulk| ES
    Spark -->|6. 批量重写 14 张表| MySQL
    PMML --> SB
    MySQL --> SB
    ES --> SB
    Agent <-->|查询全量/个人画像 & 调用 PMML| SB
    Vue <-->|REST API + SSE 流式| SB
```

---

## 2. 核心工程与算法亮点

1. **真实多节点分布式集群与性能调优**：
   - 编排 **1 NameNode + 3 DataNode（`dfs.replication=3`）+ 1 Spark Master + 2 Spark Worker + Hive + MySQL + Elasticsearch**。
   - 合理设置 `spark.sql.shuffle.partitions=4`，将 Python UDF 改写为 JVM 原生 `F.when().otherwise()` 与 `vector_to_array`，ES 写入改用 `rdd.mapPartitions` 分布式 `_bulk`（杜绝 Driver OOM），MySQL 开启 `rewriteBatchedStatements=true`，全流程 8 步链路实测耗时 **81.6 秒**。
2. **数据真实性与端到端模型一致性**：
   - 严格遵循无篡改清洗原则（仅执行去重、物理边界校验、四阶段时长归一化），DWD / DWS / ADS 14 张表、ES `19,962` 条文档与 [sleep_score_rf.pmml](sleep-dashboard-backend/src/main/resources/models/sleep_score_rf.pmml) 均来自同一次 Spark 训练产物。
   - 真实数据基线：全量平均睡眠得分 **`57.9 分`**、平均时长 **`7h 29m`**、平均效率 **`93.3%`**；随机森林预测模型实测 **`RMSE = 4.6694`、`R² = 0.2300`**，压力负荷（`stress_score`）为核心负相关驱动因子（`r = -0.489`，特征重要性 **`77.97%`**）。
3. **无前端假逻辑的真实 SQL 人群切片（屏 3）**：
   - 性别 / 年龄 / BMI 筛选器直连 MySQL `dwd_sleep_detail` 执行参数化 SQL 实时计算 10×10 皮尔逊相关矩阵、温度分桶效率、睡前运动潜伏期及 **2D 温湿度舒适区聚合**；气泡图采用确定性哈希均匀抽样覆盖完整呼吸暂停风险区间。
4. **Tool Calling + SSE 流式 AI 诊断助手**：
   - [AiAssistantServiceImpl.java](sleep-dashboard-backend/src/main/java/com/sleepdashboard/ai/service/impl/AiAssistantServiceImpl.java) 注册 3 个真实工具：`get_cohort_sleep_overview`（全量人群/聚类/模型指标，支持 `root` 管理员）、`get_user_sleep_profile`（按 `user_id` 查询个人真实画像）、`predict_sleep_score_pmml`（实时调用 JPMML 推理）。
   - 支持最多 3 轮 Function Calling 熔断、`POST /api/ai/chat/stream` 端到端真 SSE 流式推送（工具调用耗时胶囊实时上屏 + 完整 GFM Markdown 表格/标题渲染）及无 `LLM_API_KEY`（兼容 `DEEPSEEK_API_KEY`）时的本地真实工具路由降级。
5. **交互式高危筛查与 ES 联动（屏 5）**：
   - 支持自定义低分 / 低血氧 / 高呼吸暂停阈值，点击告警记录直达该用户电子睡眠档案，支持一键将阈值下推至 Elasticsearch 全库检索与 UTF-8 CSV 导出。
6. **生产级安全与前端规范**：
   - 全业务接口受 JWT `LoginInterceptor` 保护，密码采用 `PBKDF2-HMAC-SHA256` 随机盐哈希（兼容历史 MD5 无感自动升级），敏感配置通过环境变量注入（详见 [.env.example](.env.example)）；前端遵循 [DESIGN.md](DESIGN.md)（Obsidian Minimal 规范，通过三端响应式核查）。

---

## 3. 项目目录结构

```plaintext
.
├── data/
│   └── smartwatch_sleep_dataset.csv # 19,962 条真实可穿戴睡眠监测数据集
├── docker/
│   ├── docker-compose.yml           # 3-DataNode HDFS + 2-Worker Spark + Hive + MySQL + ES
│   ├── hadoop.env                   # Hadoop 集群环境变量
│   ├── spark/Dockerfile             # 固化 pandas<3 与 pyspark2pmml 依赖的 Spark 镜像
│   └── spark-conf/                  # Spark 挂载的 core-site.xml / hive-site.xml
├── spark-apps/
│   ├── run_pipeline.py              # 8 步一体化 Spark ETL / 数仓 / ML / PMML / ES / MySQL 流水线
│   ├── mysql-connector-j-8.0.33.jar # MySQL JDBC 驱动
│   └── sleep_score_rf.pmml          # 最新导出的 PMML 随机森林模型
├── sleep-dashboard-backend/
│   ├── src/main/java/com/sleepdashboard/
│   │   ├── ai/                      # Function Calling + SSE 流式 AI 智能体
│   │   ├── auth/                    # JWT 鉴权与 PBKDF2 密码安全模块
│   │   ├── overview/                # 屏 1：总体睡眠健康大屏
│   │   ├── profile/                 # 屏 2：个人睡眠画像
│   │   ├── correlation/             # 屏 3：真实 SQL 人群切片与因子关联
│   │   ├── prediction/              # 屏 4：PMML 毫秒推理与 3D PCA 聚类
│   │   ├── search/                  # 屏 5：Elasticsearch 极速检索与管理员 CRUD
│   │   └── realtime/                # 屏 6：实时数仓监控概览与 ClickHouse 探活 (/api/realtime/overview)
│   ├── src/main/resources/models/sleep_score_rf.pmml
│   └── src/test/java/com/sleepdashboard/SecurityAndPmmlUnitTests.java
├── realtime/                        # 实时数仓 (Kafka/Flink/ClickHouse + CEP/抑制/LRU Lookup Join)
├── orchestration/                   # 离线数仓 DAG 编排 (Airflow 2.9 / DolphinScheduler 3.x)
├── olap/                            # ClickHouse 24.8 OLAP 加速层 DDL 与压测导入
├── hbase/                           # HBase 加盐预分区个人睡眠档案宽表设计
├── yarn/                            # Hadoop YARN 双模式资源调度配置
├── vue-frontend/                    # Vue 3 + Vite 5 + ECharts 5 / ECharts-GL 前端（含 Screen6Realtime）
├── docs/examples/                   # 示例数据载荷（sample_import_data.json）
├── scripts/start_project.bat        # Windows 快捷启动入口
├── .github/workflows/ci.yml         # GitHub Actions CI（JUnit + 23 项 Python 大数据单测 + Vite Build）
├── .env.example                     # 环境变量配置模板
├── API_SPEC.md                      # 完整前后端 REST & SSE 接口规范
├── DESIGN.md                        # Obsidian Minimal 前端设计规范
├── create_mysql_tables.sql          # MySQL 建表与默认管理员初始化脚本
├── run_pipeline.ps1                 # 一键提交 Spark 流水线并同步 PMML 模型
└── start_project.ps1                # Windows 一键启动脚本
```

---

## 4. 快速启动与复现

环境要求：**Docker Desktop (WSL2)**、**JDK 11**（兼容 Maven `1.8` 目标编译）、**Maven 3.6+**、**Node.js 18+**。

### 步骤一：启动大数据集群并初始化 MySQL
```bash
cd docker
docker compose up -d
```
```powershell
# 返回项目根目录导入建表脚本（默认写入管理员 root / 123456）
Get-Content -Path "create_mysql_tables.sql" -Raw -Encoding utf8 | docker exec -i mysql mysql -uroot -proot123 sleep_dashboard
```

### 步骤二：运行 Spark 分布式计算与 PMML 模型训练流水线
```powershell
.\run_pipeline.ps1
```
> 脚本会自动校验容器内 `pandas<3` 与 `pyspark2pmml` 依赖，附带 `--packages org.jpmml:pmml-sparkml:3.1.12` 提交全流程，并在完成后自动将 `sleep_score_rf.pmml` 同步至后端 `src/main/resources/models/`。

### 步骤三：启动 Spring Boot 后端 (:8888) 与 Vue 3 前端
```bash
# 可选：在根目录复制 .env.example 为 .env 并填入 LLM_API_KEY / LLM_BASE_URL / LLM_MODEL（与 FinSight-Agent 及 DEEPSEEK_* 通用）
# 未配置时自动走本地真实 MySQL + PMML 工具路由
cd sleep-dashboard-backend
mvn spring-boot:run
```
```bash
cd vue-frontend
npm install
npm run dev
```
- 接口文档：http://localhost:8888/swagger-ui.html （完整规范见 [API_SPEC.md](API_SPEC.md)）
- 默认管理员账号：`root` / `123456`；普通演示账号：数据集中任意 `user_id`（如 `user_00332`），默认密码 `123456`（首次登录自动注册并升级 PBKDF2 哈希）。

---

## 5. 自动化测试与 CI

```bash
# 后端安全、PMML 推理、真 SSE 流式与实时监控快照单测（6/6 通过）
cd sleep-dashboard-backend && mvn test

# 前端生产构建验证
cd vue-frontend && npm run build

# 实时数仓规则、DQ 分流、Watermark 迟到、CEP/抑制/Lookup Join 与 ClickHouse 攒批单测（10/10 通过）
pytest realtime/test_realtime_logic.py -v

# 10 万级事件流实时数仓压测基准（含重复/脏数据/迟到事件注入）
python realtime/benchmark_rt_dw.py --scale 5 --save-report

# 离线数仓 DAG 编排与 DQ 门禁单测（5/5 通过）
pytest orchestration/test_orchestration.py -v

# ClickHouse OLAP 建模与 CSV Schema 对齐单测（5/5 通过）
pytest olap/test_olap_schema.py -v

# HBase RowKey 加盐与 8 预分区均衡性单测（4/4 通过）
pytest hbase/test_hbase_design.py -v
```
仓库已配置 [.github/workflows/ci.yml](.github/workflows/ci.yml)，自动执行 Spring Boot JUnit 测试、24 项大数据 Python 单元测试与 Vue 生产构建。

---

## 6. 实时数仓架构（Kafka 3.8 KRaft + Apache Flink 1.19 + ClickHouse 24.8）

升级为完整分层**实时数仓（ODS → DWD → DWS → ADS + DLQ）**（独立启停不干扰离线栈，详见 [realtime/README.md](realtime/README.md)）：
- `docker/docker-compose.realtime.yml`：编排 **Kafka 3.8 KRaft**（自动初始化 `sleep_events` / `dwd_sleep_detail` / `dwd_sleep_dlq` / `dws_sleep_region_5m` / `sleep_alerts` 3 分区 Topic）+ **Flink 1.19** + **ClickHouse 24.8**（自动加载 `realtime/sql/clickhouse_realtime_dw.sql`）；
- `realtime/flink_sleep_job.py`：PyFlink 1.19 Table API / SQL 多路实时数仓作业，开启 `30s EXACTLY_ONCE` Checkpoint（`RETAIN_ON_CANCELLATION` / `min-pause=10s`）、Kafka Source `read_committed` + Sink `exactly-once` 2PC 事务、`5s` Event-Time **Watermark**、`source.idle-timeout=30s`、`state.ttl=1h`，内置 **JDBC `dim_user_profile` Temporal Lookup Join**（`PARTIAL` LRU 缓存）与 **`MATCH_RECOGNIZE` CEP**（10 分钟连续 ≥2 次高危升级 `CRITICAL_CEP` 至 `sleep_cep_alerts`）；
- `realtime/clickhouse_sink.py` + `realtime/sql/clickhouse_realtime_dw.sql`：按 `batch_size=500 / 2s` 微批 `JSONEachRow` 写入 ClickHouse `sleep_rt.rt_dwd_sleep_detail`（`ReplacingMergeTree + 90D TTL`）、`rt_dwd_sleep_cep_alerts`（CEP 重症升级明细）、`rt_dws_sleep_region_5m` 与 `rt_dwd_sleep_dlq`，并由物化视图 `mv_rt_dwd_to_ads` 自动增量物化小时级实时看板表 `rt_ads_region_realtime_kpi`（`AggregatingMergeTree`）；
- `realtime/core.py`（CEP / 告警防风暴 / Lookup Join）：
  - **`UserDimensionLookupCache`**：有界 LRU 维表缓存（Lookup Join），缓存命中率实测 **`97.9%`**（`93,169` hits / `2,000` misses）；
  - **`CepAlertTracker`**：10 分钟滑动窗内连续 `>= 2` 次高危事件自动升级为 `CRITICAL_CEP`；
  - **`AlertSuppressor`**：`900s` 冷却防风暴抑制，从 `13,950` 条单点候选收敛出 `8,181` 条 CEP 升级与 `5,792` 条静默抑制，最终写入 ADS 高危告警 **`8,158`** 条；
- `sleep-dashboard-backend/.../RealtimeController.java` + `vue-frontend/src/views/Screen6Realtime.vue`：新增 **`GET /api/realtime/overview`** 接口（默认对齐 `:18123` ClickHouse 探活与 Basic Auth 直查，`live_runtime_stats.json` 同步去重/LRU/EPS）与 **实时监控** 看板（`/screen6`），支持 `10s` 自动轮询，实测全指标守恒自洽（见上图 `nocturne-realtime-live.png`）；
- `realtime/alert_sink.py` + `realtime/sql/rt_sleep_alert.sql`：高危告警按 MD5 `alert_id` 幂等 Upsert 写 MySQL `rt_sleep_alert`；
- `realtime/benchmark_rt_dw.py`：**口径说明**——该脚本明确标注为 **`engine: python_reference_pipeline`**（单机 Python 参考流算子压测，镜像 Flink 1.19 Watermark/CEP/Lookup Join 语义，**不等于** Kafka+Flink 分布式集群真实吞吐）。实测注入 `102,875` 条事件：状态去重 `4,090` 条、DLQ 拦截脏数据 `2,055` 条（`spo2_out_of_bounds`）+ 超 Watermark 迟到 `1,561` 条（`late_behind_watermark`）、产出 `150` 个 5 分钟 DWS 窗口，ClickHouse 攒批将 9.5 万+ 写入合并为 `192` 次 HTTP 批写（`42.14 MB`），报告见 [realtime/benchmark_report.json](realtime/benchmark_report.json)。

---

## 7. 离线数仓 DAG 任务编排（Airflow 2.9 / DolphinScheduler 3.x）

将 8 步批处理流水线抽象为标准 **T+1 日调度 DAG**（每日 `02:00`，详见 [orchestration/README.md](orchestration/README.md)）：
- `orchestration/dag_spec.py`：10 节点拓扑唯一真值定义、Kahn 无环校验与 CSV **数据质量门禁**（行数 `>=19,000`、关键字段非空、睡眠分与血氧物理边界校验）；
- `orchestration/dags/nocturne_dw_daily_dag.py`：**Apache Airflow 2.9** DAG（含失败重试、超时控制、`on_failure_callback` 告警钩子与三路并行分支）；
- `orchestration/dolphinscheduler/nocturne_dw_workflow.json`：与 Airflow DAG 完全同构的 **DolphinScheduler 3.x** 工作流定义；
- `docker/docker-compose.airflow.yml`：独立轻量化 **Airflow 2.10**（`SequentialExecutor` + SQLite，Web UI `http://localhost:18080`）Compose 配置，已实测加载 `nocturne_dw_daily` 全部 10 节点（0 import error）且 `dq_dwd_gate` 实跑 `SUCCESS`。

---

## 8. ClickHouse 24.8 OLAP 加速层

新增独立 OLAP 建模与分析查询示例（详见 [olap/README.md](olap/README.md)，端口 `18123/19000` 避开 HDFS `9000`）：
- `olap/sql/clickhouse_ddl.sql`：`ReplacingMergeTree` 按月分区 + `LowCardinality` 低基数压缩 + `AggregatingMergeTree` 预聚合状态表与物化视图；
- `olap/sql/olap_queries.sql`：分位数统计（P50/P95）、2D 温湿度热力桶、`*Merge` 物化视图读取与高危筛查 4 条典型查询；
- `olap/load_csv_to_ch.py`：HTTP `TabSeparated` 批量导入脚本（`--dry-run --limit 2000` 实测校验 30 列 / `298,560` 字节载荷）。

---

## 9. HBase 个人睡眠档案宽表扩展

面向海量设备点查场景补充 **HBase** 预分区宽表设计（详见 [hbase/README.md](hbase/README.md)，当前 19,962 条演示数据仍由 MySQL 支撑）：
- `hbase/schema.hbase`：`sleep_ns:user_sleep_profile` 按 8 预分区（`01..07`）建表，拆分 `cf_metric` / `cf_physio` / `cf_env` 三列族并开启 `SNAPPY` 与 1 年 TTL；
- `hbase/rowkey.py`：`crc32` 加盐防热点 + `99999999 - yyyymmdd` 日期倒排 RowKey 编码，支持 `PrefixFilter` 倒序拉取最新睡眠档案。

---

## 10. YARN 双模式资源调度（不干扰 Standalone 日常开发）

`spark-apps/run_pipeline.py` 未写死 `.master(...)`，可直接切换至 **Hadoop 3.2.1 YARN**（详见 [yarn/README.md](yarn/README.md)）：
- `docker/docker-compose.yarn.yml`：叠加启动 `ResourceManager` + `NodeManager` + `HistoryServer`（复用同一套 HDFS 与 `bigdata-net`，关闭 WSL2 易误杀的 `vmem-check` 并限制 4096MB/2vCore）；
- `yarn/submit_yarn_cluster.sh`：以 `--master yarn --deploy-mode cluster` 提交同一份流水线（含 `memoryOverhead=384m`）。
