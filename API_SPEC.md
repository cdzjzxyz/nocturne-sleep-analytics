# Nocturne 睡眠健康平台接口文档 (API_SPEC)

- **服务地址**：`http://localhost:8888`（开发态由 Vite `/api` 代理转发）
- **Swagger UI**：`http://localhost:8888/swagger-ui.html`
- **鉴权规范**：除 `/api/auth/login` 与 `/api/auth/register` 外，所有业务接口均由 `LoginInterceptor` 校验请求头 `Authorization: Bearer <JWT>`，未登录或令牌失效返回 `401`。
- **统一响应体**（SSE 流式接口除外）：
```json
{ "code": 200, "message": "success", "data": ... }
```

---

## 一、鉴权模块 (`/api/auth`)

| 方法 | 路径 | 说明 |
| :--- | :--- | :--- |
| `POST` | `/api/auth/login` | 登录并返回 JWT Token（支持 `root/123456` 管理员及 `dwd_sleep_detail` 中任意 `user_id` + `123456` 自动建号登录） |
| `POST` | `/api/auth/register` | 注册新用户（PBKDF2-HMAC-SHA256 随机盐哈希存储） |
| `GET` | `/api/auth/info` | 获取当前登录用户信息（`id`, `username`, `nickname`, `avatar`） |
| `POST` | `/api/auth/update-password` | 修改当前用户密码（`oldPassword`, `newPassword`） |

---

## 二、屏 1：总体睡眠健康大屏 (`/api/screen1`)

### `GET /api/screen1/overview`
一次性返回全量真实 KPI、年度风险趋势、月度趋势、地域分布、年龄睡眠阶段结构与监测设备占比。

响应 `data` 示例（基于最新未篡改 Spark 流水线产出）：
```json
{
  "kpi": {
    "avgSleepScore": 57.86,
    "avgDurationMinutes": 449.2,
    "insomniaRatioPct": 19.05,
    "highApneaRiskCnt": 184,
    "totalRecordCnt": 19962
  },
  "yearlyTrend": [{ "yearRecorded": 2024, "avgSleepScore": 57.9, "insomniaRatioPct": 2.1, "highApneaRiskCnt": 110 }],
  "monthlyTrend": [{ "yearRecorded": 2025, "monthRecorded": 10, "avgSleepScore": 58.2, "avgEfficiencyPct": 93.4 }],
  "regionSummary": [{ "region": "亚洲", "avgSleepScore": 57.9, "avgDurationMinutes": 449.5, "userCnt": 520 }],
  "ageStageBreakdown": [{ "ageBucket": "18-30", "avgDeepPct": 17.8, "avgLightPct": 52.1, "avgRemPct": 20.4, "avgAwakePct": 9.7 }],
  "deviceShare": [{ "deviceModel": "AlphaWatch X1", "cnt": 5090, "pct": 25.5 }]
}
```

---

## 三、屏 2：个人睡眠画像 (`/api/profile`)

### `GET /api/profile/detail?targetUserId={user_id}`
查询当前用户的生理画像、核心睡眠指标均值、近 10 次历史趋势及个性化建议。
- `root` 管理员可通过 `targetUserId` 切换查看任意受检者（支持 `user_00332` 或简写数字 `332`）；普通用户仅可查看自身画像。

### `POST /api/profile/update`
更新当前用户的基础画像信息（性别、年龄、BMI、地区、设备型号等）。

---

## 四、屏 3：生活与环境因素关联分析 (`/api/screen3`)

### `GET /api/screen3/overview`
支持按真实人群切片参数动态查询 MySQL（全为 `all` 时命中 `ads_*` 预聚合表，任意切片激活时对 `dwd_sleep_detail` 实时执行参数化 SQL 聚合与 10×10 皮尔逊相关矩阵计算）：
- Query 参数：`gender`（`all | male | female`）、`ageGroup`（`all | young | middle | senior`）、`bmiGroup`（`all | normal | overweight`）

响应 `data` 结构：
```json
{
  "sampleCount": 19962,
  "correlationMatrix": [{ "featureX": "stress_score", "featureY": "sleep_score", "corrValue": -0.4888 }],
  "temperatureEfficiency": [{ "tempBucket": "18-20", "avgEfficiencyPct": 93.37, "recordCnt": 1213 }],
  "activityLatency": [{ "activityGroup": "无睡前运动", "avgSleepLatencyMinutes": 9.33, "recordCnt": 1914 }],
  "comfortMatrix": [{ "tempBucket": "18-20℃", "humBucket": "40-50%", "avgEfficiencyPct": 93.41, "recordCnt": 312 }]
}
```

### `GET /api/screen3/snore-apnea-bubble`
基于 `dwd_sleep_detail` 按确定性哈希均匀抽样返回打鼾-血氧-呼吸暂停明细气泡（支持同样的人群切片参数），确保覆盖完整 `0–59` 风险区间：
- Query 参数：`page`（默认 `1`）、`size`（默认 `500`，上限 `1000`）、`gender`、`ageGroup`、`bmiGroup`

---

## 五、屏 4：智能预测与诊断预警 (`/api/screen4`)

### `POST /api/screen4/predict`
调用内存预热的 JPMML `RandomForestRegressor` 执行毫秒级实时预测。
请求体：
```json
{
  "stepCountDay": 6000, "caffeineMg": 100, "alcoholUnits": 0,
  "screenTimeBeforeBedMin": 60, "stressScore": 40, "activityBeforeBedMin": 20,
  "roomTemperatureC": 21, "ambientNoiseDb": 35, "bedtimeConsistencyStdMin": 28,
  "napDurationMinutes": 0, "age": 35, "bmi": 22.5
}
```
响应示例：`{ "predictedSleepScore": 56.93, "modelName": "RandomForestRegressor" }`

### `GET /api/screen4/feature-importance`
返回随机森林 12 维特征真实重要性（按 `importance` 降序，`stress_score` 约 `77.97%`）。

### `GET /api/screen4/model-metrics`
返回最新训练评估指标（`RMSE = 4.6694`，`R² = 0.2300`，`featureCount = 12`）。

### `GET /api/screen4/cluster`
返回 K-Means (`K=3`) + PCA 3D 降维散点坐标及各簇真实统计均值（`clusterLabel` 由 Spark 流水线自动写入）。

---

## 六、屏 5：极速检索与高危日志明细 (`/api/screen5`)

| 方法 | 路径 | 权限 | 说明 |
| :--- | :--- | :--- | :--- |
| `POST` | `/api/screen5/search` | 登录用户 | Elasticsearch 多条件极速检索（`userId`, `gender`, `region`, `deviceModel`, `ageMin/Max`, `sleepScoreMin/Max`, `snoreEventsMin/Max`, `bmiMin/Max`, `insomniaFlag`, `medicationFlag`, 分页与排序）及全库聚合统计 |
| `GET` | `/api/screen5/range-limits` | 登录用户 | 查询 ES 索引各数值字段的真实最小值与最大值 |
| `POST` | `/api/screen5/import` | 仅 `root` | 批量导入记录至 Elasticsearch（非管理员返回 `403`） |
| `PUT` | `/api/screen5/update` | 仅 `root` | 更新单条 ES 监测记录 |
| `DELETE` | `/api/screen5/delete` | 仅 `root` | 删除单条记录（Query：`userId`, `dateRecorded`） |
| `POST` | `/api/screen5/batch-delete` | 仅 `root` | 批量删除多条 ES 记录 |

---

## 七、AI 智能诊断助手 (`/api/ai`)

支持 Function Calling（注册 `get_cohort_sleep_overview`、`get_user_sleep_profile`、`predict_sleep_score_pmml` 3 个业务工具，最多 3 轮熔断）、6 轮上下文记忆及无密钥时的本地真实数据工具路由降级。

### `POST /api/ai/chat`
同步问答接口，请求体：
```json
{
  "message": "若压力降至 20、屏幕时间 30 分钟，PMML 预测得分是多少？",
  "history": [{ "role": "user", "content": "..." }, { "role": "assistant", "content": "..." }]
}
```

### `POST /api/ai/chat/stream`
SSE 流式推送接口（`Content-Type: text/event-stream`），请求体同 `/api/ai/chat`，依次推送以下事件：
- `event: trace` — 每次工具调用记录，如 `{"tool":"predict_sleep_score_pmml","label":"PMML 实时预测","latencyMs":62}`
- `event: token` — 增量文本片段 `{"delta":"..."}`
- `event: done` — 完成元信息 `{"mode":"deepseek_tool_calling|local_tool_router","latencyMs":85}`
- `event: error` — 异常提示 `{"message":"..."}`

---

## 八、屏 6：实时数仓流监测 (`/api/realtime`)

### `GET /api/realtime/overview`
读取 `realtime/benchmark_report.json`（可通过环境变量 `REALTIME_BENCHMARK_PATH` 覆盖），并对 ClickHouse（`CLICKHOUSE_PING_URL`，默认 `http://localhost:8123/ping`）执行 `200ms` 存活探测。当 ClickHouse 在线且 `sleep_rt.rt_dws_sleep_region_5m` 非空时自动以 `500ms` 超时直查实时窗口、CEP 计数与 DLQ 分布（`data_source_mode: "clickhouse_live"`），否则透明回退快照（`clickhouse_reachable_with_snapshot` / `reference_snapshot`）。

响应 `data` 字段说明（`engine` 诚实标注参考算子来源，未找到报告文件时返回 `report_loaded: false` 的安全默认值）：
```json
{
  "engine": "python_reference_pipeline",
  "engine_note": "单机 Python 参考流算子压测（镜像 Flink 1.19 Watermark/CEP/Lookup Join 语义）；集群吞吐需在 Kafka+Flink+ClickHouse 容器环境实测",
  "report_loaded": true,
  "clickhouse_connected": false,
  "clickhouse_probe_target": "localhost:8123",
  "data_source_mode": "reference_snapshot",
  "total_events_in": 102875,
  "dwd_valid_events": 95169,
  "duplicate_events_dropped": 4090,
  "dlq_dirty_intercepted": 2055,
  "dlq_late_intercepted": 1561,
  "dlq_reason_counts": {
    "spo2_out_of_bounds": 2055,
    "late_behind_watermark": 1561
  },
  "dws_5min_windows_emitted": 150,
  "raw_alert_candidates": 13950,
  "cep_critical_alerts": 8181,
  "alerts_suppressed": 5792,
  "ads_high_risk_alerts": 8158,
  "lookup_cache_hits": 93169,
  "lookup_cache_misses": 2000,
  "lookup_cache_hit_rate_pct": 97.9,
  "throughput_events_per_sec": 63030.0,
  "avg_per_event_latency_ms": 0.0159,
  "clickhouse_batch_size": 500,
  "clickhouse_http_batches": 192,
  "clickhouse_payload_mb": 42.14,
  "dws_sample_windows": [{ "window_start": "2026-06-01 22:00:00", "window_end": "2026-06-01 22:05:00", "region": "亚洲", "device_model": "AlphaWatch X1", "event_count": 1023, "unique_users": 435, "avg_sleep_score": 57.84, "avg_spo2_min": 96.12, "avg_stress_score": 34.88, "high_risk_count": 128, "high_risk_rate_pct": 12.51 }]
}
```
