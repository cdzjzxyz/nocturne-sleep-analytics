# -*- coding: utf-8 -*-
"""
Canonical DAG specification and pure-Python quality gates for Nocturne DW.
Zero Airflow runtime dependency so topology & DQ rules can be unit-tested offline.
"""

from __future__ import annotations

import csv
import json
from collections import deque
from pathlib import Path
from typing import Dict, List, Set, Tuple

DAG_ID = "nocturne_dw_daily"
SCHEDULE_CRON_AIRFLOW = "0 2 * * *"
SCHEDULE_CRON_DS = "0 0 2 * * ? *"
DEFAULT_RETRIES = 2
RETRY_DELAY_MINUTES = 5

# Logical task graph matching spark-apps/run_pipeline.py + DQ gate + PMML sync.
# After DWD cleaning and DQ gate, three independent compute branches can fan out in parallel.
TASKS: List[Dict[str, object]] = [
    {
        "task_id": "hdfs_upload",
        "step_ref": "STEP 1: 上传 CSV 至 HDFS",
        "owner": "data-eng",
        "timeout_min": 5,
        "retries": 2,
        "description": "上传原始可穿戴睡眠 CSV 至 HDFS /tmp 目录（三副本）",
    },
    {
        "task_id": "hive_ddl_init",
        "step_ref": "STEP 2: 初始化 Hive 四层表结构",
        "owner": "data-eng",
        "timeout_min": 10,
        "retries": 2,
        "description": "初始化 sleep_dw 库及 ODS/DWD/DWS/ADS 四层表结构",
    },
    {
        "task_id": "ods_to_dwd_clean",
        "step_ref": "STEP 3: ODS -> DWD 真实清洗转换",
        "owner": "data-eng",
        "timeout_min": 15,
        "retries": 2,
        "description": "执行去重、物理边界校验、四阶段时长归一化并写入 DWD",
    },
    {
        "task_id": "dq_dwd_gate",
        "step_ref": None,
        "owner": "data-eng",
        "timeout_min": 5,
        "retries": 1,
        "description": "数据质量门禁：校验行数>=19000、关键字段非空、睡眠分与血氧边界合法",
    },
    {
        "task_id": "dws_ads_agg",
        "step_ref": "STEP 4: DWS & ADS 多维指标聚合",
        "owner": "data-eng",
        "timeout_min": 15,
        "retries": 2,
        "description": "生成 DWS 宽表与 ADS 区域/画像/因子关联指标",
    },
    {
        "task_id": "rf_pmml_train",
        "step_ref": "STEP 5: 随机森林建模与 PMML 导出",
        "owner": "data-eng",
        "timeout_min": 20,
        "retries": 1,
        "description": "PySpark RandomForestRegressor 训练并导出 sleep_score_rf.pmml",
    },
    {
        "task_id": "kmeans_pca_3d",
        "step_ref": "STEP 6: KMeans 聚类与 PCA 3D",
        "owner": "data-eng",
        "timeout_min": 15,
        "retries": 1,
        "description": "KMeans 人群分群与 3D PCA 降维坐标计算",
    },
    {
        "task_id": "es_bulk_sync",
        "step_ref": "STEP 7: mapPartitions 分布式同步 ES",
        "owner": "data-eng",
        "timeout_min": 10,
        "retries": 2,
        "description": "Spark rdd.mapPartitions 批量写入 Elasticsearch sleep_records",
    },
    {
        "task_id": "mysql_batch_sync",
        "step_ref": "STEP 8: 批量重写同步 MySQL",
        "owner": "data-eng",
        "timeout_min": 15,
        "retries": 2,
        "description": "JDBC rewriteBatchedStatements 批量同步 14 张业务表至 MySQL",
    },
    {
        "task_id": "pmml_sync_backend",
        "step_ref": None,
        "owner": "data-eng",
        "timeout_min": 5,
        "retries": 2,
        "description": "将最新 sleep_score_rf.pmml 同步至 Spring Boot resources/models/",
    },
]

EDGES: List[Tuple[str, str]] = [
    ("hdfs_upload", "hive_ddl_init"),
    ("hive_ddl_init", "ods_to_dwd_clean"),
    ("ods_to_dwd_clean", "dq_dwd_gate"),
    ("dq_dwd_gate", "dws_ads_agg"),
    ("dq_dwd_gate", "rf_pmml_train"),
    ("dq_dwd_gate", "kmeans_pca_3d"),
    ("dws_ads_agg", "es_bulk_sync"),
    ("dws_ads_agg", "mysql_batch_sync"),
    ("kmeans_pca_3d", "mysql_batch_sync"),
    ("rf_pmml_train", "pmml_sync_backend"),
]


def get_task_ids() -> Set[str]:
    return {str(t["task_id"]) for t in TASKS}


def topological_sort(
    nodes: Set[str] | None = None, edges: List[Tuple[str, str]] | None = None
) -> List[str]:
    """Return topological order using Kahn's algorithm; raises ValueError on cycles or bad edges."""
    node_set = get_task_ids() if nodes is None else set(nodes)
    edge_list = EDGES if edges is None else list(edges)

    indegree: Dict[str, int] = {n: 0 for n in node_set}
    adj: Dict[str, List[str]] = {n: [] for n in node_set}

    for src, dst in edge_list:
        if src not in node_set or dst not in node_set:
            raise ValueError(f"Edge references unknown task: {src} -> {dst}")
        adj[src].append(dst)
        indegree[dst] += 1

    queue = deque(sorted(n for n, deg in indegree.items() if deg == 0))
    order: List[str] = []
    while queue:
        cur = queue.popleft()
        order.append(cur)
        for nxt in sorted(adj[cur]):
            indegree[nxt] -= 1
            if indegree[nxt] == 0:
                queue.append(nxt)

    if len(order) != len(node_set):
        raise ValueError("Cycle detected in DAG definition")
    return order


def run_csv_dq_check(csv_path: str | Path, min_rows: int = 19000) -> Dict[str, object]:
    """Validate raw/staging sleep dataset against core data-quality rules."""
    path = Path(csv_path)
    total_rows = 0
    null_key_rows = 0
    invalid_score_rows = 0
    invalid_spo2_rows = 0

    with path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        required = {"user_id", "date_recorded", "sleep_score", "spo2_min_pct"}
        missing = required - set(reader.fieldnames or [])
        if missing:
            raise ValueError(f"Missing required columns: {sorted(missing)}")

        for row in reader:
            total_rows += 1
            uid = (row.get("user_id") or "").strip()
            dt = (row.get("date_recorded") or "").strip()
            if not uid or not dt:
                null_key_rows += 1
                continue

            try:
                score = float(row["sleep_score"])
                if not (0.0 <= score <= 100.0):
                    invalid_score_rows += 1
            except (TypeError, ValueError):
                invalid_score_rows += 1

            try:
                spo2 = float(row["spo2_min_pct"])
                if not (50.0 <= spo2 <= 100.0):
                    invalid_spo2_rows += 1
            except (TypeError, ValueError):
                invalid_spo2_rows += 1

    passed = (
        total_rows >= min_rows
        and null_key_rows == 0
        and invalid_score_rows == 0
        and invalid_spo2_rows == 0
    )
    return {
        "passed": passed,
        "total_rows": total_rows,
        "null_key_rows": null_key_rows,
        "invalid_score_rows": invalid_score_rows,
        "invalid_spo2_rows": invalid_spo2_rows,
    }


def load_timing_report(report_path: str | Path) -> Dict[str, object]:
    return json.loads(Path(report_path).read_text(encoding="utf-8"))
