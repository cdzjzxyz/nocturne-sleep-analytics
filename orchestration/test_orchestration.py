# -*- coding: utf-8 -*-
"""Offline unit tests for Nocturne Airflow/DolphinScheduler orchestration & DQ gates."""

import json
import py_compile
import sys
from pathlib import Path

ORCH_DIR = Path(__file__).resolve().parent
if str(ORCH_DIR) not in sys.path:
    sys.path.insert(0, str(ORCH_DIR))

from dag_spec import (
    EDGES,
    TASKS,
    get_task_ids,
    load_timing_report,
    run_csv_dq_check,
    topological_sort,
)

ROOT = ORCH_DIR.parent


def test_dag_topology_is_acyclic_and_complete():
    order = topological_sort()
    assert len(order) == len(TASKS) == 10
    assert order[0] == "hdfs_upload"
    assert order.index("dq_dwd_gate") < order.index("dws_ads_agg")
    assert order.index("dq_dwd_gate") < order.index("rf_pmml_train")
    assert order.index("dq_dwd_gate") < order.index("kmeans_pca_3d")
    assert order.index("dws_ads_agg") < order.index("es_bulk_sync")
    assert order.index("dws_ads_agg") < order.index("mysql_batch_sync")
    assert order.index("kmeans_pca_3d") < order.index("mysql_batch_sync")
    assert order.index("rf_pmml_train") < order.index("pmml_sync_backend")


def test_airflow_dag_file_compiles_cleanly():
    dag_file = ROOT / "orchestration" / "dags" / "nocturne_dw_daily_dag.py"
    assert dag_file.exists()
    py_compile.compile(str(dag_file), doraise=True)


def test_dolphinscheduler_workflow_matches_canonical_dag():
    ds_file = ROOT / "orchestration" / "dolphinscheduler" / "nocturne_dw_workflow.json"
    data = json.loads(ds_file.read_text(encoding="utf-8"))

    code_to_name = {t["code"]: t["name"] for t in data["taskDefinitionList"]}
    assert set(code_to_name.values()) == get_task_ids()

    ds_edges = {
        (code_to_name[r["preTaskCode"]], code_to_name[r["postTaskCode"]])
        for r in data["processTaskRelationList"]
        if r["preTaskCode"] != 0
    }
    assert ds_edges == set(EDGES)

    # Confirm DolphinScheduler graph is also acyclic
    order = topological_sort(set(code_to_name.values()), list(ds_edges))
    assert len(order) == len(TASKS)


def test_timing_report_covers_all_spark_steps():
    report = load_timing_report(ROOT / "spark-apps" / "pipeline_timing_report.json")
    step_names = {s["step"] for s in report["steps"]}
    expected_refs = {t["step_ref"] for t in TASKS if t["step_ref"] is not None}
    assert expected_refs == step_names
    assert report["total_seconds"] > 0


def test_real_dataset_passes_dq_dwd_gate():
    csv_path = ROOT / "data" / "smartwatch_sleep_dataset.csv"
    assert csv_path.exists()
    dq = run_csv_dq_check(csv_path, min_rows=19000)
    assert dq["passed"] is True, f"DQ failed: {dq}"
    assert dq["null_key_rows"] == 0
    assert dq["invalid_score_rows"] == 0
    assert dq["invalid_spo2_rows"] == 0
