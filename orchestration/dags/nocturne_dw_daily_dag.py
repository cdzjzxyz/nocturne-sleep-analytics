# -*- coding: utf-8 -*-
"""
Apache Airflow 2.9 DAG: Nocturne 睡眠数仓 T+1 日调度流水线

调度周期：每日 02:00（UTC+8 业务口径，cron: 0 2 * * *）
编排拓扑：
  hdfs_upload -> hive_ddl_init -> ods_to_dwd_clean -> dq_dwd_gate
      dq_dwd_gate -> [dws_ads_agg, rf_pmml_train, kmeans_pca_3d]
      dws_ads_agg -> [es_bulk_sync, mysql_batch_sync]
      kmeans_pca_3d -> mysql_batch_sync
      rf_pmml_train -> pmml_sync_backend

说明：
- 默认通过 Spark 3.5 Standalone 提交任务；当以 `--step` 模式拆分执行时可直接并行化三路计算分支。
- 内置失败重试（retries=2, retry_delay=5min）、单任务超时（execution_timeout）与失败告警回调钩子。
"""

from __future__ import annotations

from datetime import datetime, timedelta
import logging
import os

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

logger = logging.getLogger(__name__)

SPARK_SUBMIT_BASE = (
    "docker exec -u root spark-master /opt/bitnami/spark/bin/spark-submit "
    "--master spark://spark-master:7077 "
    "--jars /opt/spark-apps/mysql-connector-j-8.0.33.jar "
    "--packages org.jpmml:pmml-sparkml:3.1.12 "
    "--conf spark.jars.ivy=/tmp/.ivy2 "
    "--conf spark.sql.warehouse.dir=hdfs://namenode:9000/user/hive/warehouse "
    "/opt/spark-apps/run_pipeline.py"
)

CSV_PATH = os.environ.get(
    "NOCTURNE_CSV_PATH", "/opt/airflow/data/smartwatch_sleep_dataset.csv"
)
PMML_SRC = os.environ.get("NOCTURNE_PMML_SRC", "/opt/spark-apps/sleep_score_rf.pmml")
PMML_DST = os.environ.get(
    "NOCTURNE_PMML_DST",
    "/opt/backend/src/main/resources/models/sleep_score_rf.pmml",
)


def _on_failure_alert(context: dict) -> None:
    """Webhook / 邮件告警钩子（生产环境可替换为企业微信或钉钉 Webhook）。"""
    ti = context.get("task_instance")
    dag_id = ti.dag_id if ti else "unknown"
    task_id = ti.task_id if ti else "unknown"
    exec_date = context.get("execution_date")
    logger.error(
        "[ALERT] DAG=%s TASK=%s EXEC_DATE=%s FAILED, please inspect Airflow logs.",
        dag_id,
        task_id,
        exec_date,
    )


def _dq_dwd_gate(**_context) -> None:
    """DWD 数据质量门禁：不达标时直接抛异常阻断下游聚合、训练与服务层写入。"""
    import sys

    sys.path.insert(0, "/opt/airflow/orchestration")
    from dag_spec import run_csv_dq_check

    report = run_csv_dq_check(CSV_PATH, min_rows=19000)
    logger.info("DQ Gate report: %s", report)
    if not report["passed"]:
        raise ValueError(f"DQ gate failed: {report}")


default_args = {
    "owner": "data-eng",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": _on_failure_alert,
}

with DAG(
    dag_id="nocturne_dw_daily",
    default_args=default_args,
    description="Nocturne 睡眠数仓 T+1 批处理调度（含 DWD 质量门禁与 PMML 同步）",
    schedule="0 2 * * *",
    start_date=datetime(2026, 4, 1),
    catchup=False,
    max_active_runs=1,
    tags=["nocturne", "spark", "hive", "dw", "t+1"],
) as dag:

    hdfs_upload = BashOperator(
        task_id="hdfs_upload",
        execution_timeout=timedelta(minutes=5),
        bash_command=f"echo '[STEP 1] Upload CSV to HDFS' && {SPARK_SUBMIT_BASE} --only-step 1",
    )

    hive_ddl_init = BashOperator(
        task_id="hive_ddl_init",
        execution_timeout=timedelta(minutes=10),
        bash_command=f"echo '[STEP 2] Init Hive ODS/DWD/DWS/ADS DDL' && {SPARK_SUBMIT_BASE} --only-step 2",
    )

    ods_to_dwd_clean = BashOperator(
        task_id="ods_to_dwd_clean",
        execution_timeout=timedelta(minutes=15),
        bash_command=f"echo '[STEP 3] Clean ODS -> DWD' && {SPARK_SUBMIT_BASE} --only-step 3",
    )

    dq_dwd_gate = PythonOperator(
        task_id="dq_dwd_gate",
        execution_timeout=timedelta(minutes=5),
        retries=1,
        python_callable=_dq_dwd_gate,
    )

    dws_ads_agg = BashOperator(
        task_id="dws_ads_agg",
        execution_timeout=timedelta(minutes=15),
        bash_command=f"echo '[STEP 4] Aggregate DWS & ADS' && {SPARK_SUBMIT_BASE} --only-step 4",
    )

    rf_pmml_train = BashOperator(
        task_id="rf_pmml_train",
        execution_timeout=timedelta(minutes=20),
        retries=1,
        bash_command=f"echo '[STEP 5] Train RF & Export PMML' && {SPARK_SUBMIT_BASE} --only-step 5",
    )

    kmeans_pca_3d = BashOperator(
        task_id="kmeans_pca_3d",
        execution_timeout=timedelta(minutes=15),
        retries=1,
        bash_command=f"echo '[STEP 6] KMeans & PCA 3D' && {SPARK_SUBMIT_BASE} --only-step 6",
    )

    es_bulk_sync = BashOperator(
        task_id="es_bulk_sync",
        execution_timeout=timedelta(minutes=10),
        bash_command=f"echo '[STEP 7] mapPartitions Bulk Sync ES' && {SPARK_SUBMIT_BASE} --only-step 7",
    )

    mysql_batch_sync = BashOperator(
        task_id="mysql_batch_sync",
        execution_timeout=timedelta(minutes=15),
        bash_command=f"echo '[STEP 8] Batch JDBC Sync MySQL (14 tables)' && {SPARK_SUBMIT_BASE} --only-step 8",
    )

    pmml_sync_backend = BashOperator(
        task_id="pmml_sync_backend",
        execution_timeout=timedelta(minutes=5),
        bash_command=f"cp -f {PMML_SRC} {PMML_DST} && ls -lh {PMML_DST}",
    )

    hdfs_upload >> hive_ddl_init >> ods_to_dwd_clean >> dq_dwd_gate
    dq_dwd_gate >> [dws_ads_agg, rf_pmml_train, kmeans_pca_3d]
    dws_ads_agg >> [es_bulk_sync, mysql_batch_sync]
    kmeans_pca_3d >> mysql_batch_sync
    rf_pmml_train >> pmml_sync_backend
