#!/usr/bin/env bash
# Nocturne Spark Pipeline - YARN Cluster Mode Submit Script
# 说明：与 Standalone 复用完全同一份 spark-apps/run_pipeline.py，零业务代码分叉。
# 前置：已启动 docker compose -f docker/docker-compose.yml -f docker/docker-compose.yarn.yml up -d

set -euo pipefail

DEPLOY_MODE="${DEPLOY_MODE:-cluster}"
DRIVER_MEM="${DRIVER_MEM:-1g}"
EXECUTOR_MEM="${EXECUTOR_MEM:-1g}"
EXECUTOR_OVERHEAD="${EXECUTOR_OVERHEAD:-384m}"
NUM_EXECUTORS="${NUM_EXECUTORS:-2}"

echo "[INFO] Submitting Nocturne pipeline to YARN (deploy-mode=${DEPLOY_MODE})..."

docker exec -u root -i spark-master /opt/bitnami/spark/bin/spark-submit \
  --master yarn \
  --deploy-mode "${DEPLOY_MODE}" \
  --num-executors "${NUM_EXECUTORS}" \
  --executor-cores 1 \
  --driver-memory "${DRIVER_MEM}" \
  --executor-memory "${EXECUTOR_MEM}" \
  --conf "spark.yarn.executor.memoryOverhead=${EXECUTOR_OVERHEAD}" \
  --conf "spark.yarn.submit.waitAppCompletion=true" \
  --conf "spark.sql.shuffle.partitions=4" \
  --conf "spark.sql.warehouse.dir=hdfs://namenode:9000/user/hive/warehouse" \
  --conf "spark.jars.ivy=/tmp/.ivy2" \
  --jars /opt/spark-apps/mysql-connector-j-8.0.33.jar \
  --packages org.jpmml:pmml-sparkml:3.1.12 \
  /opt/spark-apps/run_pipeline.py

echo "[OK] YARN job finished. Check ResourceManager UI: http://localhost:8088"
