# Nocturne YARN 双模式资源调度（不干扰 Standalone 日常开发）

本目录提供 **Hadoop 3.2.1 YARN** 叠加配置（`ResourceManager` + `NodeManager` + `HistoryServer`），与现有 `spark-apps/run_pipeline.py` **100% 同源复用**，零业务代码分叉。

## 1. 启动与提交

```bash
# 叠加启动 YARN（复用同一套 HDFS 与 bigdata-net，不重复存数据）
docker compose -f docker/docker-compose.yml -f docker/docker-compose.yarn.yml up -d

# 以 YARN cluster 模式提交 Spark 流水线
bash yarn/submit_yarn_cluster.sh
```

- ResourceManager Web UI：`http://localhost:8088`
- NodeManager Web UI：`http://localhost:8042`
- HistoryServer Web UI：`http://localhost:8188`

## 2. 关键防坑参数（单机 Docker / WSL2）

| 参数 | 配置 | 作用 |
|---|---|---|
| `yarn.nodemanager.resource.memory-mb` | `4096` | 限制单机 YARN 内存预算，防止吃满 WSL2 |
| `yarn.nodemanager.vmem-check-enabled` | `false` | 避免 Linux/Docker 下虚存膨胀导致 Container 被误杀 |
| `spark.yarn.executor.memoryOverhead` | `384m` | 为 PySpark Python 子进程与堆外内存预留安全空间 |
| `--deploy-mode` | `cluster` | Driver 运行于 ApplicationMaster，避免客户端断连影响任务 |

> **说明**：日常开发与 81.6s 实测基线仍使用轻量 Spark Standalone 模式；本叠加栈用于生产对齐与 YARN `cluster` 模式演示，完整 Docker YARN 容器未在本会话中启动执行。
