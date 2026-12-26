# Nocturne 个人睡眠档案宽表（HBase 预分区扩展）

本目录补充 **HBase** 宽表点查与前缀扫描设计，用于演示高并发可穿戴设备数据在海量规模下如何避免 RegionServer 热点并实现 **毫秒级个人档案倒序拉取**（当前 19,962 条演示数据仍由 MySQL 直接支撑，避免过度设计）。

## 1. RowKey 与预分区设计

```plaintext
RowKey = <salt:02d>_<user_id>_<99999999 - yyyymmdd>
示例：   05_user_00332_79759596   (2024-04-03)
```

- **防热点加盐（Salting）**：`salt = crc32(user_id) % 8`，对应 `schema.hbase` 中的 8 个预分区 `SPLITS => ['01'..'07']`。实测 2,000 个真实用户均匀分布在全部 8 个分桶中（`max/min < 1.5`）。
- **日期倒排前缀扫描**：`99999999 - yyyymmdd` 让同一用户最新记录排在最前，屏 2 个人档案只需 `PrefixFilter` 扫码 `05_user_00332_` 即可 O(k) 返回最新 N 天睡眠记录。
- **列族拆分**：按查询热度拆分为 `cf_metric`（核心指标）、`cf_physio`（生理信号）、`cf_env`（环境与压力），均开启 `SNAPPY` 压缩与 `TTL = 365 天`。

## 2. 离线验证

```bash
pytest hbase/test_hbase_design.py -v
```

## 3. 可选本地启动

```bash
docker compose -f docker/docker-compose.hbase.yml up -d
# 进入容器建表: docker exec -it nocturne-hbase hbase shell /opt/hbase-init/schema.hbase
```
