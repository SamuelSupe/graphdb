# API Map

适用于 **GGraphDB 2.8.1**；[发行验证](../release-checklist.md#281-qualification)与[版本边界](../naming-and-compatibility.zh-CN.md)。

[English](api-map.md)

这是面向用户的 endpoint 速查表，详细 schema 见
[../openapi.yaml](../openapi.yaml)。

## 系统

| 方法 | 路径 | 作用 |
| --- | --- | --- |
| `GET` | `/v1/health` | 进程存活、运行模式和 coordinator 状态；降级时仍返回 HTTP 200。 |
| `GET` | `/v1/readiness` | 流量就绪状态；本地磁盘不可写或 WAL 恢复未完成时返回 HTTP 503。 |
| `GET` | `/v1/metrics` | Prometheus 指标。 |
| `GET` | `/openapi.yaml` | OpenAPI 合同。 |
| `GET` | `/ui/` | 管理／合并监听器及 router 的内嵌双语控制台；数据监听器返回 404。 |
| `GET` | `/debug/pprof/` | 可选的仅管理 listener profiling 入口，默认关闭。 |
| `GET` | `/debug/pprof/profile?seconds=30` | 可选的仅管理 listener CPU profile。 |
| `GET` | `/debug/pprof/trace?seconds=1` | 可选的仅管理 listener execution trace。 |

## 租户生命周期

| 方法 | 路径 | 作用 |
| --- | --- | --- |
| `GET` | `/v1/tenants` | 列出租户；支持 ID 搜索和游标分页（`limit=1..200`、`q`、`cursor`）。 |
| `POST` | `/v1/tenants` | 创建租户。 |
| `GET` | `/v1/tenants/{tenant}` | 获取租户信息。 |
| `PUT` | `/v1/tenants/{tenant}` | 更新租户元数据。2.4.3默认在单机在线恢复缺失/损坏记录：优先保留有效副本的状态与字段，无有效副本但 manifest 有效且无生效中的 purge 标记时按 active 重建。Raft 缺失管理状态仍返回 `409 repair_required`。 |
| `DELETE` | `/v1/tenants/{tenant}` | 软删除租户。 |
| `POST` | `/v1/tenants/{tenant}/disable` | 禁止租户写入。 |
| `POST` | `/v1/tenants/{tenant}/enable` | 启用租户。 |
| `POST` | `/v1/tenants/{tenant}/purge` | 清理租户对象。 |
| `POST` | `/v1/tenants/{tenant}/clone` | 克隆租户。 |
| `POST` | `/v1/tenants/{tenant}/backup` | 启动备份任务。 |
| `POST` | `/v1/tenants/{tenant}/restore` | 启动恢复任务。 |
| `POST` | `/v1/tenants/{tenant}/restore-drill` | 启动恢复演练任务。 |

## 写入与采集

| 方法 | 路径 | 作用 |
| --- | --- | --- |
| `POST` | `/v1/commits` | 原子图变更提交。 |
| `POST` | `/v1/ingest/batches` | 采集批次写入，支持 `expected_version`、`failure_mode` 和 entity/edge `preconditions`；direct 模式返回终态 `200/207`，WAL 模式返回带 `writer_id` 和 本地状态 URL 的 durable `202`。 |
| `POST` | `/v1/imports` | 提交可恢复的 CSV 或 JSONL 批量导入。 |
| `GET` | `/v1/ingest/batches/{source}/{collector_id}/{batch_id}` | 活跃/已完成采集状态；WAL 状态在同一本地服务查询。 |
| `GET` | `/v1/ingest/collectors/{source}/{collector_id}` | 采集器状态。 |
| `GET` | `/v1/ingest/deadletters/{source}` | 列出死信。 |
| `POST` | `/v1/ingest/deadletters/{source}/replay` | 重放死信。 |
| `GET` | `/v1/source-policy` | 获取租户 source policy。 |
| `PUT` | `/v1/source-policy` | 更新租户 source policy。 |
| `PUT` | `/v1/relation-schemas/{relation_type}` | 创建或替换关系属性 schema。 |
| `DELETE` | `/v1/relation-schemas/{relation_type}` | 删除关系属性 schema。 |
| `GET` | `/v1/tenant-config` | 获取租户配置。 |
| `PUT` | `/v1/tenant-config` | 更新租户配置。 |
| `GET` | `/v1/tenant-usage` | 租户对象和字节用量。 |

## 读取与查询

| 方法 | 路径 | 作用 |
| --- | --- | --- |
| `GET` | `/v1/entities/{id}` | 按 ID 获取实体。 |
| `GET` | `/v1/entity-types` | 列出领域中立的实体类型。 |
| `GET` | `/v1/ci-types` | 通过 1.0 兼容路由列出实体类型。 |
| `GET` | `/v1/relation-types` | 列出关系类型。 |
| `GET` | `/v1/relation-schemas` | 列出关系属性 schema。 |
| `POST` | `/v1/query` | JSON Query DSL。 |
| `POST` | `/v1/query/stream` | JSON Query DSL NDJSON 流。 |
| `POST` | `/v1/query/graphql` | 执行带变量的 GraphQL document。 |
| `POST` | `/v1/query/gql` | 已弃用的 1.0 `FIND`/`MATCH` 文本 DSL。 |
| `POST` | `/v1/query/gql/stream` | 已弃用文本 DSL 的 NDJSON 流。 |
| `GET` | `/v1/queries/running` | 列出进程内运行中的查询。 |
| `DELETE` | `/v1/queries/running/{query_id}` | 取消运行中的查询。 |
| `GET` | `/v1/query/templates` | 列出保存的查询。 |
| `POST` | `/v1/query/templates` | 保存查询模板。 |
| `POST` | `/v1/query/templates/{name}/run` | 执行保存的查询。 |

`/v1/entity-types` 和 `/v1/ci-types` 使用轻量 Schema Catalog。未指定
`min_version` 时，接口返回进程内缓存或最近一次 compact 生成的 snapshot schema，
不会在请求路径中同步回放 commit tail。过期缓存会立即返回，并在后台从 snapshot
刷新。如果响应必须包含至少某个已提交版本，请传入 `min_version` 或
`X-GraphDB-Min-Version`；该权威读取路径可能回放 commit tail，因此开销更高。

## 扫描与导出

| 方法 | 路径 | 作用 |
| --- | --- | --- |
| `GET` | `/v1/entities` | 按 kind/source/shard 分页实体。 |
| `GET` | `/v1/entities/stream` | 以 NDJSON 流输出实体。 |
| `GET` | `/v1/edges` | 按 type/from/source/shard 分页边。 |
| `GET` | `/v1/edges/stream` | 以 NDJSON 流输出边。 |
| `GET` | `/v1/export/snapshot` | 内联返回当前 snapshot。 |
| `GET` | `/v1/export/snapshot/stream` | 流式返回 snapshot 行或 shard 引用。 |

## 任务与维护

| 方法 | 路径 | 作用 |
| --- | --- | --- |
| `GET` | `/v1/tasks` | 列出任务。 |
| `POST` | `/v1/tasks` | 启动任务。 |
| `GET` | `/v1/tasks/{task_id}` | 获取任务。 |
| `POST` | `/v1/tasks/{task_id}/cancel` | 取消任务。 |
| `POST` | `/v1/tasks/{task_id}/retry` | 重试任务。 |
| `POST` | `/v1/compact` | 同步 compact snapshot。 |
| `GET` | `/v1/indexes` | 获取索引目录。 |
| `POST` | `/v1/indexes` | 创建二级索引并启动重建。 |
| `GET` | `/v1/indexes/definitions` | 列出索引定义。 |
| `DELETE` | `/v1/indexes/definitions/{name}` | 删除索引并启动重建。 |
| `GET` | `/v1/indexes/health` | 索引健康状态。 |
| `GET` | `/v1/indexes/tasks/{task_id}` | 兼容旧索引任务查询。 |
| `POST` | `/v1/indexes/rebuild` | 重建索引。 |
| `GET` | `/v1/control/integrity-audit` | 全链完整性审计。 |
| `POST` | `/v1/control/recover` | 恢复孤儿 commit。 |
| `POST` | `/v1/control/repair` | repair dry-run/apply。 |
| `POST` | `/v1/control/cleanup-commits` | 清理过期 commit。 |
| `POST` | `/v1/control/gc` | 支持 checkpoint/dry-run 的 GC。 |

## 本地运行状态控制

| 方法 | 路径 | 作用 |
| --- | --- | --- |
| `GET` | `/v1/control/writer-lease` | 查看本地 writer 代次/隔离记录。 |
| `GET` | `/v1/control/reader-freshness` | reader 新鲜度报告。 |
| `GET` | `/v1/control/reader-lag` | freshness 兼容别名。 |
| `GET` | `/v1/control/reader-fleet-readiness` | 本地进程 reader 状态的兼容报告，不发现其他实例。 |
| `GET` | `/v1/control/reader-traffic-gate` | 部署检查使用的流量闸门结果。 |
