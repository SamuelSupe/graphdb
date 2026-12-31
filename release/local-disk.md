# GGraphDB v2.9.0

- 配置与运行时泛化：移除维护 GC 的硬编码 250ms 截断，统一 inode 压力调节、WAL 合并窗口、显式 `GRAPHDB_INSTANCE_ID`、分片 `https://` 对端源及 Raft 滚动升级协议上限校验，并通过结构化哨兵错误替换跨层错误字符串匹配。
- 通用图模型与查询增强：保留 `cmdb-v1` 默认 schema preset 兼容 2.x 的同时，支持 `GRAPHDB_DEFAULT_SCHEMA_PRESET=none` 与租户创建期自选 `schema_preset`、可配置来源治理模式（`reconciliation`/`minimal`）、双向去重邻居查询（`out`/`in`/`both`）、可配置查询上限与超限拒绝开关（`GRAPHDB_QUERY_CLAMP_OVERSIZED`）、动态类型化 GraphQL（`GET /v1/query/graphql/schema` 与 `?schema=typed`）以及增量淘汰的图读缓存与 Router 代理池。
- 安全与集群弹性：设置 `GRAPHDB_AUTH_TOKEN` 但未配置 `GRAPHDB_ADMIN_TOKEN` 时管理路由默认 fail-closed（兼容旧行为可显式开启 `GRAPHDB_ALLOW_AUTH_TOKEN_FOR_ADMIN=true`）；新增多令牌轮换、CORS/浏览器写入策略配置与 `GET /v1/capabilities` 能力发现；支持单节点/多奇数节点 Raft 拓扑、按体积缩放的快照传输超时、显式内联快照消息头（兼容旧 wire tag）、可插拔分片调度策略以及 S3 备份、可观测性、控制台、CLI 与 Python SDK 的可配置化。
- 修复单机并发 direct 提交在首次初始化租户元数据与 manifest 时的无锁 TOCTOU 竞争。

Version 2.9.0 generalizes hardcoded operational limits, CMDB/Kodo domain presets,
query/cache/router bounds, Raft/sharding topologies, observability/backup
settings, and HTTP security controls while maintaining 2.x compatibility
defaults. It also adds dynamic schema-typed GraphQL, bidirectional distinct
neighbors, `GET /v1/capabilities`, multi-token rotation, typed sentinel errors
across subsystems, and a fix for a concurrent tenant-initialization race.

## 运行边界

大图重启时，已就绪的进程仍会按需加载租户图和索引。放入全量流量前检查代表性查询的延迟。
持续写入和维护重叠时，持久索引可能落后于已发布图版本。可通过 `GET /v1/indexes/health` 检查追赶进度。
依赖较长重试周期的单机采集器应按实际窗口配置[回执保留期](https://github.com/SamuelSupe/graphdb/blob/v2.9.0/docs/user/write-ingest.zh-CN.md#成功批次回执的保留期)。

Process readiness checks local storage. Large tenants warm their graph and index
caches on demand. Validate representative query latency before restoring full
traffic. During sustained writes and maintenance, persisted indexes can lag the
published graph version. Use `GET /v1/indexes/health` to check catch-up progress.

## 升级

单机升级前备份完整运行状态，停止旧进程，再用新二进制打开兼容的数据目录。回退时从升级前的备份恢复到独立目录。若部署仅设置了 `GRAPHDB_AUTH_TOKEN` 而未设置 `GRAPHDB_ADMIN_TOKEN`，自 2.9.0 起管理端点默认不再回退接受普通数据令牌（fail-closed）；请配置独立的 `GRAPHDB_ADMIN_TOKEN`，或在过渡期显式设置 `GRAPHDB_ALLOW_AUTH_TOKEN_FOR_ADMIN=true`。Raft 集群按已验收的版本组合滚动升级，并保留已配置的协议。混部期间关闭平铺写入、增量合包和回执清理，全部副本升级并追平后再启用这些功能和条件实体写入。租户分片部署还需逐个摘流并替换 Router。升级后检查就绪状态和代表性读写。[部署和升级](https://github.com/SamuelSupe/graphdb/blob/v2.9.0/docs/user/release-deployment.zh-CN.md) · [Raft 滚动升级](https://github.com/SamuelSupe/graphdb/blob/v2.9.0/docs/raft-rolling-upgrade.zh-CN.md)

Raft 默认使用协议 1。协议 15 为新提交标记合并语义，在全部相关副本和 Router 升级后于维护窗口激活。包含旧提交尾部的租户恢复写入前，应先验证冷加载及图摘要。[协议 15 激活步骤](https://github.com/SamuelSupe/graphdb/blob/v2.9.0/docs/raft-rolling-upgrade.zh-CN.md#激活协议-15)

## 下载和校验

| 平台 | 归档 |
| --- | --- |
| Linux x86_64 | `graphdb-v2.9.0-linux-amd64.tar.gz` |
| Linux aarch64 | `graphdb-v2.9.0-linux-arm64.tar.gz` |
| 完整版（含 macOS ARM64 二进制） | `graphdb-v2.9.0.tar.gz` |

将归档和对应的 `.sha256` 放在同一目录。

```sh
archive=graphdb-v2.9.0-linux-amd64.tar.gz
sha256sum -c "$archive.sha256"
tar -xzf "$archive"
./graphdb-v2.9.0-linux-amd64/graphdb version
```

完整版包含源码、Go/Python SDK、OpenAPI、部署示例和发布门禁证据。
`BUILD-METADATA.json` 记录版本、构建提交和 Go 版本。[发布验收](https://github.com/SamuelSupe/graphdb/blob/v2.9.0/docs/release-checklist.md#290-qualification) · [标签流水线](https://github.com/SamuelSupe/graphdb/actions/workflows/release.yml?query=branch%3Av2.9.0)
