# GGraphDB v3.4.0

[Deployment](https://github.com/SamuelSupe/graphdb/blob/v3.4.0/docs/user/release-deployment.md) · [中文部署指南](https://github.com/SamuelSupe/graphdb/blob/v3.4.0/docs/user/release-deployment.zh-CN.md) · [v2.8.2 migration](https://github.com/SamuelSupe/graphdb/blob/v3.4.0/docs/user/upgrade-2.8.md) · [中文迁移指南](https://github.com/SamuelSupe/graphdb/blob/v3.4.0/docs/user/upgrade-2.8.zh-CN.md)

Use **v3.4.0** explicitly for the object-storage edition on branch `3.0`. GitHub Latest continues to track the local-disk 2.x line on `main`.

## Changes since v3.3.0

- **Runtime generalization & v2.9.0 parity.** Add configurable relation schema presets (`GRAPHDB_DEFAULT_SCHEMA_PRESET=cmdb-v1|none` and per-tenant `schema_preset` persisted on `POST /v1/tenants`), `GRAPHDB_GOVERNANCE_MODE=reconciliation|minimal`, `GRAPHDB_ALLOW_BANG_OVERRIDE`, `GRAPHDB_STRICT_CONTENT_HASH`, `GET /v1/capabilities`, dynamic Typed GraphQL (`GET /v1/query/graphql/schema`, `POST /v1/query/graphql?schema=typed`), bidirectional `neighbors_distinct`, configurable query limits/planner cost models, and `graphdb gc --keep-snapshots` / `--no-cleanup-index-orphans`.
- **Object-storage & Coordinator configurability.** Replace concrete `*S3Store` checks with `StoreCapabilities`, `LevelLister`, `StrictPageLister`, and `BlockCacheProvider` interfaces. Expose S3 transport and capability disable switches, Object WAL coalescing/payload/throttle budgets, Parquet default and compact codecs, memory budget pool ratio, unified 32 MiB Writer Forwarding limits with configurable blocked CIDRs/hosts, maintenance GC duration budgets, observability cardinality/sampling caps, and Coordinator Raft/Engine/RPC/rebuild CLI flags.
- **Security & CVE remediation.** Upgrade to Go 1.27.5 and updated dependencies (0 Trivy CVEs). Default admin authentication to fail-closed (`GRAPHDB_ALLOW_AUTH_TOKEN_FOR_ADMIN=false`), add multi-token rotation and CORS allowlists, port v2.8.3 storage/HTTP/GraphQL/UI/SDK hardening, and add `Capabilities` / `GraphQLSchema` helpers to the Go and Python SDKs.

## Upgrade and rollback

For 3.x, drain accepted writes, reconcile batch receipts, stop all nodes and back up the complete object prefix and coordinator state. Upgrade all nodes together. Preserve the prefix, node identities, coordination mode and WAL shard count. If you previously relied on `GRAPHDB_AUTH_TOKEN` without `GRAPHDB_ADMIN_TOKEN` to access admin endpoints, configure `GRAPHDB_ADMIN_TOKEN` (recommended) or explicitly opt in with `GRAPHDB_ALLOW_AUTH_TOKEN_FOR_ADMIN=true`. Verify historical reads, idempotent retries and index catch-up before restoring traffic. Mixed-version operation and in-place downgrades are unverified.

For v2.8.2, `upgrade-2.8` remains unchanged; plan a write outage and keep the source intact until verification completes.

The full archive includes source, docs, SDKs and executables for Linux AMD64, Linux ARM64 and macOS ARM64. Linux also has two standalone packages. Check the matching `.sha256` file before extracting and compare `graphdb version` with `BUILD-METADATA.json`.

## 中文说明

**v3.4.0** 是 `3.0` 分支的对象存储版本，请按标签下载。GitHub Latest 继续指向 `main` 上的 2.x 本地磁盘版。

- **运行时泛化与 v2.9.0 对齐**。新增关系模式预设（`GRAPHDB_DEFAULT_SCHEMA_PRESET=cmdb-v1|none` 及 `POST /v1/tenants` 租户级持久化 `schema_preset`）、`GRAPHDB_GOVERNANCE_MODE=reconciliation|minimal`、`GRAPHDB_ALLOW_BANG_OVERRIDE`、`GRAPHDB_STRICT_CONTENT_HASH`、`GET /v1/capabilities`、动态 Typed GraphQL（`GET /v1/query/graphql/schema`、`POST /v1/query/graphql?schema=typed`）、双向去重邻居查询、可配置查询上限与规划器代价模型，以及 `graphdb gc --keep-snapshots` / `--no-cleanup-index-orphans`。
- **对象存储与协调器配置化**。通过 `StoreCapabilities`、`LevelLister`、`StrictPageLister`、`BlockCacheProvider` 接口解耦具体 `*S3Store` 依赖；全面开放 S3 连接与能力开关、Object WAL 合并窗口/载荷上限/重试预算、Parquet 默认与紧凑压缩编解码、内存预算池比例、Writer Forwarding 统一 32 MiB 上限与 SSRF 拦截列表、维护 GC 时长预算、可观测采样与标签基数上限，以及 Coordinator Raft/Engine/RPC/重建 CLI 参数。
- **安全加固与 CVE 清零**。升级至 Go 1.27.5 并更新全部依赖（Trivy 扫描 0 漏洞）；管理接口鉴权默认 fail-closed（`GRAPHDB_ALLOW_AUTH_TOKEN_FOR_ADMIN=false`），支持多 Token 轮换与 CORS 白名单；移植 v2.8.3 存储、HTTP、GraphQL、管理控制台与 Go/Python SDK 安全加固，并补充 SDK `Capabilities` / `GraphQLSchema` 接口。

从 3.x 升级前，排空写入、核对批次回执，停机后完整备份对象前缀和协调器状态，所有节点统一升级并保留原前缀、节点身份、协调模式与 WAL 分片数。如原部署仅配置了 `GRAPHDB_AUTH_TOKEN` 访问管理接口，升级后请配置独立的 `GRAPHDB_ADMIN_TOKEN`（推荐）或显式设置 `GRAPHDB_ALLOW_AUTH_TOKEN_FOR_ADMIN=true`。`upgrade-2.8` 保持与 v3.3.0 一致。

完整包包含源码、文档、SDK 及 Linux AMD64、Linux ARM64、macOS ARM64 程序。另有两个 Linux 单平台包。解压前请校验配套的 `.sha256` 文件，并核对 `graphdb version` 与 `BUILD-METADATA.json`。
