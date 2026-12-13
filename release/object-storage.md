# GGraphDB v3.1.0

[English deployment guide](https://github.com/SamuelSupe/graphdb/blob/v3.1.0/docs/user/release-deployment.md) · [中文部署指南](https://github.com/SamuelSupe/graphdb/blob/v3.1.0/docs/user/release-deployment.zh-CN.md) · [OpenAPI](https://github.com/SamuelSupe/graphdb/blob/v3.1.0/docs/openapi.yaml)

This stable release belongs to the `3.0` object-storage branch. Select `v3.1.0` explicitly. GitHub Latest continues to follow the 2.x local-disk series on `main`. The HTTP namespace remains `/v1`. The Go module is `github.com/SamuelSupe/graphdb/v3`.

## Highlights

- List retained versions with `GET /v1/history`. Read a graph by version or RFC 3339 timestamp with `GET /v1/graph/at`. Create a separate tenant with `POST /v1/tenants/{tenant_id}/branch-at`. Set `maintenance.retain_history_window_seconds` in advance.
- Configure sharded object WAL streams. Inspect object operations and lease contention with `GET /v1/ops/cost` and recoverability with `GET /v1/ops/dr/probe`. Check the report's `healthy` field and per-tenant lag.
- Use the updated English and Chinese console, OpenAPI contract, SDKs and production Compose templates.

## Reliability fixes

- Pin the selected graph during concurrent publication. Reject missing or ambiguous replay chains, retain the commit timestamp through compaction and recheck identity when a tenant name is reused. Both GC and explicit commit cleanup respect the history window, including when replay has to start from an empty graph.
- Keep WAL leases alive during long checkpoint scans and replay. Allow slow generation reads to complete within the request deadline. Restore progress remains available while tenant state is being replaced.
- Fix an index update race during online maintenance and a crash when concurrent commits cross the large-graph threshold.
- Enforce the total memory budget across immutable block cache shards. Separate disk caches by endpoint, region and bucket. Allow space for a cold cache after upgrade. Old cache files remain in place.

## Install and upgrade

The full archive `graphdb-v3.1.0.tar.gz` contains source, docs, SDKs and Linux AMD64, Linux ARM64 and macOS ARM64 binaries. The standalone Linux archives are `graphdb-v3.1.0-linux-amd64.tar.gz` and `graphdb-v3.1.0-linux-arm64.tar.gz`. Download the matching `.sha256`, verify it before extraction, and compare `graphdb version` with `BUILD-METADATA.json`.

For 3.0.0, drain writes and pending WAL batches, stop all services, and verify backups of the object prefix and coordinator state. Replace binaries together. Preserve the prefix, coordination mode, node identities and WAL shard count. Start coordinators first and verify readiness, batch receipts, tenant versions and representative reads before reopening writes. Mixed-version operation and in-place downgrade are unverified. A 2.x local database requires a separate logical migration.

## 中文说明

本次发布来自 `3.0` 对象存储分支。请明确选择 `v3.1.0` 下载，GitHub Latest 继续指向 `main` 上的 2.x 本地磁盘版本。

- 新增版本历史、按时间或版本读取图、从历史图创建独立租户、多路对象 WAL、对象请求统计及灾备探测。需要历史回放时，请提前配置 `maintenance.retain_history_window_seconds`。
- 修复并发提交时读取错误版本、压实后时间偏移、同名租户重建后混读、历史重放链被提前清理等问题。缺失或有歧义的历史记录可能返回不可用。
- 修复长时间回放 WAL 时租约过期、对象存储延迟导致采集过早超时、恢复过程中任务状态暂时不可查、在线维护时索引更新竞态和跨越大图阈值时的崩溃。
- 修复块缓存总预算和不同 S3 后端共用磁盘缓存的问题。升级后缓存需重新预热，旧目录不会自动删除。
- 完整包包含源码、文档、SDK、Linux AMD64、Linux ARM64 和 macOS ARM64 程序，另提供两份 Linux 独立包。请使用同名 `.sha256` 文件校验下载内容。

从 3.0.0 升级时先暂停并排空写入，停服后备份并核验对象前缀与协调器状态。统一替换程序，保持存储位置、协调方式、节点身份和 WAL 分片数不变。先启动协调器，再启动读写服务，核对就绪状态、批次回执、图版本及典型查询。未验证混合版本运行或原地降级。2.x 本地目录需要单独迁移。
