# GGraphDB v3.1.1

[Deployment guide](https://github.com/SamuelSupe/graphdb/blob/v3.1.1/docs/user/release-deployment.md) · [中文部署指南](https://github.com/SamuelSupe/graphdb/blob/v3.1.1/docs/user/release-deployment.zh-CN.md) · [Performance report / 性能复测](https://github.com/SamuelSupe/graphdb/blob/v3.1.1/docs/object-storage-read-wal.zh-CN.md) · [OpenAPI](https://github.com/SamuelSupe/graphdb/blob/v3.1.1/docs/openapi.yaml)

This stable patch comes from the `3.0` object-storage branch. Select `v3.1.1` explicitly. GitHub Latest continues to follow the 2.x local-disk series on `main`. The HTTP namespace remains `/v1` and the Go module remains `github.com/SamuelSupe/graphdb/v3`.

## Changes since v3.1.0

- WAL ingestion reuses encoded plans, preserves JSON number precision across partial checkpoint rewrites and avoids an extra batching delay for consecutive serial writes. Synchronous waits request a flush only for the accepted record.
- Local flush and orphan recovery for a tenant now serialize through receipt persistence to prevent duplicate publication. After a lost renewal response, a writer can retry a conflicting lease release once if the lease still matches.
- Index publication allocates fewer temporary buffers. New entity and edge page contents enter the cache on first read, which can cost an additional object fetch. Normal paginated reads avoid a redundant generation check.
- Durability and admission defaults remain unchanged. In local tests, sustained WAL throughput through index readiness still trailed v2.8.2. Size deployments using backlog, catch-up time and memory during recovery as well as acceptance rates.

## Install and upgrade

The full archive `graphdb-v3.1.1.tar.gz` contains source, docs, SDKs and Linux AMD64, Linux ARM64 and macOS ARM64 binaries. Standalone Linux archives are available for AMD64 and ARM64. Verify the matching `.sha256` before extraction and compare `graphdb version` with `BUILD-METADATA.json`.

From 3.0.0 or 3.1.0, drain writes and pending WAL batches, stop all services and verify backups of the object prefix and coordinator state. Replace binaries together. Preserve the prefix, coordination mode, node identities and WAL shard count. Start coordinators first and verify readiness, receipts, tenant versions and representative reads before reopening writes. Mixed-version operation and in-place downgrade are unverified. A 2.x local database requires a separate logical migration.

## 中文说明

这是 `3.0` 对象存储分支的稳定补丁版本。请明确选择 `v3.1.1` 下载，GitHub Latest 继续指向 `main` 上的 2.x 本地磁盘版本。

- WAL 复用已编码的写入计划，部分改写检查点时保留 JSON 数值精度，减少连续串行写入的批处理等待。同步等待只催刷本次受理的记录。
- 同租户的本地刷写和孤立 WAL 接管按序执行到回执持久化完成，避免重复发布。续租响应丢失后，如释放租约发生冲突，写者会核对租约身份，匹配时重试一次。
- 索引发布减少临时内存分配，新建实体页和边页在首次读取时缓存正文，首次访问可能多一次对象读取。常规分页查询减少一次重复的租户代次检查。
- 保持默认持久化和并发限制。本地连续写入测试中，按索引就绪计算的 WAL 吞吐仍低于 v2.8.2。容量规划还需考虑积压、追平时间和恢复期间的内存峰值。

完整包包含源码、文档、SDK、Linux AMD64、Linux ARM64 和 macOS ARM64 程序，另提供两份 Linux 独立包。解压前请使用对应的 `.sha256` 文件校验，解压后核对 `graphdb version` 与 `BUILD-METADATA.json`。

从 3.0.0 或 3.1.0 升级时先暂停并排空写入，停服后备份并核验对象前缀与协调器状态。统一替换程序，保持存储位置、协调方式、节点身份和 WAL 分片数不变。先启动协调器，再启动读写服务，核对就绪状态、批次回执、图版本及典型查询。未验证混合版本运行或原地降级。2.x 本地目录需要单独迁移。
