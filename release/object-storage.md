# GGraphDB v3.3.0

[Deployment](https://github.com/SamuelSupe/graphdb/blob/v3.3.0/docs/user/release-deployment.md) · [中文部署指南](https://github.com/SamuelSupe/graphdb/blob/v3.3.0/docs/user/release-deployment.zh-CN.md) · [v2.8.2 migration](https://github.com/SamuelSupe/graphdb/blob/v3.3.0/docs/user/upgrade-2.8.md) · [中文迁移指南](https://github.com/SamuelSupe/graphdb/blob/v3.3.0/docs/user/upgrade-2.8.zh-CN.md)

Use **v3.3.0** explicitly for the object-storage edition on branch `3.0`. GitHub Latest continues to track the local-disk 2.x line on `main`.

## Changes since v3.2.1

- **Offline migration.** The new `upgrade-2.8` command imports standalone v2.8.2 runtime backups from direct or WAL mode into a fresh S3 prefix. Run preflight first. Repeat the same command with `--apply` to import, or resume with the identical archive and destination. The latest graph, retained receipts, collector progress and supported settings migrate. Earlier graph history stays on the source.
- **S3 operation costs.** Writers group concurrent WAL appends and pack small snapshot shards. Readers reuse verified observations, batch object reads and avoid redundant manifest, catalog and index requests. See the [S3 rollout guide](https://github.com/SamuelSupe/graphdb/blob/v3.3.0/docs/user/s3-performance.md) to evaluate request rate, bandwidth and index lag on your own workload.
- **Data consistency.** Each published version in a batch must satisfy schema and quota rules. Recovery rejects ambiguous identities, conflicting commits and gaps in required history. Scans and historical reads handle reused snapshot paths, mixed index layouts and differing snapshot timestamps.
- **Recovery and retention.** Cleanup protects lagging readers, recovery dependencies and verified backups. When coordinator recovery detects a rollback, manifest deletion or purge, it drops obsolete forward and reverse catalogs. Rebuild missing indexes and compare scans with full graph reads before cutover.

## Upgrade and rollback

For 3.x, drain accepted writes, reconcile batch receipts, stop all nodes and back up the complete object prefix and coordinator state. Upgrade all nodes together. Preserve the prefix, node identities, coordination mode and WAL shard count. Verify historical reads, idempotent retries and index catch-up before restoring traffic. Mixed-version operation and in-place downgrades are unverified. Roll back using a separate copy of the pre-upgrade backup and reconcile subsequent writes.

For v2.8.2, plan a write outage. Keep the source intact until verification completes. Raft replica backups, in-place migration and live synchronization are unsupported.

The full archive includes source, docs, SDKs and executables for Linux AMD64, Linux ARM64 and macOS ARM64. Linux also has two standalone packages. Check the matching `.sha256` file before extracting and compare `graphdb version` with `BUILD-METADATA.json`.

## 中文说明

**v3.3.0** 是 `3.0` 分支的对象存储版本，请按标签下载。GitHub Latest 继续指向 `main` 上的 2.x 本地磁盘版。

- **离线迁移**。新增 `upgrade-2.8` 命令，支持将 v2.8.2 单机版 direct 或 WAL 模式的运行时备份导入新的 S3 前缀。先预检，再加 `--apply` 执行。中断后使用相同归档和目标重试。迁移最新图、保留期内的回执、采集进度和支持的配置，早期图历史留在源端。
- **S3 请求与带宽**。合并并发 WAL 追加，打包小型快照分片，批量读取对象并复用已验证的元数据。上线前请用实际负载核对请求量、带宽和索引延迟，参见 [S3 性能与上线检查](https://github.com/SamuelSupe/graphdb/blob/v3.3.0/docs/user/s3-performance.zh-CN.md)。
- **数据一致性**。批量写入逐版本校验模式和配额，恢复时拒绝身份歧义、冲突提交和必要历史断档。修复快照路径复用、混合索引布局和快照时间不同导致的错读。
- **恢复与保留**。回收时保护落后读者、恢复依赖和已验证备份。协调器重建检测到版本回退、清单删除或租户清除后会丢弃过期的正反向索引目录。切换前请重建缺失索引，并将扫描结果与完整读图结果核对。

从 3.x 升级前，排空写入、核对批次回执，停机后完整备份对象前缀和协调器状态。所有节点统一升级，保留原前缀、节点身份、协调模式和 WAL 分片数。验证历史读取、幂等重试和索引追平后恢复流量。混合版本运行和原地降级未经验证。回退时请在隔离环境恢复升级前备份并核对后续写入。

从 v2.8.2 迁移需要停写。验收完成前保留源环境。不支持 Raft 副本归档、原地迁移或实时同步。

完整包包含源码、文档、SDK 及 Linux AMD64、Linux ARM64、macOS ARM64 程序。另有两个 Linux 单平台包。解压前请校验配套的 `.sha256` 文件，并核对 `graphdb version` 与 `BUILD-METADATA.json`。
