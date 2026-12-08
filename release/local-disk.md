# GGraphDB v2.8.1

- `POST /v1/commits` 支持原子条件更新与删除实体，也支持为单次提交指定写入排队和执行超时。
- JSON DSL 支持对去重后的出向邻居分页、批量计数，类型目录读取支持按版本校验新鲜度。
- 新 Parquet 索引默认采用平铺路径。索引和空目录回收支持续跑，`graphdb cleanup-storage` 可在停机时清理遗留文件。
- WAL 常规检查点在后台执行。单机成功采集批次回执默认保留 12 小时，待处理的 WAL 或 Raft 写入所需回执受到保护。
- WAL 因提交尾部达到上限而等待压缩时，维护名额被占用会触发短暂退避后重试，无需等待下一轮定期维护。
- 租户创建、备份恢复和分片迁移保留管理元数据。Prometheus 指标可通过管理监听器的 `/v1/metrics` 读取，`/metrics` 继续兼容。
- `GET /v1/tenants?details=false` 在分页与 Router 路由时也只读取租户元数据。
- 用图摘要校验 2.7 之前未标记提交的历史重放。后续直接写入、WAL 发布和中断提交恢复都会保留已验证的历史版本边界，确保重启后正确恢复数据来源。

Version 2.8.1 adds atomic conditional entity mutations, distinct outgoing-neighbor
pages and counts, and schema catalog reads with version checks. New Parquet indexes
use a flat layout by default. Standalone WAL checkpoints run in the background,
and successful ingest receipts default to a 12-hour retention window. Verified
legacy replay preserves entity and edge provenance when new writes follow an
upgrade.

## 运行边界

大图重启时，已就绪的进程仍会按需加载租户图和索引。放入全量流量前检查代表性查询的延迟。
持续写入和维护重叠时，持久索引可能落后于已发布图版本。可通过 `GET /v1/indexes/health` 检查追赶进度。
依赖较长重试周期的单机采集器应按实际窗口配置[回执保留期](https://github.com/SamuelSupe/graphdb/blob/v2.8.1/docs/user/write-ingest.zh-CN.md#成功批次回执的保留期)。

Process readiness checks local storage. Large tenants warm their graph and index
caches on demand. Validate representative query latency before restoring full
traffic. During sustained writes and maintenance, persisted indexes can lag the
published graph version. Use `GET /v1/indexes/health` to check catch-up progress.

## 升级

单机升级前备份完整运行状态，停止旧进程，再用新二进制打开兼容的数据目录。回退时从升级前的备份恢复到独立目录。Raft 集群按已验收的版本组合滚动升级，并保留已配置的协议。混部期间关闭平铺写入、增量合包和回执清理，全部副本升级并追平后再启用这些功能和条件实体写入。租户分片部署还需逐个摘流并替换 Router。升级后检查就绪状态和代表性读写。[部署和升级](https://github.com/SamuelSupe/graphdb/blob/v2.8.1/docs/user/release-deployment.zh-CN.md) · [Raft 滚动升级](https://github.com/SamuelSupe/graphdb/blob/v2.8.1/docs/raft-rolling-upgrade.zh-CN.md)

Raft 默认使用协议 1。协议 15 为新提交标记合并语义，在全部相关副本和 Router 升级后于维护窗口激活。包含旧提交尾部的租户恢复写入前，应先验证冷加载及图摘要。[协议 15 激活步骤](https://github.com/SamuelSupe/graphdb/blob/v2.8.1/docs/raft-rolling-upgrade.zh-CN.md#激活协议-15)

## 下载和校验

| 平台 | 归档 |
| --- | --- |
| Linux x86_64 | `graphdb-v2.8.1-linux-amd64.tar.gz` |
| Linux aarch64 | `graphdb-v2.8.1-linux-arm64.tar.gz` |
| 完整版（含 macOS ARM64 二进制） | `graphdb-v2.8.1.tar.gz` |

将归档和对应的 `.sha256` 放在同一目录。

```sh
archive=graphdb-v2.8.1-linux-amd64.tar.gz
sha256sum -c "$archive.sha256"
tar -xzf "$archive"
./graphdb-v2.8.1-linux-amd64/graphdb version
```

完整版包含源码、Go/Python SDK、OpenAPI、部署示例和发布门禁证据。
`BUILD-METADATA.json` 记录版本、构建提交和 Go 版本。[发布验收](https://github.com/SamuelSupe/graphdb/blob/v2.8.1/docs/release-checklist.md#281-qualification) · [标签流水线](https://github.com/SamuelSupe/graphdb/actions/workflows/release.yml?query=branch%3Av2.8.1)
