# GGraphDB v2.7.6

- Router 在发出读请求前找不到旧分片的 Leader 时，会重新查询租户归属。取消迁移并恢复源组后，源组可在目标清理完成前继续服务。
- 单机 direct 写入先发布回执，再处理同一租户的下一次写入，保留并发请求的幂等重放与期望版本检查。
- 持久索引无法完成读取时按需加载整图，维护期间限制前台写入与索引任务的并发。
- 单机 WAL 缩短小批次等待，同时保持同步确认所需的持久化边界。回执库保留 bbolt 先同步数据页、再发布元数据的顺序。
- 减少查询、图扫描、JSON 响应和后台维护的开销。沿用 2.7.3 的数据目录、Parquet 和 WAL 格式。

This patch reduces standalone write, query, index, and maintenance overhead. It
preserves per-request version checks, replay semantics, and durable receipt
ordering under concurrent direct ingestion. Persisted index queries load a
full graph on demand when required. Existing 2.7.3 directories retain their
on-disk format.

## 升级

单机升级前先备份完整运行状态，停止旧进程，再用新二进制打开兼容的数据目录。Raft 集群保留当前协议，按已验收的版本和协议组合滚动升级。租户分片部署还需逐个摘流并替换 Router。升级后检查就绪状态，并验证常用的写入和查询。[部署和升级](https://github.com/SamuelSupe/graphdb/blob/v2.7.6/docs/user/release-deployment.zh-CN.md) · [Raft 滚动升级](https://github.com/SamuelSupe/graphdb/blob/v2.7.6/docs/raft-rolling-upgrade.zh-CN.md)

## 下载和校验

| 平台 | 归档 |
| --- | --- |
| Linux x86_64 | `graphdb-v2.7.6-linux-amd64.tar.gz` |
| Linux aarch64 | `graphdb-v2.7.6-linux-arm64.tar.gz` |
| 完整版（含 macOS ARM64 二进制） | `graphdb-v2.7.6.tar.gz` |

将归档和对应的 `.sha256` 放在同一目录。

```sh
archive=graphdb-v2.7.6-linux-amd64.tar.gz
sha256sum -c "$archive.sha256"
tar -xzf "$archive"
./graphdb-v2.7.6-linux-amd64/graphdb version
```

完整版包含源码、Go/Python SDK、OpenAPI、部署示例和发布门禁证据。
`BUILD-METADATA.json` 记录版本、构建提交和 Go 版本。[发布验收](https://github.com/SamuelSupe/graphdb/blob/v2.7.6/docs/release-checklist.md#276-qualification) · [标签流水线](https://github.com/SamuelSupe/graphdb/actions/workflows/release.yml?query=branch%3Av2.7.6)
