# GGraphDB v2.7.7

- 并发读取共用同一冷实体页的解码结果。限制单个宽查询的解码并发，并行预取多个关系类型的冷边页。
- 符合索引执行条件的排序匹配可先从索引生成结果，再以 NDJSON 返回。Writer 租约交接会重新验证图和清单，验证通过后复用预热图。
- Parquet 默认解码并发根据 `GOMAXPROCS` 取 4–8。读端索引缓存预算默认 384 MiB，本地解码实体页可在自身缓存上限内使用完整预算。
- 大型单机 direct 写入的索引工作进入有界后台队列，按提交顺序追赶。图缓存按逻辑内容大小的四倍估算，并保留结构开销下限。

This patch shares cold entity-page decodes across requests, bounds parallel
lookups from wide queries, and lets eligible sorted NDJSON queries use
buffered index execution. A writer lease takeover can reuse a prewarmed graph
after revalidating the manifest read set. Oversized standalone direct-ingest
index updates catch up in publication order through the bounded background
queue. The release retains the 2.7.6 storage and protocol formats.

## 运行边界

大图重启时，已就绪的进程仍会按需加载租户图和索引。放入全量流量前检查代表性查询的延迟。
持续写入和维护重叠时，持久索引可能落后于已发布图版本。可通过 `GET /v1/indexes/health` 检查追赶进度。

Process readiness checks local storage. Large tenants warm their graph and index
caches on demand. Validate representative query latency before restoring full
traffic. During sustained writes and maintenance, persisted indexes can lag the
published graph version. Use `GET /v1/indexes/health` to check catch-up progress.

## 升级

单机升级前先备份完整运行状态，停止旧进程，再用新二进制打开兼容的数据目录。Raft 集群保留当前协议，按已验收的版本和协议组合滚动升级。租户分片部署还需逐个摘流并替换 Router。升级后检查就绪状态，并验证常用的写入和查询。[部署和升级](https://github.com/SamuelSupe/graphdb/blob/v2.7.7/docs/user/release-deployment.zh-CN.md) · [Raft 滚动升级](https://github.com/SamuelSupe/graphdb/blob/v2.7.7/docs/raft-rolling-upgrade.zh-CN.md)

## 下载和校验

| 平台 | 归档 |
| --- | --- |
| Linux x86_64 | `graphdb-v2.7.7-linux-amd64.tar.gz` |
| Linux aarch64 | `graphdb-v2.7.7-linux-arm64.tar.gz` |
| 完整版（含 macOS ARM64 二进制） | `graphdb-v2.7.7.tar.gz` |

将归档和对应的 `.sha256` 放在同一目录。

```sh
archive=graphdb-v2.7.7-linux-amd64.tar.gz
sha256sum -c "$archive.sha256"
tar -xzf "$archive"
./graphdb-v2.7.7-linux-amd64/graphdb version
```

完整版包含源码、Go/Python SDK、OpenAPI、部署示例和发布门禁证据。
`BUILD-METADATA.json` 记录版本、构建提交和 Go 版本。[发布验收](https://github.com/SamuelSupe/graphdb/blob/v2.7.7/docs/release-checklist.md#277-qualification) · [标签流水线](https://github.com/SamuelSupe/graphdb/actions/workflows/release.yml?query=branch%3Av2.7.7)
