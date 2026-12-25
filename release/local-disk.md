# GGraphDB v2.8.3

- 升级 Go 依赖以清零 Trivy 报告的全部 39 个已知漏洞，并将发行构建工具链、CI 与 Docker 镜像升级固定至 Go 1.27.5。
- 加固存储、Parquet 解码、目录锁与备份校验：修复写缓存与元数据/目录并发竞争、补全缓存代际围栏、消除打包回执死锁与 bbolt 检查竞争；清理对象池缓冲、限制快速读取预分配、防止提交表调用方并发改写；校对目录锁活跃 inode 并验证快照与备份身份。
- 加固 HTTP/控制台、查询、Raft、分片与分区：封堵恢复演练重试的租户作用域绕过并收紧错误与路径处理，修复跨版本分页截断、别名确定性与查询边界，消除回执检查并发 panic 并保留关闭后日志与查询指标；防止非法租户导致 Raft 应用拒绝服务，执行分区作用域、GC worker 配置、Router 逐跳头剥离与分片键 UTF-8 转义/GC 围栏加固。
- 加固 Go/Python SDK 与运维工具脚本：拒绝点段/空路径段，收紧 URL、请求头、连接池、Retry-After 与流式解析及丢弃上限，并落实压测超时与滚动升级、备份自动化及租户迁移脚本防护。

Version 2.8.3 eliminates all 39 Trivy dependency CVEs, upgrades the pinned
release toolchain to Go 1.27.5, and delivers security, correctness, and
stability hardening across storage, Parquet/codec, directory locking, backups,
HTTP/admin UI, query/graph execution, Raft HA, sharding, partitioned WAL, Go
and Python SDKs, and operational tools and scripts.

## 运行边界

大图重启时，已就绪的进程仍会按需加载租户图和索引。放入全量流量前检查代表性查询的延迟。
持续写入和维护重叠时，持久索引可能落后于已发布图版本。可通过 `GET /v1/indexes/health` 检查追赶进度。
依赖较长重试周期的单机采集器应按实际窗口配置[回执保留期](https://github.com/SamuelSupe/graphdb/blob/v2.8.3/docs/user/write-ingest.zh-CN.md#成功批次回执的保留期)。

Process readiness checks local storage. Large tenants warm their graph and index
caches on demand. Validate representative query latency before restoring full
traffic. During sustained writes and maintenance, persisted indexes can lag the
published graph version. Use `GET /v1/indexes/health` to check catch-up progress.

## 升级

单机升级前备份完整运行状态，停止旧进程，再用新二进制打开兼容的数据目录。回退时从升级前的备份恢复到独立目录。Raft 集群按已验收的版本组合滚动升级，并保留已配置的协议。混部期间关闭平铺写入、增量合包和回执清理，全部副本升级并追平后再启用这些功能和条件实体写入。租户分片部署还需逐个摘流并替换 Router。升级后检查就绪状态和代表性读写。[部署和升级](https://github.com/SamuelSupe/graphdb/blob/v2.8.3/docs/user/release-deployment.zh-CN.md) · [Raft 滚动升级](https://github.com/SamuelSupe/graphdb/blob/v2.8.3/docs/raft-rolling-upgrade.zh-CN.md)

Raft 默认使用协议 1。协议 15 为新提交标记合并语义，在全部相关副本和 Router 升级后于维护窗口激活。包含旧提交尾部的租户恢复写入前，应先验证冷加载及图摘要。[协议 15 激活步骤](https://github.com/SamuelSupe/graphdb/blob/v2.8.3/docs/raft-rolling-upgrade.zh-CN.md#激活协议-15)

## 下载和校验

| 平台 | 归档 |
| --- | --- |
| Linux x86_64 | `graphdb-v2.8.3-linux-amd64.tar.gz` |
| Linux aarch64 | `graphdb-v2.8.3-linux-arm64.tar.gz` |
| 完整版（含 macOS ARM64 二进制） | `graphdb-v2.8.3.tar.gz` |

将归档和对应的 `.sha256` 放在同一目录。

```sh
archive=graphdb-v2.8.3-linux-amd64.tar.gz
sha256sum -c "$archive.sha256"
tar -xzf "$archive"
./graphdb-v2.8.3-linux-amd64/graphdb version
```

完整版包含源码、Go/Python SDK、OpenAPI、部署示例和发布门禁证据。
`BUILD-METADATA.json` 记录版本、构建提交和 Go 版本。[发布验收](https://github.com/SamuelSupe/graphdb/blob/v2.8.3/docs/release-checklist.md#283-qualification) · [标签流水线](https://github.com/SamuelSupe/graphdb/actions/workflows/release.yml?query=branch%3Av2.8.3)
