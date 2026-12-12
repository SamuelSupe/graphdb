# GGraphDB v2.8.2

- 去重邻居分页和计数只读取所需的实体范围，同一次查询分批校验时可复用已读页面。首次解码会参考目录中的实体数，按上限预分配内存。
- 后台索引重试会等待前序发布，跳过已经追平的版本。需要冷回放时先申请维护内存，版本匹配的小图可以与其他租户共享预算。
- 修复单机清空租户时并发删除回执可能重建空库的问题。清空中断后，系统会拒绝同名创建请求。请先完成清空，再重新创建租户。删除不存在的打包回执不再改变快照。

Version 2.8.2 reduces page reads and decoding work for cold distinct-neighbor
queries. Background index retries skip completed repairs and reserve memory
before replay. Standalone tenant purges handle concurrent receipt cleanup and
reject attempts to reopen a tenant while a purge remains incomplete.

## 运行边界

大图重启时，已就绪的进程仍会按需加载租户图和索引。放入全量流量前检查代表性查询的延迟。
持续写入和维护重叠时，持久索引可能落后于已发布图版本。可通过 `GET /v1/indexes/health` 检查追赶进度。
依赖较长重试周期的单机采集器应按实际窗口配置[回执保留期](https://github.com/SamuelSupe/graphdb/blob/v2.8.2/docs/user/write-ingest.zh-CN.md#成功批次回执的保留期)。

Process readiness checks local storage. Large tenants warm their graph and index
caches on demand. Validate representative query latency before restoring full
traffic. During sustained writes and maintenance, persisted indexes can lag the
published graph version. Use `GET /v1/indexes/health` to check catch-up progress.

## 升级

单机升级前备份完整运行状态，停止旧进程，再用新二进制打开兼容的数据目录。回退时从升级前的备份恢复到独立目录。Raft 集群按已验收的版本组合滚动升级，并保留已配置的协议。混部期间关闭平铺写入、增量合包和回执清理，全部副本升级并追平后再启用这些功能和条件实体写入。租户分片部署还需逐个摘流并替换 Router。升级后检查就绪状态和代表性读写。[部署和升级](https://github.com/SamuelSupe/graphdb/blob/v2.8.2/docs/user/release-deployment.zh-CN.md) · [Raft 滚动升级](https://github.com/SamuelSupe/graphdb/blob/v2.8.2/docs/raft-rolling-upgrade.zh-CN.md)

Raft 默认使用协议 1。协议 15 为新提交标记合并语义，在全部相关副本和 Router 升级后于维护窗口激活。包含旧提交尾部的租户恢复写入前，应先验证冷加载及图摘要。[协议 15 激活步骤](https://github.com/SamuelSupe/graphdb/blob/v2.8.2/docs/raft-rolling-upgrade.zh-CN.md#激活协议-15)

## 下载和校验

| 平台 | 归档 |
| --- | --- |
| Linux x86_64 | `graphdb-v2.8.2-linux-amd64.tar.gz` |
| Linux aarch64 | `graphdb-v2.8.2-linux-arm64.tar.gz` |
| 完整版（含 macOS ARM64 二进制） | `graphdb-v2.8.2.tar.gz` |

将归档和对应的 `.sha256` 放在同一目录。

```sh
archive=graphdb-v2.8.2-linux-amd64.tar.gz
sha256sum -c "$archive.sha256"
tar -xzf "$archive"
./graphdb-v2.8.2-linux-amd64/graphdb version
```

完整版包含源码、Go/Python SDK、OpenAPI、部署示例和发布门禁证据。
`BUILD-METADATA.json` 记录版本、构建提交和 Go 版本。[发布验收](https://github.com/SamuelSupe/graphdb/blob/v2.8.2/docs/release-checklist.md#282-qualification) · [标签流水线](https://github.com/SamuelSupe/graphdb/actions/workflows/release.yml?query=branch%3Av2.8.2)
