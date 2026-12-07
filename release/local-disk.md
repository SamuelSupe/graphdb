# GGraphDB v2.7.3

- Raft 在确认写入前推进已持久化的应用位置，并根据尚未应用的持久化日志量执行反压。Leader 切换时，挂起的提案提交可以提前结束。
- 滚动升级时，新版 follower 可以请求从仍在运行的旧版 Leader 接管领导权。
- 图写入保留字段覆盖冲突报告。Parquet 编解码、逻辑摘要和索引缓存加强了兼容、失效和恢复处理。
- 查询规划对并列索引采用确定的选择顺序。分片邻接查询保留已读取的批次，分步最短路径查询按实际步骤计费，空结果采用 JSON 数组。
- Go SDK 关闭 NDJSON 流时会立即释放响应，避免等待连接返回 EOF。
- 项目采用 Apache License 2.0。

Raft advances durable apply progress before acknowledging writes and accounts for
persisted entries when applying backpressure. This release also hardens graph
mutation, storage and query paths, and makes Go SDK stream closure independent
of response EOF. The project is licensed under Apache License 2.0.

## 升级

单机升级前先备份完整运行状态，停止旧进程，再用新二进制打开兼容的数据目录。Raft 集群保留当前协议，按已验收的版本和协议组合作滚动升级。租户分片部署还需逐个摘流并替换 Router。升级后检查就绪状态，并验证常用的写入和查询。[部署和升级](https://github.com/SamuelSupe/graphdb/blob/v2.7.3/docs/user/release-deployment.zh-CN.md) · [Raft 滚动升级](https://github.com/SamuelSupe/graphdb/blob/v2.7.3/docs/raft-rolling-upgrade.zh-CN.md)

## 下载和校验

| 平台 | 归档 |
| --- | --- |
| Linux x86_64 | `graphdb-v2.7.3-linux-amd64.tar.gz` |
| Linux aarch64 | `graphdb-v2.7.3-linux-arm64.tar.gz` |
| 完整版（含 macOS ARM64 二进制） | `graphdb-v2.7.3.tar.gz` |

将归档和对应的 `.sha256` 放在同一目录。

```sh
archive=graphdb-v2.7.3-linux-amd64.tar.gz
sha256sum -c "$archive.sha256"
tar -xzf "$archive"
./graphdb-v2.7.3-linux-amd64/graphdb version
```

完整版包含源码、Go/Python SDK、OpenAPI、部署示例和发布门禁证据。
`BUILD-METADATA.json` 记录版本、构建提交和 Go 版本。[发布验收](https://github.com/SamuelSupe/graphdb/blob/v2.7.3/docs/release-checklist.md#273-qualification) · [标签流水线](https://github.com/SamuelSupe/graphdb/actions/workflows/release.yml?query=branch%3Av2.7.3)
