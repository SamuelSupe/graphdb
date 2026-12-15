# GGraphDB v3.2.1

[Deployment and upgrades](https://github.com/SamuelSupe/graphdb/blob/v3.2.1/docs/user/release-deployment.md) · [中文部署指南](https://github.com/SamuelSupe/graphdb/blob/v3.2.1/docs/user/release-deployment.zh-CN.md) · [Architecture](https://github.com/SamuelSupe/graphdb/blob/v3.2.1/docs/architecture.en.md) · [架构说明](https://github.com/SamuelSupe/graphdb/blob/v3.2.1/docs/architecture.md)

This patch for the `3.0` object-storage branch fixes WAL recovery, empty-tenant reads and historical branching. Select **v3.2.1** explicitly. GitHub Latest follows the 2.x local-disk series on `main`.

## Changes since v3.2.0

- **WAL leases.** In `s3cas` mode a writer can recover from a lost renewal response after verifying the stored lease and both deadlines. An idle shard that loses its lease now makes the writer unready. Clients waiting for a commit receive fatal WAL errors promptly. Lease loss and object-store unavailability return retryable `409 lease_held` and `503 object_store_unavailable`, respectively.
- **Batch recovery.** Replay repairs missing batch or idempotency receipts for prepared requests. Takeover records terminal results before advancing the checkpoint. A delayed recovery uses acceptance times, when available, to preserve newer batch outcomes.
- **Empty tenants and branches.** Compaction at version zero initializes a missing manifest without writing an empty snapshot. Cold reads validate and load legacy schema-only snapshots. `branch-at` returns `409` for an existing destination even at version zero. Branches preserve deletions of standard relation types. Resume an interrupted branch with the same source, graph version and contents.
- **Queries and usage.** `HAVING` compares grouped timestamps as instants with nanosecond precision. Pagination and aggregation count scanned in-memory index keys against query limits. If an expired usage sample covers at least 1,000 objects, `GET /v1/tenant-usage` waits up to one minute for a refresh and can return the previous sample with `stale=true`. Cold requests still need a full scan.
- **Coordination.** Watch subscribers receive independent values. Embedded and Raft coordinators reject new snapshots above the existing 256 MiB uncompressed restore limit and retain recovery logs. Monitor log growth if this occurs. The upgrade leaves existing oversized coordinator snapshots untouched. Graph snapshots are outside this limit.

## Upgrade and recovery

Drain writers, reconcile receipts, stop services and back up the full object prefix and coordinator state. Upgrade all nodes together, preserving the prefix, coordination mode, identities and WAL shard count. Verify replay, versioned reads and index catch-up before restoring traffic.

After a durable `202`, a replacement writer with a different ID can report ready while the batch status URL still returns `404`. Poll with backoff until your recovery deadline. If you retry, keep the same batch identity, idempotency key and payload. A collected receipt can also return `404`, so check retention before resubmitting.

The HTTP `/v1` namespace, Go module path, graph digest algorithm and WAL frame format are unchanged. Exact retries of committed WAL batches add `attempt-resolutions` records that remain until tenant cleanup without extending receipt retention. On stores without conditional deletion, an older writer may display a resolved failure. Mixed-version operation and in-place downgrades have not been verified. For rollback, restore the pre-upgrade backup in isolation and reconcile subsequent writes. Local 2.x directories require migration.

## Downloads

The full archive contains source, documentation, SDKs and binaries for Linux AMD64, Linux ARM64 and macOS ARM64. Both Linux binaries also have standalone archives. Verify the matching `.sha256` file before extracting and compare `graphdb version` with `BUILD-METADATA.json`.

## 中文说明

**v3.2.1** 是 `3.0` 对象存储分支的修复版本。请按标签下载，GitHub Latest 继续指向 2.x 本地磁盘版。

- **WAL 续租与接管。** `s3cas` 模式下，续租响应丢失后可核对远端租约和两端有效期再尝试续租。空闲分片失去租约也会使写入节点报告未就绪。等待提交的调用方能及时收到 WAL 故障，失去租约和对象存储不可用分别返回可重试的 `409 lease_held` 和 `503 object_store_unavailable`。
- **批次恢复。** 重放已准备的请求时补齐缺失的批次或幂等键回执。接管时先记录终态再推进检查点。有受理时间的记录按受理顺序判定，避免迟到的恢复覆盖较新的批次结果。
- **空租户与历史分支。** 版本 0 压实只在需要时初始化清单，不生成空快照。冷读可校验并加载旧版仅含类型定义的快照。若目标租户已存在，即使版本为 0，`branch-at` 也会返回 `409`。源图已删除的标准关系类型不会在分支中重新出现。中断后可用同一来源、版本和图内容继续创建。
- **查询与用量。** `HAVING` 按实际时间点比较分组时间，保留纳秒精度。分页和聚合将扫描过的内存索引键计入查询成本。若过期的用量样本含至少 1,000 个对象，刷新等待上限为 1 分钟，超时可返回标有 `stale=true` 的旧样本。首次采样仍需完整扫描。
- **协调层。** Watch 订阅者之间隔离事件内容。嵌入式和 Raft 协调器拒绝生成解压后超过 256 MiB 恢复上限的快照，并保留恢复日志。此时请监控日志增长。升级不会自动修复已有超限快照。图快照不受该限制。

升级前排空写入、核对回执，停机备份整个对象前缀和协调器状态。统一升级所有节点，保留前缀、协调模式、节点身份和 WAL 分片数。核验幂等重放、版本读取和索引追平后恢复流量。

收到持久化 `202` 后，若由不同实例 ID 的写入节点接管，即使新节点已就绪，批次状态仍可能暂时返回 `404`。请在恢复期限内退避轮询。回执被回收后也可能返回 `404`，重发前先核对保留期，并保持批次身份、幂等键和内容不变。

HTTP `/v1`、Go 模块路径、图摘要算法和 WAL 帧格式保持不变。按原内容重试已提交的 WAL 批次会新增 `attempt-resolutions` 记录，保留至租户清理，不延长原回执有效期。若存储不支持条件删除，旧写入程序可能显示已解决的失败。混合版本运行与原地降级未经验证，回退时应在隔离环境恢复升级前备份，并核对备份之后的写入。2.x 本地数据需另行迁移。

完整包包含源码、文档、SDK 及 Linux AMD64、Linux ARM64、macOS ARM64 程序。另有两个 Linux 单平台包。解压前校验配套的 `.sha256` 文件，并核对 `graphdb version` 与 `BUILD-METADATA.json`。
