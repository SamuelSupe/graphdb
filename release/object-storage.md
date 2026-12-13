# GGraphDB v3.2.0

[Deployment and upgrades](https://github.com/SamuelSupe/graphdb/blob/v3.2.0/docs/user/release-deployment.md) · [中文部署指南](https://github.com/SamuelSupe/graphdb/blob/v3.2.0/docs/user/release-deployment.zh-CN.md) · [Architecture](https://github.com/SamuelSupe/graphdb/blob/v3.2.0/docs/architecture.en.md) · [架构说明](https://github.com/SamuelSupe/graphdb/blob/v3.2.0/docs/architecture.md)

This stable release comes from the `3.0` object-storage branch. Select `v3.2.0` explicitly. GitHub Latest follows the 2.x local-disk series on `main`. GGraphDB 3.2.0 retains the HTTP namespace `/v1`, the Go module `github.com/SamuelSupe/graphdb/v3` and the existing graph digest and WAL frame formats.

## Changes since v3.1.1

- WAL acceptance defaults to two concurrent requests per tenant and narrows to one under pressure. Setting only `GRAPHDB_WRITE_MAX_PER_TENANT` keeps the shared gate. Set `GRAPHDB_INGEST_WAL_MAX_PER_TENANT=0` to opt back into sharing. Consecutive queued WAL updates under the same writer fence can rebuild one final catalog when the delta budget fills.
- Separate WAL limits of 2–4 enable early dispatch at 12 batches. Overlapping tails use at most 50 ms for batching. With at least 12 outstanding batches and two or more outside the current publication, a local index build can coalesce for up to 750 ms before requesting memory. Monitor acceptance latency, time to a versioned read and object costs together.
- A stream can persist new appends while one frozen checkpoint is encoded, published and cleaned up. Coordinated stores must write a revision-addressed checkpoint archive before deleting the covered WAL segments. A failed archive retains the segments for retry. The shadow recovery probe reports unconfirmed checkpoint images separately from graph version lag.
- All WAL shards share the configured queue limit. An optional process budget coordinates major cache, queue and maintenance limits with Go's soft memory limit.
- Simple ingest upserts can use the indexed read path while the catalog lags. A compact, optional Parquet hint lets readers verify the resolved changes against the writer. Missing hints, unsupported identity rules or discrepancies retain the conservative fallback.
- WAL index targets can wait for build capacity without retaining full graphs. Urgent maintenance and scheduled sweeps run independently. The usage and cost APIs distinguish reverse indexes, pending GC hints and write groups.

See the [validation report in Chinese](https://github.com/SamuelSupe/graphdb/blob/v3.2.0/docs/architecture-3.2-validation.zh-CN.md) for recovery checks, a six-round WAL comparison and memory sizing results. The [final burst tests](https://github.com/SamuelSupe/graphdb/blob/v3.2.0/docs/wal-burst-3.2.zh-CN.md) show faster read visibility with the default flush interval at the cost of higher acceptance P99 and more PUTs. Throughput under a 512 MiB budget varied across runs.

## Downloads

The full archive includes source, SDKs, documentation and binaries for Linux AMD64, Linux ARM64 and macOS ARM64. Both Linux binaries are also available separately. Verify the matching `.sha256` file before extracting. Compare `graphdb version` with `BUILD-METADATA.json`.

## Upgrade

Drain all writers and check receipts. Stop services, back up the whole object prefix and any coordinator state, then upgrade all nodes together. Keep the same prefix, coordinator mode, identities and WAL shard count. Validate recovery, idempotent replay, versioned reads and index catch-up before resuming traffic. Mixed-version operation and in-place downgrades have not been qualified. Restore an isolated pre-upgrade backup for rollback. Local 2.x data directories require a separate migration.

## 中文说明

3.2.0 沿用 `3.0` 对象存储分支、HTTP `/v1`、Go 模块路径和现有图摘要、WAL 帧格式。

- 检查点编码、上传与旧段回收期间，同流可继续追加。使用协调层时，旧段必须等到可供重建的归档写入成功后才能回收。影子恢复探针分别报告图版本差和未确认的检查点。
- 默认每租户可并发受理两个 WAL 请求，压力上升时收紧至一个。只配置普通写入上限或设置 `GRAPHDB_INGEST_WAL_MAX_PER_TENANT=0` 时沿用共享模式。同一租约代次的连续 WAL 索引目标在增量超出预算时合并为一次最终重建。见[同版本性能对照](https://github.com/SamuelSupe/graphdb/blob/v3.2.0/docs/wal-admission-3.2.zh-CN.md)。
- 独立受理上限为 2 至 4 时，排队达到 12 批可以提前刷新，连续重叠的尾批最多合并 50 ms。同租户待处理量达到 12 批且当前组以外还有至少两批时，后台索引任务可在申请内存前等待排空，额外等待不超过 750 ms。见[突发写入与尾延迟对照](https://github.com/SamuelSupe/graphdb/blob/v3.2.0/docs/wal-burst-3.2.zh-CN.md)。
- WAL 分片共享队列总额。可选的进程预算统一调整主要缓存、队列和维护额度，并设置 Go 软内存限制。
- 为简单采集更新附加可选的 Parquet 指纹。局部重放与提交结果一致时，读者可在索引落后期间增量查询。复杂身份规则、缺少必要信息或不一致时保留原回退路径。
- 索引繁忙时可延后处理有界数量的 WAL 目标。紧急维护和定时巡检独立运行。容量与成本接口增加反向索引、待检查的回收候选和分类写入统计。

请按 `v3.2.0` 标签下载对象存储版。GitHub Latest 仍指向 2.x 本地磁盘版。默认刷新间隔下，突发写入能更早读到最新数据，但受理 P99 和 PUT 次数增加。512 MiB 预算下的吞吐收益不稳定。

完整包包含源码、文档、SDK 及 Linux AMD64、Linux ARM64 和 macOS ARM64 程序。另提供两个 Linux 单平台包。解压前使用对应的 `.sha256` 文件校验，解压后核对 `graphdb version` 与 `BUILD-METADATA.json`。

从 3.0.0 或 3.1.x 升级时，先排空写入、核对回执、停机并备份完整的对象前缀和协调器状态。统一升级各节点并保留原配置，核验重启、幂等请求、版本读取和索引追平后恢复流量。混合版本运行及原地降级未经验证。回退时应在隔离环境恢复升级前的备份。2.x 本地数据需另行迁移。
