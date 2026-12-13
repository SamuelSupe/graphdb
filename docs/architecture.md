# GGraphDB 3.1.1 对象存储架构

适用于 **GGraphDB 3.1.1**（Go Module `github.com/SamuelSupe/graphdb/v3`，HTTP API 路径保持 `/v1`）。

[English](architecture.en.md) · [部署指南](user/release-deployment.zh-CN.md) · [生产模板](../deploy/production/README.md)

图提交、快照、派生索引和采集 WAL 保存在 S3 兼容对象存储中。控制面的持久化方式由 `GRAPHDB_COORD_MODE` 决定。

| 模式 | 适用方式 | 需要保留的本地状态 |
| --- | --- | --- |
| `s3cas`（默认） | 对象存储条件写控制清单发布及租约 | 无协调器数据卷 |
| `embedded` | 单实例持有内嵌协调器，不能与独立只读实例配合使用 | 本地协调目录需要持久化 |
| `remote` | 独立协调服务处理租约、条件更新与变更通知 | 每个 Raft 成员需要独立持久目录 |

以下图和条件写过程以 `s3cas` 模式为例。

```mermaid
flowchart LR
  Client["HTTP / GraphQL / Go & Python SDK"] --> Writer["无状态 Writer / All 节点"]
  Client --> Reader["无状态 Reader 节点集群 (1..N)"]

  subgraph Compute["无状态计算层 (Zero Persistent Local Disk)"]
    Writer --> WAL["内存微批合并 Group-Commit WAL"]
    Writer --> Fence["WriterLease 续租与 FenceEpoch 校验"]
    Writer --> Maint["后台压实 / 宽限期 GC / 孤儿 WAL 接管"]
    Reader --> RCache["有界图缓存 + Parquet 页缓存 (内存 / 可选临时盘)"]
  end

  subgraph ObjectStore["S3 兼容对象存储 (AWS S3 / R2 / GCS / MinIO / RustFS)"]
    LeaseObj["tenants/<id>/control/writer-lease.json (If-Match CAS)"]
    WALObj["wal/writers/<stream>/segments/<seq>-<lsn>.wal (If-None-Match)"]
    ManifestObj["tenants/<id>/manifest.parquet (If-Match CAS)"]
    GraphObj["commits/ · snapshots/ · indexes/parquet/ (不可变对象)"]
    HeartbeatObj["tenants/<id>/control/readers/<reader>.parquet"]
  end

  WAL -->|"PutConditional (If-None-Match)"| WALObj
  Fence -->|"PutConditional (If-Match / TTL)"| LeaseObj
  Writer -->|"先写不可变数据对象，再 CAS 发布 Manifest"| GraphObj
  Writer -->|"PutConditional (If-Match)"| ManifestObj
  Maint -->|"读取水位线 + GCGracePeriod"| HeartbeatObj
  RCache -->|"Head / ETag 校验"| ManifestObj
  RCache -->|"HTTP Range + If-Match 随机读取 Footer 与列块"| GraphObj
  Reader -->|"周期性上报可见版本水位线"| HeartbeatObj
```

## 1. 对象存储引擎与条件写契约（`internal/storage/s3.go`）

1. **原子 CAS 原语**：
   - `PutConditional(IfNoneMatch: true)` -> S3 `If-None-Match: "*"`，用于不可变 WAL 段写入、首次创建租约、首次初始化租户头部及幂等记录抢占。
   - `PutConditional(IfMatch: "<etag>")` -> S3 `If-Match: "<etag>"`，用于 `manifest.parquet`、`index_catalog`、租户配置、任务状态推进和 `WriterLease` 续租／接管。
   - 当网络重试导致条件写结果不明确时，自动回查远端状态以区分幂等成功与真实并发冲突（`ErrConflict`）。
2. **条件删除探测与安全降级**：
   - 自动探测对象存储端点是否真实执行 `DELETE` 上的 `If-Match`（识别部分兼容实现静默忽略 `If-Match` 的行为并标记 `ErrConditionalDeleteUnsupported`）。
   - 在已绑定并实时复核当前 `WriterLease` 代次（`writerFenceStillCurrent`）的前提下安全降级删除；批量清理走 S3 `DeleteObjects`（单批最多 1000 个键）。
3. **HTTP `Range` 随机读（`internal/storage/s3_reader.go`）**：
   - `OpenReader` 对 `<= 512 KiB` 的小对象直接一次内联读取；对大型 Parquet 页执行 `HeadObject` 固定文件大小与 `ETag`，并预取末尾 `256 KiB`（覆盖 Parquet Footer、Schema 与 RowGroup 统计信息）。
   - 后续列读取按 `256 KiB` 对齐分块发起 `Range: bytes=start-end` + `If-Match: "<etag>"` 请求，内置 16 块 LRU 缓存。若对象在读取中途被替换，`412 Precondition Failed` 会立即转化为确定性的失效错误，杜绝跨版本脏拼页。

## 2. 读写角色分离与 Lease-CAS 无状态选主（`internal/storage/lease.go`）

- **三种运行模式（`GRAPHDB_MODE`）**：
  - `all`：单节点同时承担读写、租约续租、S3 WAL 刷盘与后台维护。
  - `writer`：专职写入、WAL 接入、异步任务与维护调度。
  - `reader`：纯无状态只读节点，所有变更路由返回 HTTP `405`；不争抢 `WriterLease`，不启动 WAL 与 GC，仅轮询或按 `min_version` 刷新已发布版本并上报读心跳。
- **单写者租约与防脑裂（Split-Brain Fencing）**：
  - 每个租户拥有独立的 `writer-lease.json`，包含 `OwnerID`、`FenceToken`、`FenceEpoch` 与 `ExpiresAt`（`GRAPHDB_WRITER_LEASE_TTL` 默认 `30s`）。
  - 活跃 Writer 后台每 `TTL/3` 自动 CAS 续租；当另一存活节点持有未过期租约时，竞争方立即收到 `ErrLeaseHeld`（HTTP `409`/`503` 可重试）。
  - 若原 Writer 崩溃且租约超过 TTL，新 Writer 通过 `If-Match` 旧租约 `ETag` 原子接管并递增 `FenceEpoch`，先将新 `FenceToken`/`FenceEpoch` 封印至 `manifest.parquet`。即使旧 Writer 从长时间 GC 停顿中恢复，其后续任何 `manifest` 或控制对象 CAS 均因 `ETag` 与 `FenceEpoch` 失配被对象存储直接拒绝。
  - 优雅停机（滚动发布）时，先排空并刷完内存 WAL，再主动调用 `ReleaseHeldWriterLeases` 释放租约，缩短新写入节点的等待时间。

## 3. 零本地盘的对象存储 Group-Commit WAL（`internal/storage/ingest_wal_object.go`）

- **微批合并写入**：
  - 每个活跃 Writer 实例维护独立的对象流前缀 `<prefix>/wal/writers/<stream>/`（包含 `lease.json`、`checkpoint.wal` 和 `segments/<seq>-<lsn>.wal`）。
  - `POST /v1/commits` 同步发布。仅 `POST /v1/ingest/batches` 由 `GRAPHDB_INGEST_MODE` 选择直写或 WAL。启用 WAL 时按可配置的微批窗口合并并发请求，写入带 CRC32 校验的不可变段。`sync` 持久化下 HTTP 202 表示已持久化受理。调用方还需查询 `status_url`，或使用 `Prefer: wait=committed` 等待版本发布并检查失败项。
  - `GRAPHDB_INGEST_WAL_SHARDS` 默认为 1。升级时保持分片数及已配置的实例 ID 不变。读取租户代次最多等待 5 秒，调用方设置的更短期限优先。
- **异步版本合并与检查点折叠**：
  - 后台调度器按租户聚合已受理批次，单次图提交（`IngestDurableBatch`）合并发布为一个新 `manifest` 版本，大幅摊薄高频采集下的对象存储 `PUT` 次数与 CAS 争用。
  - 已完成批次通过 `checkpoint.wal` 折叠活跃记录，并调用 `DeleteBatch` 批量回收旧 WAL 段对象。
- **崩溃重放与孤儿流自动接管（`internal/storage/ingest_wal_orphan.go`）**：
  - 固定 `GRAPHDB_INSTANCE_ID` 的节点重启时，在检查点探测和未完成段重放期间持续续租。打开失败时释放持有的租约，进入可写状态前再次核对租约。
  - 无状态临时容器崩溃且其流 `lease.json` 过期后，其他存活 Writer 的维护循环会自动通过 `RecoverOrphanWriterWALs` CAS 接管孤儿流、按幂等回执去重重放未提交批次，并在排空后清理孤儿流对象。

## 4. 读缓存、水位线与宽限期 GC

- **多级读缓存**。节点分别缓存不可变图（`ReaderCache`）、已解码的实体页和边分片、索引对象以及 S3 对象和范围读取的数据块。索引对象使用内容哈希与 `ETag` 校验。不可变块缓存的内存预算由 `GRAPHDB_BLOCK_CACHE_MAX_MEMORY_BYTES` 控制，默认 128 MiB，所有分片合计执行该上限。该预算只计算驻留的有效载荷，进程还需要为其他缓存、并发读取和解码预留内存。
- **S3 本地缓存目录**。可将 `GRAPHDB_READER_INDEX_CACHE_DIR` 指向本地 SSD 或 `tmpfs`，也可通过 `GRAPHDB_BLOCK_CACHE_DIR` 单独指定块缓存根目录。未单独指定时，块缓存使用索引缓存子目录下的 `blocks/`。两个根目录都未配置时只使用内存缓存。
  - 从 3.1.0 起，索引和块缓存按 S3 端点、区域和桶名的组合划分子目录。切换存储后端时，同名对象不会命中原后端的缓存。切回原后端后可以复用尚未淘汰的数据。
  - 升级后首次读取需要重新预热。旧版目录中的文件不会自动迁移或删除，规划磁盘容量时应计入这些文件以及其他后端的缓存。
- **锁外分页列举与双重读保护 GC**：
  - GC 候选对象列举（`ListObjectsV2` 分页）在租户写锁之外执行，绝不因远端列举阻塞前台提交。
  - 淘汰旧快照与旧 Parquet 索引页时，同时遵守**活跃读视图屏障**、**跨节点 `ReaderHeartbeat` 最低可见版本水位线**以及**最小对象存活宽限期 `GRAPHDB_GC_GRACE_PERIOD`（默认 `5m`）**，确保正在执行长查询的无状态 Reader 不会遇到对象被提前删除的瞬时错误。

## 5. 历史版本与恢复

- 依赖历史读取前，通过租户配置中的 `maintenance.retain_history_window_seconds` 设置保留窗口。GC 和显式提交清理会保留窗口起点及之前最近的基准快照和重放所需的提交。若缺少基准快照，必须保留从空图开始的重放链。读取保留配置出错时停止清理。
- `GET /v1/history` 列出保留的版本元数据。`GET /v1/graph/at` 接受 `version` 或 RFC 3339 时间 `at`。有提交记录时优先使用其创建时间，只剩快照时可能只能使用对象时间。缺失或有歧义的记录可能无法重放。按时间读取会核对解析出的提交标识和时间，避免同名租户重建后误读同一版本号。
- `POST /v1/tenants/{tenant_id}/branch-at` 将历史图写入独立租户。分支不会回退源租户，也不提供历史管理配置的完整还原。
- `GET /v1/ops/cost` 返回进程内累计对象操作量、字节数、缓存和租约争用数据。费用需自行按服务商单价计算。`GET /v1/ops/dr/probe` 应同时核对 `healthy` 和各租户的恢复差距。演练时把 `graphdb coord rebuild-from-s3` 指向隔离目录，使用新读节点核对图数据。

## 6. 模块职责

| 模块 | 职责 |
| --- | --- |
| `cmd/graphdb` | CLI 与 `serve` 服务入口（支持 `all` / `writer` / `reader` 模式） |
| `internal/bootstrap` | S3 / Memory 存储栈装配、读写保护包装、租约续租生命周期与优雅停机释放 |
| `internal/config` | 3.0 环境变量解析与对象存储／角色／WAL／GC 参数校验 |
| `internal/storage` | `S3Store`、HTTP `Range` Reader、`WriterLease` CAS、对象存储 Group-Commit WAL、版本化图与 Parquet 索引、异步任务与宽限期 GC |
| `internal/maintenance` | 自动压实、分批可续跑 GC、索引候选快速回收与孤儿 Writer WAL 自动接管 |
| `internal/graph` / `internal/query` | 属性图数据模型、来源治理、JSON DSL 与 GraphQL 查询规划执行 |
| `internal/httpapi` / `internal/adminui` | `/v1` HTTP API、读写准入背压、诊断指标与内嵌双语管理控制台 |
| `internal/backupstore` | 跨桶／跨区域逻辑快照备份与无本地持久盘流式恢复 |
| `sdk/go` / `sdk/python` | Go 与 Python 官方客户端 SDK（3.1.1） |
