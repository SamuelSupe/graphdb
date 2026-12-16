# GGraphDB 3.3.0 对象存储架构

适用于 **GGraphDB 3.3.0**（Go Module `github.com/SamuelSupe/graphdb/v3`，HTTP API 路径保持 `/v1`）。

[English](architecture.en.md) · [3.2 验证与性能对照](architecture-3.2-validation.zh-CN.md) · [部署指南](user/release-deployment.zh-CN.md) · [生产模板](../deploy/production/README.md)

图提交、快照、派生索引和采集 WAL 保存在 S3 兼容对象存储中。控制面的持久化方式由 `GRAPHDB_COORD_MODE` 决定。

| 模式 | 适用方式 | 需要保留的本地状态 |
| --- | --- | --- |
| `s3cas`（默认） | 对象存储条件写控制清单发布及租约 | 无协调器数据卷 |
| `embedded` | 单实例持有内嵌协调器，不能与独立只读实例配合使用 | 本地协调目录需要持久化 |
| `remote` | 独立协调服务处理租约、条件更新与变更通知 | 每个 Raft 成员需要独立持久目录 |

`embedded` 和 `remote` 模式的协调器快照按未压缩大小计算，上限为 256 MiB。超限时，协调器拒绝生成无法恢复的快照并保留恢复所需的日志。此时应监测日志占用，减少协调器中的活跃元数据，再确认新快照已成功生成。此限制不适用于图数据快照。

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
  - 默认每租户允许两个请求并发受理，普通写入默认仍为一个。显式设置普通写入上限时保留原共享行为，详见[部署指南](user/release-deployment.zh-CN.md)。独立窗口与普通写入共用全局写入容量。只有通过租户排队的请求才采样压力，等待串行受理时不占全局名额。
  - 每租户从 WAL 受理到终态累计待处理批次，包含迟到的受理和恢复记录。达到 `min(32, GRAPHDB_INGEST_FLUSH_MAX_REQUESTS)` 后收紧窗口，降至一半或更低时解除这项限制。超过一次刷新间隔加 500 ms 没有终态进展、队列或维护预算使用约 75%、待建索引需要重建或累计版本跨度达到 48、已有存储背压时也会收紧。压力下新请求独占窗口，已受理批次继续提交和重试。
  - `GRAPHDB_INGEST_WAL_SHARDS` 默认为 1。升级时保持分片数及已配置的实例 ID 不变。读取租户代次最多等待 5 秒，调用方设置的更短期限优先。
- **异步版本合并与检查点折叠**：
  - 独立受理上限为 2 至 4 时，启用 S3 WAL 优化且刷新间隔不超过 1 秒，调度器在同租户排队达到 4 批时即可提前调度。长间隔和未启用该优化的路径保持 12 批。已排队的请求仍受数量、字节、代次和已准备批组约束。突发期间连续重叠的队列将合并间隔限制在配置值和 50 ms 中的较小值，排空后结束。慢 PUT 耗尽间隔时，可从首次入队起等待同一租户已经开始受理的请求，最多为 3 倍配置间隔且不超过 350 ms。这个窗口不会随新请求重置。失败重试仍遵守退避。
  - 新请求保留已就绪租户的队列位置。启用 S3 优化后，租户在完整提交组之间让出工作线程，恢复时也保留已准备组的原子性。`s3cas` 模式创建不可变 WAL 段遇到限流时，在原上传时限内最多退避重试两次。每次沿用原键、正文和创建条件，退避后复核流租约，上传后仍校验所有权。响应丢失或条件冲突都不能作为持久化成功的依据。
  - [受限 S3 上的调优](user/s3-performance.zh-CN.md)分别核算受理、版本发布、回执、索引追平与后台维护。单写入者可以在当前租约内复用经有序 LIST 确认的回执范围，用布隆过滤器记录并发变更。范围未确认、过滤器可能命中或租约变化时，按键精确查找。每个回执仍独立条件创建，发布前后均检查写入所有权。
  - 后台调度器按租户聚合已受理批次，单次图提交（`IngestDurableBatch`）合并发布为一个新 `manifest` 版本，大幅摊薄高频采集下的对象存储 `PUT` 次数与 CAS 争用。
  - 同一租户已有索引工作时，后续 WAL 目标只保留最新清单和有界的变更前值。相同写租约代次下，连续且尚未开工的 WAL 目标可合并。超过增量预算时，丢弃不完整增量，按最终目标重建。正在构建的索引仍按顺序发布，图版本和每批回执独立保留。
  - 本地 WAL 发布图时，若同租户有至少 12 批已受理且未达终态的工作，并且当前组以外还有至少两批，后台索引目标可等待该租户排空。任务在前序工作结束后、申请构建内存之前最多额外等 750 ms。相同目标收到更多变更不会重置计时。队列提前排空时立即唤醒，持续写入时超时后继续构建。可通过 `graphdb_maintenance_phase_seconds{phase="index_wal_drain"}` 直方图观察等待。已经发布的图依旧能按 `min_version` 读取，超出增量覆盖范围时可能退回图读取。
  - 已完成批次通过 `checkpoint.wal` 折叠活跃记录，并调用 `DeleteBatch` 批量回收旧 WAL 段对象。
- **崩溃重放与孤儿流自动接管（`internal/storage/ingest_wal_orphan.go`）**：
  - 固定 `GRAPHDB_INSTANCE_ID` 的节点重启时，在检查点探测和未完成段重放期间持续续租。打开失败时释放持有的租约，进入可写状态前再次核对租约。
  - `s3cas` 模式下，续租响应丢失后若下次条件写冲突，写入节点仅在远端内容与上次未确认的续租请求完全一致、且本地和远端租期都有效时，才用新的 ETag 再尝试一次条件写。任一 WAL 分片失去租约时，空闲节点也会报告未就绪。明确的租约丢失返回可重试的 `409 lease_held`，对象存储不可用返回 `503 object_store_unavailable`。已受理的请求应先按 `Location` 查询状态，重试时保持批次标识和内容不变。
  - 无状态临时容器崩溃且其流 `lease.json` 过期后，其他存活 Writer 的维护循环会自动通过 `RecoverOrphanWriterWALs` CAS 接管孤儿流、按幂等回执去重重放未提交批次，并在排空后清理孤儿流对象。

启用独立 WAL 受理窗口时，`graphdb_admission_per_tenant_limit{pool="write"}` 表示普通写入上限。
`graphdb_ingest_wal_accept_limit_per_tenant` 表示 WAL 配置上限。
`graphdb_ingest_wal_accept_contractions_total` 统计因压力而申请独占多名额窗口的请求次数，
包含后来排队超时或取消的请求。它不能用于推算被拒绝的批次数。共享模式不导出这两项 WAL 指标。
结合待处理字节、终态延迟、索引落后和 HTTP 429 判断是否需要降低发送速率。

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
- `POST /v1/tenants/{tenant_id}/branch-at` 将历史图写入新租户。源租户须已完成初始化且未删除，选择版本 0 会创建空分支。分支保留源版本对内置关系类型的删除，不会回退源租户，也不提供历史管理配置的完整还原。
- 目标租户已存在时，即使版本为 0，也会返回 HTTP 409。创建中断后，如果目标仍处于 `initializing` 状态，可以用相同源租户、相同版本和相同图内容重试。完成前目标不接受其他写入。已受理的本地 WAL 写入会在检查目标是否可用前完成。
- `GET /v1/ops/cost` 返回进程内累计对象操作量、字节数、缓存和租约争用数据。费用需自行按服务商单价计算。`GET /v1/ops/dr/probe` 应同时核对 `healthy` 和各租户的恢复差距。演练时把 `graphdb coord rebuild-from-s3` 指向隔离目录，使用新读节点核对图数据。
- 协调器重建发现图版本回退、清单删除或租户清除记录时，只复用此后发布的正向和反向索引目录，跳过无法判断发布时间的旧版目录。若没有可复用目录，实体扫描可回退到图读取。切换前应重建缺失的索引并将扫描结果与完整读图结果核对。
- `GET /v1/tenant-usage` 按对象统计用量。上次样本至少包含 1000 个对象时，缓存有效期过半后再次访问即可触发后台刷新。缓存过期时，HTTP 请求最多等待刷新 1 分钟，超时后返回标有 `stale`、`stale_reason` 和 `cache_age_ms` 的旧样本，并尝试在后台更新。首次统计和禁用缓存时仍需等待完整扫描。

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
| `sdk/go` / `sdk/python` | Go 与 Python 官方客户端 SDK（3.3.0） |

## 7. 3.2 写入、读取与资源预算

### WAL 的恢复边界

每个流同时只处理一个检查点。写循环冻结存活记录引用和段截止位置，后台任务排序、编码、条件发布并每批最多回收 256 个旧段。每批回收前检查租约。并发追加与终态标记保留在新尾部，直到后续检查点覆盖。新追加仍须满足原有持久化、租约和容量要求。空间耗尽时可能等待回收。

接管孤立的 WAL 流时，写入节点会补齐已准备请求缺失的批次回执或幂等键回执，写入终态后再推进检查点。检查点写入失败时，下一次接管可以直接清理已完成的记录。同一批次的多次尝试按受理时间判断先后，避免迟到的接管覆盖更新的状态。旧记录缺少受理时间时按完成时间比较。

在 embedded 和 remote 模式下，协调层 CAS 成功后还要写入按修订号命名的检查点归档。只有成功后才允许删除覆盖范围内的旧段。归档失败保留旧段及新修订号，以供下一次折叠重试。其他控制对象继续按原策略归档。影子恢复探针将当前检查点与模拟重建结果按 SHA-256 比较，报告 `wal_checkpoints_checked` 和 `wal_checkpoints_unconfirmed`。后者非零时健康检查降级。并发发布也可能短暂触发警告，应在写入稳定后复测。这项检查不逐条验证所有请求、回执或对象，完整容灾仍需实际恢复演练。

### 索引与增量读取

简单的一对一更新可复用写入端的实际变更记录。提交对象的 Parquet 元数据可携带变更前后逻辑指纹的异或差值，最多 64 条。它不参与提交身份或图摘要。对外部 ID 与自身 ID 相同的采集写入，读端在最小子图上重放并核对实际受影响的 ID 与指纹。没有必要提示、身份复杂、模式变化、变更不连续或校验不符时，保留常规图读取路径。整体增量路径默认限制为 16 个版本、512 项变更，已知物理大小的相关提交段超过 8 MiB 时提前回退。旧对象无需重写。

索引使用有序的租户目标和维护预算。常规后台任务上限为 8。达到上限后，最多额外接纳 8 个延后的 WAL 索引目标，在获得构建额度前仅保存清单和有界增量。队列饱和时仍允许同步回退。归档成功、图发布、回执、读节点可见和索引就绪必须分别观察。

### 内存和维护

- `GRAPHDB_INGEST_QUEUE_MEMORY_MAX_BYTES` 默认 256 MiB，由所有 WAL 分片共享。新请求同时检查单片和共享余量。已持久记录、恢复和准备计划照实计入，必要时可暂时超额，排空前限制新写。队列字节与 RSS 口径不同。
- `GRAPHDB_MEMORY_BUDGET_BYTES` 默认 0，保持原配置。启用时最小 64 MiB。例如 `GRAPHDB_MEMORY_BUDGET_BYTES=4GiB` 会将主要缓存、后台构建和适用的 WAL 队列上限按比例缩减到合计约 3 GiB 以内。其余约四分之一为解码、查询、检查点等临时工作预留。较小的 Go 内存软限制优先。单个超大维护任务仍能独占预算运行。该设置无法保证 RSS 硬上限，需结合容器限制和真实大租户压测选值。
- 当总预算触发缩减时，各池的配置值也决定分配比例。若索引持续落后，同时 PUT 次数和峰值内存升高，可在总额不变时单独调整 `GRAPHDB_MAINTENANCE_MAX_BYTES`，核验启动日志中的生效值和其他池的剩余空间。参见[同预算对照](architecture-3.2-validation.zh-CN.md)。
- 紧急维护与定期巡检独立调度。连续优先处理 8 次插队的写入恢复后，为最早排队的任务保留一次机会。并发的孤立 WAL 全流发现共享分页扫描。
- `/v1/ops/cost` 的 `write_groups` 按 WAL、提交、回执、索引、快照及其他对象累计逻辑 PUT 尝试次数及成功载荷字节。共享 WAL 归入系统项。此处无法推断 S3 实际计费或净存量。
- 容量接口按对象分页统计，单列 `reverse_indexes` 和 `extensions`，并给出本地索引回收候选数 `pending_index_gc_candidates`。候选仍须核验读视图、保留期与可达性。对至少 1,000 个对象的租户，缓存有效期已过四分之三时，访问可触发后台刷新。每个服务同时最多主动刷新一个租户，失效样本不会被旧任务重新写回。
