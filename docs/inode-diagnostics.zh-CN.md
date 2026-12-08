# inode 持续紧张的诊断

新增观测随程序启动自动启用，通过现有 `GET /v1/metrics`、结构化维护日志和 OTLP 链路上报，无须新增环境变量。指标采集只读取进程内计数和活跃读视图元数据，不遍历数据目录、不等待目录 I/O 执行许可，也不调整压实、GC、保留或背压规则。

## 先区分文件增长与回收

`graphdb_local_entries_total{entry,kind,operation}` 记录本进程普通对象存储路径已执行的文件/目录变化：

- `entry="file"`：`created` 是创建新文件发布到原本不存在的对象键；`linked` 是本地 catalog 发布复用已有 inode 创建硬链接；`replaced` 是替换已有对象；`deleted` 是实际成功 unlink。条件冲突、删除已不存在的对象不会记作创建/删除。
- `entry="directory"`：`created` 是成功 mkdir；`deleted` 是在线空父目录清理中成功 rmdir。共享父目录按自身路径分类，可能归入 `index_other` 或 `other`。
- `kind` 固定为 `index_field`、`index_entity_page`、`index_edge`、`index_catalog`、`index_other`、`snapshot`、`commit`、`ingest`、`task`、`control`、`other`。字段名、版本、租户和对象路径不会进入指标标签。

```promql
# 按类别比较每秒新建与实际删除文件数量
sum by (instance, kind, operation) (
  rate(graphdb_local_entries_total{entry="file",operation=~"created|deleted"}[5m])
)

# 对象路径的观测净增长速率；硬链接增加路径，不增加文件 inode
sum by (instance, kind) (rate(graphdb_local_entries_total{entry="file",operation=~"created|linked"}[5m]))
- sum by (instance, kind) (rate(graphdb_local_entries_total{entry="file",operation="deleted"}[5m]))

# 目录可能比文件回收慢，独立对比
sum by (instance, operation) (
  rate(graphdb_local_entries_total{entry="directory"}[5m])
)
```

这些 counter 是**进程启动后的变化事件，不是当前存量文件数或磁盘实际净 inode 变化**。不补扫升级前历史；不覆盖直接执行的 WAL/Raft 文件操作、恢复/迁移目录替换、catalog 发布以外的硬链接、离线清理及进程外操作。成功 rename/link/unlink 后即计数，即使后续同步或业务提交失败；Raft 回滚也可能改变最终存量。打开的已删除文件、硬链接等也会使 unlink 数与立即释放的 inode 数不一致。结合现有 `graphdb_filesystem_available_inodes` 的实际变化判断是否改善，相同文件系统的 data/wal 角色不能相加。

如果观测平台将 Prometheus 的 `graphdb_` 前缀转换为指标集 `graphdb`，在该指标集中选择 `local_entries_total` 等去掉前缀后的字段；以实际入库字段为准。

## 空目录清理是否跟得上

新版默认启用 `GRAPHDB_INDEX_FLAT_LAYOUT=true`，独立的 `GRAPHDB_INDEX_INCREMENTAL_PACKING` 默认 `false`，同批新增字段小分片合包需要显式开启。两者分别减少新目录与新文件，只影响后续写入，不搬迁、重新合包或拆分历史文件；历史存量仍依赖 GC。多节点混合版本升级期间应显式关闭扁平写入，待全部相关节点升级后再统一开启。对比指标时按实例区分重启后的 counter，详见[文件布局与启用边界](index-flat-layout.zh-CN.md)。

| 指标 | 含义 |
| --- | --- |
| `graphdb_local_parent_prune_total{outcome}` | 非空清理调用的结果：`completed`、`busy`、`budget`、`canceled`、`error`。`completed` 也可能表示父目录仍有有效文件，无需删除 |
| `graphdb_local_parent_prune_pending` | 当前有界延期集合的父目录数；不含正在清理的批次或历史未跟踪目录，上限仍为 1024 |
| `graphdb_local_parent_prune_dropped_total` | 延期集合已满而未能记录新父目录的次数；可能重复遇到同一目录，不能当作唯一残留目录数 |
| `graphdb_local_temp_files_total{outcome}` | 普通对象写入的临时文件 `created`、`published`、失败后成功 `removed`、`cleanup_failed` 次数 |

若文件删除很多而目录删除很少，同时 `busy/budget` 及延期队列持续上升，说明目录回收受并发 I/O 或时间预算影响。`dropped_total` 持续增长表示有一部分目录未进入重试集合，可结合下述历史空目录扫描进度判断。不能根据计数器直接删除版本目录；原有离线 `cleanup-storage` 工具的停机、目录所有权与引用安全要求仍适用。

```promql
sum by (instance, outcome) (rate(graphdb_local_parent_prune_total[5m]))
graphdb_local_parent_prune_pending
increase(graphdb_local_parent_prune_dropped_total[5m])
increase(graphdb_local_temp_files_total{outcome="cleanup_failed"}[5m])
```

## 历史空目录的在线续跑清理

单机 writer/all 开启后台维护时，独立的 worker 扫描 `<prefix>/tenants`，不依赖租户清单、对象 GC 的进度或本进程的删除记录。`GRAPHDB_EMPTY_DIRECTORY_GC_WORKERS` 默认 `6`，支持 `1`～`32`，重启生效。按租户名称的稳定哈希分片，每个租户只由一个 worker 扫描；各 worker 有独立的遍历状态，不会因另一分片正在扫描而返回 `scanner_running`。根目录枚举由各 worker 分别完成，进入租户子树前分流，不复制整棵树的扫描工作。单个大租户仍由一个 worker 处理，提高并发主要加速不同租户之间的清理。

`GRAPHDB_EMPTY_DIRECTORY_GC_INTERVAL` 默认 `250ms`，表示**每个 worker**每批完成后让行的时间；调大可降低扫描负载，设置为 `0` 关闭，重启生效。`GRAPHDB_MAINTENANCE_INTERVAL=0` 同样关闭此后台工作；reader、Raft 和非本地存储不执行。它不占共享维护任务池，也不使用 `GRAPHDB_GC_WORKERS` 的并发额度；租户对象保留策略不影响空目录回收。

- 每个 worker 每批最多 256 个扫描步骤、16 次成功 rmdir，目标工作预算 20ms；目录流分块读取，不为历史目录全量排序或建立全树清单。每个 worker 最多保留 64 层遍历状态/目录句柄，进度状态最大 1MiB。增加 worker 会相应增加目录句柄、扫描内存和元数据 I/O；吞吐受租户分布和磁盘能力影响，不保证线性提升。
- 只递归租户的 `indexes`、`snapshots`、`commits` 子树；保留租户根及这三个入口目录，不扫描 WAL、ingest、task、backup、Raft、恢复控制目录或隐藏路径，不跟随符号链接、不跨文件系统。普通文件（包括孤儿文件和临时文件）完全不删除，有效对象的引用和保留规则不变。
- 删除前重新验证路径、设备和 inode 身份，使用 **rmdir** 确认目录确实为空。清理只尝试取得共享 I/O 许可，避免与目录切换并发；不再要求所有在线读写结束，也不等待全局发布锁或 mkdir 锁。写入/删除从检查父目录前到发布及落盘结束（或登记批量落盘屏障）保护父目录及其祖先；清理仅与目标目录下的这些操作互斥。只有写入被清理目录的操作可能短暂等待该目录的 rmdir，其他目录的读写继续进行。
- 全局 I/O 许可不可用时保留游标并让行，不加入独占等待队列。某个目录有活跃写入、未完成的目录持久化屏障或正在替换时，本轮保留该目录并继续扫描其他目录，下一轮重新检查，避免热点目录长期阻断后面的租户。冻结子树的祖先仍可枚举其他子树；批次间不持有目录扫描 pin。
- 检查点仍为数据目录根下的 `.graphdb-empty-directory-gc.json`，不进入对象列表和复制快照。多 worker 使用 v2 格式，保存全部分片的不可变进度快照；约每 5 秒、某分片整轮结束及正常关闭时原子保存。保存不获取其他 worker 的扫描锁，保存期间产生的新进度保留到下次落盘。相同 worker 数重启恢复各分片进度；单 worker 的 v1 检查点升级时保留已扫描的根目录位置，将进行中的租户交给所属 worker。改变已有多 worker 布局时，重新开始完整扫描，避免沿用旧分片游标漏扫；已删除目录无需回滚。
- Linux 保存目录 cookie 和预读名称；其他平台分批重放当前目录，目录顺序变化造成的遗漏留给下一轮。检查点损坏、路径非法、分片归属错误或格式不兼容时只停止并报告清理错误，不影响普通读写，也不会据此执行删除。旧二进制不识别多 worker 的 v2 清理进度；回退时需在停止进程后备份并移走这个**扫描进度文件**，让旧版重新扫描，业务对象格式不变。新版本使用一个 worker 时仍写出 v1 格式。
- 一轮结束后等待 5 分钟再扫描，补查并发变更或上轮遗漏。崩溃可能重放最近数秒的工作；每次仍重新确认空目录。清理不等待对象写入背压，也不降低写入背压阈值。rmdir 不增加额外目录 fsync；掉电最多使空目录重新出现，由后续扫描回收。

20ms 是协作式预算，**不能打断正在执行的文件系统调用**，检查点落盘也可能超过该时间。清理仍消耗少量磁盘 I/O；持续繁忙时会延期。inode 完全耗尽时检查点临时文件可能创建失败，但已执行的空目录删除不会回滚，进程内进度保留以便重试。该机制不能回收仍被引用的非空索引文件，不能保证某个时刻的 inode 余量。

| 指标 | 含义 |
| --- | --- |
| `graphdb_empty_directory_gc_batches_total{outcome}` | 每批 `paused/busy/completed/idle/canceled/error/disabled` 结果 |
| `graphdb_empty_directory_gc_busy_total{reason}` | 按原因累计冲突次数；一批可遇到多个局部冲突，并继续推进 |
| `graphdb_empty_directory_gc_deferred_directories_total` | 本轮保留、下一轮再检查的目录/子树次数，不是当前积压量 |
| `graphdb_empty_directory_gc_scanned_entries_total` | 检查的目录项数（包含文件和重复访问），不是存量统计 |
| `graphdb_empty_directory_gc_visited_directories_total` | 成功打开扫描的目录次数 |
| `graphdb_empty_directory_gc_deleted_directories_total` | 实际成功 rmdir 数，也计入 `local_entries_total`，两者不能相加 |
| `graphdb_empty_directory_gc_protected_entries_total` | 命名空间、符号链接、设备或深度等保护导致的跳过次数 |
| `graphdb_empty_directory_gc_resumes_total` | 从未完成检查点恢复的次数 |
| `graphdb_empty_directory_gc_workers` / `graphdb_empty_directory_gc_active_workers` | 扫描初始化后的配置 worker 数 / 正在执行批次的 worker 数 |
| `graphdb_empty_directory_gc_depth` / `graphdb_empty_directory_gc_passes` | 各分片最大遍历深度 / 最少已完成轮数；轮数随检查点恢复，布局变化后重新开始 |
| `graphdb_empty_directory_gc_worker_depth{worker}` / `graphdb_empty_directory_gc_worker_passes{worker}` | 各 worker 的遍历深度 / 已完成轮数 |
| `graphdb_empty_directory_gc_worker_deleted_directories_total{worker}` | 各 worker 本进程成功 rmdir 数；是总删除量的拆分，不能与总量再次相加 |

搜索日志 `maintenance_empty_directory_gc_progress`（每个 worker 最多每 30 秒汇总一次）、`maintenance_empty_directory_gc_completed`、`maintenance_empty_directory_gc_failed`。`worker` 是从 0 开始的分片号，`workers` 是配置并发数。`scanned_entries`、`visited_directories`、`deleted_directories`、`busy_batches`、`busy_reasons`、`deferred_directories` 是该 worker 上次日志以来的累计；`busy_batches` 包含遇到冲突但仍继续推进的批次。`depth`、`passes`、`cursor` 是该分片当前进度，`busy_reason` 和 `busy_cursor` 是最近一批最后遇到的冲突及其位置，没有冲突时为空。`completed` 表示该 worker 的本轮遍历结束，可能仍有局部暂缓目录，不表示所有分片或所有历史空目录已清完。

`reason` 是固定枚举，不带租户或路径标签：

| 原因 | 含义及处理 |
| --- | --- |
| `scanner_running` | 同一个 worker 的另一个清理批次仍在运行，本次立即让行；其他分片继续执行 |
| `io_gate` | 全局目录切换/旧父目录清理持有许可，或独占操作已排队；保留游标让行 |
| `directory_change` | 目标子树正在恢复或替换，本轮保留后继续扫描其他目录 |
| `active_mutation` | 目标目录下有未完成的写入/删除，保护 mkdir 到发布/落盘的间隙 |
| `pending_batch_sync` | 目标目录有尚未完成的批量目录 fsync |
| `pending_mkdir_sync` | 目标目录有尚未完成的 mkdir 持久化屏障 |
| `directory_prune` | 与另一次目录删除范围重叠 |
| `filesystem_busy` | 文件系统对 rmdir 返回 EBUSY，本轮保留 |

用 `gc_trace_id` 关联 `graphdb.storage.gc.empty_directories` span，查看 `graphdb.empty_directory_gc.worker`、`workers`、`busy_reason`、`busy_cursor`、`deferred_directories` 及 `busy.<reason>` 计数。指标的 worker 标签最多 32 个值，没有租户、路径等高基数标签。所有指标读取内存，不触发目录遍历。持续排查时同时比较各分片扫描/删除速率、实际 inode 余量和各 busy 原因；局部暂缓计数不能当作唯一目录数。

## GC 扫过什么，为什么保留

`graphdb_gc_objects_total{kind,outcome}` 汇总 GC 观察到的对象类别和结果：

- `visited`：候选遍历；`deleted`：GC 删除调用成功返回；`planned`：dry-run 计划删除。
- `deferred_read_view`：受旧读视图保护；`deferred_root_changed`：引用根发生变化，旧删除证明失效；`deferred_recheck`：删除前二次检查受保护，但重采样时保护已变化。
- Parquet 多版本索引额外区分 `kept_referenced`、`kept_current_or_future`、`kept_unrecognized`、`kept_validation`，分别表示仍被引用、版本不老于当前 catalog、路径/格式未识别、内容校验未证明可删。反向索引也记录 `kept_referenced`。

保留原因不是所有存储格式的完整分类；未覆盖的旧路径仍使用既有保留规则。一次对象可以先 `visited` 再记录保留/删除结果，跨批次与跨轮扫描也会重复计数；**不能累加所有 outcome 作为唯一对象数量，也不能把 deferral counter 当作当前积压总数**。GC `deleted` 保留原有幂等语义，含删除调用时已不存在的对象；实际 unlink 数以 `local_entries_total` 及日志 `deleted_files` 为准。

`graphdb_gc_runs_total{outcome="completed|paused|error|dry_run"}` 记录每次 RunGC 的最终结果。`paused` 是可续跑的分片结果，不是错误；dry-run 错误仍记为 `error`。

```promql
sum by (instance, kind, outcome) (rate(graphdb_gc_objects_total[5m]))
sum by (instance, outcome) (rate(graphdb_gc_runs_total[5m]))
```

## 找到长期保留文件的读视图

| 指标 | 含义 |
| --- | --- |
| `graphdb_local_read_views_active` | 本地活跃 pin 数；一个共享 pin 的多个持有者只计一次 |
| `graphdb_local_read_view_oldest_seconds` | 最老活跃 pin 的持有时间，没有 pin 时为 0 |
| `graphdb_local_read_view_retired_keys` | 有界退役证明表中的键数，不是全部受保护文件数 |

读视图不仅来自查询，写入、缓存加载、异步索引更新、备份等也可能保留它。HTTP 请求结束不保证共享 pin 已释放。若最老年龄持续上涨，同时 GC 的 `deferred_read_view` 增加，应通过下述日志中的 trace ID 查 pin 的创建调用链，而不是直接判定存在长查询或引用泄漏。

## 日志和链路关联

继续搜索 `maintenance_gc_completed`、`maintenance_gc_failed`。原有日志补充以下字段，不额外生成逐文件日志：

- `gc_trace_id`：本轮 `graphdb.storage.gc` 的 trace ID。
- `objects_by_kind`：本轮各类别的 visited、deleted、保留与暂缓计数。
- `deleted_files`、`deleted_directories`：本轮上下文内实际 unlink/rmdir 数。目录可能来自重试集合，属于此前删除文件的父目录，不能全部归因于本轮租户。
- `active_read_views`、`oldest_read_view_age_seconds`、`oldest_read_view_trace_id`、`oldest_read_view_span_id`、`retired_keys`：本租户在本轮 GC 结束时的活跃视图快照。创建方 trace 未被采样/上报时可能查不到；快照为 0 也不否定本轮较早时刻发生过保护。
- `commit_cleanup_skipped_reason`、`index_cleanup_skipped_reason`、`snapshot_cleanup_skipped_reason`、`index_cleanup_error`：清理跳过或校验失败信息。

GC 的上述本地诊断字段仅用于日志、指标、链路，不写入复制/持久化的任务结果，避免运行时年龄、trace ID 或本地物理文件状态影响复制语义。

本地对象 GC 因时间或删除预算暂停时，下一次使用相同租户、保留策略和续跑游标调用 `RunGC`，
会复用尚未扫完目录的排序名称快照，减少大目录反复读取、排序。`graphdb.storage.gc` 新增
`graphdb.gc.enumeration.resumed`、`graphdb.gc.enumeration.directory_hits` 和
`graphdb.gc.enumeration.directory_reads`，分别表示本次是否接续枚举会话、命中目录次数和冷枚举目录次数。

每个本地 `FileStore` 共享 128MiB 名称缓存预算，单目录最多 32MiB，最多 256 个会话；闲置 5 分钟后
不再复用。容量不足、超大目录或并发 GC 无法独占会话时走冷枚举；完成、错误、取消、恢复、清空及
目录替换会丢弃对应状态。缓存仅在进程内存中，重启后按已有对象游标冷续跑，Raft 路径不使用它。
这些限制约束保留的枚举状态，不是目录扫描临时内存或进程 RSS 的上限。

### 索引候选按版本顺序续跑

单机本地索引 GC 对 `indexes/parquet/versions/` 内的 `vN` 目录按**版本数字从旧到新**枚举，
例如 `v2 → v9 → v10`；版本内部按路径顺序遍历。自动 GC 仍保持租户分批轮转，达到删除或时间
预算后将该租户放回队尾，不会为了扫完一个大租户而独占 worker。其他保留阶段、普通列表、
Raft 和非本地存储仍使用原有规则。

候选页除了文件数量，还在目录/条目边界以 **256 步或 20ms** 为目标让行。游标可表示文件位置、
进入目录和完成子树的位置，因此零文件候选的批次也能保存进度，缓存淘汰或进程重启后可从该位置
冷续跑。旧版索引对象游标会安全重开索引阶段，避免字典序转换为数字顺序时漏过旧版本；其他阶段
不会重开。调用方须原样传回 `NextCursor`，不得将其当作对象路径解析或用字符串大小比较进度。

索引目录入口会跳过当前已发布 catalog 的版本及更高版本，避免枚举正在构建或刚发布的文件；
这不是忽略最近若干个历史版本，旧版本内仍可能有有效引用。跳过的目录只计入链路上的
`skipped_versions`，不会虚构其中的对象数或 `kept_current_or_future` 计数。

退出历史子目录时尽量顺带清理空目录，仅在非 dry-run 模式执行 `rmdir`，复用目录身份检查、
活跃写入、待持久化和目录替换保护。非空目录、符号链接、挂载边界和受保护目录不会被递归删除。
忙碌目录让行，后续轮次及独立空目录 worker 会再检查。空候选页不再触发邻接索引历史的引用扫描。
点号开头的合法业务 Kind、字段和文件名正常参与候选枚举；运行时内部路径和未完成的临时文件仍会过滤，空目录删除保护不因此放宽。
排序名称快照在调用方确认已消费完成子树后释放，避免枚举已到末尾但删除预算只处理了半页时重复读目录。

`graphdb.storage.gc.list_candidates` 增加以下属性（统一前缀 `graphdb.gc.list.`）：

- `ordered_versions`、`before_version`：是否使用上述顺序及本页已发布版本边界。
- `directory_steps`、`directories`：本页目录/条目步骤数及进入目录次数，含续跑时重新进入的祖先。
- `deleted_directories`、`busy_directories`、`skipped_versions`：顺带回收、保护让行和跳过版本目录的次数。

这些预算是协作式的：单次文件系统操作、单个冷目录的完整读名和排序仍可能超过 20ms。
因此它主要限制大量稀疏/空目录子树的单页遍历，不能保证巨大单目录或慢磁盘的硬时限。
枚举不持有租户写锁，批次间不保留目录句柄或扫描 pin；仍会消耗磁盘 I/O 和 CPU，应结合在线延时观察。

名称不是删除授权：每批仍重新读取当前 manifest/catalog 和读视图，候选路径重新 `Lstat`；不保存旧
文件元数据、打开的目录句柄或租户锁。续跑沿用本轮开始时间，期间新增或重写的文件保守留至下一轮
完整扫描；普通在线列表读取立即可见这些文件。保留策略、引用校验、读视图保护和删除屏障保持原有规则。

`graphdb.storage.gc` span 增加 `graphdb.gc.*` 结果、扫描/删除/暂缓计数、各类别结果和最老读视图关联字段。`graphdb.storage.gc.prune_empty_directories` span 显示 `graphdb.prune.result`、候选键数及实际删除目录数。已有对象存储写入/删除 span 增加 `graphdb.file.kind`、`graphdb.file.change`，可从具体 trace 查看哪些操作产生新文件、覆盖已有文件或执行删除。没有增加逐文件独立 span；预期的读视图暂缓与清理忙碌仍为非错误结果。

建议按顺序排查：先看 inode 实际余量和写入拒绝，再看文件/目录净增长速率，随后查看 GC 保留类别、视图年龄和空目录重试，最后用 GC 日志里的 trace ID 定位具体调用链。历史存量属于哪些目录仍需独立的、有边界的目录统计；本次观测不以全盘扫描代替实时服务。

## 磁盘字节增长：index、snapshot、commit 与 WAL

以下指标直接使用对象发布长度、已有的文件元数据和 WAL 内存账本，不做目录遍历；
采集端继续抓取 `/v1/metrics` 即可。标签不含租户、字段名、版本或文件路径。

| 指标 | 含义 |
| --- | --- |
| `graphdb_local_object_bytes_added_total{kind,method}` | 已发布对象的字节数；`written` 为新写或覆盖的新内容，`linked` 为硬链接别名的逻辑大小 |
| `graphdb_local_object_bytes_removed_total{kind,reason}` | 已移除旧内容的逻辑字节数；`replaced` 为覆盖前大小，`deleted` 为实际 unlink 的文件大小 |
| `graphdb_local_object_shared_unlink_bytes_total{kind,reason}` | 上一项的子集，删除前观察到多个硬链接；这部分移除不能证明数据块已释放 |
| `graphdb_ingest_wal_disk_bytes` | 当前 WAL 分段与已发布 checkpoint 的合计逻辑大小，启动恢复时恢复基线 |
| `graphdb_ingest_wal_segments` | 当前保留分段数量，包含正在写入的分段 |
| `graphdb_ingest_wal_segment_bytes` | 当前保留分段字节数，不含 checkpoint |
| `graphdb_ingest_wal_checkpoint_bytes` | 当前已发布 checkpoint 字节数 |
| `graphdb_ingest_wal_prune_total{status}` | WAL 分段清理次数，含无删除的成功尝试和错误尝试 |
| `graphdb_ingest_wal_pruned_bytes_total` | WAL 清理实际 unlink 的分段字节数；已不存在的文件不重复计数 |
| `graphdb_ingest_wal_pruned_segments_total` | WAL 清理实际 unlink 的分段数；部分失败后的已完成删除只计一次 |

对象类别沿用 `kind`：`index_field`、`index_entity_page`、`index_edge`、
`index_catalog`、`index_other`、`snapshot`、`commit`、`ingest` 等。snapshot 包括
分片快照，commit 包括单 commit 和 segment，ingest 包括回执及其他摄取元数据。
对象覆盖同时增加新内容和移除旧内容，因此相同大小覆盖的净增长为零；写失败且未
发布的临时文件不计入已发布对象字节数，临时文件异常继续看
`graphdb_local_temp_files_total{outcome="cleanup_failed"}`。

按类别统计最近一小时逻辑空间净增长（GiB），可添加实例/站点过滤：

```promql
(
  sum by (instance, kind) (increase(graphdb_local_object_bytes_added_total[1h]))
  - sum by (instance, kind) (increase(graphdb_local_object_bytes_removed_total[1h]))
) / 1024^3
```

观察每类字节增长速率（bytes/s）；将 `increase(...[1h])` 换成 `rate(...[5m])`
即可。写入高、删除低且净增长持续为正，说明该类别在积累；文件删除数量高但删除
字节少，说明 GC 主要回收了小文件。结合 `graphdb_gc_objects_total` 的保留和暂缓
原因判断为何未回收较大对象。

WAL 当前大小、近一小时每小时净增长（GiB/h）和回收速率：

```promql
graphdb_ingest_wal_disk_bytes / 1024^3
deriv(graphdb_ingest_wal_disk_bytes[1h]) * 3600 / 1024^3
rate(graphdb_ingest_wal_pruned_bytes_total[5m])
```

若 WAL 分段字节持续增加、回收为零，结合
`graphdb_ingest_queue_pending_requests`、`graphdb_ingest_queue_oldest_seconds`、
`graphdb_ingest_wal_prune_total{status="error"}` 及 checkpoint/flush 日志排查保留
水位和清理失败。checkpoint 改写也影响 WAL 总大小，不能仅用 append 减 prune
推算 WAL 净增长。

对象字节计数是**进程启动以来观察到的逻辑增量，不是目录存量或实际磁盘分配量**；
历史文件被删除时可以产生负净增长。重启清零应使用 `rate`/`increase` 处理。
硬链接、文件仍被打开、目录开销、临时文件、整目录恢复切换、其他进程和同一 NAS
上的其他路径均可能使这些计数与 `df` 不一致。WAL gauge 恢复已知分段/checkpoint
基线，也不包含正在构建的临时 checkpoint 或文件系统开销。先用这些增量指标定位
增长类别，再对必要范围做存量核对。
