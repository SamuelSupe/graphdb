# inode 持续紧张的诊断

新增观测随程序启动自动启用，通过现有 `GET /v1/metrics`、结构化维护日志和 OTLP 链路上报，无须新增环境变量。指标采集只读取进程内计数和活跃读视图元数据，不遍历数据目录、不等待目录 I/O 执行许可，也不调整压实、GC、保留或背压规则。

## 先区分文件增长与回收

`graphdb_local_entries_total{entry,kind,operation}` 记录本进程普通对象存储路径已执行的文件/目录变化：

- `entry="file"`：`created` 是发布到原本不存在的对象键；`replaced` 是替换已有对象；`deleted` 是实际成功 unlink。条件冲突、删除已不存在的对象不会记作创建/删除。
- `entry="directory"`：`created` 是成功 mkdir；`deleted` 是在线空父目录清理中成功 rmdir。共享父目录按自身路径分类，可能归入 `index_other` 或 `other`。
- `kind` 固定为 `index_field`、`index_entity_page`、`index_edge`、`index_catalog`、`index_other`、`snapshot`、`commit`、`ingest`、`task`、`control`、`other`。字段名、版本、租户和对象路径不会进入指标标签。

```promql
# 按类别比较每秒新建与实际删除文件数量
sum by (instance, kind, operation) (
  rate(graphdb_local_entries_total{entry="file",operation=~"created|deleted"}[5m])
)

# 对象文件的观测净增长速率；覆盖写不应加到这里
sum by (instance, kind) (rate(graphdb_local_entries_total{entry="file",operation="created"}[5m]))
- sum by (instance, kind) (rate(graphdb_local_entries_total{entry="file",operation="deleted"}[5m]))

# 目录可能比文件回收慢，独立对比
sum by (instance, operation) (
  rate(graphdb_local_entries_total{entry="directory"}[5m])
)
```

这些 counter 是**进程启动后的变化事件，不是当前存量文件数或磁盘实际净 inode 变化**。不补扫升级前历史；不覆盖直接执行的 WAL/Raft 文件操作、恢复/迁移目录替换、硬链接、离线清理及进程外操作。成功 rename/unlink 后即计数，即使后续同步或业务提交失败；Raft 回滚也可能改变最终存量。打开的已删除文件、硬链接等也会使 unlink 数与立即释放的 inode 数不一致。结合现有 `graphdb_filesystem_available_inodes` 的实际变化判断是否改善，相同文件系统的 data/wal 角色不能相加。

如果观测平台将 Prometheus 的 `graphdb_` 前缀转换为指标集 `graphdb`，在该指标集中选择 `local_entries_total` 等去掉前缀后的字段；以实际入库字段为准。

## 空目录清理是否跟得上

| 指标 | 含义 |
| --- | --- |
| `graphdb_local_parent_prune_total{outcome}` | 非空清理调用的结果：`completed`、`busy`、`budget`、`canceled`、`error`。`completed` 也可能表示父目录仍有有效文件，无需删除 |
| `graphdb_local_parent_prune_pending` | 当前有界延期集合的父目录数；不含正在清理的批次或历史未跟踪目录，上限仍为 1024 |
| `graphdb_local_parent_prune_dropped_total` | 延期集合已满而未能记录新父目录的次数；可能重复遇到同一目录，不能当作唯一残留目录数 |
| `graphdb_local_temp_files_total{outcome}` | 普通对象写入的临时文件 `created`、`published`、失败后成功 `removed`、`cleanup_failed` 次数 |

若文件删除很多而目录删除很少，同时 `busy/budget` 及延期队列持续上升，说明目录回收受并发 I/O 或时间预算影响。`dropped_total` 持续增长表示有一部分目录未进入重试集合，需要核实历史空目录占用。不能根据计数器直接删除版本目录；原有离线 `cleanup-storage` 工具的停机、目录所有权与引用安全要求仍适用。

```promql
sum by (instance, outcome) (rate(graphdb_local_parent_prune_total[5m]))
graphdb_local_parent_prune_pending
increase(graphdb_local_parent_prune_dropped_total[5m])
increase(graphdb_local_temp_files_total{outcome="cleanup_failed"}[5m])
```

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

`graphdb.storage.gc` span 增加 `graphdb.gc.*` 结果、扫描/删除/暂缓计数、各类别结果和最老读视图关联字段。`graphdb.storage.gc.prune_empty_directories` span 显示 `graphdb.prune.result`、候选键数及实际删除目录数。已有对象存储写入/删除 span 增加 `graphdb.file.kind`、`graphdb.file.change`，可从具体 trace 查看哪些操作产生新文件、覆盖已有文件或执行删除。没有增加逐文件独立 span；预期的读视图暂缓与清理忙碌仍为非错误结果。

建议按顺序排查：先看 inode 实际余量和写入拒绝，再看文件/目录净增长速率，随后查看 GC 保留类别、视图年龄和空目录重试，最后用 GC 日志里的 trace ID 定位具体调用链。历史存量属于哪些目录仍需独立的、有边界的目录统计；本次观测不以全盘扫描代替实时服务。
