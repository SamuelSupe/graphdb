# 任务与维护

本文保留了 2.x 本地磁盘版示例，并补充 **3.2.1** 的版本 0 压实规则。3.x 对象存储版的配置和接口请参照[部署指南](release-deployment.zh-CN.md)和 [OpenAPI](../openapi.yaml)。

[English](tasks-maintenance.md)

长时间运行的操作统一使用 task 模型。

## Task API

启动：

```sh
curl -sS -X POST "$WRITER/v1/tasks" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d '{"type":"compact"}'
```

列出：

```sh
curl -sS "$WRITER/v1/tasks?type=compact&status=running&limit=20" \
  -H 'X-Tenant-ID: demo'
```

查看：

```sh
curl -sS "$WRITER/v1/tasks/<task-id>" -H 'X-Tenant-ID: demo'
```

任务不存在时返回 `404`。取消、超时和存储不可用分别保留 `499`、`504` 和 `503`
状态，未分类的存储故障返回不包含内部细节的 `500`。Raft 控制操作屏障可能中断
正在进行的读取；重新连接后使用同一个任务 ID 重试状态 GET，不要重复创建任务。

取消：

```sh
curl -sS -X POST "$WRITER/v1/tasks/<task-id>/cancel" -H 'X-Tenant-ID: demo'
```

重试：

```sh
curl -sS -X POST "$WRITER/v1/tasks/<task-id>/retry" -H 'X-Tenant-ID: demo'
```

任务字段包括 `id`、`type`、`status`、`phase`、进度计数、
`params`、`checkpoint`、`result`、`result_key`、`error` 和时间戳。

支持的 task 类型：

- `compact`
- `gc`
- `repair`
- `export_snapshot`
- `replay_deadletters`
- `index_rebuild`
- `tenant_backup`
- `tenant_restore`
- `tenant_restore_drill`
- `bulk_import`

`bulk_import` 应通过 `POST /v1/imports` 创建；上传接口会在租户范围内暂存
源文件并安全构造 task 参数。task checkpoint 记录源位置、批次号、计数和
问题样本，使 retry 可以在保持稳定 batch identity 的前提下恢复。

### 索引重建任务恢复

使用对象存储协调时，属于当前 writer 的旧式索引重建任务，只有本机 worker
仍在登记表中（包括排队和清理阶段）才算存活。有效的 writer 租约不能让已退出
的任务继续保持运行状态。在该 writer 上查询任务或检查写入背压时，只要存储
可用，就会自动将孤儿任务标记为 `failed` 并清理运行标记；StatefulSet 重启后
复用实例 ID 的情况也适用。远端 owner 仍按 writer 租约判断，PostgreSQL 协调
仍按任务级租约判断。

`finished_at` 在任务收尾时设置，不再在 backfill 进入 cleanup 时提前填写。
终态持久化失败会记录 `index_rebuild_task_finalize_failed`，孤儿任务恢复记录
`index_rebuild_task_recovered` 或 `index_rebuild_task_recovery_failed`，日志包含
租户和任务 ID。运行标记删除失败记录 `index_rebuild_marker_cleanup_failed`。

旧式索引任务（`result.legacy_index_task=true`）不支持统一的 cancel 接口，
retry 也要求任务已经失败或取消。不要通过删除 WAL 文件解除阻塞。更新 writer
后，应核对任务状态及 WAL 待处理记录是否减少；其他背压原因仍可能阻止写入推进。这项恢复逻辑不需要升级
SDK，也不改变 WAL 格式。

### 自动恢复的优先级与边界

启用 writer 后台维护（`GRAPHDB_MAINTENANCE_INTERVAL > 0`）时，WAL 遇到
`commit_tail_too_long` 会通知独立的串行恢复 worker；最多合并保留 256 个
租户/原因通知，commit tail 优先，周期扫描负责溢出和重启后的兜底。
恢复遵守租户 `maintenance.auto_compact` 和现有维护并发限制，只压实已发布
数据；成功后立即唤醒 WAL flush。维护槽位忙时，保留合并后的提示并短暂延后重试，worker
可继续处理其他租户。持续失败的 tail 重试采用递增退避，通常上限
30 秒（若原始重试间隔更长则保留该间隔），新到批次不会绕过此退避。

活跃租户仍会检查索引缺口，不再因持续 ingest 永久跳过。自动重建继续遵守
`indexes.auto_rebuild` / `rebuild_on_stale`，每个 server 最多一个未结束的自动
重建任务，失败冷却 5 分钟，成功后同租户至少冷却 1 分钟。仍使用现有任务、
租约和发布校验；排队/运行中的重建仍可能对该租户写入施加背压。
每次租户维护预算为 2 分钟，新建自动重建任务预算为 5 分钟（含排队），
手动任务时限不变；超大租户可通过手动重建处理。

索引重建的反向索引构建和不可变对象上传在租户发布锁外执行；取得锁后仍须
重新校验 manifest、索引定义和写入所有权，再条件发布目录。使用 S3 索引优化的在线任务
为发布后的同步清理单独预留最多 5 秒。清理超时不撤销已发布的索引。重建任务可显示
`succeeded`，同时在任务的 `result.cleanup_warning` 和索引状态的 `error` 中记录原因。
后续常规 GC 可回收剩余对象。该预算不改变独立 GC 接口的时限。
参阅 [S3 性能调优与上线检查](s3-performance.zh-CN.md)。

已接收的 WAL 批次在等待租户锁之前检查索引/GC 任务，遇到维护背压保留记录并
沿用原有重试调度；取得锁后仍做完整校验。多提交批次按批次开始时的图版本更新
正向和反向索引，不再假定每批只推进一个版本。已有索引缺口仍需后台重建恢复。
终态运行标记使用同一次读取的 task ID 和 ETag 条件删除，避免误删新任务。

查询缓存跨目录版本复用未变化的不可变索引对象，仍隔离租户、内容哈希和 schema，
保留 ETag 重新验证、版本边界和原有容量限制；不复用可变旧式路径。
新增 `graphdb.storage.index_rebuild.task`、`index_rebuild.lock_wait`、
`index_rebuild.publish`、`index_rebuild.cleanup`、`gc.lock_wait` 和
`gc.critical_section` span（省略项同样带 `graphdb.storage.` 前缀），用于区分
构建、等待锁、发布和清理时间。无需调整 SDK、WAL 格式或新增环境变量。

排查恢复进度可查看 `maintenance_priority_finished` 的 `queue_wait_ms`、
`duration_ms`、`compacted`、`skipped` 和 `errors`，结合 compact、index task
日志及 WAL pending/oldest age 判断，不能只看 Pod Ready。

写入无变化批次会尝试保留已校验的图缓存，仍受原有租户数/字节限制。
实体页与快照边分片共用原有解码缓存预算；同一不可变分片的并发读取合并，
完整性检查仍回源。快照 span 新增 `parquet_admission_wait_total_ms`、
`parquet_active_total_ms`、`shared_load_wait_total_ms` 和 `shared_loads`
（均带 `graphdb.snapshot.` 前缀）。前两者区分解码排队与实际解码/转换经过
时间，并非 CPU 时间；多个分片的时间是累加值，不等于请求墙钟耗时。

## Compact

同步接口：

```sh
curl -sS -X POST "$WRITER/v1/compact" -H 'X-Tenant-ID: demo'
```

异步 task：

```sh
curl -sS -X POST "$WRITER/v1/tasks" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d '{"type":"compact"}'
```

Compact 写入 snapshot/catalog 并发布指向它的 manifest，降低 reader 回放成本
和 commit tail 压力。版本 0 没有可压实的提交，服务会返回当前 manifest，
缺少时先初始化，不生成快照。同步接口与后台任务行为相同。

开启 S3 索引优化后，快照可以把最多 4 个相邻逻辑分片合并到同一个不可变 Parquet
对象中。不同关系类型的边分开存放。合并时每组最多 2,048 个实体或边，估算大小
不超过 2 MiB。超过上限的单个分片仍独立存放。稀疏更新可能重写同组其他分片。
每个逻辑分片保留自己的标识、数量和哈希。冷读在同一组内共享有大小限制的读取，
健康检查仍会重新访问存储。压实在发布锁内复核复用文件，恢复任务时按已落盘的
目录核对实际引用。

历史文件要等保留期和 GC 允许后才能删除。已有完整快照和分片目录时，自动维护
默认等新增 100 个提交版本后再评估小文件条件。调低小文件、提交尾或背压阈值
可以缩短等待，详见[租户维护设置](tenant-config.zh-CN.md)。手动压实、恢复和
显式配置的提交尾、字节及对象数量条件沿用原规则。

## GC

同步接口：

```sh
curl -sS -X POST "$WRITER/v1/control/gc" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d '{
    "keep_snapshots": 2,
    "deadletter_max_age_seconds": 604800,
    "task_max_age_seconds": 604800,
    "ingest_receipt_max_age_seconds": 86400,
    "cleanup_index_orphans": true,
    "dry_run": true,
    "max_deletes": 1000
  }'
```

GC 按进程内活跃读视图延迟回收旧文件，期间继续允许新查询。当 `max_deletes` 暂停
运行时，将返回的 `checkpoint.next_cursor` 作为 `cursor` 继续。

task 方式：

```sh
curl -sS -X POST "$WRITER/v1/tasks" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d '{"type":"gc","params":{"keep_snapshots":2,"dry_run":false}}'
```

`ingest_receipt_max_age_seconds` 只清理成功的 ingest 批次回执（`failed=0` 且无
终态错误），包括批次和独立幂等键两份对象，按 `finished_at` 计算，严格超过
保留期后才可删除。显式 GC 请求中省略或设为 `0` 时不清理回执；失败、未完成、
损坏或身份不一致的记录继续保留，本地 WAL 仍在使用的回执会延后清理。此参数不清理图数据、死信、
采集器状态或直接 commit 的幂等记录；死信仍由自己的保留策略控制。

同步接口和 `gc` task 的 `params` 使用相同参数；CLI 第四个位置参数可指定回执
保留秒数，例如 `graphdb gc demo 0 0 86400`。这些调用使用显式参数，省略不会
自动套用租户的回执策略。后台 GC 使用租户配置
`maintenance.ingest_receipt_max_age_seconds`：省略时继承全局默认 `12h`，显式 `0`
关闭该租户回执自动清理，正数覆盖保留秒数。服务配置
`GRAPHDB_INGEST_RECEIPT_GC_ENABLED` 默认 `true`，设为 `false` 时关闭所有租户的
回执自动清理；`GRAPHDB_INGEST_RECEIPT_MAX_AGE` 默认 `12h`，可调整继承的窗口。
两项全局配置修改后重启生效，显式手动 GC 不受自动清理开关控制。后台继续沿用
`gc_interval_seconds` 的调度、
删除预算、读视图保护和断点续扫；后台 GC 被关闭时不会自动清理。

回收异步执行，因此超过保留期不代表立即删除。真正删除后，批次查询会返回
`404`，旧身份不再保证返回历史结果。`deleted_ingest_receipts` 是删除的对象数，
同批次的两份回执分别计数；预演仅在 `checkpoint.planned_keys` 中列出计划。
后台日志 `maintenance_gc_completed` 同时记录该计数和生效的保留秒数。

## Repair 与完整性审计

审计：

```sh
curl -sS "$WRITER/v1/control/integrity-audit?deep=true" \
  -H 'X-Tenant-ID: demo'
```

repair 预演：

```sh
curl -sS -X POST "$WRITER/v1/control/repair" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d '{"apply":false}'
```

repair apply：

```sh
curl -sS -X POST "$WRITER/v1/control/repair" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d '{"apply":true}'
```

repair 后再次运行 audit，确认剩余问题数量。

## 恢复与 Commit 清理

恢复未发布 commit：

```sh
curl -sS -X POST "$WRITER/v1/control/recover" -H 'X-Tenant-ID: demo'
```

清理过期 commit 对象：

```sh
curl -sS -X POST "$WRITER/v1/control/cleanup-commits" \
  -H 'X-Tenant-ID: demo'
```

## 索引

创建二级索引：

```sh
curl -sS -X POST "$WRITER/v1/indexes" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d '{"name":"host_hostname","kind":"host","field":"hostname"}'
```

查看定义和目录：

```sh
curl -sS "$READER/v1/indexes/definitions" -H 'X-Tenant-ID: demo'
curl -sS "$READER/v1/indexes" -H 'X-Tenant-ID: demo'
```

健康检查：

```sh
curl -sS "$READER/v1/indexes/health" -H 'X-Tenant-ID: demo'
curl -sS "$READER/v1/indexes/health?deep=true" -H 'X-Tenant-ID: demo'
```

反向索引目录持久化后，新目录版本才对查询和健康检查可见。反向目录写入失败时，
健康检查报告索引过期或缺失，直至后续更新或重建成功。

重建和删除：

```sh
curl -sS -X POST "$WRITER/v1/indexes/rebuild?async=true" \
  -H 'X-Tenant-ID: demo'
curl -sS -X DELETE "$WRITER/v1/indexes/definitions/host_hostname" \
  -H 'X-Tenant-ID: demo'
```

通过索引接口创建的新重建任务也使用 `index_rebuild` 任务模型，可以用同一个 task ID
在 `/v1/tasks` 下查询、取消或重试。索引接口仍保留原有状态响应。以前单独保存的索引任务
记录继续可读，但不支持取消旧任务记录。重建后的清理问题记录为 `result.cleanup_warning`；
索引接口同时通过 `error` 展示该警告，此时重建本身仍可成功。

本地重建进入有序索引队列，ingest 可继续发布。任务成功表示已处理捕获的图版本；持续写入时，更新的索引工作仍可能排队。请通过 `/v1/indexes/health` 核对当前新鲜度。副本和远程回填仍保留写入准入屏障。

本地进程直接管理任务存活与取消，不需要任务心跳。重启后查询到没有执行者的活动任务时，
将其标记为失败，可显式重试并复用支持的 checkpoint；不会自动重跑所有维护任务。


## 备份、恢复与恢复演练

启动备份：

```sh
curl -sS -X POST "$WRITER/v1/tenants/demo/backup"
```

恢复：

```sh
curl -sS -X POST "$WRITER/v1/tenants/demo/restore" \
  -H 'Content-Type: application/json' \
  -d '{"backup_key":"tenants/demo/backups/...","overwrite":true,"dry_run":false}'
```

恢复演练：

```sh
curl -sS -X POST "$WRITER/v1/tenants/demo/restore-drill" \
  -H 'Content-Type: application/json' \
  -d '{
    "target_tenant_id": "demo-drill",
    "cleanup": true,
    "query_templates": ["hosts-by-region"],
    "query_timeout_ms": 3000
  }'
```

恢复演练用于证明备份可用，同时不覆盖源租户。

## CLI

```sh
go run ./cmd/graphdb start-task demo compact
go run ./cmd/graphdb list-tasks demo
go run ./cmd/graphdb task demo <task-id>
go run ./cmd/graphdb cancel-task demo <task-id>
go run ./cmd/graphdb retry-task demo <task-id>
go run ./cmd/graphdb compact demo
go run ./cmd/graphdb gc demo 604800 604800 86400
go run ./cmd/graphdb repair demo --apply
go run ./cmd/graphdb integrity-audit demo
go run ./cmd/graphdb create-index demo host hostname host_hostname
go run ./cmd/graphdb rebuild-indexes demo
go run ./cmd/graphdb backup-tenant demo
go run ./cmd/graphdb restore-tenant demo <backup-key> --overwrite
go run ./cmd/graphdb restore-drill-tenant demo params.json
```

## S3 自动备份

自动备份复用 `tenant_backup` 任务和维护循环。定时、重试、校验、恢复演练及保留清理见[对象备份指南](../object-backup.zh-CN.md#自动备份)。GC 在旧读视图阻止回收时报告 `checkpoint.deferred_files`，扫描完成不代表所有孤儿文件都已删除。

2.3.8 起，带租户作用域的恢复只接受同租户备份，包括 `/v1/tasks` 入口。
恢复演练可使用自动隔离目标；自定义目标、跨租户迁移通过不带租户头的私有平台生命周期接口执行。
具体鉴权约束见[安全部署](../security-deployment.zh-CN.md)。
