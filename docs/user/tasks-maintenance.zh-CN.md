# 任务与维护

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
和 commit tail 压力。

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
    "cleanup_index_orphans": true,
    "dry_run": true,
    "max_deletes": 1000
  }'
```

GC 遵守 reader heartbeat，保留活跃 reader 所需对象。当 `max_deletes` 暂停
运行时，将返回的 `checkpoint.next_cursor` 作为 `cursor` 继续。

task 方式：

```sh
curl -sS -X POST "$WRITER/v1/tasks" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d '{"type":"gc","params":{"keep_snapshots":2,"dry_run":false}}'
```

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

重建和删除：

```sh
curl -sS -X POST "$WRITER/v1/indexes/rebuild?async=true" \
  -H 'X-Tenant-ID: demo'
curl -sS -X DELETE "$WRITER/v1/indexes/definitions/host_hostname" \
  -H 'X-Tenant-ID: demo'
```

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
go run ./cmd/graphdb gc demo 604800 604800
go run ./cmd/graphdb repair demo --apply
go run ./cmd/graphdb integrity-audit demo
go run ./cmd/graphdb create-index demo host hostname host_hostname
go run ./cmd/graphdb rebuild-indexes demo
go run ./cmd/graphdb backup-tenant demo
go run ./cmd/graphdb restore-tenant demo <backup-key> --overwrite
go run ./cmd/graphdb restore-drill-tenant demo params.json
```
