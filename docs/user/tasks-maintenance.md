# Tasks And Maintenance

This reference retains 2.x local-disk examples and includes the **3.2.1** rules for version-zero compaction. For 3.x object storage, follow the [deployment guide](release-deployment.md) and [OpenAPI contract](../openapi.yaml).

[中文](tasks-maintenance.zh-CN.md)

Long-running operations use the unified task model.

## Task API

Start:

```sh
curl -sS -X POST "$WRITER/v1/tasks" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d '{"type":"compact"}'
```

List:

```sh
curl -sS "$WRITER/v1/tasks?type=compact&status=running&limit=20" \
  -H 'X-Tenant-ID: demo'
```

Get:

```sh
curl -sS "$WRITER/v1/tasks/<task-id>" -H 'X-Tenant-ID: demo'
```

A missing task returns `404`. Cancellation, deadlines and unavailable storage retain
their `499`, `504` and `503` statuses; unexpected storage failures return a sanitized
`500`. Raft control barriers can interrupt in-flight reads. Reconnect and repeat the
status GET with the same task ID instead of creating another task.

Cancel:

```sh
curl -sS -X POST "$WRITER/v1/tasks/<task-id>/cancel" -H 'X-Tenant-ID: demo'
```

Retry:

```sh
curl -sS -X POST "$WRITER/v1/tasks/<task-id>/retry" -H 'X-Tenant-ID: demo'
```

Task fields include `id`, `type`, `status`, `phase`, progress counters,
`params`, `checkpoint`, `result`, `result_key`, `error`, and timestamps.

Supported task types:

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

Create `bulk_import` tasks through `POST /v1/imports`; the upload endpoint stages
the tenant-scoped source and constructs the task parameters safely. The task
checkpoint records source position, batch number, counts, and sampled issues so
retry can resume without changing stable batch identities.

### Index rebuild recovery

For object-store coordination, a legacy index rebuild owned by the current writer
is active only while its local worker is registered (including queueing and
cleanup). A valid writer lease alone does not keep an exited task alive. Task
lookups and write-admission checks on that writer automatically mark orphaned
tasks as `failed` and clear their running marker when storage is available.
This also handles restarts that reuse a StatefulSet instance ID. Remote owners
still use writer leases; PostgreSQL coordination still uses task-scoped leases.

`finished_at` is set at finalization, not when backfill enters cleanup. Failed
terminal-state persistence emits `index_rebuild_task_finalize_failed`; orphan
recovery emits `index_rebuild_task_recovered` or
`index_rebuild_task_recovery_failed`. These events include the tenant and task ID.
Marker deletion failures emit `index_rebuild_marker_cleanup_failed`.

Legacy index tasks (`result.legacy_index_task=true`) do not support the unified
cancel endpoint; retry requires a failed or canceled task. Do not delete WAL
files to unblock them. After updating the writer, check the task state and
whether pending WAL records decrease; other
backpressure reasons can still prevent progress. No SDK or WAL-format migration
is required for this recovery behavior.

### Automatic recovery priorities and limits

With writer maintenance enabled (`GRAPHDB_MAINTENANCE_INTERVAL > 0`), WAL
`commit_tail_too_long` errors notify a separate serial recovery worker. Up to
256 tenant/reason hints are coalesced, with commit tails prioritized; periodic
scans cover overflow and restarts. Recovery respects `maintenance.auto_compact`
and existing maintenance admission, compacts only published data, and wakes WAL
flush on success. When a maintenance slot is busy, the hint stays coalesced
during a short retry delay while the worker handles other tenants. Repeated
tail failures back off up to 30 seconds (or the
configured retry interval if longer); newly accepted batches cannot bypass it.

Active ingestion no longer skips index-gap repair indefinitely. Automatic
rebuilds respect `indexes.auto_rebuild` / `rebuild_on_stale`, with at most one
outstanding automatic rebuild per server. Failed repairs cool down for five
minutes; successful repairs cool down for at least one minute per tenant.
Existing task fencing and publication checks remain in force. Queued/running
rebuilds can still apply write backpressure to their tenant. Each tenant
maintenance pass has a two-minute budget, and newly created automatic rebuilds
have a five-minute budget including queueing. Manual task deadlines are
unchanged; very large tenants can use manual rebuilds.

Reverse-index construction and immutable uploads run outside the tenant
publication lock. Manifest, index definitions and writer ownership are still
rechecked under the lock before conditional catalog publication. Post-rebuild
synchronous GC has a separate five-second budget so scanning historical objects
cannot consume the whole rebuild deadline. Cleanup timeout does not roll back
published indexes: a task can be `succeeded` with `index cleanup failed` in its
`error`. Remaining objects are retained safely for subsequent regular GC. This
budget does not change standalone GC deadlines.

Accepted WAL batches check index/GC tasks before waiting for the tenant lock,
retain records on maintenance backpressure, and use the existing retry schedule.
The full check still runs under the lock. Forward and reverse incremental indexes
use the batch's actual base graph version, not an assumed single-version step.
Existing index gaps still require background repair. Terminal markers are deleted
conditionally using the task ID and ETag from the same read, preserving newer tasks.

Query caches reuse unchanged immutable index objects across catalog versions,
while preserving tenant/content/schema isolation, ETag revalidation, version
bounds and existing capacity limits. Legacy mutable paths remain version-isolated.
New spans under `graphdb.storage.` include `index_rebuild.task`,
`index_rebuild.lock_wait`, `index_rebuild.publish`, `index_rebuild.cleanup`,
`gc.lock_wait` and `gc.critical_section` to separate building, lock waits,
publication and cleanup. No SDK, WAL-format or environment-variable change is
required.

Inspect `queue_wait_ms`, `duration_ms`, `compacted`, `skipped`, and `errors` in
`maintenance_priority_finished`, together with compact/index-task logs and WAL
pending/oldest age. Pod readiness alone does not prove recovery.

No-op ingestion attempts to retain its validated graph within existing write
cache limits. Snapshot edge shards and entity pages share the existing decoded
cache budget; concurrent immutable-part loads are coalesced, while integrity
checks still read storage. Snapshot spans expose
`graphdb.snapshot.parquet_admission_wait_total_ms`, `parquet_active_total_ms`,
`shared_load_wait_total_ms`, and `shared_loads` (all with the same
`graphdb.snapshot.` prefix). Admission wait is separate from elapsed decode/row
conversion time, not CPU time. Part times are summed, not request wall time.

## Compact

Synchronous endpoint:

```sh
curl -sS -X POST "$WRITER/v1/compact" -H 'X-Tenant-ID: demo'
```

Task:

```sh
curl -sS -X POST "$WRITER/v1/tasks" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d '{"type":"compact"}'
```

Compact writes a snapshot/catalog and publishes a manifest pointing at it. It
reduces reader replay cost and commit tail pressure. Version zero has no commits
to compact. Both the synchronous endpoint and the background task return the
current manifest, initializing it if needed, without writing a snapshot.

With S3 index optimizations, a snapshot can store up to four adjacent logical
shards in one immutable Parquet object. Edge shards share a file only within
one relation type. The planner limits a new group to 2,048 entities or edges
and 2 MiB of estimated data. Large shards remain separate. A sparse edit can
rewrite a whole group. Each member retains its own identity, count and hash.
Cold loads share bounded reads within a group. Health checks read storage
again. Compaction checks reused files under the publication lock, including
the actual references found when it resumes from an existing catalog.

Historical files remain until retention and GC allow removal. When a tenant
already has both snapshot forms, automatic maintenance normally waits for 100
new commit versions before using the small-file trigger again. Lower small-file,
commit-tail or backpressure settings can shorten that wait. See the
[tenant maintenance settings](tenant-config.md) for details. Manual compaction,
recovery and explicit tail, byte and object thresholds keep their existing rules.

## GC

Synchronous endpoint:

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

GC defers files protected by older in-process read views while admitting new queries. When
`max_deletes` pauses a run, pass returned `checkpoint.next_cursor` as `cursor`
to continue.

Task:

```sh
curl -sS -X POST "$WRITER/v1/tasks" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d '{"type":"gc","params":{"keep_snapshots":2,"dry_run":false}}'
```

`ingest_receipt_max_age_seconds` only removes successful ingest receipts
(`failed=0`, no terminal error), including batch and separate idempotency objects.
Expiration is strictly after `finished_at` plus the retention period. Omitted or
`0` in an explicit GC request skips receipt cleanup. Failed, incomplete, corrupt or mismatched records
are retained, as are receipts still needed by the local WAL. Graph data, collector
status, direct commit idempotency records and dead letters are not part of this
policy; dead letters have their own retention setting.

The synchronous endpoint and `gc` task `params` accept the same option. The CLI
accepts receipt retention as the fourth positional argument, for example
`graphdb gc demo 0 0 86400`. These calls use explicit options; omission does not
inherit the tenant's receipt policy. Background GC uses tenant configuration
`maintenance.ingest_receipt_max_age_seconds`: omission inherits the global `12h`
default, explicit `0` opts that tenant out, and a positive value overrides retention.
`GRAPHDB_INGEST_RECEIPT_GC_ENABLED` defaults to `true`; `false` disables automatic
receipt cleanup for all tenants. `GRAPHDB_INGEST_RECEIPT_MAX_AGE` defaults to `12h`
and controls the inherited window. Global environment changes require a restart;
explicit manual GC remains independent of the automatic-cleanup switch.
Background execution is scheduled by `gc_interval_seconds`,
with the existing deletion budget, read-view protection and resumable cursor.
Disabling background GC also disables automatic receipt cleanup.

Cleanup is eventual. Once removed, expired batch status returns `404` and replay
of an old identity is no longer guaranteed to return its historical result.
`deleted_ingest_receipts` counts deleted objects, so two separate copies count
twice. Dry runs only populate `checkpoint.planned_keys`. Background audit event
`maintenance_gc_completed` includes this count and the effective retention seconds.

## Repair And Integrity Audit

Audit:

```sh
curl -sS "$WRITER/v1/control/integrity-audit?deep=true" \
  -H 'X-Tenant-ID: demo'
```

Repair dry-run:

```sh
curl -sS -X POST "$WRITER/v1/control/repair" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d '{"apply":false}'
```

Repair apply:

```sh
curl -sS -X POST "$WRITER/v1/control/repair" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d '{"apply":true}'
```

Use audit after repair to verify the remaining issue count.

Check every tenant for manifests that reference missing commit or commit-segment
objects, and for edges that reference a missing relation type:

```sh
go run ./cmd/graphdb repair-commit-references
```

The command is scan-only by default and reports missing objects, graph
consistency issues, the current version, and the planned repair version. If the
objects cannot be restored from backup, or invalid edges with a missing
relation type must be removed, explicitly allow data loss:

```sh
go run ./cmd/graphdb repair-commit-references --apply --allow-data-loss
```

Apply mode rebuilds the manifest. For `missing_relation_type`, it removes the
invalid edges and publishes a new repair snapshot while preserving readable
entities and other commit data. It then uses the existing repair flow to
compact, rebuild indexes, and verify integrity. Changes contained only in a
missing commit and removed invalid edges cannot be recovered, so
`--allow-data-loss` is mandatory.

## Recovery And Commit Cleanup

Recover unpublished commits:

```sh
curl -sS -X POST "$WRITER/v1/control/recover" -H 'X-Tenant-ID: demo'
```

Cleanup obsolete commit objects:

```sh
curl -sS -X POST "$WRITER/v1/control/cleanup-commits" \
  -H 'X-Tenant-ID: demo'
```

## Indexes

Create a secondary index:

```sh
curl -sS -X POST "$WRITER/v1/indexes" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d '{"name":"host_hostname","kind":"host","field":"hostname"}'
```

List definitions:

```sh
curl -sS "$READER/v1/indexes/definitions" -H 'X-Tenant-ID: demo'
```

Catalog:

```sh
curl -sS "$READER/v1/indexes" -H 'X-Tenant-ID: demo'
```

Health:

```sh
curl -sS "$READER/v1/indexes/health" -H 'X-Tenant-ID: demo'
curl -sS "$READER/v1/indexes/health?deep=true" -H 'X-Tenant-ID: demo'
```

A new catalog version becomes visible after its reverse catalog is durable.
If the reverse catalog write fails, the health endpoint reports the index as
stale or missing until an update or rebuild succeeds.

Rebuild:

```sh
curl -sS -X POST "$WRITER/v1/indexes/rebuild?async=true" \
  -H 'X-Tenant-ID: demo'
```

Drop:

```sh
curl -sS -X DELETE "$WRITER/v1/indexes/definitions/host_hostname" \
  -H 'X-Tenant-ID: demo'
```

New rebuilds started through index endpoints also use the `index_rebuild` task model. Use the
same task ID under `/v1/tasks` to inspect, cancel or retry them. Index endpoints retain their
status response shape. Previously stored separate index task records remain readable, but
cancellation of those legacy records is unsupported. Post-rebuild cleanup warnings appear in
`result.cleanup_warning` and in the index status response's `error`. With S3 index optimizations,
online rebuild tasks give cleanup up to five seconds after publication. The rebuild can succeed
with a warning. Regular GC can reclaim remaining files. This budget leaves the standalone GC
timeout unchanged. See [S3 performance and rollout checks](s3-performance.md).

Local rebuilds run in the ordered index queue while ingest continues publishing. Task success covers the captured graph version; concurrent writes can leave newer index work queued. Check `/v1/indexes/health` for current freshness. Replicated and remote backfills retain their write-admission barriers.

The local runtime tracks task liveness and signals cancellation directly, without task heartbeats.
After restart, inspecting an active record without an executor marks it failed. Retry explicitly
to reuse supported checkpoints; maintenance tasks are not all replayed automatically.


## Backup, Restore, Restore Drill

Start backup:

```sh
curl -sS -X POST "$WRITER/v1/tenants/demo/backup"
```

Restore:

```sh
curl -sS -X POST "$WRITER/v1/tenants/demo/restore" \
  -H 'Content-Type: application/json' \
  -d '{"backup_key":"tenants/demo/backups/...","overwrite":true,"dry_run":false}'
```

Restore drill:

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

Use restore drill to prove backups are usable without overwriting the source
tenant.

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
go run ./cmd/graphdb repair-commit-references
go run ./cmd/graphdb repair-commit-references --apply --allow-data-loss
go run ./cmd/graphdb create-index demo host hostname host_hostname
go run ./cmd/graphdb rebuild-indexes demo
go run ./cmd/graphdb backup-tenant demo
go run ./cmd/graphdb restore-tenant demo <backup-key> --overwrite
go run ./cmd/graphdb restore-drill-tenant demo params.json
```

## Automatic S3 Backups

Automatic backups reuse `tenant_backup` tasks and the maintenance loop. Configure scheduling, retry, verification, restore drills and retention in the [object backup guide](../object-backup.md#automatic-backups). GC reports `checkpoint.deferred_files` when active older read views delay reclamation; a completed scan does not imply every orphan was deleted.

In 2.3.8, tenant-scoped restores require a backup from the same tenant, including
requests through `/v1/tasks`. Scoped restore drills keep automatic isolated
targets; custom targets and cross-tenant migration use the private platform
lifecycle API without a tenant header. See [the security contract](../security-deployment.md).
