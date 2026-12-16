# Tenant And Config

Applies to **GGraphDB 2.8.1**; see [release validation](../release-checklist.md#281-qualification) and [version boundaries](../naming-and-compatibility.md).

[中文](tenant-config.zh-CN.md)

Tenant lifecycle APIs are not tenant-header scoped. Data APIs remain scoped by
`X-Tenant-ID`.

## Lifecycle

Create:

```sh
curl -sS -X POST "$WRITER/v1/tenants" \
  -H 'Content-Type: application/json' \
  -d '{
    "tenant_id": "demo",
    "name": "Demo",
    "labels": {"env": "dev"}
  }'
```

Repeating creation of a fully initialized, non-deleted tenant returns its current info
without overwriting its name, configuration or Source Policy, or re-enabling a
disabled tenant. In local coordination mode, tenants already registered and
associated with a known writer fence in this instance use a read-only fast path.
It re-reads and validates metadata, the manifest and purge state without waiting
for the tenant lock held by commits, index rebuilds or GC. It neither renews a
lease nor writes the registry; an expired cached lease can still identify the
fence for this read-only check. New tenants, cold caches, soft-deleted tenants and
lifecycle changes retain the original locked path. PostgreSQL coordination is
unchanged. This does not guarantee bounded latency for every create request.

To diagnose creation latency, inspect `admission_wait` (concurrent creates),
`existing` (read-only validation) and the local phases listed below under
`graphdb.storage.tenant.create`. The individual-object publication path uses
`lock_wait` for the tenant lock. `graphdb.tenant.create.fast_path` indicates
a fast-path hit; the `existing` span's `graphdb.tenant.create.fast_path_result`
records its validation outcome. Lifecycle APIs record request cancellation as
HTTP 499 and deadline expiration as 504, not 400. Creation logs distinguish
info-level `tenant_create_canceled`, error-level `tenant_create_timeout`, and
ordinary `tenant_create_failed` errors.

Creation publishes active management metadata only after configuration and Source
Policy templates succeed, so a failed template write remains retryable. Status
cache fills validate their read token against concurrent mutations/invalidation.
Local creation still protects directory traversal and publication, but releases
tenant read/ingest/maintenance gates before temporary-directory cleanup. The
request still waits for cleanup; store closure also waits to prevent concurrent
startup recovery of the same directory.

The first write to a new tenant still initializes it automatically, but now saves
active management metadata, including creation/update times, before graph data.
`InitTenant` uses the same metadata guard. A published manifest with missing
metadata is not a new tenant: writes and new WAL acceptance return HTTP 409 /
`repair_required`. Tenant detail and list responses report `exists:false` for
missing management metadata. Establish the intended lifecycle state before
explicitly repairing it; automatic writes do not recreate a missing record.

Individual-object create, clone, restore and migration save an `initializing`
record before publishing graph objects. Failed operations retain that record and
block ordinary data reads/writes. Retry the original lifecycle operation;
`enable` and generic repair cannot activate a partially initialized tenant.
Creation retries must match the original options; `initialization_operation`
and `initialization_hash` identify an unfinished request without storing its
body. Local directory publication requires valid, completed metadata in staging.
Migration also rejects an `initializing` source. Object-store replacement is
still not atomic: this guard blocks access to a failed partial replacement but
does not roll it back to the old graph.

Upgrade all instances sharing tenant storage, including all Raft replicas,
before resuming writes and lifecycle operations. Mixed-version writes are not
supported: old writers do not create the new management records, and older
readers cannot read the pending metadata representation.
Explicit purge, including HA replica retirement/discard, still intentionally
removes a tenant's management metadata together with its graph.

Correlate these events by `tenant` and `trace_id` when investigating missing metadata:

| Event | Evidence |
|---|---|
| `tenant_create_started` | Caller `remote_addr`, `user_agent`, available request deadline, and template presence |
| `tenant_create_fallback` | Fast-path miss reason, including `metadata_missing`, `metadata_deleted`, `metadata_read_error`, or cold caches |
| `tenant_create_state` | Metadata existence/status and manifest existence/version; `unmanaged_existing` means a manifest exists without management metadata |
| `tenant_metadata_read_failed` | Read, format, decode or tenant-identity error, distinguished from a missing object |
| `tenant_metadata_missing_after_present` | A cached positive observation became missing on refresh; this history is not retained across restart, invalidation or eviction |
| `tenant_lifecycle_phase_started` / `tenant_lifecycle_phase` | Phase start/end, duration, success, error and cancellation; `metadata.write` identifies metadata writes |
| `tenant_metadata_deleted` | Confirmed metadata deletion by purge, with its operation ID |
| `tenant_write_rejected` | `reason=metadata_missing`: a published graph has no management metadata |
| `tenant_migration_rejected` | `reason=metadata_missing`: source or staged migration input lacks management metadata; `operation=migration` |
| `tenant_create_cleanup_deferred` | Staging retained because a journal remains or cannot be checked |

Storage events include `instance_id`, logical `metadata_key` and `staging`, without
metadata contents. A successful write with `staging=true` is only a staging write;
local publication requires a successful `create.publish` phase. Local backup
restoration uses `restore.publish` for its directory publication.

The `graphdb.storage.tenant.metadata.read` span reports
`graphdb.tenant.metadata.result` as `present`, `missing`, `read_error`,
`invalid_format`, `decode_error`, or `tenant_mismatch`. Creation phase spans use
the prefix `graphdb.storage.tenant.` with `create.pause_ingest`,
`create.lock_read_views`, `create.lock_maintenance`, `create.build`,
`create.templates`, `create.lock_directory`, `create.link_tree`, `create.publish`,
and `create.cleanup`. Tree linking also reports directories, files, linked files
and retained staging files.

Older partially initialized tenants and missing objects caused by external
deletion, volume replacement or migration still require change-history evidence.
A missing observation alone does not identify who removed an object. Existing
tenant configuration is not automatically rewritten.

Actual tenant migration requires valid source management metadata
(`tenants/<tenant>/metadata.parquet` under the storage prefix), even when the
destination is empty or overwrite is requested. The offline copier checks it
before touching the target and revalidates the staged copy before publication;
shard export and install enforce the same requirement. Migration preserves the
source's active, disabled or soft-deleted status without synthesizing an active
record. For a legacy or damaged source without metadata, first establish the
intended lifecycle state and restore or explicitly initialize its management
metadata, then retry. Do not assume missing metadata means active. `-dry-run`
still only inventories objects; success does not establish migration readiness.

List:

```sh
curl -sS "$WRITER/v1/tenants"
curl -sS "$WRITER/v1/tenants?include_legacy=true"
curl -sS "$WRITER/v1/tenants?details=true"
```

For large registries, request a bounded page and search tenant IDs:

```sh
curl -sS "$WRITER/v1/tenants?limit=25&q=team"
curl -sS --get "$WRITER/v1/tenants" \
  --data-urlencode 'limit=25' --data-urlencode 'q=team' \
  --data-urlencode 'cursor=team-025'
```

The response contains `tenants`, the matching `total`, and `next_cursor` only
when another page exists. Use the returned cursor, keeping the same query;
`team-025` above is illustrative. Limits are 1–200; supplying only `q` or
`cursor` defaults to 50. Search is a case-insensitive ID substring match, not
a name search. Pages read live data rather than one isolated snapshot.
Unpaged requests retain the original full-list response. `include_legacy=true`
scans storage prefixes and should be enabled only for explicit discovery.
The registry IDs still load in full; only page metadata/manifest reads are bounded.
The [console](../management-ui.md#large-tenant-registries) and
[SDKs](sdk.md#tenant-pages) use this API.

Get:

```sh
curl -sS "$WRITER/v1/tenants/demo"
```

Update metadata:

```sh
curl -sS -X PUT "$WRITER/v1/tenants/demo" \
  -H 'Content-Type: application/json' \
  -d '{"name":"Demo CMDB","labels":{"env":"prod"}}'
```

Disable and enable:

```sh
curl -sS -X POST "$WRITER/v1/tenants/demo/disable"
curl -sS -X POST "$WRITER/v1/tenants/demo/enable"
```

Soft delete:

```sh
curl -sS -X DELETE "$WRITER/v1/tenants/demo"
```

Purge object data after soft delete:

```sh
curl -sS -X POST "$WRITER/v1/tenants/demo/purge?force=true"
```

Clone:

```sh
curl -sS -X POST "$WRITER/v1/tenants/demo/clone" \
  -H 'Content-Type: application/json' \
  -d '{"target_tenant_id":"demo-repro","name":"Demo Repro"}'
```

## Source Policy

Get:

```sh
curl -sS "$WRITER/v1/source-policy" -H 'X-Tenant-ID: demo'
```

Put:

```sh
curl -sS -X PUT "$WRITER/v1/source-policy" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d @examples/source-policy.json
```

Recommended baseline:

```json
{
  "default_priority": 0,
  "sources": [
    {"name": "manual", "priority": 1000},
    {"name": "agent", "priority": 100},
    {"name": "cloud", "priority": 50},
    {"name": "aws", "priority": 50}
  ],
  "field_aliases": [
    {
      "source": "aws",
      "kind": "host",
      "aliases": {
        "privateIpAddress": "private_ip",
        "instanceName": "hostname"
      }
    },
    {
      "source": "agent",
      "aliases": {
        "host_name": "hostname"
      }
    }
  ],
  "field_priorities": [
    {
      "source": "aws",
      "kind": "host",
      "fields": {
        "hostname": 1200,
        "private_ip": 900
      }
    }
  ]
}
```

`field_aliases` only rewrites top-level entity fields on write. The stored graph,
indexes, query DSL, scan, and export APIs expose only the canonical field names.
`field_priorities` also uses canonical field names and only changes field-level
merge ownership; it does not change the entity-level source priority.

## Tenant Config

Get:

```sh
curl -sS "$WRITER/v1/tenant-config" -H 'X-Tenant-ID: demo'
```

Put:

```sh
curl -sS -X PUT "$WRITER/v1/tenant-config" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d @examples/tenant-config.json
```

Config sections:

- `backpressure`: object latency threshold, CAS conflict window, commit tail
  threshold, retry hint.
- `quota`: max entities and max edges for the tenant.
- `maintenance`: auto compact, GC interval, retention, small-file thresholds,
  index orphan cleanup.
- `indexes`: auto rebuild behavior.

`0` usually means no quota or disabled threshold, depending on the field.

With S3 index optimizations and both snapshot forms present, the minimum commit
tail for the small-file trigger is the smallest of 100, `small_file_object_threshold`,
half the positive `compact_commit_tail_threshold` and half the effective positive
`max_commit_tail` backpressure limit. Halves round down. The existing 16-version
minimum for object-based triggers still applies. A low explicit commit tail can
trigger compaction directly. This rule leaves tenant settings unchanged.

Set `maintenance.ingest_receipt_max_age_seconds` to retain successful batch
receipts for a configurable number of seconds, for example `43200` for 12 hours.
Omission inherits the global automatic policy, enabled with a `12h` window by
default. Explicit `0` opts that tenant out; a positive value overrides the window.
`GRAPHDB_INGEST_RECEIPT_GC_ENABLED=false` disables automatic receipt cleanup for
all tenants; `GRAPHDB_INGEST_RECEIPT_MAX_AGE=12h` controls the inherited window.
Both environment settings require a restart. Background maintenance and
`gc_interval_seconds > 0` must be enabled. Retention starts at batch
completion and replay does not renew it. Idempotent replay and batch status keep
their existing behavior within that window. Cover the upstream retry, replay and
status lookup window when choosing a value. A shorter policy also applies to
existing receipts; increasing it cannot restore deleted receipts. Preserve other
existing settings when updating tenant configuration. See [GC receipt cleanup](tasks-maintenance.md#gc).

## Tenant Usage

```sh
curl -sS "$WRITER/v1/tenant-usage" -H 'X-Tenant-ID: demo'
```

Use tenant usage to watch object count, byte count, and category growth before
enabling hard quota.

## CLI

```sh
go run ./cmd/graphdb list-tenants
go run ./cmd/graphdb tenant demo
go run ./cmd/graphdb create-tenant demo
go run ./cmd/graphdb set-tenant-metadata demo metadata.json
go run ./cmd/graphdb disable-tenant demo
go run ./cmd/graphdb enable-tenant demo
go run ./cmd/graphdb delete-tenant demo
go run ./cmd/graphdb purge-tenant demo --force
go run ./cmd/graphdb clone-tenant demo demo-repro
go run ./cmd/graphdb source-policy demo
go run ./cmd/graphdb set-source-policy demo examples/source-policy.json
go run ./cmd/graphdb tenant-config demo
go run ./cmd/graphdb set-tenant-config demo examples/tenant-config.json
go run ./cmd/graphdb tenant-usage demo
```

To permanently purge every managed and legacy tenant from the configured
storage, use the guarded helper script. Review the target with `--dry-run`
before confirming the destructive operation:

```sh
GRAPHDB_BIN=./graphdb scripts/purge_all_tenants.sh --dry-run
GRAPHDB_BIN=./graphdb scripts/purge_all_tenants.sh
```

## Backup Automation

In standalone, the `backup` config section controls scheduled S3 snapshots, retry backoff, retention and optional restore drills. Raft rejects enabling internal backup automation; use external scheduling through the [cluster backup API](../raft-operations.zh-CN.md). See the [backup automation guide](../object-backup.md#automatic-backups).
