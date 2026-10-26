# Tenant And Config

Applies to **GGraphDB 2.4.2**; see [release validation](../validation-v2.4.2.md) and [version boundaries](../naming-and-compatibility.md).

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

Repeating creation of an existing, non-deleted tenant returns its current info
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
`existing` (read-only validation), `lock_wait` (tenant lock) and `critical_section`
under `graphdb.storage.tenant.create`. `graphdb.tenant.create.fast_path` indicates
a fast-path hit; the `existing` span's `graphdb.tenant.create.fast_path_result`
records its validation outcome. Lifecycle APIs record request cancellation as
HTTP 499 and deadline expiration as 504, not 400. Creation logs distinguish
info-level `tenant_create_canceled`, error-level `tenant_create_timeout`, and
ordinary `tenant_create_failed` errors.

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
