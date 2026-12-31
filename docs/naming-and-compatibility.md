# GGraphDB version and compatibility contracts

[中文](naming-and-compatibility.zh-CN.md)

The current release is **2.9.0**. See its [release checks](release-checklist.md#290-qualification). GGraphDB runs one process
per local data directory, with default standalone and optional independent Raft
replicas/tenant sharding; S3-compatible storage is optional snapshot backup
storage. Remote primary storage, PostgreSQL coordination, separate reader/writer
modes and shared network filesystems are unsupported.

## Version identifiers

| Identifier | Current contract |
| --- | --- |
| Product and release tag | `VERSION` is `2.9.0` and the tag is `v2.9.0` |
| Go/Python SDKs and OpenAPI document version | `2.9.0` |
| Go module | `github.com/SamuelSupe/graphdb/v2` |
| HTTP route namespace | `/v1/...`; not the product major version |
| Persisted Parquet/WAL and snapshot format | Parquet/logical snapshots retain2.x;2.4.2 migrates the WAL durable marker to two-slot v2; Raft has separate protocol/directory-role markers |

Import the Go SDK from `github.com/SamuelSupe/graphdb/v2/sdk/go/graphdb`.
Security support is described in [SECURITY.md](../SECURITY.md).

## Installation and upgrades

- New installations and replacements of 1.x require a fresh data directory.
  No automatic 1.x migration or legacy `data_md5` response is provided. Keep 1.x
  installations and backups separate; never open 2.x data with a 1.x binary.
- Standalone 2.9.0 opens compatible 2.x Parquet and logical snapshots and migrates the old WAL durable marker to two-slot v2. Stop the old process before reusing its directory.
- Standalone `serve` persists local format v2 in `coordination/mode.json` before enabling packed receipts. For rollback, restore the complete pre-upgrade runtime backup into a separate directory. See [receipt and inode operations](product-operations.zh-CN.md#单机回执与-inode).
- Upgrade compatibility does not promise direct binary downgrade or cross-major
  rollback. Keep a verified pre-upgrade backup and follow the
  [upgrade instructions](user/release-deployment.md#upgrade-from-20).
- 2.1 adds opt-in S3 scheduling, retries, retention and restore drills. A logical
  graph snapshot does not contain all operational state; consult the
  [backup scope](object-backup.md) before planning disaster recovery.

## Data and API contracts

Commit results use `data_hash`: `sha256-shards-v2:` followed by 64 lowercase hex
characters. It identifies logical graph content, excluding commit version and
timestamps. The algorithm is specified in [content-hash-v2.md](content-hash-v2.md).
It is a different contract from the former MD5 of the complete logical JSON.
No-op writes retain the current version and hash; idempotent retries return the
recorded result. `expected_version`, `min_version`, cursor version checks and
WAL accepted/published/terminal distinctions remain supported.

For an untagged pre-2.7 commit tail, 2.9.0 first tries current merge rules. It
accepts a replay with legacy rules only when it matches the stored
`sha256-shards-v2` digest. When later writes publish a new head, the manifest
keeps the verified version boundary until a snapshot covers it. The boundary
preserves both historical provenance and current merge behavior across restarts.
If replay still fails, restore from a verified backup or replay trusted input
into a fresh directory. Standalone tags new commits with their merge semantics.

Version 2.2.4 canonicalizes typed timestamps to UTC in both Parquet
columns and object content hashes, including entity/edge provenance, task and
idempotency metadata. The represented instant and opaque user field values are
preserved; existing UTC encodings and logical `data_hash` remain compatible.
Older objects whose non-UTC hash disagrees with their UTC columns remain rejected
by integrity checks. Restore from a verified backup or replay trusted input into
a fresh directory; this correction does not recover lost timestamp offsets or
bypass content checks.

GraphQL is served by `POST /v1/query/graphql`. The deprecated text DSL aliases
remain text DSL endpoints. Compatibility control routes named `reader`, `writer`
or `fleet` describe local state, not Raft membership. Distributed deployments use
the [Raft administration APIs](raft-ha.zh-CN.md).

## Raft protocols and upgrades

Product versions, Raft protocols and snapshot formats are separate identifiers.
Raft defaults to protocol 1. Version 2.9.0 supports protocols 1 through 15, with separate steps for [large-graph sharding and partitioned WAL activation](partition-wal-ingestion.zh-CN.md#显式启用与升级). Activate protocol-2 streaming
snapshots/prepared maintenance or protocol-3 prepared GC only after all voters
support them. A protocol-2-only binary cannot open a directory whose protocol-3
minimum has been persisted. Rolling upgrades cover only the
[qualified source/target/protocol window](raft-rolling-upgrade.zh-CN.md).
Protocol 15 tags new materialized graph commits with their merge semantics.
Enable it after all relevant replicas and Routers have upgraded. A directory
whose minimum protocol is 15 requires a binary that supports it.
Standalone and replica directories cannot be interchanged; migrate through API
imports or backup restoration into a fresh directory.

## Release status and performance claims

See the [2.9.0 release checks](release-checklist.md#290-qualification) and packaged
evidence for the exact release binary. A local performance candidate completed
45,116 operations but recorded four HAProxy 503 query failures under severe
shared-kernel resource pressure. That failed result remains documented; it is
not a release PASS or a proof that the server has no availability defect.
Cross-host, capacity and day-scale stability remain unqualified. The capture
microbenchmark does not establish an overall read/write throughput gain.
The capacity envelope retains the historical 2.1.2 `performance_unqualified`
record and does not qualify this release or Raft capacity. Older reports describe
their own frozen builds.

For the 2.4.2 Raft upgrade, finish or cancel lifecycle/restore work before rolling
and pause these management operations until every replica is upgraded. Normal
qualified read/write traffic can continue. Historical commands preserve their
logged authorization semantics; the new scope checks do not retroactively reject
committed lifecycle operations. Old replicas do not enforce the new checks.

## 2.4 range pages and adjacency trees

Both layout flags remain disabled by default. Upgrade every reader, writer, GC node and Raft replica before enabling `GRAPHDB_INDEX_RANGE_PAGES`. Adjacency trees additionally require `GRAPHDB_INDEX_ADJACENCY_PAGES` and an explicit rebuild of existing indexes. Legacy layouts remain readable and writable; global `ListEdges` ordering and existing cursor version/query binding are unchanged. Old programs cannot read the new catalogs. Rebuild the legacy layout with the new program and the relevant flags disabled before an index downgrade; this does not qualify a full WAL/Raft directory downgrade. Data-page rewrites are bounded; flat-directory work still grows with page count. See the [implementation contract](entity-range-paging-implementation.zh-CN.md).

## 2.4.3 tenant metadata recovery

Standalone recovery is enabled by default for every tenant. Valid pending or backup records retain the original state and fields; only a valid manifest with no active purge fence permits an active fallback when no valid record remains. The added control files do not change graph/WAL encodings. Complete pending metadata recovery with the new binary before downgrade; older binaries do not honor that intent. Raft reads never perform local repair writes. See the [operations contract](product-operations.zh-CN.md).

## Build toolchain

Release binaries use Go 1.27.5. The module toolchain, CI and Docker build pin that version; independent downloads check actual binary build information. The module language minimum is separate from the release compiler; HTTP/module namespaces stay unchanged.

## 2.4.4 identity matching and rollback

Standalone new commits automatically use unambiguous identity encoding. Historical commits retain their replay semantics; already merged entities are not automatically separated. Upgraded no-op writes only convert indexes and preserve entity timestamps, versions and ownership. Keep a pre-upgrade backup: older binaries must not reopen directories after new-format writes. Raft still defaults to protocol 1; separately activate protocol 4 after upgrading every voter and router. Protocols 1–3 retain historical write semantics.

## 2.9.0 generalization and auth boundary

New tenants default to `GRAPHDB_DEFAULT_SCHEMA_PRESET=cmdb-v1` and query limit clamping defaults to `GRAPHDB_QUERY_CLAMP_OVERSIZED=true` for 2.x compatibility; set `none` or `false` respectively for schema-free tenants or strict HTTP 400 validation. When `GRAPHDB_AUTH_TOKEN` is configured without `GRAPHDB_ADMIN_TOKEN`, admin endpoints fail closed starting in 2.9.0; configure a dedicated `GRAPHDB_ADMIN_TOKEN` or explicitly opt in to legacy fallback with `GRAPHDB_ALLOW_AUTH_TOKEN_FOR_ADMIN=true`.
