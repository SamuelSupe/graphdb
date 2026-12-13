# GGraphDB 3.1.1 object-storage architecture

[中文](architecture.md) · [Deployment](user/release-deployment.md) · [OpenAPI](openapi.yaml)

The durable data plane consists of immutable graph commits, snapshots, derived Parquet indexes and ingestion WAL objects under an S3 prefix. A published tenant manifest selects a graph version. Control state depends on the coordination mode.

| `GRAPHDB_COORD_MODE` | Publication and ownership | Local state |
| --- | --- | --- |
| `s3cas` (default) | Conditional object writes protect creation and replacement of control objects | No coordinator volume |
| `embedded` | A single process owns the coordinator | Keep the local coordinator directory persistent |
| `remote` | Separate coordinator processes handle leases, compare-and-swap and watches | Each Raft member needs an independent durable directory |

Keep the bucket, prefix, coordinator identity and mode stable on restart. The [production templates](../deploy/production/README.md) show the embedded and three-member remote layouts. A `reader` uses shared S3 conditional coordination or the remote service. The in-memory backend is temporary.

## Write visibility

1. A writer acquires the tenant lease and binds writes to its fencing epoch. A takeover advances ownership. The storage layer checks the bound lease before publication.
2. `POST /v1/commits` writes the immutable data, then publishes the manifest. An unreferenced object alone cannot establish that the write succeeded.
3. `POST /v1/ingest/batches` uses `direct` by default. In `wal` mode, `sync` durability allows an HTTP 202 response after the immutable WAL segment has been persisted. Poll the returned status URL or send `Prefer: wait=committed` for a published result. Check item failures separately.
4. `GRAPHDB_INGEST_WAL_SHARDS` defaults to one. Keep the shard count and configured writer IDs stable across upgrades. The WAL stream lease is renewed during checkpoint discovery and replay. A failed open releases its lease. Competing writers must wait for an active lease to expire or be released.

Pass a published version using `min_version` for read-after-write behavior. The read-only role rejects graph mutations. A reader can use a local immutable graph, incremental commit replay, index lookups or Parquet range reads. The immutable block cache shares `GRAPHDB_BLOCK_CACHE_MAX_MEMORY_BYTES` across all shards, excluding decoder memory and other caches. On-disk index and block caches are separated by endpoint, region and bucket. Older cache files need separate disk space until removed.

## Retention and branching

Configure `maintenance.retain_history_window_seconds` in the tenant configuration before depending on point-in-time reads. Garbage collection and explicit commit cleanup keep the baseline snapshot at or before the cutoff and the commits needed to replay later versions. If there is no baseline snapshot, replay needs the earlier commits from version zero. A configuration read error stops cleanup. Active read views, reader watermarks and the S3 deletion grace period provide separate protection for ongoing queries.

`GET /v1/history` lists retained metadata. `GET /v1/graph/at` takes exactly one of `version` or RFC 3339 `at`. The service uses the selected manifest and checks referenced commits. Missing data or conflicting historical candidates can make replay unavailable. A retained commit supplies its timestamp. If only a snapshot survives, its storage timestamp may be the only remaining time reference.

`POST /v1/tenants/{tenant_id}/branch-at` creates an independent graph under an unused tenant ID. It does not restore previous administrative state or move the source head. Use separate backups for operational recovery.

## Operations

- `GET /v1/readiness` reports object-store availability, coordination and WAL recovery. Check pending batches before a planned upgrade.
- `GET /v1/ops/cost` reports per-process object operations, bytes, cache metrics and lease contention. Apply your own provider prices if needed.
- `GET /v1/ops/dr/probe` evaluates recoverability. Inspect `healthy` and per-tenant lag even on HTTP 200. Rehearse `graphdb coord rebuild-from-s3` against an isolated recovery directory, then verify graph data with a fresh reader before cutover. Archive lag can affect the recovery point.

For the earlier local-disk architecture, see the [2.x architecture on main](https://github.com/SamuelSupe/graphdb/blob/main/docs/architecture.en.md).
