# GGraphDB 3.3.0 object-storage architecture

[中文](architecture.md) · [Deployment](user/release-deployment.md) · [OpenAPI](openapi.yaml)

The durable data plane consists of immutable graph commits, snapshots, derived Parquet indexes and ingestion WAL objects under an S3 prefix. A published tenant manifest selects a graph version. Control state depends on the coordination mode.

| `GRAPHDB_COORD_MODE` | Publication and ownership | Local state |
| --- | --- | --- |
| `s3cas` (default) | Conditional object writes protect creation and replacement of control objects | No coordinator volume |
| `embedded` | A single process owns the coordinator | Keep the local coordinator directory persistent |
| `remote` | Separate coordinator processes handle leases, compare-and-swap and watches | Each Raft member needs an independent durable directory |

In `embedded` and `remote` modes, the coordinator limits its uncompressed snapshot to 256 MiB. If the snapshot would exceed this limit, the coordinator rejects it and retains the logs required for recovery. Monitor log growth, reduce live coordination metadata and verify that a new snapshot succeeds. This limit does not apply to graph snapshots.

Keep the bucket, prefix, coordinator identity and mode stable on restart. The [production templates](../deploy/production/README.md) show the embedded and three-member remote layouts. A `reader` uses shared S3 conditional coordination or the remote service. The in-memory backend is temporary.

## Write visibility

1. A writer acquires the tenant lease and binds writes to its fencing epoch. A takeover advances ownership. The storage layer checks the bound lease before publication.
2. `POST /v1/commits` writes the immutable data, then publishes the manifest. An unreferenced object alone cannot establish that the write succeeded.
3. `POST /v1/ingest/batches` uses `direct` by default. In `wal` mode, `sync` durability allows an HTTP 202 response after the immutable WAL segment has been persisted. Poll the returned status URL or send `Prefer: wait=committed` for a published result. Check item failures separately.
4. `GRAPHDB_INGEST_WAL_SHARDS` defaults to one. Keep the shard count and configured writer IDs stable across upgrades. The WAL stream lease is renewed during checkpoint discovery and replay. A failed open releases its lease. Competing writers must wait for an active lease to expire or be released.

In `s3cas` mode, a lost renewal response may cause a conditional write conflict on the next renewal. The writer retries once with the new ETag only if the stored bytes match its unconfirmed request and both lease deadlines are still valid. An idle writer also reports itself unready when any WAL shard loses its lease. A confirmed lease loss returns `409 lease_held` and an unavailable object store returns `503 object_store_unavailable`. For accepted requests, check the status at `Location` before retrying with the same batch identity and content.

With both limits unset, the server admits up to two WAL requests per tenant alongside one regular write. [Explicit limits](user/release-deployment.md) can preserve the shared gate. The separate window narrows to one under pressure. It tracks accepted work until a terminal record, including recovered batches. The backlog threshold is the smaller of 32 batches and the flush request limit. The backlog signal clears at half that threshold. Stalled commits, queue or maintenance pressure, a large pending index delta, a required rebuild or storage backpressure can also narrow the window. A request waiting for this window holds no global slot. Flush and retry workers remain independent.

With a separate WAL limit of 2–4 and S3 WAL optimizations active, a flush interval of at most one second makes four queued batches eligible for early dispatch. Longer intervals and the unoptimized path retain the 12-batch threshold. Follow-up queues overlapping the burst use the shorter of 50 ms and the configured interval until the tenant drains. A slow PUT can consume that interval before admission. The scheduler may wait for peers already joining the tenant for at most three configured intervals, capped at 350 ms from first admission. New arrivals cannot reset this window. Retry backoff, prepared cohorts and the single-slot or shared gate retain their previous rules.

Ready queues keep their place as more batches arrive. On S3 a tenant yields after each publication group, including during recovery. A prepared group stays intact. An explicitly throttled `s3cas` WAL segment create can retry twice with jitter, within the existing upload deadline. Each attempt uses the same conditional create, checks the stream lease again after backoff and retains the post-upload fence check. Lost responses and conflicts cannot establish a durable acknowledgment.

[S3 rollout checks](user/s3-performance.md) cover acknowledgment, publication, receipts, index catch-up and maintenance. A single writer can reuse receipt ranges proven by ordered LIST responses under its current lease. A Bloom filter includes concurrent changes. An unverified range, a possible match or a change of lease requires exact probes. The writer still creates each receipt conditionally and checks ownership on both sides of a group.

The local WAL index worker can wait for a tenant to drain before reserving memory if at least 12 accepted batches are outstanding and at least two of them are outside the publishing group. After earlier work completes, this extra wait ends on drain or after 750 ms, even during continuous writes. Merging more updates into that target does not reset the timer. The `index_wal_drain` phase of `graphdb_maintenance_phase_seconds` measures this wait. A versioned read may fall back to graph data while the catalog lags.

Behind an active index job, a WAL successor holds a manifest and bounded old values. Consecutive queued WAL updates under the same writer fence can share one target. If the delta outgrows its budget, rebuild the final target from its manifest. Work already building retains publication order. Each committed batch keeps its own graph version and receipt.

With a separate window, `graphdb_admission_per_tenant_limit{pool="write"}` describes ordinary writes. `graphdb_ingest_wal_accept_limit_per_tenant` reports the configured WAL window. `graphdb_ingest_wal_accept_contractions_total` counts requests for exclusive use of a multi-slot window under pressure, including later timeouts and cancellations. Check HTTP 429 responses separately. Both WAL metrics are omitted in shared mode.

Pass a published version using `min_version` for read-after-write behavior. The read-only role rejects graph mutations. A reader can use a local immutable graph, incremental commit replay, index lookups or Parquet range reads. The immutable block cache shares `GRAPHDB_BLOCK_CACHE_MAX_MEMORY_BYTES` across all shards, excluding decoder memory and other caches. On-disk index and block caches are separated by endpoint, region and bucket. Older cache files need separate disk space until removed.

## Retention and branching

Configure `maintenance.retain_history_window_seconds` in the tenant configuration before depending on point-in-time reads. Garbage collection and explicit commit cleanup keep the baseline snapshot at or before the cutoff and the commits needed to replay later versions. If there is no baseline snapshot, replay needs the earlier commits from version zero. A configuration read error stops cleanup. Active read views, reader watermarks and the S3 deletion grace period provide separate protection for ongoing queries.

`GET /v1/history` lists retained metadata. `GET /v1/graph/at` takes exactly one of `version` or RFC 3339 `at`. The service uses the selected manifest and checks referenced commits. Missing data or conflicting historical candidates can make replay unavailable. A retained commit supplies its timestamp. If only a snapshot survives, its storage timestamp may be the only remaining time reference.

`POST /v1/tenants/{tenant_id}/branch-at` creates an independent graph under an unused tenant ID. The source must have finished initialization and must not be deleted. Version zero creates an empty branch. A branch preserves the selected version's deletions of standard relation types. It does not restore previous administrative state or move the source head. Use separate backups for operational recovery.

Accepted local WAL writes drain before the destination check. An existing destination returns HTTP 409 even at version zero. If creation stops while the destination is still `initializing`, retry with the same source tenant, version and graph contents. Other writes remain blocked until the branch is active.

## Operations

- `GET /v1/readiness` reports object-store availability, coordination and WAL recovery. Check pending batches before a planned upgrade.
- `GET /v1/ops/cost` reports per-process object operations, bytes, cache metrics and lease contention. Apply your own provider prices if needed.
- `GET /v1/tenant-usage` counts stored objects. For samples with at least 1,000 objects, a request after half the cache lifetime can start a background refresh. After expiry, the HTTP request waits up to one minute for a refresh. On timeout it can return the earlier sample marked with `stale`, `stale_reason` and `cache_age_ms` while a background refresh runs. Cold or uncached requests still require a complete scan.
- `GET /v1/ops/dr/probe` evaluates recoverability. Inspect `healthy` and per-tenant lag even on HTTP 200. Rehearse `graphdb coord rebuild-from-s3` against an isolated recovery directory, then verify graph data with a fresh reader before cutover. Archive lag can affect the recovery point.
- When recovery detects a graph version rollback, manifest deletion or tenant purge, it retains only forward and reverse index catalogs published after that boundary. Legacy catalogs without a coordinator revision are skipped. Entity scans can fall back to graph reads. Rebuild missing indexes and compare scans with a full graph read before cutover.

For the earlier local-disk architecture, see the [2.x architecture on main](https://github.com/SamuelSupe/graphdb/blob/main/docs/architecture.en.md).

## 3.2 recovery, reads and resource limits

### Checkpoint publication

When a writer takes over an orphaned WAL stream, it repairs missing paired receipts for prepared requests and records terminal results before advancing the checkpoint. A checkpoint retry can then finish cleanup without replaying completed requests. For attempts with recorded acceptance times, a delayed recovery cannot replace the status of a newer attempt for the same batch. Older records without a start time use completion time.

Each stream freezes one immutable prefix at a time. A worker sorts and encodes live records, conditionally publishes the checkpoint and retires at most 256 segments per delete batch, rechecking the lease between batches. New appends, including terminal markers, remain in the newer tail. Capacity pressure can still require a wait for space.

In embedded and remote modes, the checkpoint CAS is followed by a revision-addressed archive write before any covered segments can be removed. An archive failure preserves the segments and the new revision for a later retry. Other control records retain their own archival policy. The shadow recovery probe compares SHA-256 digests of live coordinated checkpoints with dry-run recovery images. It reports `wal_checkpoints_checked` and `wal_checkpoints_unconfirmed`. Unconfirmed checkpoints degrade health. Repeat after concurrent publication settles. This does not verify every request, receipt or blob. Test full recovery separately.

### Incremental reads and indexing

For simple one-to-one upserts, the writer uses the same resolved IDs as incremental indexing. Optional Parquet metadata holds up to 64 per-commit differences between the pre- and post-commit logical fingerprints. These hints are excluded from the commit identity and graph digest. For ingest records with external IDs equal to their own IDs, readers replay a small affected subgraph and verify the affected IDs and fingerprint changes. If the required hints are missing, identities are complex, the schema changes, versions are discontinuous or verification fails, retain the ordinary graph path. The default overlay limits are 16 versions and 512 mutations. Skip speculative reads when the known sizes of overlapping commit segments exceed 8 MiB. Older objects need no rewrite.

Once the eight ordinary background index positions fill, up to eight extra WAL targets may wait with a manifest and bounded change information. Actual builds share the maintenance budget. Saturation can still trigger synchronous work. Track acceptance, publication, receipts, reader visibility, index readiness and archive coverage separately.

### Resource controls

- `GRAPHDB_INGEST_QUEUE_MEMORY_MAX_BYTES` defaults to 256 MiB across all streams. A new request needs room in its shard and in the shared budget. Recovered records and prepared plans can temporarily exceed the limit. Restrict new admission until that work drains.
- `GRAPHDB_MEMORY_BUDGET_BYTES` defaults to zero for the previous behavior. An enabled budget must be at least 64 MiB. For example, 4 GiB scales the major caches, build allowance and applicable queue limits down to a combined maximum of about 3 GiB. The remaining quarter is headroom for transient work. A smaller Go soft memory limit takes precedence. One oversized maintenance job may still run alone. Measure actual RSS for large tenants and leave container headroom.
- When the budget scales down pools, their configured limits also determine their relative shares. If index lag, PUT counts and peak RSS rise together, compare different `GRAPHDB_MAINTENANCE_MAX_BYTES` settings under the same total budget. Check the resulting limits in the startup log and monitor the other pools. See the [comparison in Chinese](architecture-3.2-validation.zh-CN.md).
- Urgent maintenance runs independently of scheduled sweeps. Serve the oldest hint after eight priority bypasses. Concurrent full orphan discovery requests share a paginated scan.
- The `write_groups` field on `/v1/ops/cost` groups logical PUT attempts and successful payload bytes by WAL, commit, receipt, index, snapshot and other work. Shared WAL writes use the system bucket. These counters do not measure retained data or provider charges.
- Usage scans report `reverse_indexes`, `extensions` and a process-local `pending_index_gc_candidates` count. Candidates still require reachability, reader and retention checks. For at least 1,000 objects, a cache hit in the final quarter of its TTL can start a background refresh. Each service schedules at most one such refresh at a time. An invalidation prevents an older scan from repopulating the cache.
