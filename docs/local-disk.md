# GGraphDB 2.x local disk operation

[中文](local-disk.zh-CN.md)

Applies to **GGraphDB 2.7.7**; see [release validation](release-checklist.md#277-qualification) and [version boundaries](naming-and-compatibility.md).

The default standalone deployment runs one process with concurrent tenant workloads. The process owns
`GRAPHDB_DATA_DIR`; graph data, control metadata, background tasks and backups are
local files. PostgreSQL and remote online-storage backends are unavailable.
Optional [S3-compatible snapshot backups](object-backup.md) support recovery after local disk loss.

This guide describes the local storage and standalone path. The same release also supports independent [Raft replicas](raft-ha.zh-CN.md) and [tenant sharding](sharding.zh-CN.md); replicated durability, administration, recovery and rolling upgrades have their own contracts.

Raft snapshot capture and installation use marked, node-local temporary directories. After an interruption, the next exclusive open removes these directories and releases their hard links. Older unmarked directories require an offline ownership check before manual cleanup.

Since 2.3.4: parent directories above the data root may be
symlinks (for example macOS `/tmp` or a Linux mount alias). The data root itself
and managed paths inside it must remain real directories. Directory publication
still syncs the parent of a new directory.

Tenant IDs retain case. On a case-insensitive filesystem, IDs differing only in
case cannot coexist. From 2.3.10, the file layer checks actual directory spelling,
including legacy records without tenant identity. It detects the filesystem once;
case-sensitive filesystems retain their existing path lookup behavior.
Use a case-sensitive volume when distinct case variants are required.

Since 2.3.4: ordinary JSON snapshot export encodes one record at a
time while retaining its immutable read view, avoiding a copied snapshot and a
full-response JSON buffer. It still materializes the graph. Prefer the NDJSON
snapshot endpoint for large tenants and check its final `done:true`; a stream
without that marker is incomplete. The write deadline is fixed at 10 minutes from the start of each stream.

## Configuration

| Setting | Default / contract |
| --- | --- |
| `GRAPHDB_DATA_DIR` | `.graphdb`; persistent local directory |
| `GRAPHDB_PREFIX` | `graphdb`; existing tenant layout retained. Raft voters must share the original prefix; a bound directory rejects changes on restart. See [prefix protection](raft-operations.zh-CN.md). |
| `GRAPHDB_MODE` | `all`; other modes fail startup |
| `GRAPHDB_STORAGE` | `local`; other values fail startup |
| `GRAPHDB_COORDINATION` | `local`; PostgreSQL settings fail startup |
| `GRAPHDB_DISK_SYNC_MODE` | `barrier` for standalone; `full` for Raft. `fsync` uses the OS fsync call. `async` skips storage sync for disposable standalone workloads and is rejected with Raft or synchronous WAL. |
| `GRAPHDB_INGEST_MODE` | `direct` by default for `graphdb serve`; standalone Compose selects `wal` |
| `GRAPHDB_WRITE_MAX_PER_TENANT` | Defaults to 1. Set 0 to disable the per-tenant admission limit. |
| `GRAPHDB_INGEST_WAL_DURABILITY` | `sync`; sync the WAL segment and durable boundary before acknowledgement |
| `GRAPHDB_INGEST_WAL_FSYNC_INTERVAL` | `5ms`; after a concurrent append group the writer may wait up to the smaller of this value and 200 µs to coalesce more requests |
| `GRAPHDB_INGEST_WAL_DIR` | `<data-dir>/wal/ingest` |
| `GRAPHDB_INGEST_FLUSH_INTERVAL` | `10s`; standalone Compose passes through overrides such as `500ms` |
| `GRAPHDB_PARQUET_DECODE_MAX_CONCURRENT` | Defaults to `GOMAXPROCS` clamped to 4–8. Set 0 to disable the process-wide limit. |
| `GRAPHDB_READER_CACHE_MAX_BYTES` | 512 MiB |
| `GRAPHDB_READER_CACHE_MAX_TENANTS` | 64 |
| `GRAPHDB_READER_INDEX_CACHE_MAX_BYTES` | 384 MiB. Local decoded entity pages can use the full configured budget, subject to the entry and byte limits of their cache. |

Standalone direct writes publish the ingest receipt before the next write to
the same tenant can check for a replay. Reads backed by the persisted index
materialize the full graph only if the execution path requires it.
An in-flight reader load can receive the newly committed graph even if it
exceeds the reader cache limit. The cache does not retain that graph for later
requests.

Use a local filesystem supporting file locks, atomic rename, and file/directory
fsync. Network shares and multiple processes sharing a directory are unsupported.
Do not change files underneath a running service. The directory lock also covers
offline CLI tools, including local-to-local tenant copy. A second opener fails
immediately; the operating system releases the lock after process death.

Runtime backup and restore also lock independent WAL/Raft roots, preventing
backup of active logs or replacement
during interrupted restore when the data root is idle. Keep ownership lock files
in place. Runtime recovery and nested-root constraints are described in the
[operations guide](product-operations.zh-CN.md#完整运行状态灾备).

## Publication and reads

Immutable data files are individually synced and renamed. Groups of at most 64
write jobs, using four workers, check 16 MiB / 50 ms budgets between complete files and sync each affected directory before
publishing a referencing catalog. Newly created directories sync their parents.
Manifest/catalog publication remains an atomic file replacement. A failed group
can leave unreferenced files; it does not create a multi-file transaction.

Parquet entity pages, edge shards, secondary indexes and snapshots use random file reads and retain
column/row-group selection and content/schema checks. File descriptors and decode
admission slots are released when the operation finishes. Graph caches are
invalidated by local publication, including restore to an older version.
Concurrent requests can share the decode of the same immutable entity page.
Each wide query has a bound on parallel cold-page lookups. An eligible sorted
NDJSON match can use buffered index execution and return NDJSON results.
Decoded manifests have an 8 MiB / 4096-entry bound and are invalidated by file
generation, so a restored graph version cannot reuse an earlier cached head.
On a cache miss, the manifest is read from the current disk file, bypassing byte
caches and shared in-flight reads that may have started before publication.
Legacy monolithic snapshots and backup/task-result records also decode from a
file handle, avoiding a second complete copy of the compressed file in memory.

HTTP read views prevent GC, commit cleanup, purge and restore from deleting files
that a request has not opened yet. Ordinary commits publish new immutable files
while existing reads finish. Background task reference markers remain durable.
Shared cache loads retain their read view until loading finishes, even if the
initiating HTTP request is canceled.
Reader freshness is reported for the local instance; no remote reader fleet is
inferred from old heartbeat files.

Pagination cursors bind the durable tenant generation, including index and graph
fallback paths. Restore and purge invalidate older cursors even when the graph
version is reused. Legacy cursors remain valid in the initial generation; normal
commits and index updates do not change it. A missing pinned catalog or data file
causes an error instead of continuing against another graph. Running-query list
and cancellation use the process registry with tenant validation, without waiting
for graph read views or maintenance.

GC releases its tenant and read-view locks between batches and reloads the current
manifest and catalogs. Local candidate pages contain at most 512 files. Between
objects, GC yields after 50 ms of work or 16 MiB of candidate bytes; a single
object always makes progress, so this is a cooperative budget, not a hard latency
limit. The explicit total deletion budget and dry-run cursor remain supported.
Resume cursors are opaque and can identify a cleanup phase. Orphan-snapshot
scans preserve retained, current and unfinished future versions across pauses;
their cursors never resume whole-version deletion. Pass returned cursors unchanged.
Files modified after the scan starts are left for a later run. Only the current
candidate pages and directory entries on the listing path are retained, rather
than a complete prefix listing. Very large individual directories still require
sorting their entries; a single large file can exceed a batch's time budget.

Deletions share directory durability barriers, flushed before releasing locks,
including on failure or cancellation. Index orphan validation reads directly
from file handles while retaining its content and tenant checks. Local GC yields
task execution capacity between batches so compaction can relieve WAL backpressure.
Local index rebuilds join the ordered index publication queue. Ingest can publish
while a rebuild runs; later index work catches up behind it. A rebuild completes
for its captured version, so ongoing writes can leave a newer head still queued.
Replicated and remote
backfills retain their admission barriers. Cleanup uses the same batch locks.
Live workers are tracked in process; task liveness does not depend on heartbeats.

## Readiness and memory budgets

`/v1/readiness` checks that the data directory exists and can create, write, sync
and remove a small temporary file. Concurrent dependency probes share work. A
readable but unwritable directory is not ready for the local write service;
`/v1/health` remains a liveness check.
Tenant graph and index caches warm on demand. Before sending full traffic to a
restarted large tenant, validate representative queries and their latency.

Compose accepts `GRAPHDB_MEMORY_LIMIT`, `GOMEMLIMIT`, and reader/writer cache byte
limits. Defaults keep the container/runtime memory limits unset and both graph
caches at 512 MiB. Set these together for a finite-memory deployment, for example:

```sh
GRAPHDB_MEMORY_LIMIT=7g GOMEMLIMIT=5GiB docker compose up -d
```

This is a starting configuration, not a capacity guarantee. `GOMEMLIMIT` is a Go
soft heap budget, not an RSS limit; leave room for decoding, snapshots, stacks,
file access and other caches. Validate the actual dataset with maintenance enabled.
The graph-cache estimate uses four times the logical content size with a
structural floor based on entity, edge, and schema counts.

## Ingestion

`GRAPHDB_INDEX_RANGE_PAGES=true` enables bounded ID range pages for entities,
forward edges and reverse edges: at most 1024 records and an 8 MiB encoded target
per file; one oversized record remains legal. The default is `false` for a staged
reader upgrade. Upgrade every reader and replica before enabling it, then rebuild
indexes to migrate existing large pages. Before downgrading, disable the flag and
rebuild every tenant with the new binary; old binaries cannot safely paginate a
range catalog. See [range page implementation and rollout](entity-range-paging-implementation.zh-CN.md).

Version 2.4.0 adds `GRAPHDB_INDEX_ADJACENCY_PAGES`, independently
defaulting to `false` and requiring
range pages. Upgrade all readers, writers, GC nodes and replicas before enabling
it, then explicitly rebuild indexes. It adds a copy-on-write `(endpoint, edge.ID)`
tree while retaining both ID-ordered edge payloads and the existing `ListEdges`
cursor order. Field-only changes reuse the adjacency root. Buckets without a root
keep their old path until an explicit rebuild. Delete/shrink updates may merge
one neighboring pair (at most 768 rows and 6 MiB encoded). An optional standalone
worker merges one pair per slice with an average 16 MiB/s I/O budget; replicas
never publish independent background catalog changes. Disable the adjacency flag
and rebuild with the new binary before downgrading.

With the legacy write layout, entity page packing defaults to a 32 MiB estimated-memory budget
(`GRAPHDB_ENTITY_PAGE_PACK_MAX_BYTES`). One logical shard can exceed this budget.
On exclusive local storage, the decoded entity-page cache can use up to the
configured `GRAPHDB_READER_INDEX_CACHE_MAX_BYTES` within its entry and byte
limits. The decoded edge cache uses a quarter of
that budget; the field-postings share allocates up to 16 MiB to adjacency nodes.
Field postings are immutable, bounded by LRU capacity, and shared across pages at
the same catalog version.

Direct writes return their published result. WAL mode returns 202 after durable
acceptance; that is not yet a committed graph version. Poll the response's
`status_url` or use `Prefer: wait=committed`. Status URLs use
`/v1/ingest/batches/{source}/{collector_id}/{batch_id}`. Legacy writer-routed URLs
return 501. A committed-result wait skips the normal batching interval while
respecting tenant order and retry backoff. A restart recovers accepted requests
from the existing WAL format.
If the WAL service fails or is forced to close, a committed-result wait returns
the service error promptly. Caller cancellation and deadlines also end the wait.
These errors do not revoke durable acceptance: retain `Location` and check status
after recovery, or retry the same batch identity. Results completed before a
graceful shutdown remain available.
From 2.3.10, sync-mode WAL ACKs follow both frame fsync and atomic publication of
a checksummed `.durable` boundary. Recovery truncates a final bad header, CRC or
zero suffix only beyond that verified boundary. Damage within the durable prefix,
a damaged boundary, or an ambiguous complete bad frame in a legacy WAL remains
intact and prevents startup. Legacy valid WALs gain the boundary on first open;
legacy incomplete final frames retain their previous recovery behavior. Retain
`.durable` with the WAL directory in backups; do not edit it to bypass corruption.
OS durability still permits loss of its unflushed suffix; clean close/rotation
syncs data before advancing the boundary. Boundary persistence adds a metadata
sync to each sync-mode group; no throughput improvement is claimed.

After direct/WAL ingest manifest publication, an in-process worker advances indexes in version
order. At most eight background updates are retained across all tenants. When
full, work that cannot merge with a queued update finishes synchronously after
releasing the tenant lock.
Adjacent pending batches share a bounded delta. Regular incremental batches
start a new batch above 8192 change references. When a standalone WAL update's
graph estimates exceed the maintenance budget, it queues only the bounded
changes and captures the graph after the predecessor and build budget are
ready, including behind synchronous index work. The sparse delta holds up to
8192 unique references and `min(maintenance budget / 64, 8 MiB)` estimated bytes.
A single oversized WAL delta that exceeds that bound ordinarily uses the
synchronous incremental path. When coalescing crosses the bound, the queued
segment keeps its previous target manifest and the incoming publication starts
another segment. Each segment publishes an entire catalog version in order.
The worker reuses a matching cached graph or loads its immutable manifest
under the maintenance budget after releasing the tenant lock. A catalog base
mismatch can still require a rebuild. `committed` still means durable, readable graph
data. Queries use a graph view meeting `min_version` when indexes lag. The
`/v1/commits` API still waits for its index update and shares that ordering chain. GC, restore, and directory close
wait for those file references. A crash can leave indexes behind the durable
graph head; it does not discard published graph commits.

## Upgrade and recovery

2.1 retains the 2.0 data format. Stop the old process before reusing a 2.0/2.1
directory. Replacing 1.x requires a fresh directory; no 1.x migration or cross-major
rollback is provided. Manifests use `data_hash`; pre-2.0 Parquet manifests are
rejected. Keep 1.x installations and their backups separate.
PostgreSQL coordination markers are also rejected; do not remove them to force entry.

Use the backup/restore and integrity-audit HTTP APIs. To recover after disk loss,
configure [object-storage snapshots](object-backup.md) and create a backup with
`destination: object`. The existing same-directory backup remains available.
Use a backup produced by the same supported major version for recovery.

Restore results and their tenant generation are published with the replacement
directory. If terminal task persistence fails, retry only finalizes the task,
preserving later acknowledged writes even if the source backup is unavailable.
A replaced tenant or a legacy task without a verifiable publication checkpoint
causes retry to fail instead of overwriting again. Remote snapshot download and
decoding do not hold the directory switch lock; queued file access and restore
publication honor cancellation.

Local backup manifests validate their immutable backup record, including older
manifests that also listed live heads or indexes. Subsequent commits and index GC
do not invalidate that recovery record.

Restore builds and verifies a complete tenant in a staging directory on the same
filesystem. Existing tasks and local backups are preserved under a barrier for
that tenant directory; other tenants can continue file access during preparation.
Each retained directory is synced once. The global IO gate covers the directory
switch and generation update; old-directory deletion runs after releasing it. A durable switch
journal retains the old directory until the new one is committed; startup rolls
back incomplete switches before accepting requests. These directory renames are
not an atomic multi-file transaction. Reserve space for both old and new data.
If a disk error prevents rollback, the store rejects further operations until it
is reopened and recovery succeeds.

Purge and restore pause WAL admission, drain accepted requests, and then acquire
the exclusive tenant view. WAL records carry a tenant generation stored outside
the tenant directory; purge and restore advance it so offline recreation cannot
replay an old tenant's requests. Legacy unbound WAL is recoverable only in the
initial generation. Concurrent tasks reuse an active task only with identical
parameters; conflicting parameters return a conflict instead of silently using
a different restore or backup.

## Validation and performance

See the [current release checks](release-checklist.md#277-qualification) for the workflow and evidence for the packaged binary. Historical [2.1.2 validation](https://github.com/SamuelSupe/graphdb/blob/v2.7.2/docs/validation-v2.1.2.md) and [write-tail measurements](https://github.com/SamuelSupe/graphdb/blob/v2.7.2/docs/performance-write-tail.md) describe that older build. Its 30-minute run was stopped by explicit release decision and is not a pass; that historical waiver does not apply to the current release gates.
The [2.0 report](https://github.com/SamuelSupe/graphdb/blob/v2.7.2/docs/performance-v2.0.md) and earlier reports below are historical.

Start performance work with one representative comparison and repeat only to
investigate a measured regression. `scripts/local_disk_optimization.py` compares
before/after local binaries using the same deterministic seed in fresh per-version directories, covering
direct/WAL mixed load, export, compaction, backup/restore, and process-cold reads.
See the [optimization measurements](https://github.com/SamuelSupe/graphdb/blob/v2.7.2/docs/performance-local-disk-optimization.md).
The [second optimization round](https://github.com/SamuelSupe/graphdb/blob/v2.7.2/docs/performance-local-disk-optimization-2.md) covers
catalog hashes, entity pagination, HTTP encoding, Parquet row locality and incremental indexes.

`scripts/release_gate.sh` runs unit/vet/race/2.x-contract/SDK checks, then direct
and WAL HTTP scenarios, load, and restart equality. `GRAPHDB_GATE_SOAK=1` adds a
30-minute mixed workload with compaction, GC and index rebuild. The HTTP gate uses
a tiny graph cache to exercise persisted index reads; it is not a capacity benchmark.

The optional full acceptance matrix compares baseline `ffa85414` with S3, the same baseline
with local files, and this edition on identical Linux volumes and resource limits.
Use approximately 10K/100K entities, direct/WAL, four writer clients and sixteen
reader clients, 60 seconds warmup and five minutes measurement, in rotating order
for three repetitions. Report published throughput, p50/p95/p99, acceptance-to-
visibility delay, CPU/RSS, filesystem I/O, fsyncs, and open file descriptors.
Distinguish a cold process cache from an OS page-cache reset.

Targets relative to the existing local baseline: at least 10% mixed throughput
and cold-read p95 improvement; no more than 5% other tail/export regression or 10%
peak RSS increase. Measurement noise, failed correctness checks, or missing cases
must remain visible in the report. Historical performance reports are not evidence
for this build.

### Optional full comparison

```sh
scripts/local_disk_compare.sh
```

Run from a full Git checkout with Docker/OrbStack. The script builds the exact
baseline with the same observational fsync counters, builds this worktree, then
uses isolated containers and Linux volumes. Defaults run both graph sizes and
both ingestion modes, 60s/300s warmup/measurement for mixed load and the maintenance
sequence, thirty process-cold reads, and three rotating repetitions. This takes
several hours. A shorter harness check can use `--entities 10002 --warmup 2
--measure 10 --maintenance-seconds 0 --cold-samples 2 --repeats 1`; its results
cannot establish acceptance. Evidence and source hashes are retained under
`capacity-runs/`, and the named Linux volume remains available for inspection.
GraphDB fsync counters do not include MinIO's internal storage calls.
All comparison groups use a 60-second write-admission queue timeout: the default
two seconds can reject queued writers in the 100K direct workload. Queue waiting
remains included in reported write latency; this does not change service defaults.
Comparison groups also allow 120 seconds for reader catch-up, so a cold 100K
snapshot export records its full load time instead of hitting the default
two-second freshness deadline. The correctness soak uses a 120-second HTTP client
timeout to include WAL waits during maintenance; measured delays remain visible.
Timed clients retry retryable 429 responses using `Retry-After`, retaining the
same idempotency key. Retry waiting is included in end-to-end ingest latency;
backpressure responses are reported separately and never count as published work.
The fixed host dataset includes an unindexed `loadtest_revision` field whose
deterministic update changes every batch, including the transition from warmup
to measurement. A run fails if the graph-version delta differs from the successful
batch count. This prevents no-op responses from inflating published throughput.
WAL readability timing includes terminal-status confirmation, 10 ms polling and
a successful `min_version` entity read; it is an upper bound on first visibility.

## Maintenance latency and memory admission

GC visits at most 512 candidates per batch and checks 50 ms / 16 MiB budgets between objects. Files still needed by older read views are deferred; new readers remain admitted. Later batches reconsider deferred files after those views finish. A single large object can exceed the budget; sustained long reads may delay reclamation.

GC checks read-view protection before decoding orphan index files, avoiding repeated validation under the tenant lock when a file cannot yet be reclaimed. Eligible files still undergo content and tenant validation; deletion rechecks read-view protection.

Incremental entity, forward-edge and reverse-edge pages use a reusable 64-partition entity directory and adjacency maps. Membership changes copy only affected directory partitions. Persisted layouts remain unchanged; each affected page is still rewritten in full. Pending deltas stop coalescing at 8192 changed IDs and continue in bounded publication order instead of forcing a full rebuild. Schema changes, catalog gaps and corrupt inputs can still require rebuilding.

The same bounded coalescing applies to local updates waiting behind a synchronous index update, including oversized graphs. All joined callers wait for the merged catalog publication and receive its index error. Coalescing requires consecutive versions and the same writer fence; Raft applications keep their existing per-entry transaction boundaries.

Index health reports `updating: true` while a published graph is ahead of its queued or running index update. Automatic maintenance waits for that update instead of starting a redundant full rebuild that competes for maintenance resources. Failed updates remain eligible for repair on the next maintenance cycle. Explicit rebuild requests still run.

`GRAPHDB_MAINTENANCE_MAX_BYTES` defaults to `512MiB`. It is one shared estimate budget for active index/snapshot builds and queued asynchronous index graphs. Queue reservations transfer into execution without releasing and reacquiring memory. At most two builds and four partition encoding/write jobs run concurrently. An oversized build runs alone to preserve progress. On the retained-byte or eight-work-item limit, callers catch up synchronously after releasing the tenant lock.

During local compact or rebuild, and when the estimated index work for standalone direct or WAL ingest exceeds the maintenance budget, ingest coalesces bounded catch-up demand without retaining intermediate graphs or reserving memory needed by maintenance. Demand retains only old scalar values and edge endpoints, bounded by 8192 changed IDs and an estimated byte cap of min(maintenance budget / 64, 8 MiB). The worker waits for its predecessor and the graph-build budget before loading the target manifest. If concurrent writes grew the graph beyond its reservation, it releases the reservation and retries admission with the latest estimate. Demand can continue coalescing during budget waits. These waits hold no tenant lock or intermediate graphs. Oversized builds run alone. Once admitted, the worker freezes its inputs and catches up incrementally against a matching base catalog. Limit overflow, schema changes or a catalog gap can require a full build. The tenant may continue publishing graph versions while the persisted index catches up. Explicit commit requests still wait for their own ordered index work. A process interruption can lose in-memory catch-up demand. Configured automatic maintenance repairs a stale catalog, or an operator can explicitly rebuild when automatic repair is disabled.

Entity-page builds, incremental entity/forward-edge pages, and reverse-edge pages use the same bounded file-write queue. Independent packs may finish concurrently; entity records and catalogs still wait for their referenced packs and directory barriers. The local queue admits at most 64 files per batch and checks 16 MiB / 50 ms cooperative budgets between files. The same queue applies during Raft application without relaxing its rollback journal or commit barriers.

Primary index publication retains priority over reverse-index preparation. Compact prepares the sharded snapshot and compatibility record within the same shared write limit and waits for both before manifest publication, including the resumable task path.

Streaming Raft capture recreates only parents of retained files; empty version directories left by GC do not enter the file-only archive. Prepared maintenance reuses ancestry checks only within its application barrier. Independent journal directory syncs run with bounded concurrency and all complete before the durable commit marker; before-images and rollback remain required.

Entity/edge pages, secondary-index data, commit/ingest rows, and full snapshot records use Parquet delta byte-array encoding for strings, dictionaries for numeric values, and Snappy compression. String prefix encoding avoids per-row dictionary allocation in their wide typed row schemas while retaining compact repeated metadata. Entity-page row groups contain at most 4096 rows and align with logical shards when every shard contains at least 512 physical rows. Packs containing smaller shards retain 512-row groups to avoid a wide footer for each tiny shard. Both layouts retain shard-statistics pruning. Column schemas and logical hashes remain compatible with existing readers; encoded file sizes can differ. Snapshot loading builds entity indexes once after canonicalization and adds edge indexes without rebuilding the entity indexes.

Non-sharded HA on Raft protocol 13 stores newly bound WAL receipts as sparse Parquet. The writer omits columns containing only default values. The reader restores their types and default values before checking the original content hash. Current readers support both layouts. Restoring a backup with sparse receipts requires a version that supports that layout. Tenant-sharded receipts retain their existing Parquet layout.

These are admission estimates, not RSS limits. Caches, waiting requests and all encoding temporaries are not covered. Size the shared maintenance pool, caches and runtime overhead together with `GOMEMLIMIT` and container limits. Queueing can increase response latency; already-published data remains readable through version-checked graph fallback.

Local entity-page, secondary-index and edge-shard lookups acquire Parquet decode admission before opening their file reader. Queued decoders therefore do not occupy object-read permits needed by WAL publication and graph-load metadata. Candidate scans and the subsequent decode share that admission until the reader closes. With a configured decode limit of at least two, query data uses at most one fewer slot, leaving capacity for control metadata and the base graph load needed to publish a write. Both classes share the original total limit; a limit of one serializes all decoding, and an unlimited configuration remains unlimited.

When the write cache is empty, a resident reader graph can serve the first write after an authoritative manifest check. Its ETag, complete manifest read set and graph version must match. Writes use copy-on-write to preserve the old reader view; a different manifest still requires loading the current graph. This also applies to writes with an expected version.

Compaction encodes its already-normalized graph snapshot directly instead of decoding a second full graph through JSON. The stored content hash still uses the same legacy JSON payload, and externally supplied snapshot records continue through normalization. Full snapshot records, sharded snapshots and their publication barriers remain present.

`graphdb_maintenance_phase_seconds` exposes `gc_wait_views`, `gc_wait_tenant`, `gc_hold`, `gc_sync`, `index_wait_previous`, `index_work`, `memory_wait`, `tenant_wait`, `tenant_hold`, and `file_batch_sync`. Phases can nest and must not be added as independent durations. Use the histogram's `_count` with `phase="index_deferred_overflow"` for coalescing splits and `phase="index_deferred_rebuild"` for deferred rebuild attempts. `phase="index_deferred_load"` measures loading a target manifest when its graph is unavailable in the write cache. `graphdb_maintenance_estimated_bytes{pool="active"}` and `{pool="pending_indexes"}` report charged memory estimates.

Entity, edge, top-level adjacency and field-index maps use 256 copy-on-write buckets;
maps with at most 32 entries retain a compact representation. Published versions
share untouched buckets. Logical hashing stores SHA-256 leaf digests in
256 buckets per category, replaces only touched buckets and hashes a fixed 32 KiB
root. It no longer retains full per-entity JSON encodings or hashes the full graph
on each update. Cold graph/hash construction still scans the graph. The new API
field is `data_hash`; see [the exact contract](content-hash-v2.md).

## Index failure and WAL admission

WAL HTTP requests acquire a bounded write slot before decoding JSON, but do not
apply graph-publication backpressure at acceptance. Commit-tail, object-store and
CAS pressure are checked by the flush worker; accepted batch retries can still
retrieve their acknowledgement. WAL disk/queue limits and tenant lifecycle checks
remain enforced. Direct ingest still checks publication pressure before decoding.
Unprepared groups split to use remaining commit-tail capacity, even when the group
itself is smaller than the total limit. A full tail waits for compaction; prepared
cohorts retain their original atomic publication and are never split.

Background index publication makes at most three attempts, including the initial
update. Only object-store-unavailable, CAS-conflict and operation-deadline errors
are retried. Each retry releases the old read view, build/memory reservation and
queue position before backoff, then captures the current head in a fresh ordered
rebuild under the original writer fence. The eight-worker limit includes retrying
workers so retries cannot create an unbounded background queue. Permanent failures
and exhausted retries leave index health stale and eligible for automatic
maintenance or an explicit rebuild. Published graph commits remain durable.
Joined and predecessor waits honor cancellation; a canceled queue entry still
preserves its predecessor's ordering barrier for successors. Cancellation after
graph publication does not roll back the committed data.

## Read views and maintenance isolation

Existing directory checks can proceed concurrently. Directory creation and retries of a failed parent-directory fsync remain exclusive, so a writer cannot acknowledge an object beneath an unpublished directory.

The graph-cache TTL again schedules manifest revalidation in addition to local publication invalidation. `GRAPHDB_POLL_INTERVAL` defaults to 2 seconds; this does not add a shared-directory or multi-process reader deployment mode.

The standalone WAL can fold completed history into a checksummed `.checkpoint` containing every outstanding request and PREPARED plan. The writer syncs the checkpoint before removing old segments. A poisoned tenant therefore retains its own input rather than all later tenants' history; it remains pending until the underlying problem is repaired. `.durable` marks when the checkpoint is required. A missing or damaged required checkpoint fails closed. Back up and restore the whole WAL directory, including both companion files. Do not downgrade with pending checkpointed WAL; drain it first or preserve the current binary and complete directory.

Full index rebuilds write and release one field's postings before building the next. Kind ID order is reused and overlapping schema/explicit definitions are scanned once. Producing postings for every indexed field still requires work proportional to the indexed field values; this is not a constant-memory or constant-time rebuild guarantee.

The fixed 64-bucket entity/edge rewrite limit remains under review; it is not fixed by these cache, WAL, or rebuild changes. Release qualification remains pending until its bounded-write regression is resolved.

### Unreleased review corrections

Sync WAL group ACKs follow a segment sync and an in-place sync of a preallocated, checksummed two-slot `.durable` file. The older36-byte marker is read and migrated on open. A damaged slot never licenses truncation using an older boundary; corrupt acknowledged frames still stop recovery. Both slots invalid also stop recovery. Older binaries cannot read the new marker: drain WAL before downgrading and preserve the complete directory in backups. Temporary marker/checkpoint files abandoned by a killed owner are reclaimed only under the WAL lock.

Checkpoint work is amortized by completed bytes, at least the larger of pending bytes and one segment. Concurrent pressure requests coalesce by checkpoint generation. Startup validates the WAL and indexes the locations of outstanding frames. During normal operation, the writer updates that index in WAL order. Checkpoint construction reads the previous checkpoint and the newer frames referenced by outstanding requests, then streams each request in the existing v1 CRC+JSON format. The WAL writer still performs checkpoint construction. Queue capacity must be smaller than WAL capacity minus the control reserve. Resident durable prepared plans count toward queue pressure. Already admitted flushes may exceed the admission budget. Shutdown retries keep backoff. Latency pressure expires with its observation window, even without new successful writes.

On an exclusively owned local file store, task listings with a limit cache ordering and filter fields for terminal tasks. Warm listings decode task details only for selected terminal tasks and for active tasks whose owner state needs checking. A cold listing still scans task objects. Task updates, tenant restore, and snapshot installation invalidate the affected cache entries.

Local path spelling checks retain a bounded cache (256directories,8MiB), revalidated by parent identity, timestamp and size, with a fresh listing when the spelling is absent; component symlink checks remain. GC reuses adjacency reachability only within one run and invalidates it on root publication. A bad catalog leaves index cleanup failed while allowing independent snapshot, task and dead-letter retention to run. Local manual-backup task metadata/results are retained because the backup manifest requires them; queued HA tasks are not expired by task retention. Dead-letter replay keeps precommit failures pending and reuses a durable attempt identity after claim expiry. Manifest repair rejects conflicting commit IDs at the same version; the commit format has no parent-ID chain, so this does not prove publication of an otherwise ambiguous orphan.

Pruned remote edge pages retain only compact footer statistics (up to256KiB per footer) in the existing bounded object cache, preserving repeated-scan reuse without retaining or writing the rejected payload.
