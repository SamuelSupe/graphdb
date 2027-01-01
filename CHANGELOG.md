# Changelog

All notable GGraphDB changes are recorded here. Versions follow semantic
versioning; release tags and binaries expose the exact build commit and date.

## [3.4.0] - 2027-01-01

- **Runtime generalization & v2.9.0 parity**: Add configurable relation schema presets (`GRAPHDB_DEFAULT_SCHEMA_PRESET=cmdb-v1|none` plus persisted per-tenant `schema_preset` on `POST /v1/tenants`), toggleable `!` field override (`GRAPHDB_ALLOW_BANG_OVERRIDE`), `GRAPHDB_GOVERNANCE_MODE=reconciliation|minimal`, `GRAPHDB_STRICT_CONTENT_HASH`, dynamic Typed GraphQL (`GET /v1/query/graphql/schema` and `POST /v1/query/graphql?schema=typed`), machine-readable `GET /v1/capabilities`, bidirectional `neighbors_distinct`, pluggable query direction strategies, configurable query limits/clamping/planner models, and configurable graph read-order cache size.
- **HTTP security & forwarding**: Enforce fail-closed admin authentication by default (`GRAPHDB_ALLOW_AUTH_TOKEN_FOR_ADMIN=false`), support comma-separated multi-token rotation (`GRAPHDB_AUTH_TOKENS` / `GRAPHDB_ADMIN_TOKENS`), add `GRAPHDB_CORS_ALLOWED_ORIGINS`, expose HTTP timeouts/body/stream limits and ingest log sampling, unify Writer Forwarding body limits with write request limits (32 MiB default, configurable via `GRAPHDB_WRITER_FORWARD_MAX_BODY_BYTES`), and allow custom blocked CIDRs/hosts.
- **Object storage, WAL, Parquet & Coordinator generalization**: Decouple S3 fast paths behind `StoreCapabilities`, `LevelLister`, `StrictPageLister`, and `BlockCacheProvider` interfaces. Make S3 transport/capability flags, Object WAL coalescing window/max payload/throttle retry budgets, Parquet default & compact compression codecs, memory budget pool ratio (`GRAPHDB_MEMORY_BUDGET_POOL_RATIO`), maintenance GC duration/limits, observability label/sample caps, backup S3 upload parameters, and Coordinator Raft/Engine/RPC/rebuild flags configurable.
- **Security & CVE remediation**: Upgrade toolchain to Go 1.27.5 and refresh Go dependencies (0 Trivy vulnerabilities). Port v2.8.3 security and stability hardening across Parquet buffer scrubbing & bounded fast-read allocations, commit table immutability, backup URI validation, restore-drill tenant scoping, sanitized stale usage errors, GraphQL variable validation, Admin UI XSS escaping, and Go/Python SDK path/URL/stream/header hardening.

## [3.3.0] - 2026-12-16

- Validate each published version in a batch against quotas, schema rules and receipt identity. Reject ambiguous snapshot identities and conflicting commit histories before replay.
- Keep scans, indexed queries and history reads consistent after compaction or tenant recreation. Preserve stored values and aliases when branching from a snapshot.
- Retain reader and recovery dependencies during garbage collection. Protect verified backups and resume interrupted deletion without exposing old data.
- Order recovery by coordinator revision across graph rollbacks. Discard obsolete forward and reverse index catalogs when a reset is visible. Validate WAL and local Raft recovery boundaries. See the [invariant ledger](docs/invariants.zh-CN.md).

- Share validated manifest reads within scans and exports. Discard request-local S3 references after a reader invalidation and avoid repeated probes for missing catalogs.
- Coalesce concurrent S3 WAL acceptances up to the configured interval, capped at 15 ms. A synchronous commit wait can include an in-flight acceptance for the same tenant without waiting for the usual flush interval.
- Reduce cold reads for sorted matches and reuse verified schema and graph history as independent S3 readers advance. Discard incompatible cached graphs and catalogs after a head replacement.
- Retry explicitly throttled immutable commit and index creates within a lease budget. Reduce Parquet receipt and collector costs and avoid decoding newly prepared WAL groups a second time.
- Add [offline migration from standalone v2.8.2](docs/user/upgrade-2.8.md) to a fresh S3 prefix. Preflight a single tenant or a whole archive, carry over retained receipts, collector progress, index definitions and saved queries, and resume interrupted work from the same archive.
- Rebuild the index catalog for empty tenant restores. Ignore the restore task’s own coordinator archives when checking for an existing destination, while protecting archived tenant data.
- Preserve ready tenant order and yield between complete WAL publication groups. Retry explicit S3 throttling on immutable WAL segments with bounded backoff and lease checks.
- Reduce object requests and transfer volume for [S3 ingestion and reads](docs/user/s3-performance.md). Coalesce concurrent WAL appends, group independent receipt creation behind shared ownership checks and reuse one read view during pagination. Limit receipt searches on long histories to verified ranges where possible.
- Share tenant lease checks for independent receipts from several collectors while keeping checkpoint failures isolated. Suppress unnecessary scan prefetches and stale index cache fills.
- Protect hot reader graphs under multi-tenant cache pressure. On a standalone S3 replay, restore a missing batch receipt or idempotency alias from its surviving counterpart.
- Reuse a bounded first page on immutable reader graphs. Fetch small commit segments concurrently during schema and index catch-up reads and remember when a verified head requires full graph evaluation.
- Revalidate independent S3 readers' manifest versions with conditional GETs and share identical field metadata within read-only match pages.
- Seek sorted postings when paging through recent index changes. Reuse validated IDs in read-only matches and reduce buffer growth during Parquet writes.
- Limit exact-key block cache invalidation to matching buckets. Prevent late reads from repopulating deleted or repaired objects and check ambiguous conditional updates at the origin.
- Share small packed entity reads and ETag checks within a batch. Evict obsolete encoded bytes and underlying blocks on a failed freshness check.
- Reuse immutable entity page routes for batched matches. Check the requested shard on page cache hits and keep sorted query results independent of temporary row buffers.
- Bound parallel field-index reads by the current page and query budget. Coalesce concurrent HEAD revalidations for immutable index objects and prevent a late check from verifying replacement bytes. Reuse sort keys and repeated JSON values when returning large pages.
- Compress Parquet payloads and pack small reverse-index shards. Bound queued index merges and recheck protection before reclaiming immutable files. Report a cleanup warning when post-rebuild cleanup reaches its time budget.
- Pack small S3 snapshot shards into bounded Parquet objects and share their bytes during cold loads. Recheck every reused file before publishing a compacted manifest, including resumed tasks. Reduce redundant automatic compactions and GC retries while readers pin old objects.

## [3.2.1] - 2026-12-15

- Recover from a lost S3 WAL renewal response when the stored lease matches the unconfirmed write and both deadlines remain valid. Report idle shard failures in readiness and surface retryable lease and object-store errors to callers waiting for a commit.
- Repair missing paired receipts for prepared WAL batches. Persist terminal outcomes before checkpointing orphaned streams and keep delayed recovery from masking a newer retry. See the [release notes](release/object-storage.md) for takeover and rollback behavior.
- Load validated legacy version-zero snapshots on cold start and skip empty snapshots during compaction. Require an unused branch destination, preserve deleted standard relation types and resume interrupted creation only for the same historical graph.
- Compare timestamp groups in `HAVING` at nanosecond precision. Charge in-memory index scans to query budgets during pagination and aggregation.
- Isolate live and replayed Watch values across subscribers. Reject coordinator snapshots beyond the 256 MiB uncompressed recovery limit before retiring logs.
- Refresh large tenant usage samples earlier and return a marked stale sample if an expired cache refresh exceeds one minute.

## [3.2.0] - 2026-12-13

- Dispatch bursts early on multi-slot WAL windows and shorten batching for overlapping tail groups. Allow queued local index work to merge until the tenant drains or a bounded wait expires. Preserve retry backoff and independent per-batch receipts.
- Separate WAL acceptance from ordinary HTTP writes by default. Narrow the two-request window to one under pressure. Preserve explicitly configured shared limits and expose the WAL limit and contraction counter. Merge consecutive queued WAL index targets under the same writer fence and rebuild only the latest target if the delta exceeds its budget.
- Freeze WAL checkpoints without stopping subsequent appends. Keep a recoverable segment prefix until a coordinated checkpoint archive succeeds. Verify live WAL checkpoints in the shadow recovery probe.
- Share queue reservations across WAL streams, including recovery and prepared state. Add optional process memory sizing and a Go soft limit.
- Record a compatible Parquet fingerprint hint for resolved ingest upserts. Verify the affected subgraph before using the index overlay. Defer bounded WAL index targets when build slots are busy.
- Separate urgent maintenance from scheduled sweeps, page and coalesce orphan discovery, refresh large usage samples before expiration and group logical write costs.
- See the [3.2 validation report](docs/architecture-3.2-validation.zh-CN.md) for failure injection and recovery. The [WAL burst comparison](docs/wal-burst-3.2.zh-CN.md) covers the final scheduling changes, including latency and memory tradeoffs.

## [3.1.1] - 2026-12-13

- Reuse the verified graph version while its manifest bytes remain in the writer object cache. Avoid a duplicate tenant-generation read on normal entity and edge pages. Reuse pooled Arrow buffers when writing entity indexes.
- Overlap independent receipt checks within the existing four-probe budget. Complete WAL control groups without waiting for more client traffic. Serialize local WAL flushes and orphan recovery for the same tenant through receipt persistence to prevent duplicate publication during replay.
- Reuse encoded WAL plans and preserve their JSON numbers during partial checkpoint rewrites. Avoid an extra batching delay for consecutive serial accepts. Scope synchronous flush requests to the accepted record and reuse one relation schema per publication.
- Admit newly created entity and edge index pages to the byte caches on first read. Keep repaired pages warm and reduce temporary allocations for incremental page updates and packed index writes.
- Retry a conflicted S3 writer lease release once after an unacknowledged renewal, only if the tenant, owner, token and epoch still match.
- See the [design and validation notes](docs/object-storage-read-wal.zh-CN.md) for the workload, consistency checks and tuning constraints.

## [3.1.0] - 2026-12-13

The [object-storage release](release/object-storage.md) is published from branch `3.0`.
GitHub Latest follows the 2.x series on `main`.

- Added retained version history, graph reads and tenant branches by version or timestamp, configurable historical retention, sharded object WAL, object cost counters and disaster recovery probes.
- Pinned historical reads to the requested graph, preserved commit timestamps across compaction and rejected missing or ambiguous replay data. Checked commit identity across tenant recreation. Automatic GC and explicit cleanup preserve the replay chain and stop if the retention policy cannot be read.
- Renewed the WAL stream lease during slow recovery and allowed for remote generation reads while honoring caller deadlines. Fixed an index queue race during maintenance and a crash when concurrent writes cross the large-graph threshold.
- Enforced a shared memory budget for immutable block shards and separated disk caches by S3 endpoint, region and bucket. Fixed restore progress polling during tenant replacement.
- Updated the console, OpenAPI contract, Go and Python clients, deployment templates and S3 release checks. See the [upgrade guide](docs/user/release-deployment.md#upgrade-and-recovery).

## [3.0.0] - 2026-12-09

> **Branch & release track**: Published on branch `3.0` (`github.com/SamuelSupe/graphdb/v3`). The `2.x` series on `main` (`v2.8.1`) remains the primary/latest release line.

- **Pure Object-Storage Engine (`GRAPHDB_STORAGE=s3`)**: Stores immutable Parquet commits, sharded snapshots, derived Parquet indexes, single-writer leases, and zero-local-disk group-commit ingest WAL segments directly on S3-compatible object storage (AWS S3, Cloudflare R2, GCS, MinIO, RustFS, Ceph RGW).
- **Dual-Mode Native Control-Plane Coordinator (`GRAPHDB_COORD_MODE=embedded|remote|s3cas`)**:
  - Built-in lightweight KV/Lease/Watch coordinator (`internal/coord/engine` + `internal/coord/raft` + `internal/coord/rpc`) with optional 3-node Raft HA (`graphdb coord serve`), eliminating S3 conditional-write (`If-Match` / `If-None-Match`) requirements on the hot path (`zero-S3-CAS` mode).
  - Background retryable S3 control-object archiver (`control-archives/`), active coordinator ownership fencing (`owner.json`), and full cold disaster-recovery rebuild (`graphdb coord rebuild`) with monotonic lease/WAL epoch bumping and Raft bootstrap snapshot generation.
- **Stateless `all` / `writer` / `reader` Role Separation (`GRAPHDB_MODE`)**: Horizontally scalable stateless readers with HTTP `Range` + `If-Match` random-access Parquet reads, bounded LRU block + ephemeral local index cache, Watch-driven multi-layer cache invalidation, and reader-safe grace-period GC (`GRAPHDB_GC_GRACE_PERIOD`).
- **Zero-Disk Object-Storage Group-Commit WAL (`GRAPHDB_INGEST_MODE=wal`)**: CRC32-framed immutable WAL segments with `fenceEpoch` naming, epoch-watermarked checkpoints, monotonic lease renewal, and per-tenant orphan writer WAL recovery.
- **Hardening & Formal Verification**: Verified 31 formal invariants and 107 P0/P1 stability/correctness fixes across Raft, RPC, DR rebuild, Ingest/WAL, lifecycle/purge/GC/restore/tasks, Parquet statistics pruning & anti-OOM row-budget validation, Watch cache coherency, GraphQL introspection/fragment DAG defense, and conditional entity replay determinism.

## [2.8.1] - 2026-12-08

- Recover eligible pre-2.7 untagged commit history only when legacy replay matches
  the stored graph digest. Persist the verified replay boundary with subsequent
  writes and interrupted commit recovery so legacy and current merge rules
  survive restart. Standalone and Raft protocol 15 tag new commits with their
  merge semantics. The replay boundary also covers untagged writes under Raft
  protocols 1–14.
- Flatten new Parquet index paths by default, add resumable GC for retired
  indexes and empty directories, and move historical full-tree cleanup out of
  service startup into `graphdb cleanup-storage`.
- Release local listing IO permits between directory-read batches and file
  stats. Pin overlapping directory replacements separately to preserve restore
  safety. Empty-parent pruning tries exclusive IO without queuing ahead of
  foreground reads/writes, bounds each pass, and retains up to 1024 parents for
  retry by later deletes/GC.
- Run routine WAL checkpoints in the background, check data disk space and
  inodes before accepting local WAL batches, verify durable results before
  treating prepared writes as replays, and reclaim expired standalone and
  replicated ingest receipts while protecting pending WAL and Raft writes.
- Retry WAL recovery compaction when maintenance capacity is busy so another
  maintenance task cannot consume the only wakeup for a blocked tenant.
- Preserve tenant management metadata across initialization, restore, and
  migration, and reject transfers when required metadata is missing.
- Add conditional entity mutations, distinct-neighbor pagination and counts,
  bounded per-request commit timeout overrides, `/v1/ci-types` catalog caching,
  inode/GC/WAL diagnostics, and `/v1/metrics` compatibility alongside `/metrics`.
- Honor `details=false` in tenant list pages and through the Router so a
  metadata-only request skips loading graph manifests.
- Give each large-restore setup commit a stable idempotency key so release
  validation can continue through a Raft leader change.

## [2.7.8] - 2026-12-08

- Share concurrent loads of the same cold entity page and limit per-query
  decode fan-out. Prefetch cold edge ranges across relation types.
- Use buffered index execution for eligible NDJSON queries when the streaming
  executor declines the plan, including sorted matches.
- Reuse a prewarmed graph across local writer lease takeover when the
  authoritative graph and manifest read set are unchanged.
- Scale the default Parquet decode limit from 4 to 8 with `GOMAXPROCS`. Set the
  default reader index cache budget to 384 MiB and allow local decoded entity
  pages to use that budget within their cache limits.
- Reduce the logical-size multiplier for graph cache accounting from 8 to 4.
  Defer oversized standalone direct-ingest index work in publication order.
- Synchronize the concurrent restore and import regression test at the WAL
  drain boundary so it can verify generation fencing without scheduler timing.

## [2.7.6] - 2026-12-07

- Refresh a tenant's cached placement when read routing cannot find the old
  shard leader. This lets a recovered source serve the read during migration
  cancellation while the unavailable target awaits cleanup.
- Publish each standalone direct ingest receipt before advancing the tenant's
  next write. Concurrent requests preserve replay and expected-version checks.
- Bound standalone foreground work during index maintenance. Materialize graphs
  on demand when the persisted index cannot serve a read.
- Hand off oversized committed graphs to in-flight reader loads without
  retaining them in the reader cache.
- Reduce standalone WAL group wait time, and retain the published graph and
  receipt formats for existing 2.7.3 directories.
- Reduce work in materialized queries, graph scans, JSON responses and local
  maintenance.
- Keep bbolt's data-before-metadata sync ordering for durable receipts and
  reject disabled disk sync with Raft or sync-acknowledged standalone WAL.

## [2.7.3] - 2026-12-05

- Publish the durably applied Raft index before acknowledging writes. A client
  reading live progress on the same replica can use that position to wait for
  a follower to catch up.
- Apply backpressure using the durable Raft apply backlog. Cancel in-flight
  proposal submission when leadership or write availability changes.
- Allow an upgraded follower to request leadership for itself during a rolling
  upgrade while an older replica still leads.
- Preserve field override conflicts, graph digests, and commit encoding across
  optimized graph writes and Parquet reads. Fence stale cache fills across
  invalidation, tenant changes, and reader shutdown.
- Make query plans deterministic for tied indexes, preserve fetched adjacency
  across fragment pages, and account once for each shortest-path step. Return
  empty result sets as JSON arrays.
- Validate request and configuration boundaries consistently. Keep backup
  manifests and multipart snapshot retries consistent during concurrent work.
- Close Go SDK NDJSON streams without reading the remaining response body.
- Sample reader freshness through the admin listener during split-listener soak tests.
- License the project under Apache License 2.0.

## [2.7.2] - 2026-11-28

- Keep HTTP/1.1 request bodies available to sharded Router and Raft forwarding
  until the upstream transport finishes reading them. This fixes a race that
  could truncate successful JSON and NDJSON query responses.
- Honor the path limit consistently across pages when sorting or aggregating
  traversal and impact results. Pattern aggregates cover all matches with
  either an ID lookup or a start-entity scan.
- Resolve sorting, grouping, and aggregation fields from neighbor edges when
  the associated entities do not define those fields.
- Include the pagination cursor, aggregations, groups, and profile in the final
  NDJSON record for partitioned graph queries.

## [2.7.1] - 2026-11-28

- Publish a new index catalog version only after its reverse catalog is
  durable. A failed reverse catalog write during a full rebuild or incremental
  update now leaves index health stale or missing until a later update succeeds.

## [2.7.0] - 2026-11-28

### Architecture & Replication
- Converged storage backend, WAL, catalog, lease, task, backup, and query IR
  subsystems with stricter execution boundaries and contract guards.
- Added Raft ReadIndex linearizable read support, inline snapshot transfer,
  retained Raft log tail indexing across compactions, and Raft protocol support
  up to protocol 14 (with protocol 13 enabling retained checkpoints, ingest
  queue checkpoints, snapshot payload digests, JSON payload framing, partition
  conversion cancellation/rollback, and managed WAL receipt migration; Raft
  still defaults to protocol 1).
- Hardened Raft/HA snapshot recovery, durable metadata persistence, leader
  fencing, partition 2PC commit/rollback, sharded transfer staging, and lock
  ordering under concurrent maintenance, failover, and restart scenarios.

### Storage, WAL, Parquet & Backup
- Introduced sharded copy-on-write adjacency and entity-partition maps to reduce
  write-path memory amplification and lock contention.
- Hardened local-disk durability, manifest protection, crash-safe file
  immutability handling, sparse Parquet ingestion, Parquet column/row-group
  scans, and bounded object/task caches.
- Improved WAL checkpoint reuse, ordinary/partition receipt expiry indexing,
  background maintenance cancellation, and S3 object backup/restore fault
  tolerance and concurrency safety.

### Query, HTTP API, Console & SDKs
- Added query IR capability validation, materialized shortest-path execution,
  optimized source scans, differential fuzz coverage, and stricter resource and
  cancellation budgets across JSON DSL, GraphQL, and streaming queries.
- Hardened HTTP admission control, error contract consistency, streaming
  backpressure/cancellation, AdminUI boundary checks, and CLI recovery safety.
- Expanded Go and Python SDK connection pooling, retry/timeout handling, stream
  completeness checks, error-code parity, and operational helper coverage.

## [2.6.5] - 2026-11-24

- When index roots change during local GC, defer the affected orphan and resume
  after it with a fresh view. Concurrent writes could previously leave a batch
  at the same cursor and fail the maintenance task.
- Include Prometheus HELP metadata for `graphdb_http_interrupted_streams_total`.

## [2.6.4] - 2026-11-24 (unpublished candidate)

- Count compact replies when acknowledging partition GC batches. The 2.6.3
  tag was an unpublished candidate whose partition GC recovery gate failed.
- Report truncated NDJSON and terminal error frames in both SDKs. Record
  interrupted HTTP streams in metrics and logs, and recover handler panics.
- Preserve the durable Raft protocol floor during snapshot publication and
  repair older on-disk floors from retained log entries during startup.
- Isolate router Catalog failures from request cancellation and keep cached
  placement across ordinary write conflicts. Respect tenant CAS windows.
- Fence stale object-cache fills, preserve hot objects on oversized reads,
  and recheck directory spelling on cache misses.
- Group ordinary WAL receipts in one pass, cache queued HA maintenance tasks,
  and reuse compacted standalone WAL checkpoints while staging recovered work safely.
- Incorporate the repository audit fixes for graph validation, query budgets,
  reader caching, replication rollback and backup scheduling.

## [2.6.2] - 2026-11-24

- Abort NDJSON responses interrupted by Raft maintenance after streaming begins
  so clients can detect incomplete results. Keep the retryable HTTP 503 for
  reads interrupted before the response starts and the deadline for blocked writes.

## [2.6.1] - 2026-11-18

- Return a complete retryable HTTP 503 when Raft maintenance interrupts a read
  before the response begins, and bound writes on streams already in progress.

## [2.6.0] - 2026-11-18

- Validate partition snapshot records by their position inside the tenant namespace.
  Recover interrupted Raft snapshot capture and installation directories on reopen.
- Persist each replica's pending GC page deletions in its local commit marker
  and finish them before publishing the applied position or admitting later writes.
- Preserve the shard WAL pending index across ownership changes and transfer
  staging. Receipt import and removal still invalidate it in the same transaction.
- Release the 2.6 series. Large-graph sharding and partitioned WAL require explicit
  activation. See the [release notes](release/local-disk.md) for upgrade and
  verification details.

## [2.6.0-preview.3] - 2026-11-18

- Rebuild shard WAL queues from pending receipt keys persisted with the
  replicated checkpoint. Existing volumes without a queue index rebuild it
  from canonical receipts. Historical identity, acceptance LSN and terminal
  results continue to come from the receipts.
- Reserve the standalone WAL checkpoint list based on the recovered pending
  count. Skip duplicate JSON validation after decoding a partition leaf.
- Protocol 6 comparisons recorded faster queue rebuilds and lower standalone
  checkpoint allocations, with roughly 9% higher commit P99 across GC cycles.
  See [workload details and limitations](https://github.com/SamuelSupe/graphdb/blob/v2.7.2/docs/performance-wal-gc-2026-11-18.zh-CN.md).

## [2.6.0-preview.2] - 2026-11-13

- Add opt-in home-group Raft protocol 12 for partitioned ingest. A backlogged
  queue can finish one batch and establish its next transaction in one Raft
  entry after participant finalization. The new leader can resume the successor
  from its durable acceptance. Earlier protocol entries retain their original
  behavior.
- Reuse a successor's local plan when it matches the active transaction and
  graph roots. Increase bounded prepare file publication concurrency and
  publish the existing replication checkpoint directly from its durable
  journal marker.
- On protocol 12, advance up to 64 partitions per running GC turn, capped at
  32 per data group. Preserve the existing 16-partition Raft entry limit and
  per-partition scan and deletion budgets.
- Wake the protocol-12 partitioned WAL driver after durable acceptance. Use
  full data-group batches to install the GC fence for a single protected view.
- Use up to 16 directory sync workers for pre-journaled Raft file publication.
  Keep deletion batches on the existing smaller pool.
- Reclaim unreachable immutable pages after the durable checkpoint for a
  planned GC sweep. A later sweep collects pages left by interrupted cleanup.
- Reuse small committed Raft application journals. The next mutation records
  its first before-images and clears the previous commit marker in one durable
  transaction, avoiding database creation and directory sync on each apply.
- Verify the upgrade from preview.1 at protocol 11, replay of its committed
  logs, and protocol 12 recovery after process crashes and offline restore.
  Activating protocol 12 raises the durable protocol floor. Preview.1 cannot
  open those directories. Raft defaults to protocol 1.
- In the nine-node, two-batch/s disk tests, commit P99 moved from 7.69 s to
  2.14 s for the original cold workload, from 1.01 s to 0.66 s for overwrites,
  and from 1.01 s to 1.22 s for 28,800 distinct-entity cold writes. All 5,400
  batches committed. Workload, queue, GC and recovery scope are in
  [preview validation](https://github.com/SamuelSupe/graphdb/blob/v2.6.0-preview.2/docs/validation-v2.6.0-preview.2.md).

## [2.6.0-preview.1] - 2026-11-12

- Ship large-graph sharding as an explicit preview. Raft defaults to protocol 1.
  Graph conversion and asynchronous WAL acceptance require separate opt-in.
  Upgrade all voters and Routers with the existing protocol before activating
  a new protocol per group. The durable protocol floor fences older binaries.
- Add protocol 8 for bounded partition prepare, finalize and GC batches,
  plus atomic terminal receipt completion on the home group.
- Add protocol 9 for batched page protection during new GC cycles and
  protocol 10 for leader-side sweep planning and overlap with WAL planning.
- Add protocol 11 for balanced splits of existing leaves on new prepares.
  Old prepare revisions replay with their original split rule. Bound file
  publication concurrency and expose transaction and sync phase metrics.
- Record the nine-node cold-write and overwrite tests. With two offered batches
  per second, the pure cold run committed 1.71 batches per second in the final
  five minutes and reported an 84.16 s commit P99. Coverage and limitations are
  in the [preview validation](https://github.com/SamuelSupe/graphdb/blob/v2.6.0-preview.1/docs/validation-v2.6.0-preview.1.md).
- Add opt-in Raft protocol 7 on the home group. Partitioned WAL executes from
  the durable acceptance and retains one terminal receipt, reducing duplicate
  disk objects and snapshots. Raft deletions also reclaim empty object
  directories after the application checkpoint is durable.
- Reclaim historical duplicate partitioned ingest decisions in bounded startup
  batches. Protocol-7 graph GC also collects unclaimed staging chunks while
  preserving active transaction inputs and transparently restaging begin races.
- Add opt-in retention for new partitioned ingest receipts. Terminal receipts
  stay outside the pending WAL scan and expire with their aliases. Status URLs
  retain their acceptance LSN when a batch ID is reused.
- Require Raft protocol 6 on the home group for partitioned ingest. Check replica
  configuration before activation and preserve the durable downgrade fence.
- Preserve ingest status and idempotency across single-group conversion by
  resolving source receipts on the home group. Extend the Linux recovery gate
  to restore the catalog and data groups from offline archives to new volumes.
- Add majority-durable WAL acceptance for partitioned graphs. Queue
  batches independently of the active graph transaction, recover them in tenant
  acceptance order after leader changes, and persist ingest results with graph
  decisions so retries cannot republish committed batches. Preserve conditional
  and atomic ingest results. Full-source reconciliation remains unsupported.
- Preserve empty prepare changes through JSON transport, fixing digest mismatches
  for distributed no-op and rejected ingest transactions.
- Add a nine-replica partitioned WAL crash gate covering SIGKILL of the home
  leader, all home replicas and routers, followed by ordered recovery and retry.

## [2.5.1] - 2026-11-10

- **Breaking for standalone Compose ingest clients.** The default changes from
  `direct` to a sync-durable local WAL. `POST /v1/ingest/batches` returns HTTP
  202 after durable acceptance. Poll `status_url` for the terminal result before
  relying on the write being visible. Use `GRAPHDB_INGEST_MODE=direct` to retain
  the previous synchronous behavior. With WAL enabled, `Prefer: wait=committed`
  requests an immediate flush in tenant order and returns the terminal result.
- Allow oversized WAL index updates to queue behind a synchronous predecessor
  and merge with pending work at the background limit. Split a coalescing
  overflow into bounded incremental updates at their original manifest
  versions. Expose splits, historical loads, and rebuilds in maintenance metrics.

## [2.5.0] - 2026-11-09

- Add opt-in large-graph partitioning across Raft groups with protocol 5.
  Harden scan pagination, pinned reads, partition moves, GC and transaction
  recovery. The default remains protocol 1.
- Reduce standalone inode usage by packing ingest and direct-commit idempotency
  receipts into per-tenant databases. Add tunable GC budgets and
  pressure-triggered continuation.
- Persist the standalone directory format guard before enabling packed receipts.
  Sync graph objects before receipt commits and atomically publish new receipt
  databases, preserving WAL recovery and idempotent retry after interruption.
- Add offline `receipt-check` with subprocess isolation, page checks and
  actionable diagnostics. Bound open receipt handles and background discovery.
- Publish standalone Linux AMD64 and ARM64 archives with SHA-256 checksums.

## [2.4.4] - 2026-10-30

- Encode composite CI and source identities without delimiter ambiguity. Persist
  matching semantics per commit, preserve historical replay, and retain upgraded
  indexes across no-op writes without changing entity metadata.
- Reject unpersistable ingest identifiers before WAL acceptance. Record durable
  failures for invalid legacy unprepared batches and continue valid writes;
  use bounded temporary file names for maximum-length object paths.
- Replace quadratic append_unique scans with indexed deduplication while retaining
  order, existing duplicates and scalar/composite equality semantics.
- Compute finite averages without an overflowing sum, report sum overflow, and
  return a structured error when JSON encoding fails before sending HTTP success.
- Add Raft protocol 4 for new identity semantics and invalid accepted-batch
  retirement. Defaults and protocols 1–3 retain old semantics; activate 4 only
  after every voter is upgraded. Preserve all existing release gates and add
  protocol-4 process/recovery qualification. Previously merged data is not undone.

## [2.4.3] - 2026-10-29

- Check available inodes as well as bytes on data, WAL and Raft filesystems;
  expose inode diagnostics and backpressure. Prune empty object directories and
  safely reclaim abandoned local staging directories under exclusive ownership.
- Recover standalone tenant management metadata online for all tenants without
  configuration. Preserve valid pending/backup state and fields, respect purge
  fences, and reconstruct active metadata only from a valid manifest when no
  valid copy remains. Bound background repair work and honor cancellation.
  Invalidate stale conditional-write digests after directly observed disk damage
  so recovery does not loop on conflicts from pre-damage cache entries.
- Persist management metadata before an initial manifest in direct writes,
  batch ingest and init-tenant. Reject missing, corrupt or mismatched migration
  metadata before graph decoding and before replacing the target tenant.
- Avoid whole-tree linking for metadata-only tenant creation and move completed
  staging cleanup off request locks. Repair only the secondary copy when the
  primary remains valid, and avoid redundant metadata decoding.
- Replay legacy prepared ingest alias results consistently after resource
  failures while retaining commit identity, version, graph hash and result checks.
  Mark HTTP 499 spans as canceled errors.
- Include post-2.4.2 read-drain ordering, implicit mutation-replay prevention and
  cached-router migration-status repairs. HTTP/module namespaces, logical graph
  hashes and Raft protocol identifiers remain unchanged.

## [2.4.0] - 2026-10-21

- Add opt-in bounded adjacency ID trees while retaining ID-ordered edge data,
  existing global ListEdges cursors and legacy layouts. Copy only touched tree
  paths; reuse roots for payload-only updates.
- Merge neighboring underfilled data/adjacency pages with bounded work and
  hysteresis. Limit standalone background maintenance concurrency and I/O;
  retain replicated publication and flat-directory cost boundaries.
- Compile range boundaries once, prune entity/edge scans conservatively,
  prefetch at most one page and reuse decoded hot pages. Cache reverse-directory
  fingerprints and charge only remaining continuation candidates.
- Recover persistent snapshot failures using authenticated, term-fenced,
  on-demand candidate snapshots before leadership transfer. Cover default
  snapshot intervals, skewed replicas, shared failures and source cleanup.
- Order cache publication with failed-load completion across metadata,
  admission, shared reads and refresh. Preserve independent cancellation,
  deadlines and real errors; release slots and read views before waking waiters.
- Keep both range/adjacency write flags disabled by default. Upgrade all
  readers and replicas before activation; rebuild legacy layouts before an
  index downgrade. HTTP, module, data-hash and Raft protocol identifiers stay unchanged.

## [2.3.10] - 2026-10-21

- Cancel obsolete shared cold loads when a committed resident graph satisfies
  their version, releasing decode work, admission and read views before waking
  readers. Preserve independent caller cancellation and cold-load timeouts.
- Carry the bounded-index and reliability candidate fixes below forward from
  the unpublished v2.3.9 qualification tag; keep that tag unchanged.
- Re-select the current healthy leader after snapshot retry in the recovery
  regression and cover a real leadership transfer during that interval.
- Validate rolling catch-up against a committed barrier while writes continue;
  restart that proof after leadership changes and reject stalled or failed replicas.
  Preserve traffic, consistency, timeout and final per-replica export requirements.
- Require the existing v2.3.0 rolling and full local thirty-minute soak gates
  on main before tagging. Capture replica status and first-timeout profiles
  for failures; keep both release soaks and their zero-error requirements.

## [2.3.9] - Unpublished qualification tag

- Reclaim unpinned historical index and snapshot files in one GC sweep;
  historical removal no longer invalidates the current-root proof. Preserve
  invalidation for every publication and for mutable-root removal.
- Retry unpublished snapshot capture/build failures in default mode, including
  ordinary temporary I/O errors. Retain write backpressure and quorum reads;
  errors persisting or restoring durable Raft state still stop the node.
- Merge peer addresses against the latest durable table inside the membership
  transaction and publish only the requested in-memory member change. Preserve
  unrelated addresses without holding the peer lock over disk I/O.

- Candidate review: fold standalone WAL history into durable outstanding-request checkpoints so one poisoned tenant cannot pin healthy history; preserve PREPARED replay and fail closed on checkpoint damage.
- Build default Raft snapshots in the background and persist large payloads outside the control loop while retaining legacy inline wire compatibility. Keep preparation retries; Raft persistence and restore failures remain fatal.
- Seek unsorted field-index and materialized-neighbor pages; bound and share decoded postings. Honor graph-cache TTL and keep directory creation barriers exclusive while validating existing directories concurrently.
- Release postings after writing each field during full rebuild, and move migration builds/network writes and membership disk transactions outside their shared control locks.
- Add opt-in bounded entity, forward-edge and reverse-edge range pages within
  the existing 64 logical buckets. Rewrite only touched pages, split at 1024
  records or an 8 MiB encoded target, and retain oversized single records.
- Seek physical pages for point/batch reads, scans and neighbor pagination;
  charge discarded candidates to query budgets and retain cancellation, CAS,
  read-view, GC and restore guarantees. Flat directory cost still grows with
  page count. Low-occupancy page merging is deferred.
- Keep `GRAPHDB_INDEX_RANGE_PAGES=false` through the reader rollout. Enable
  explicitly after all readers and replicas upgrade; rebuild to the legacy
  index layout before a version downgrade. Old binaries cannot safely page
  range catalogs. Release soaks and the protocol-3 gate exercise the new mode.

- Roll back and record deterministic HTTP application failures without poisoning
  later Raft commands; isolate failed entries from successful batch neighbours.
  Retain fail-closed handling for file/cancellation/rollback errors. Reject local
  object path components over 255 bytes before filesystem I/O.
- Persist a checksummed durable WAL boundary after frame fsync and before sync
  ACKs. Recover only corrupt final suffixes proven outside that boundary; retain
  acknowledged and ambiguous legacy damage. Move the boundary before pruning.
- Enforce actual directory spelling on case-insensitive filesystems, covering
  legacy tenant records that omit identity as well as current manifests.

- Require same-tenant restore inputs by default, verify legacy backup key/record
  identity, and require an explicit source tenant for private platform migrations.
  Preserve that source through local staging and isolated restore drills.
- Reject cross-origin browser mutations and unsupported write media types before
  Raft proposal; retain the public Host including its port through NGINX, Raft and shard forwarding.
  Preserve existing JSONL and CSV import media aliases.
- Keep opaque preparation failures queued for fair retry; only recognized
  permanent errors terminate a queued task. Sanitize post-publication errors.
- Require an explicit matching `min_version` for legacy numeric query cursors;
  encoded cursors always require their own version.

- Stop WAL committed-result waits when the service fails or is forced to close,
  returning the service error while preserving accepted batches for recovery.
  HTTP waits report storage failures instead of misclassifying them as timeouts.
- Recheck deferred index memory admission against the captured head; release and
  reacquire an undersized reservation after concurrent ingest grows the graph.
  Oversized builds retain exclusive access to the shared maintenance budget.

## [2.3.8] - 2026-10-20

- Bound background index retries to three attempts for recognized transient errors;
  release read views, build reservations and publication queue positions before
  retrying against a fresh head. Permanent failures remain eligible for repair.
- Honor cancellation for joined and predecessor index waits without allowing
  successor publications to overtake an unfinished predecessor.
- Keep HTTP decode concurrency bounded while restoring WAL acceptance during
  commit-tail, object-store and CAS publication pressure, including batch replay.
- Split unprepared WAL groups to use remaining commit-tail capacity; preserve
  prepared cohort atomicity, ordering and idempotency across restart/compaction.
- Add regression probes for sustained faults, retry resource release, cancellation,
  publication ordering, durable buffering and partial-tail recovery. Formats and
  Raft protocol numbers remain unchanged.

## [2.3.7] - 2026-10-20

- Bound WAL groups and split oversized, still-unprepared groups; enforce generation
  capture deadlines and HTTP admission before ingest JSON decoding.
- Reserve tenant-sized deferred index work, retry temporary catch-up failures,
  and prevent an ordered rebuild from replacing a newer catalog.
- Fix split-shard equality, case-sensitive range pruning, signed-zero lookup,
  scalar/non-scalar scan parity and legacy entity-page cursors. Accept date-only
  and Unix-millisecond timestamp predicates; reject invalid timestamp literals.
- Retry transient non-streaming snapshot preparation failures while keeping Raft
  available. Hand off leadership if a drained node is elected again.
- Enforce authenticated tenant scope on lifecycle and backup source operations;
  preserve private platform migration and automatic isolated restore drills.
  Require explicit isolated-cluster acknowledgement for Raft runtime restore.
- Bind default Compose ports to loopback. Avoid registering unknown HTTP tenants
  for monitoring and sanitize unclassified storage failures as HTTP 500.
- Keep complete-frame WAL checksum failures fail-closed. No new performance or
  cross-host availability claim accompanies this correctness patch.

## [2.3.6] - 2026-10-20

- Include the maintenance publication and Raft filesystem optimizations below.
  Move all default Raft gate listeners below common Linux ephemeral ports and
  print Compose startup/recovery errors. The v2.3.5 tag is retained without a
  release after enhanced-gate Compose startup failed; its exact CI trigger lacked
  captured stderr. A real outbound-port collision is independently reproduced.
  Production Go source is unchanged from that optimization candidate.

## [2.3.5] - 2026-10-20 (not released)

- Order local rebuilds through the index queue, retaining writer fencing, read
  views and catalog CAS while allowing concurrent WAL publication to advance.
- Coalesce maintenance catch-up with bounded old scalar values and edge endpoints;
  wait for existing build capacity before capturing the latest graph, with full
  rebuild fallback for schema changes, gaps or metadata limits.
- Drain buffered WAL admissions before an expired dispatch; prepare compact's two
  durable representations within the shared encoder limit. Avoid redundant graph
  copies and repeated edge-partition scans.
- Reuse ancestry checks only inside a replicated maintenance application barrier,
  bound directory fsync concurrency and wait before the commit marker, and omit
  empty-directory recreation during streaming snapshot capture.
- Record matched C3/C7 candidate replays: standalone write P99 9.470 → 3.948 seconds,
  thirty-minute Raft query maximum 13.132 → 5.584 seconds. Stale frequency did not
  improve (131/327 → 134/327); standalone container memory peak rose 6.4%. Seconds
  tails remain, and Raft baseline resource counters are unavailable. These are not
  measurements of published v2.3.4 versus v2.3.5 binaries.

## [2.3.4] - 2026-10-19

- Remove retired evidence-search tests and redundant scalar-key wrappers;
  retain current compatibility, recovery and persistence regressions. Scope restore
  fault injection to its admitted target instead of unrelated delayed responses.
- Preserve membership changes applied during snapshot construction and rebuild
  with the latest configuration even without further proposals. The v2.3.2 tag
  failed this boundary in CI and was not released.
- Move default rolling-gate listeners below the Linux ephemeral port range and
  print captured command output on failure. Preserve the unreleased v2.3.3 tag
  and its Compose startup failure; the exact CI trigger lacked retained stderr.
- Enforce entity kinds after ID lookups, including pattern starts and lazy streams.
- Share numeric index-key encoding across graph, persisted indexes and planner
  statistics; preserve dotted kind names in lazy/streaming index lookups.
- Compare timestamp predicates as instants, normalize timestamp sort keys to UTC,
  and keep mixed numeric/text sorting transitive for pagination and top-K.
- Accept GraphQL explain/profile wrappers through the common query validator.
- Retry oversized non-streaming Raft snapshots independently of new proposals;
  report missing outgoing snapshots to Raft without stopping the node. Cancel
  removed-peer senders and retain transient task preparation failures for retry.
- Allow symlink ancestors above local data roots, retain internal path checks,
  and keep WAL disk accounting consistent after partially failed pruning.
- Encode ordinary JSON exports record by record without a copied snapshot or a
  tenant-sized JSON buffer; the materialized read view still requires memory.
  Renew streaming write deadlines on progress and reject snapshot streams that
  end without a completion marker in both SDKs.

## [2.3.1] - 2026-10-13

- Coalesce queued standalone synchronous-index writes under the existing writer
  fence, preserving consecutive versions and publication acknowledgement.
- Reserve Parquet decode capacity for control/publication loads, acquire read
  admission before opening files, and reuse immutable graphs only after verifying
  the authoritative manifest and complete read set. Protect cold-write progress.
- Improve dense shard row groups and data-column compression; remove redundant
  graph index rebuilds and normalized-snapshot decoding without changing hashes.
- Reuse captured graphs for prepared Raft maintenance and omit non-transferable
  staged GC during index preparation. Batch rollback before-images without
  weakening pre-mutation durability or checkpoint recovery.
- Give ordinary cold reads the bounded reader-load budget; preserve caller
  deadlines and explicit minimum-version catch-up limits.
- Use bounded terminal-task waits in restore-drill tests instead of a two-second
  scheduling assumption; production recovery deadlines are unchanged.
- Record fixed-data, identical-load before/after comparisons separately for
  standalone and Raft. Transient index staleness and cold-query timeouts remain;
  no universal latency or production-capacity claim is made.

## [2.3.0] - 2026-10-11

- Embed an English / Simplified Chinese management console at `/ui/` on the
  management/combined listener and sharding router. Cover graph data, queries,
  schemas, tenants, indexes, tasks/backups, ingestion, governance and cluster APIs;
  show overview snapshots as status gauges and storage/workload/version charts,
  use structured record/response details and typed forms with optional advanced JSON,
  retain drafts across query-language switches, protect unfinished ingestion edits,
  provide blank repeatable items, keyboard tabs and grouped connection settings,
  defer collapsed details, coalesce input validation and avoid redundant list
  requests and hidden query-result rendering; use server-paged tenant ID search,
  bounded tenant switching and cluster placements with opt-in legacy discovery,
  preserve existing authorization boundaries and keep tokens in page memory.
- Add matching tenant-page support to Go/Python SDKs; retain unpaged list behavior
  for existing clients and the current Parquet/WAL and Raft protocol contracts.
- Remove obsolete duplicate source/report copies, unused storage/config helpers
  and tenant registry cache metadata. Retire GitLab jobs for removed PostgreSQL
  coordination and 1.x rollback gates; use the current local disk/WAL gate and
  run the console boundary checks in GitHub/GitLab CI.

## [2.2.4] - 2026-10-04

- Retain immutable reader graphs across local writer-fence updates and prepared
  maintenance publication. Expire and revalidate the manifest identity instead
  of replaying the entire graph; writer/control/index caches and full tenant
  invalidation boundaries remain intact. Preserve query deadlines and durability.
- Preserve the failed v2.2.3 tag and its Raft saved-query 504 evidence. It was not
  released; v2.2.4 independently repeats all official release gates.

- Reuse directory checks during snapshot and maintenance capture, allow readers
  through snapshot capture, and encode legacy snapshots outside the application
  lock. Retain immutable-file pinning, full graph validation and snapshot budgets.
- Pipeline up to four prepared-maintenance chunks after confirming the first
  manifest, then publish only after all chunks are acknowledged. Preserve full
  transfer digests, generation checks, rollback durability and resumable input.
- Seed every environment traversal root before the soak readers start, avoiding
  a startup race against the first writer; preserve failures rather than retrying
  an invalid query into success.

- Isolate backup worker failures by tenant and give each tenant its own polling
  budget. Reject inconsistent persisted cycle/task state before admission, keep
  corrupt state untouched, and let durable backups continue when only textfile
  metrics publication fails.

- Add a durable external backup worker for standalone and Raft entry points,
  with interval scheduling, checkpoint-preserving retries, uncertain-admission
  reconciliation, mandatory S3 readback, isolated restore drills, Prometheus
  textfile diagnostics and Compose/systemd deployment examples. Retain the
  standalone built-in policy; external remote retention uses explicit S3 lifecycle.

- Pin the leader's committed position before sampling followers during rolling
  upgrade preflight. Continuing writes no longer make healthy replicas appear
  behind a later sample; lagging replicas and fresh-quorum drain checks still
  block an unsafe restart. Apply the same sampling order to the rolling gate.
- Settle historical direct-commit idempotency records before acquiring the
  compaction publication lock, in both synchronous and background compaction.
  Slow record scans no longer hold up foreground commits. Keep conditional
  settlement, history validation and the concurrent commit tail at publication.

- Preserve published tenant objects when post-write fence validation encounters
  an I/O error. Return the original error instead of a retryable CAS conflict;
  a Raft application records the failure and rolls back without advancing its
  checkpoint. Conclusively stale leases and deleted tenant generations still
  remove the stale publication.

- Canonicalize typed timestamps to UTC before hashing Parquet commits, snapshots,
  indexes, tasks, saved queries, ingest/dead-letter and idempotency records. This
  prevents valid non-UTC timestamps from producing unreadable persisted objects.
  Retain opaque field values and existing UTC encodings; idempotent retries compare
  equivalent typed timestamps consistently. Existing inconsistent objects still
  fail integrity checks and require a trusted restore or replay.

- Fix encoded write-route authorization bypasses in the production NGINX template.
  Capture the normalized public request path before the auth subrequest selects
  required roles. Existing gateways must reload the updated configuration.
  Preserve the original HTTP method for identity checks and replace forged client
  method/URI headers. CI and release gates exercise real TLS, role rejection and tenant-header replacement;
  archives retain the matching gateway configuration and validation evidence.
  Include the diagnostic helper required by the packaged Raft gates.
- Mark unavailable historical capacity-run artifacts as local paths instead of
  broken repository links; retain the original historical result boundaries.

- Reject runtime archives whose data/WAL/Raft objects would share a destination
  subtree after relocating roots. Validate this before creating restore targets;
  publish staged files without replacing unexpected existing files.
- Hold data, WAL and Raft ownership locks throughout offline runtime backup and
  restore, including interrupted restore cleanup. Raft retains a separate directory
  lock and recovery also locks raft.db for older binaries. Process lock files are
  not archived or replaced; older archives and journals that contain WAL .lock
  remain readable without replacing the live lock inode.

- Bind Raft data directories and new replicated commands to `GRAPHDB_PREFIX`.
  Reject prefix changes on restart and foreign objects in incoming snapshots
  before replacing healthy state. Existing directories without a prefix marker
  are checked before the marker is first written; legacy commands remain readable.
- Bind acknowledged migration chunks to their byte count and per-chunk SHA256
  in replicated ownership. Missing or changed persisted chunks stop only the
  faulty replica without advancing its checkpoint; invalid transfer requests
  remain business conflicts. Legacy unfinished staging requires cancellation
  and a fresh transfer before cutover.
- Cold-validate tenant graphs and relation schemas in captured Raft snapshot
  views and decoded incoming snapshots before replacement. Legacy and streaming
  formats cannot export or install detected graph corruption while relying only
  on the archive checksum. Streaming validation runs in the snapshot builder.

- Validate tenant migration graphs and relation schemas from actual copied files,
  including required commits/snapshots, the current logical digest, tenant controls
  and objects that copy rewrites. Both export
  formats and the Raft install path reject invalid graphs before cutover or source
  cleanup; rejected installs preserve incarnation controls and keep replicas running.
  Lost files already declared by the transfer remain replica faults; malformed
  optional index catalogs cannot stop the entire destination group.
- Stage tenant copies before replacement. Exclusively opened local targets publish
  with the existing recoverable directory journal, preserving the old graph when
  copying or validation fails. The offline tenantmigrate tool uses this path;
  dry-run remains an inventory, and arbitrary object-store replacement is not atomic.

- Reject missing tenant heads when graph objects remain, instead of exposing an
  empty graph and resetting its version on the next write. Explicit standalone
  repair and initial orphan recovery remain available; Raft faults stop replay.
  Implicit first writes publish an empty head before staging a commit so failed
  publication and idempotent retry do not look like a lost published head.
- Verify the current logical graph digest on cold full-graph loads. Recovery and
  manifest reconstruction publish a matching digest; legacy digests stay readable.
- Preserve explicit entity and edge source identities when loading snapshots,
  preventing provenance metadata from inventing aliases and merging independent
  entities. Affected datasets require a separate upgrade qualification; mixing
  the old and corrected interpretation is outside the rolling-upgrade window.

- Preserve the S3 restore input digest across Raft leader changes by using the
  admitted task time for the integrity report. Standalone checks retain real time.
- Roll back and stop a replica when published graph dependencies are missing or
  malformed, instead of consuming the Raft command as an ordinary failed task.
  Healthy replicas continue; repaired replicas can replay the command.
- Add fault/replay and S3 transfer failover regressions, including the existing
  real S3 gate, and document recovery for partial transfers from older binaries.

The performance candidate's 30-minute maintenance soak recorded four HTTP 503
query failures; that failed result remains in the qualification report. Capture
microbenchmarks show lower allocation costs, but overall throughput, cross-host
availability and production capacity remain unqualified. The exact release
binary is independently checked by the complete tag workflow.

## [2.2.3] - Unpublished, 2026-10-04

The exact-tag release workflow failed with one HTTP 504 in its 30-minute Raft
maintenance workload. No Release or assets were created. Keep the original tag
and [failure record](https://github.com/SamuelSupe/graphdb/blob/v2.7.2/docs/validation-v2.2.3.md); the changes above are carried
forward into the next candidate without treating this failure as a pass.

## [2.2.2] - 2026-10-03

- Publish the standalone, Raft, tenant sharding, rolling-upgrade and diagnostic
  features with aligned SDK/OpenAPI versions and release evidence.
- Correct bilingual product, deployment, architecture and documentation indexes
  to describe tenant sharding and default standalone together. Scope internal S3
  backup automation to standalone, and keep historical 2.1.2 qualification separate.
- Retain the publication-handler and GC test-fixture corrections from the 2.2.1
  candidate. The immutable 2.2.0 tag failed verification; the 2.2.1 distribution
  candidate was cancelled for documentation corrections. Neither published assets.

## [2.2.1] - 2026-10-03 (unreleased distribution candidate)

- Prepare the 2.2 standalone, Raft, tenant sharding, rolling-upgrade and
  diagnostic features through the qualified release pipeline.
- Install the publication-batch test hook before starting Raft, matching the
  real server and eliminating a test-only handler replacement race.
- Keep the GC execution-handoff deadline separate from completion of all
  filesystem deletions, preserving bounded batches and capacity-release checks.
- Align SDK/OpenAPI, deployment examples and qualification documentation with
  2.2.1. The immutable 2.2.0 tag failed release verification and did not publish
  a formal distribution; its failure evidence remains available.

## [2.2.0] - 2026-10-02 (unreleased distribution candidate)

- Add optional Share-Nothing Raft with majority durability and strong reads,
  alongside the default standalone direct/WAL deployment.
- Add a replicated tenant catalog, independent data groups, stable placement,
  shard expansion, explicit migration/cancellation, and disk-backed resumable
  transfer. One tenant remains entirely within one data group.
- Support qualified protocol-1 rolling upgrades with safe draining, leadership
  transfer, follower forwarding, redundant routers and a serial coordinator.
  Protocol 2/3 features require separate activation after all voters support them.
- Fix replica admission divergence, accepted WAL application stalls, membership
  races, stale tasks and migration flushes, and corrupted import publication.
- Stream optional snapshots and large recovery input, preserve resumable transfer
  identity, and protect full-runtime cold restore and replica directory roles.
- Make maintenance fair across tenants, pause only conflicting tenant writes,
  prepare protocol-3 GC outside the application barrier, and batch durable
  before-images before final publication.
- Separate Raft control transport, configure election timing independently,
  isolate disk probes, and align gateway withdrawal with upgrade drain waits.
- Retain verified active routes for a bounded catalog outage; unknown or expired
  routes fail closed and data groups continue enforcing epoch and majority rules.
- Expose local diagnostics, timing, queue, drain, maintenance and router metrics,
  with operational alert examples and deployable failure/soak gates.
- Align SDK/OpenAPI versions, build identity, deployment documentation and release
  packages; verify protocol 1/2/3 evidence against the packaged Linux binary.

Standalone 2.0/2.1 directories remain compatible after shutdown. Raft compatibility
is limited to the tested source/target/protocol window; protocol 3 persists a
minimum supported version and prevents reopening with a protocol-2-only binary.
Cross-host, production capacity and day-scale stability remain pending. Tenant
maintenance can return 429 and exhibit long waits; no general throughput or
latency guarantee is claimed. See [2.2.0 qualification](https://github.com/SamuelSupe/graphdb/blob/v2.7.2/docs/validation-v2.2.0.md).

## [2.1.2] - 2026-09-29

Compatible with existing 2.0/2.1 local data directories and HTTP contracts.

- Check read-view protection before decoding orphan index files during GC,
  avoiding repeated Parquet validation under the tenant lock for deferred files.
- Preserve the retirement epoch through preflight and deletion checks so newly
  admitted readers cannot repeatedly postpone eligible orphan collection.
- Keep content/tenant validation before reclamation, same-version catalog
  protection, checkpoint accounting and deletion-time view checks.
- Update bilingual READMEs, deployment instructions, SDK versions and release
  documentation. No data-format or durability-default changes.

The focused 4-writer/16-reader workload observed write P95 fall from
11.77–12.34 s to 8.08 s. Compaction showed an unresolved regression signal;
this does not establish an overall performance-qualified capacity envelope.
See [measurements and limits](https://github.com/SamuelSupe/graphdb/blob/v2.7.2/docs/performance-write-tail.md) and
[release validation](https://github.com/SamuelSupe/graphdb/blob/v2.7.2/docs/validation-v2.1.2.md).

## [2.1.1] - 2026-09-28

Compatible with existing 2.0 local data directories and HTTP contracts.

- Add opt-in tenant S3 backup schedules, durable retries, checksum verification,
  optional restore drills, bounded retention, and status/reset APIs in both SDKs.
- Finish observing and reclaiming successful captures even when scheduling is
  disabled during a run; protect schedule writes with tenant-generation fencing.
- Unify ordinary and index tasks, shutdown ownership, query view selection, and
  direct/WAL graph publication. Remove unused distributed heartbeat/TTL paths.
- Let GC defer files held by older read views without excluding new readers;
  preserve same-version catalog and restore/delete lifecycle protections.
- Avoid scanning unrelated tenant read views on every file publication and stop
  S3 retention pagination at its deletion budget. Remove duplicate initialization.
- Fix task terminal-state admission races and audit logging with empty fields.
- Preserve a forced WAL flush across an in-flight publication failure, while
  keeping backoff for subsequent failures. The unpublished 2.1.0 candidate was
  cancelled after CI exposed this recovery timeout; 2.1.1 supersedes it.
- Update SDKs, OpenAPI, deployment and bilingual operating instructions.

See [2.1 validation and limitations](https://github.com/SamuelSupe/graphdb/blob/v2.7.2/docs/validation-v2.1.1.md).
No overall throughput or tail-latency improvement is claimed by this release.

## [2.0.0] - 2026-09-28

Local disk is now the main edition and stable release. One process owns a data
directory and serves concurrent tenants; S3-compatible storage is reserved for
snapshot backups and on-demand restore. This is a breaking release: use a fresh
2.0 directory. No 1.x migration or cross-major rollback is provided.

- Replace `data_md5` with `data_hash` (`sha256-shards-v2:<64 hex digits>`).
  Update only changed logical hash buckets; hash a fixed-size root per version.
- Copy only changed entity, edge, adjacency and field-index buckets across versions;
  keep small field-index ID sets compact.
- Reuse entity partitions for incremental indexes; bound queued delta batches
  instead of rebuilding merely because a backlog threshold was crossed.
- Avoid redundant automatic rebuilds while ordered incremental indexes are catching up.
- Bound GC scan work and reopen read admission during long view waits, including
  overlapping maintenance waiters. Share
  memory admission across queued indexes, active builds and restore drills.
- Bound file publication groups by count, bytes and elapsed time, retaining
  data-before-manifest durability and directory barriers.
- Reduce restore/backup lock scope; preserve tenant generations, recovery
  journals, accepted WAL semantics and in-flight read protection.
- Publish the Go module as `github.com/SamuelSupe/graphdb/v2`; Go and Python SDKs
  are version 2.0.0. HTTP `/v1` routes remain the current transport API.
- Align deployment, documentation, website and stable release gates with 2.0.
  Build containers, CI and release binaries with Go 1.26.7, matching local validation.

See [2.0 performance and validation](https://github.com/SamuelSupe/graphdb/blob/v2.7.2/docs/performance-v2.0.md) for measurements
and limits. Historical 1.x performance results do not qualify this release.

## [1.3.4-local.9] - 2026-09-20

Independent local disk prerelease on `codex/local-disk-v2`; `main` and the stable
Latest release remain unchanged.

- Enumerate dead-letter directories once per internal scan while preserving
  cursors, early termination, and fresh metadata reads.
- Partition the graph once during deep index validation and share the hash
  calculation for current and legacy shard identifiers.
- Remove unreachable PostgreSQL coordination code and its dedicated tests;
  retain local locking, fencing, durable recovery, data formats, and explicit
  rejection of unsupported coordination settings and markers.
- Run local GC in batches of up to 4,096 deletions, releasing locks and rechecking
  current references between batches. Index orphan cleanup now honors cursors,
  deletion budgets, and dry runs.
- Apply the 4,096-file batch bound even when an overall deletion budget is set,
  admit queued readers between exclusive maintenance batches, and share
  directory durability barriers within each deletion batch.
- Release task admission across local GC batches so compaction can relieve WAL
  backpressure, while reacquiring the global execution limit for each batch.
- Deduplicate repeated WAL entity changes before updating index postings, and
  create new secondary shards without attempting to read an empty object key.
  Both cases previously triggered unnecessary full index rebuilds.
- Keep a fixed GC candidate listing across the last-page deletion checkpoint,
  preventing continuous writes from extending a cleanup run indefinitely.
- Release the tenant maintenance slot during post-rebuild cleanup while retaining
  the global worker limit; live local GC workers no longer expire solely because
  their persisted heartbeat is delayed.
- Classify tenant-usage sampling deadlines during soak shutdown consistently
  with other sampling operations; retain failures outside shutdown grace.
- Stop maintenance loops cleanly when the soak run ends; request deadlines and
  actual maintenance failures remain errors.
- Include the source required by the packaged Dockerfile, and verify a container
  built from the extracted release archive before publication.
- Flush streaming query/scan output in 32-row batches after immediate metadata,
  fixing a counter reset that flushed every row; report materialized stream
  encoding failures in query telemetry.
- Update bundled Go/Python SDK versions to `1.3.4+local.9`.

A focused 10K-entity deep-index benchmark measured 1.65 s/op before and 1.49 s/op
after, with 5.08% fewer allocations. This small warm sample is not an overall
throughput or cold-read guarantee. See
[the archived report](https://github.com/SamuelSupe/graphdb/blob/v2.7.2/docs/performance-local-disk-code-simplification.md) for evidence and limits.

## [1.3.4-local.1] - 2026-09-18

Independent local disk prerelease from `codex/local-disk-v2`; the default `main`
branch and stable Latest release are unchanged.

- Run one process with concurrent tenant workloads and an exclusive data-directory
  lock shared by the service and offline tools. Remote online-storage backends,
  PostgreSQL coordination, separate reader/writer modes and owner routing are
  retired; incompatible settings and coordinated data fail explicitly.
- Preserve local Parquet/WAL formats and API contracts. File publication batches
  directory syncs after durable file writes, with publication barriers before
  catalog replacement. Bounded metadata caches track process-local generations.
- Read Parquet directly through closable random-access files. Publication updates
  reader caches; active read views protect files during GC, purge and restore.
- Optionally back up committed tenant snapshots to S3-compatible object storage.
  Discover published backups after local data loss, verify SHA-256 before restore,
  and retry interrupted tasks using their original captured versions.
- Deploy with GraphDB and one persistent local directory. Local release gates
  cover compatibility, SDKs, HTTP recovery, restart and background maintenance;
  focused before/after reports record measured gains and unresolved regressions
  separately, without a general performance guarantee.
- Optimize bounded Parquet decoding, projected/paginated reads, incremental
  indexes, no-op compaction and deep index validation. Preserve recovery,
  cancellation, read-view isolation and nested result ownership invariants.
- Avoid repeated decoding and self-comparison hashes when GC validates listed
  index orphans. Retain catalog hash checks, current references and tenant/version
  protection; this fixes a maintenance bottleneck found by the release soak.
- Publish Linux amd64/arm64 and macOS arm64 binaries with checksums, build
  metadata, validation evidence and SDKs (`1.3.4+local.1`).

## [1.3.4] - 2026-09-15

### Performance

- Local incremental index refresh no longer holds the tenant foreground lock;
  same-tenant refreshes remain ordered by commit version.
- Immutable Parquet index objects and sharded snapshot parts use bounded
  four-worker I/O, while preserving catalog ordering and validation semantics.
- Graph query streams flush the first item immediately and batch later flushes;
  logical MD5 encoding reuses its buffered writer.

### Correctness

- Version gaps caused by queued index refreshes rebuild the current catalog;
  independently stale catalogs still return the existing warning contract.
- Panics from bounded index or snapshot workers are converted to task errors
  instead of escaping from worker goroutines.

### Verification boundary

- OrbStack Linux/arm64 core tests, focused storage tests, targeted race tests,
  and full-repository Go compilation passed on the release candidate.
- The release still requires the repository's static, compatibility,
  RustFS/PostgreSQL integration, soak, and rollback gates.

## [1.3.3] - 2026-09-07

### Improved

- COW graph versions inherit sorted entity ID order and selectively invalidate
  changed kind/field/value-key caches; scalar range scans reuse ordered keys.
- Changed entity and edge shards build from the authoritative post-commit graph;
  Parquet entity reads prune irrelevant row groups.
- Warm `all`-mode scans and snapshot streams reuse fresh version-matched graphs
  with catalog-pinned cursors; logical MD5 state shares immutable COW data.
- Entity streams expose `JSONValue` for one outer encoding; reverse `To` data
  uses 128-edge physical packs, and edge reads use streaming row-group pruning.
- Local maintenance preserves an active same-instance runtime after lease expiry;
  strict manifest/ETag matching protects write-cache reuse and public clone isolation.

### Fixed

- Active local maintenance is no longer misclassified as stopped solely because
  its writer lease expired; orphan/coordinated ownership semantics remain unchanged.

### Performance evidence

- The self-contained [1.3.3 performance report](https://github.com/SamuelSupe/graphdb/blob/v2.7.2/docs/performance-v1.3.3.md)
  separates round1 history from the final comparison. In the same bounded
  OrbStack Go 1.25.14 linux/arm64 envelope, writes were `21→28`, ingest p95
  `16.8→13.0 s`, export p95 `621→340 ms`, and stream median `13.136→6.480 µs`.
- Large indexed stream p99 regressed `167→221 ms` (min-version `131→224 ms`);
  16-target cold reverse lookup rose about 15%, and RSS was higher on a larger graph.
- Maintenance reached `succeeded`; after restart integrity was `status=ok` with
  1,747 checks and 0 issues, freshness was `30/30` with 0 ms lag, and index health
  was `ready` with 17 orphan warnings from skipped cleanup.

### Compatibility

- No object-storage layout or WAL record format migration is introduced; JSON
  response shapes and cursor semantics remain unchanged.
- Focused and multi-pack checks plus the source-final-v3 local static gate exited
  0. Release assets require the documented unit/race/compatibility, integration,
  30-minute soak, and rollback workflow gates.

## [1.3.2] - 2026-09-05

### Fixed

- Concurrent WAL admissions are enqueued in completed durable WAL append order,
  preserving per-writer FIFO behavior under concurrent `Accept` calls.
- WAL pruning retains an accepted record until its active admission state is
  registered, so a record cannot be removed in the registration gap.
- Terminal preparation failures retry the entire completion batch. A per-record
  terminal WAL append failure still preserves the successful-prefix retry
  boundary.
- After direct ingest has published data, a wrapped `context.DeadlineExceeded`
  from metadata/object storage while the overall `writeCtx` remains valid now
  follows the timeout branch: it returns `504 request_timeout` with
  `retryable: true`, invalidates the cache, and keeps the published data visible.
- Same-tenant shutdown no longer busy-loops, and ready/complete queues remain
  live when multiple tenants are active instead of deadlocking.

### Performance evidence

- In an OrbStack Linux/arm64 benchmark using Go 1.25.14 in the
  `golang:1.25-bookworm` image, 8 CPUs, 8 GiB, real `appendTerminalBatch` plus
  WAL writes, and setup/teardown outside the timer, three fixed `10x` rounds
  measured the terminal bookkeeping hotspot. With `active=8192, complete=256`,
  the median moved from
  `20.466951` to `3.409939 ms/op` (`-83.3%`); with
  `active=4096, complete=256`, it moved from `12.507517` to
  `2.894312 ms/op` (`-76.9%`). This is a bounded hotspot measurement, not an
  end-to-end QPS or capacity claim.

### Verification boundary

- Local Go tests, `go vet`, focused race checks, and isolated PostgreSQL checks
  passed for the source tree. Release publication has separate static,
  RustFS/PostgreSQL integration, 30-minute CAS soak, and rollback gates; this
  local evidence does not substitute for those workflow results.
- The benchmark used `go test -mod=readonly -run '^$' -bench
  '^BenchmarkIngestTerminalCompletion$' -benchmem -benchtime=10x -count=3
  ./internal/storage`, comparing the baseline at `26175c37` with the candidate.

### Compatibility

- No ingest WAL record format change or migration is introduced. The existing
  1.3 graph/object layout and HTTP contract remain compatible.

## [1.3.1] - 2026-09-02

### Added

- Added commit-equivalent ingest controls across direct, local-WAL, and
  PostgreSQL-coordinated writers: `expected_version`, bounded entity/edge
  preconditions, and `best_effort` or `atomic` failure modes now retain stable
  terminal error codes through durable admission, retry, recovery, and status
  polling.
- Added blocking and non-blocking ingest support to the Go and Python SDKs,
  including WAL `202` acceptance, owner-routed status polling, and explicit
  terminal waiting. Both SDK package versions advance to 1.3.1.

### Improved

- Compatible requests in one writer WAL flush can share validation and one
  copy-on-write candidate publication while retaining independent results,
  consecutive logical versions, and FIFO order. PostgreSQL writers still
  compete through tenant-head CAS; payloads are never merged across writers.
- Conflict handling reuses prepared work and bounded CAS cohorts to reduce
  repeated graph loads, commit objects, and manifest writes without weakening
  lifecycle fencing or idempotency.
- Snapshot creation no longer materializes an unused embedded index. Legacy
  snapshots carrying that field remain readable and indexes are rebuilt from
  authoritative graph data.
- Derived-index rebuilds now use one Parquet implementation instead of carrying
  inactive format-selection and incremental-capture paths.

### Fixed

- Recovery compaction no longer remains blocked by stale ingest-active state,
  and shutdown/recovery paths preserve terminal WAL ownership and failure
  state.
- Direct PostgreSQL ingest now reserves both the primary idempotency key and
  the `batch_id` alias, preventing two writers from committing the same batch
  identity with different keys.
- Ingest path identifiers reject dot path segments consistently with the Go
  and Python SDKs, so an accepted durable request always has a pollable owner
  status URL.
- Lifecycle fencing, partial-failure metadata, publisher leases, and batch CAS
  completion remain atomic across retries and writer takeover.

### Contract changes

- Removed the unsupported Evidence Search GraphQL surface, its retrieval error
  codes, and the dormant retrieval service/storage implementation. The
  supported public GraphQL contract has the `graph` root only.
- Expanded OpenAPI mutation and ingest schemas to match the implemented HTTP
  contract, including conditional failures and canonicalization results.

## [1.3.0] - 2026-09-01

### Added

- Added an opt-in PostgreSQL-CAS multi-writer WAL profile for
  `POST /v1/ingest/batches`. Each writer has an independent persistent WAL;
  PostgreSQL stores tenant-head CAS and coordination metadata only, while
  immutable graph objects in object storage remain authoritative.
- Added durable owner takeover semantics: `202` is returned only after the
  writer's local WAL is synced and means that writer durably accepted
  responsibility for the batch. It does not mean that a graph version is
  committed. The response includes the stable `writer_id` and owner-routed
  status URL, including during startup recovery.
- Added bounded batch CAS/publish slots, per-writer WAL FIFO, successful
  PostgreSQL CAS ordering across writers, rebase and repeated-conflict batch
  shrinking, and cross-writer idempotency coordination.
- Added lifecycle generation fencing so freeze, delete, and recreate take
  precedence over unpublished WAL work; fenced work becomes a visible final
  failure rather than publishing against a new tenant generation.

### Supported topology and operations

- Supports 2–8 concurrent writers for one tenant, with horizontal scale across
  tenants. Eight same-tenant writers are a correctness and availability
  boundary, not a linear hot-tenant throughput claim.
- Supports controlled coexistence of 1.2 direct writers and 1.3 WAL writers
  through PostgreSQL coordination schema v5 and the existing graph/object
  layout. Each writer must use a unique stable `GRAPHDB_INSTANCE_ID` and its
  own persistent WAL volume.
- Rolling downgrade requires stopping new WAL admission and draining every
  writer WAL until no durable record remains pending. An unconditional
  in-place downgrade, WAL-volume reassignment with pending records, or
  recovery after permanent volume loss is outside the contract.

### Verification and evidence

- Full Go tests, focused race checks, `go vet`, OpenAPI/static release checks,
  and isolated PostgreSQL checks passed for atomic publish/rollback,
  cross-writer idempotency, same-tenant 2-, 4-, and 8-writer concurrency,
  four independent tenants, recovery, and owner-routed status.
- Reader-cache behavior remains bounded: a warm `ReaderCache` in `all` mode
  can serve a fresh-enough materialized graph, while reader mode and cold-cache
  requests retain the lazy persisted-index path.
- Fixed-environment single-node read evidence (OrbStack Linux/arm64, 8 CPUs,
  8 GiB; three 45-second rounds per cohort) measured QPS
  `62.586→106.278` (`+69.81%`) and mean operation-level p95
  `1308.0→386.3 ms` (`-70.46%`). These measurements are historical relative
  evidence, not a production SLO or a 1.3 WAL capacity certification.

### Compatibility and evidence boundaries

- Direct commits and other mutations retain their existing synchronous paths;
  the WAL profile covers ingest batches only. PostgreSQL or object-store
  outages keep accepted batches retryable; a simultaneous outage does not
  provide an immediate graph commit or exactly-once semantics.
- The durability guarantee covers process failure when the original writer WAL
  volume can be recovered. It does not cover permanent loss of that volume.
- The release does not claim unbounded graph size, linear throughput from eight
  writers on one hot tenant, or a production capacity guarantee. Re-run the
  capacity envelope in the target deployment before setting limits.

## [1.2.5] - 2026-08-31

### Improved

- When `GRAPHDB_MODE=all` has a warm `ReaderCache` whose cached version
  satisfies the requested freshness target, regular and stream queries use the
  materialized graph. Reader mode and cold-cache requests retain the lazy
  persisted-index path.
- Bounded single-node mixed read/write evidence on OrbStack Linux/arm64 (8 CPUs,
  8 GiB; 4 writers, 16 readers, 200 items/request, three 45-second
  duration-bound closed-loop rounds per comparison cohort) measured QPS
  `62.586→106.278` (`+69.81%`),
  QPS/core `+62.72%`, and mean operation-level p95
  `1308.0→386.3 ms` (`-70.46%`).

### Evidence boundaries

- The operation-level p95 comparison has sample variability, and some hot
  saved-query and scan paths have p50 regressions. Ingest p50 is effectively
  flat (`14097→13988 ms`, `-0.77%`), while ingest p95 worsened from
  `22291.7` to `23554.3 ms` (`+5.66%`, candidate CV `8.48%`); write-tail
  improvement is `UNKNOWN`. RSS improvement is also `UNKNOWN`: the mean fell
  `9.76%`, but candidate CV was `6.56%`.
- Index health was transiently stale in some end samples, and integrity
  snapshots reported `snapshot_catalog_missing` with maintenance disabled, so
  no full integrity `PASS` is claimed. Snapshot export regressed from mean p95
  `3744.3` to `5943.0 ms` and completed count `46.3` to `26.3`. Production
  capacity and full matrix coverage remain `UNKNOWN`.

### Compatibility

- API and storage layout remain compatible with 1.2.4; existing deployment
  modes and clients remain supported, while Go and Python SDK user-agent
  versions advance to 1.2.5. The performance figures are bounded
  fixed-environment evidence, not a production SLO or capacity guarantee.

## [1.2.4] - 2026-08-31

### Improved

- Large-bucket field-index lookups use a snapshot-level ordered cache and a
  stable streaming merge; aggregate and Top-K paths no longer allocate a full
  candidate-ID list before selecting and merging results.
- OrbStack Go 1.25.14 linux/arm64 process-internal relative evidence improves
  the original benchmark median from `7.133` to `6.058 ms/op` and allocation
  from `304,849` to `35,800 B/op`. On a 50,000-entity range aggregate c64 wave,
  latency is `43.765→31.192 ms`, throughput `1,462→2,052 queries/s`, p95
  `35.25→14.79 ms`, p99 `53.89→32.18 ms`, and allocation
  `34,614,535→13,642,518 B/wave`.

### Compatibility

- API and storage layout remain compatible with 1.2.3; existing deployment
  modes and clients remain supported, while Go and Python SDK user-agent
  versions advance to 1.2.4. The performance figures are process-internal
  relative measurements, not HTTP, object-storage, or mixed read/write
  production SLOs.

## [1.2.3] - 2026-08-30

### Improved

- Commit-tail replay is concurrent and bounded while preserving version-ordered
  application. Entity-page decode releases Arrow payloads promptly, and heavy
  graph load/compact work is bounded by backpressure and timeout controls.
- Materialized range/aggregate paths copy only final results, support value
  top-K, and deduplicate multi-value index keys. Fuzzy matching avoids
  per-entity filters and string allocations.
- Fixed-environment relative evidence, not a production SLO: tail-31
  `157.146→96.849 ms`, compact `149.525→112.156 ms`, and in-use heap
  `2218.06→1247.61 MB`; native in-process c64 range QPS
  `70.97→777.09`, p95 `1028.15→49.28 ms`, and
  `49.763→0.890 MB/query`; fuzzy QPS `1251.31→2568.26`, p95
  `48.955→12.305 ms`, and `1.235 MB→35.187 KB/query`.

### Fixed

- Compact keeps a newly advanced commit tail when the head moves, avoiding a
  maintenance conflict while retaining the newer writes.

### Compatibility

- API and storage layout remain compatible with 1.2.2; deployment modes and
  existing clients remain supported, while Go and Python SDK user-agent versions
  advance to 1.2.3.
- No HTTP, stream, saved-query, freshness, or mixed service-level performance
  pass is claimed; that matrix remains `UNKNOWN`.

## [1.2.2] - 2026-08-29

### Fixed

- Query validation now rejects oversized nested filters, projections, sorts,
  aggregates, traversal patterns, and cost budgets before storage work begins;
  GraphQL selection and variable handling follow the same bounded contract.
- Streaming and materialized query paths preserve cancellation and timeout
  semantics while avoiding unnecessary graph materialization and repeated
  index/object scans.
- Server shutdown stops task admission, cancels active maintenance and index
  workers, and waits for their terminal state; synchronous CLI operations now
  wait for the task result instead of returning after queue admission.
- Index rebuild admission and definition updates roll back cleanly when a task
  cannot start, and terminal state is published only after capacity and leases
  are released.
- Restore-drill cleanup failures now fail the task, retry partial cleanup under
  the original writer fence, and never report a failed required cleanup as a
  successful drill.
- PostgreSQL coordinator rollback reports mode-restoration failures and restores
  PostgreSQL mode when marker removal fails, avoiding a hidden write outage.
- The ingest WAL reports background writer startup and final sync/close errors;
  concurrent close calls are idempotent and return the same result.

### Compatibility

- Storage layout, endpoint names, and deployment modes remain compatible with
  1.2.1. Requests above the new documented query-shape limits are rejected;
  Go and Python SDK user-agent versions advance to 1.2.2.

## [1.2.1] - 2026-08-28

### Improved

- Commit-tail compaction and graph loading reuse decoded state, load persisted
  commit segments concurrently, and preserve version-ordered application.
- Reader graph caches retain active tenant graphs independently of manifest
  polling and bound cold-load concurrency, queue wait, and background load time.
- Query validation runs before storage I/O, while `timeout_ms` now covers
  admission, index access, cold graph loading, and execution end to end.
- Materialized kind pagination follows a cached stable ID order and stops at the
  requested window; mutation batches invalidate that order once.
- Materialized queries skip redundant persistent-index catalog reads, and lazy
  index failures use a short bounded retry backoff.

### Operations

- Added `GRAPHDB_READER_CACHE_IDLE_TTL`,
  `GRAPHDB_READER_CACHE_LOAD_TIMEOUT`,
  `GRAPHDB_READER_CACHE_LOAD_MAX_CONCURRENT`, and
  `GRAPHDB_READER_CACHE_LOAD_QUEUE_TIMEOUT`.
- Added benchmarks covering materialized kind/index pagination plus match,
  neighbors, pattern, traverse, impact, and shortest-path operations.

### Compatibility

- Storage formats, query request/response contracts, and existing deployment
  modes are unchanged from 1.2.0. New reader load controls have bounded defaults.

## [1.2.0] - 2026-08-28

### Added

- Optional local durable-WAL ingest with acknowledged admission, tenant FIFO
  batching, restart recovery, status/readiness reporting, and bounded queue and
  WAL backpressure.
- Persisted retrieval snapshots and a retrieval service boundary for lexical,
  vector, and fused evidence queries.
- GraphQL evidence responses with explicit freshness and retrieval metadata.

### Improved

- Entity upserts avoid publishing graph versions for semantic no-op writes and
  reduce copy-on-write work on the mutation path.
- HTTP routes and CLI commands declare mutation semantics next to their
  handlers, keeping tenant lifecycle enforcement and local-writer fencing in
  sync with registration.
- Object-store, coordinator, cache, and tenant-store construction now lives in
  a dedicated bootstrap layer; coordinator and ingest dependencies use smaller
  capability interfaces.
- Release hygiene rejects Finder-style duplicate files and incomplete vendor
  trees before the release gate starts.

### Compatibility

- Local WAL ingest is opt-in, defaults to direct ingest, requires local
  coordination, and is unavailable in reader mode.
- Existing 1.0/1.1 core graph layout and retained technical identifiers remain
  compatible; the release does not add RDF/OWL storage, SPARQL, or inference.

## [1.1.0] - 2026-07-27

### Added

- Domain-neutral entity type aliases, entity labels, relation property schemas,
  JSONL/CSV bulk import, and bounded graph pattern queries.
- GraphQL query transport with documents, operation names, variables, aliases,
  fragments, directives, and the standard `data`/`errors` envelope.
- Optional PostgreSQL tenant-head CAS for 2–8 concurrent writers, immutable
  manifests/write contexts, idempotency ownership, task fencing, legacy
  manifest outbox, and asynchronous derived-index catch-up.
- Coordinator migration/bootstrap/status/sync/rollback commands and coordinator
  availability, head revision, conflict, mirror lag, and backlog metrics.
- Separate data/admin listeners with pprof disabled by default.
- Complete OpenAPI coverage, versioned Go/Python SDK user agents, binary build
  metadata, reproducible capacity reports, and strict release gates.

### Compatibility

- Core layout version 2 entity, relation, commit, snapshot, and manifest formats
  remain readable by GGraphDB 1.0.
- `GGraphDB` is the public product name. The `graphdb` binary, module paths,
  `GRAPHDB_*` configuration, `X-GraphDB-*` response headers, and object keys
  remain unchanged for 1.0 compatibility.
- The former `GQL` name is retired. `/v1/query/gql`, `graphdb gql`, and SDK
  `GQL` methods remain deprecated aliases for the 1.0 `FIND`/`MATCH` text DSL;
  they are not GraphQL.
- Labels are persisted in `fields.__graphdb_labels`; relation schemas are an
  optional sidecar.
- The release gate builds `release_20260722_01` and validates both 1.0
  writer/1.1 reader and 1.1 writer/1.0 reader directions.
- PostgreSQL mode permits 1.0 readers through the legacy manifest mirror but
  rejects every 1.0/local writer.

### Security

- `/debug/pprof/*` is no longer exposed on the compatibility/data listener.
- Enabling pprof requires a distinct management listener.
- Production gateway guidance defines TLS termination, authenticated tenant
  header replacement, admin RBAC, and private upstream networking.

## [1.0.0] - 2026-07-22

- Initial current-state property graph release with Parquet object storage,
  tenant manifests, single-writer coordination, reader fleets, JSON query DSL,
  `FIND`/`MATCH` text DSL, ingestion governance, indexes, maintenance, and
  operations APIs.
