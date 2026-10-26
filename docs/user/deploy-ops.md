# Deployment And Operations

[中文](deploy-ops.zh-CN.md)

## Runtime Modes

```sh
GRAPHDB_MODE=all|writer|reader
```

- `all`: single local process for development or small deployments.
- `writer`: production write/control process.
- `reader`: read/query process.

`GRAPHDB_COORDINATION=local` is the default and keeps one active writer process
per tenant. Writer lease and manifest CAS protect against accidental duplicate
or stale writer processes. `GRAPHDB_COORDINATION=postgres` coordinates the
tenant head with PostgreSQL CAS and supports 2–8 optimistic writers per tenant.
PostgreSQL stores coordination metadata only; immutable graph objects and the
published manifest in object storage remain the graph-data authority.

Readers are independent and load immutable graph objects from object storage.
The PostgreSQL head is the coordination CAS record used by writers; it does not
contain graph data or WAL payloads. The object-store manifest remains the
reader-visible graph boundary, with the legacy mirror updated as required.

## Object Storage

Local file storage:

```sh
GRAPHDB_STORAGE=local
GRAPHDB_DATA_DIR=.graphdb
```

S3-compatible storage:

```sh
GRAPHDB_STORAGE=s3
S3_ENDPOINT=http://127.0.0.1:39000
S3_BUCKET=graphdb
S3_PATH_STYLE=true
S3_REGION=us-east-1
S3_ACCESS_KEY_ID=graphdbadmin
S3_SECRET_ACCESS_KEY=graphdbsecret
GRAPHDB_PREFIX=graphdb
```

Each tenant is stored under:

```text
<GRAPHDB_PREFIX>/tenants/<tenant-id>/
```

## Important Environment Variables

Server:

- `GRAPHDB_ADDR=:8080`
- `GRAPHDB_ADMIN_ADDR=` (empty keeps the 1.0-compatible combined listener)
- `GRAPHDB_PPROF_ENABLED=false` (when enabled, uses the admin listener if configured, otherwise the combined listener; restrict profiling access)
- `GRAPHDB_PREFIX=graphdb`
- `GRAPHDB_POLL_INTERVAL=15s`
- `GRAPHDB_READER_CACHE_IDLE_TTL=5m` (independent of polling; `0` disables idle graph-cache eviction)
- `GRAPHDB_INSTANCE_ID=<stable-instance-name>`

Query admission:

- `GRAPHDB_QUERY_MAX_CONCURRENT=64`
- `GRAPHDB_QUERY_MAX_PER_TENANT=32`
- `GRAPHDB_QUERY_QUEUE_TIMEOUT=5s`

Read path:

- `GRAPHDB_READ_MAX_CONCURRENT=128`
- `GRAPHDB_READ_MAX_PER_TENANT=64`
- `GRAPHDB_READ_QUEUE_TIMEOUT=500ms`
- `GRAPHDB_READ_OBJECT_MAX_CONCURRENT=128`
- `GRAPHDB_READ_OBJECT_SINGLEFLIGHT=true`
- `GRAPHDB_PARQUET_DECODE_MAX_CONCURRENT=2`
- `GRAPHDB_READER_INDEX_CACHE_MAX_BYTES=256MiB`
- `GRAPHDB_READER_ENTITY_PAGE_CACHE_ENTRIES=0` (inherit `GRAPHDB_READER_INDEX_CACHE_ENTRIES`; positive values independently limit decoded entries)
- `GRAPHDB_READER_ENTITY_PAGE_CACHE_MAX_BYTES=0` (legacy automatic budget: 1MiB per decoded entry, capped at 512MiB; a positive value overrides the cap)
- `GRAPHDB_READER_CACHE_IDLE_TTL=15m`
- `GRAPHDB_READER_CACHE_LOAD_TIMEOUT=1m`
- `GRAPHDB_READER_CACHE_LOAD_MAX_CONCURRENT=4`
- `GRAPHDB_READER_CACHE_LOAD_QUEUE_TIMEOUT=2s`
- `GRAPHDB_READER_CATCHUP_TIMEOUT=20s`
- `GRAPHDB_COMMIT_SEGMENT_LOAD_CONCURRENCY=8`

Decoded entity pages and snapshot edge shards share the decoded-entry budget, separate from raw index bytes and the full-graph cache. For example, `GRAPHDB_READER_ENTITY_PAGE_CACHE_ENTRIES=8192` and `GRAPHDB_READER_ENTITY_PAGE_CACHE_MAX_BYTES=2GiB` raise this budget without increasing query/decode concurrency. These are estimated memory limits, not reserved memory or a process RSS limit; leave room for graph/raw caches, in-flight decodes and GC. Zero overrides preserve existing behavior, including a disabled cache when inherited entries are zero.

Concurrent point lookups and query entity scans share in-flight full-page decodes for the same tenant, requested version, object, shard, content/schema hashes and ETag. Waiting callers can cancel independently. Missing ETags disable in-flight sharing; validation and immutable cross-version cache reuse remain unchanged. Oversized pages bypass retention without evicting unrelated hot entries. Point lookups borrow immutable decoded pages and copy only returned entities.

On `graphdb.storage.index_lookup.visit_entities`, inspect `graphdb.index_lookup.decode_reuses`, `decode_shared_wait_ms`, `decoded_cache_entries`, `decoded_cache_max_entries`, `decoded_cache_bytes`, `decoded_cache_max_bytes`, `decoded_cache_evictions_total` and `decoded_cache_oversized_total` (all with the same `graphdb.index_lookup.` prefix). The last two counters are process-cache totals since configuration, not per-request counts. `parquet_decodes` counts actual decodes, not followers sharing a result.

Full-graph reader-cache sizing runs outside the global cache lock and remains inside load admission for cold loads and refreshes. Completed loads deliver their immutable result directly to existing waiters, even if the resident entry has been evicted or its TTL has elapsed. Future requests still revalidate expired entries; generation changes, a higher required version, and known newer coordinator revisions are not bypassed. Public loads still return isolated graph copies. This optimization requires no new settings or SDK changes.

Inspect `graphdb.storage.reader_cache.prepare_entry` for `graphdb.reader_cache.prepare_ms` and `entry_bytes`, and `graphdb.storage.reader_cache.load_result` for `result_reused`, `result_reason`, `required_version`, `loaded_version` and `returned_version` (same attribute prefix). Successful result reasons include `resident`, `evicted`, `expired`, `uncached` and `newer_entry`. Retry reasons include `generation_changed`, `version_behind`, `no_result` and `newer_entry_expired`; corresponding cache events use `load_retry_<reason>`. The preparation span measures sizing, not cache-lock waiting.

Write path:

- `GRAPHDB_WRITE_MAX_CONCURRENT=32`
- `GRAPHDB_WRITE_MAX_PER_TENANT=1`
- `GRAPHDB_WRITE_QUEUE_TIMEOUT=2s`
- `GRAPHDB_WRITE_EXECUTION_TIMEOUT=5s`
- `GRAPHDB_WRITE_MAX_COMMIT_TAIL=1500`
- `GRAPHDB_WRITE_CACHE_MAX_TENANTS=128`
- `GRAPHDB_WRITE_CACHE_MAX_BYTES=512MiB`
- `GRAPHDB_COMMIT_NOOP=false` (controls `/v1/commits`, `/v1/async_commits`, and `/v1/ingest/batches` in direct and WAL modes)
- `GRAPHDB_ASYNC_COMMIT_NOOP` is a deprecated alias, used only when `GRAPHDB_COMMIT_NOOP` is unset
- `GRAPHDB_ASYNC_COMMIT_LIFECYCLE_CHECK=cached`
- `GRAPHDB_ASYNC_COMMIT_MAX_DELAY=5s`
- `GRAPHDB_ASYNC_COMMIT_MAX_REQUESTS=100`
- `GRAPHDB_ASYNC_COMMIT_MAX_MUTATIONS=1000`
- `GRAPHDB_ASYNC_COMMIT_MAX_BYTES=64MiB`
- `GRAPHDB_ASYNC_COMMIT_TOTAL_MAX_BYTES=2GiB`
- `GRAPHDB_ASYNC_COMMIT_MAX_RETRIES=1`
- `GRAPHDB_ASYNC_COMMIT_RETRY_DELAY=1s`
- `GRAPHDB_ASYNC_COMMIT_FLUSH_TIMEOUT=2m`
- `GRAPHDB_ASYNC_COMMIT_MERGE_ON_COMMIT=false`
- `GRAPHDB_ASYNC_COMMIT_VALIDATE_RELATION_REFERENCES=true`
- `GRAPHDB_ENTITY_PAGE_PACK_MAX_BYTES=32MiB`
- `GRAPHDB_INDEX_ENTITY_RECORDS=false`
- `GRAPHDB_INGEST_COLLECTOR_STATUS_MATERIALIZED=true`
- `GRAPHDB_COORDINATION=local|postgres`
- `GRAPHDB_INGEST_MODE=direct|wal`
- `GRAPHDB_INGEST_WAL_DIR=${GRAPHDB_DATA_DIR}/wal/ingest`
- `GRAPHDB_INGEST_WAL_DURABILITY=sync|os` (use `sync` for durable acceptance)
- `GRAPHDB_INGEST_WAL_BUFFER_BYTES=4MiB`
- `GRAPHDB_INGEST_WAL_FSYNC_INTERVAL=5ms`
- `GRAPHDB_INGEST_WAL_MAX_BYTES=10GiB`
- `GRAPHDB_INGEST_QUEUE_MEMORY_MAX_BYTES=256MiB`
- `GRAPHDB_INGEST_FLUSH_INTERVAL=10s`
- `GRAPHDB_INGEST_FLUSH_MAX_REQUESTS=256`
- `GRAPHDB_INGEST_FLUSH_MAX_BYTES=8MiB`
- `GRAPHDB_INGEST_FLUSH_WORKERS=1`
- `GRAPHDB_INGEST_SHUTDOWN_TIMEOUT=30s`
- `GRAPHDB_POSTGRES_DSN=<dsn>`
- `GRAPHDB_POSTGRES_SCHEMA=graphdb_coordination`
- `GRAPHDB_COORDINATOR_NAMESPACE=<stable-cluster-id>`
- `GRAPHDB_WRITE_CAS_MAX_RETRIES=8`
- `GRAPHDB_COORDINATOR_IDEMPOTENCY_RETENTION=24h`
- `GRAPHDB_COORDINATOR_PENDING_RESERVATION_TTL=3m` (must be greater than `GRAPHDB_WRITE_EXECUTION_TIMEOUT`)
- `GRAPHDB_COORDINATOR_OUTBOX_RETENTION=1h`
- `GRAPHDB_COORDINATOR_CLEANUP_INTERVAL=1m`
- `GRAPHDB_COORDINATOR_CLEANUP_BATCH_SIZE=5000`
- `GRAPHDB_READINESS_TIMEOUT=2s`

Keep `GRAPHDB_WRITE_MAX_PER_TENANT=1` for strict request serialization. Values
such as `2`-`4` allow bounded pipelining of backpressure checks and post-commit
metadata finalization; manifest publication remains protected by the per-tenant
single-writer lock in local mode or PG head CAS in PostgreSQL mode. `0` disables
that admission dimension and should only be used for controlled testing.

GC and index catch-up wait until a tenant has been ingest idle for one minute.
When the commit tail reaches the tenant compaction threshold, already-published
data is compacted even while ingest remains active; unpublished WAL requests
stay pending and retry on the new snapshot. Heavy background task execution is
single-concurrency by default; increase concurrency only with an explicit
workload-specific review.

PostgreSQL coordination additionally requires `GRAPHDB_STORAGE=s3`,
`S3_PROVIDER=generic-s3`, and `GRAPHDB_WRITER_TOPOLOGY=cas`. Run
`graphdb coordinator migrate` and `graphdb coordinator bootstrap --apply`
before starting writers. See the release deployment guide for rollout and
rollback sequencing.

### 1.3 PostgreSQL-CAS WAL profile

The 1.3 WAL profile is enabled only for the coordinated generic-S3 writer
topology. Every writer must have a unique, stable `GRAPHDB_INSTANCE_ID` and
its own persistent read-write WAL volume:

```sh
GRAPHDB_MODE=writer
GRAPHDB_STORAGE=s3
S3_PROVIDER=generic-s3
GRAPHDB_COORDINATION=postgres
GRAPHDB_WRITER_TOPOLOGY=cas
GRAPHDB_COORDINATOR_NAMESPACE=production-a
GRAPHDB_INSTANCE_ID=writer-a
GRAPHDB_INGEST_MODE=wal
GRAPHDB_INGEST_WAL_DIR=/var/lib/graphdb/wal/ingest
GRAPHDB_INGEST_WAL_DURABILITY=sync
```

Do not share a WAL directory or volume between writers. A durable `202`
response means that this writer has taken responsibility after local WAL
`fsync`; it does not wait for PostgreSQL and does not mean that a graph version
is already committed. The writer returns an owner-routed `status_url` and
`writer_id`. Route status requests back to that instance, including while it
reports `recovery_pending` during WAL recovery.

At startup, a WAL writer may enter degraded mode when PostgreSQL or the
object-store coordination-marker probe fails with a transient unavailable or
timeout error. After restoring its local owner identity and WAL, it may serve
owner status and accept durable `202` responses while those dependencies are
temporarily unreachable. A missing or mismatched required schema or
coordination marker is not transient: startup must fail closed rather than
accepting writes against an unverified coordination plane.

WAL flushes form bounded same-tenant batches. A writer preserves its own WAL
FIFO, while successful PostgreSQL head CAS determines order across writers.
CAS, temporary PostgreSQL, and temporary object-store failures are retried by
reloading the newest head, rebasing, and shrinking the batch after repeated
conflicts; an accepted request is not terminally failed because a retry budget
was reached. Deterministic semantic errors and lifecycle fencing may finalize
as `failed`. Freeze/delete/restore fencing wins over unpublished WAL, but never
rolls back a version already published by CAS.

During a PostgreSQL outage, local durable admission may continue until the WAL
high-water policy is reached. At that point new ingest is rejected before a
new payload is written, while owner status and recovery remain available.
This profile protects against process failure with the original WAL volume; it
does not protect against permanent loss of that volume. The full contract is
in [PostgreSQL-CAS Multi-Writer Ingest WAL](../ingest-wal-multiwriter-design.md).

Committed idempotency rows and abandoned pending reservations are retained for
the configured idempotency window; replay protection is guaranteed only inside
that window. `GRAPHDB_COORDINATOR_PENDING_RESERVATION_TTL` must be greater than
`GRAPHDB_WRITE_EXECUTION_TIMEOUT`, and pending rows are never removed before
that ownership TTL. Completed legacy manifest jobs are deleted only after their
retention window and only when the tenant mirror watermark has reached the job
revision. A retention value of `0` disables that cleanup and should only be used
with an external archival and pruning procedure.

`/v1/readiness` performs a bounded bucket list (`max-keys=1`) and therefore the
runtime object-store identity must have bucket-list permission in reader and
writer modes. `/v1/health` and `/v1/metrics` use the background-sampled coordinator
status instead of querying PostgreSQL on the request path; readiness remains the
active dependency probe.

Observability:

- `GRAPHDB_SLOW_QUERY_THRESHOLD=500ms`
- `GRAPHDB_OTLP_ENDPOINT=http://otel-collector:4318/v1/traces`
- `GRAPHDB_OTLP_INSECURE=true`
- `GRAPHDB_SERVICE_NAME=graphdb`

## MinIO Local Stack

```sh
docker compose up --build
```

This starts MinIO, creates bucket `graphdb`, and starts GGraphDB in `all` mode.

## RustFS Writer And Reader Stack

```sh
docker compose -f docker-compose.rustfs.yml up --build
```

Default services:

- `graphdb`: writer on `:38080`
- `graphdb-reader`: reader on `:38081`
- `rustfs`: object storage on `:39000`

Optional reader scale profile:

```sh
docker compose -f docker-compose.rustfs.yml --profile scale-readers up --build
```

## Reader Freshness

Single reader:

```sh
curl -sS "$READER/v1/control/reader-freshness" -H 'X-Tenant-ID: demo'
```

Fleet readiness:

```sh
curl -sS "$READER/v1/control/reader-fleet-readiness?min_ready=1" \
  -H 'X-Tenant-ID: demo'
```

Traffic gate:

```sh
curl -sS "$READER/v1/control/reader-traffic-gate?min_ready=1" \
  -H 'X-Tenant-ID: demo'
```

A reader should be considered ready for traffic only when it can report the
required version or the fleet gate returns ready. Without an external router,
each reader can expose this endpoint to the deployment or load-balancer health
check.

## Metrics, Logs, Traces

Metrics:

```sh
curl -sS "$ADMIN/v1/metrics"
```

The metrics path is `/v1/metrics`; the legacy `/metrics` path is no longer served.
Update Prometheus `metrics_path` or the Datakit scrape URL when upgrading.
The listener port is unchanged: use the admin port with separate listeners or
the shared port with a combined listener.

Important metric families include HTTP latency, query latency, write
backpressure, object store latency, CAS conflicts, commit tail length, reader
visible version, coordinator availability/head revision/mirror lag, and index
health.

Logs are JSON lines on stdout for HTTP access, write/control audit, ingestion,
index rebuild, slow query, and backpressure events.

Traces are exported over OTLP/HTTP when `GRAPHDB_OTLP_ENDPOINT` is set.
Expected object-store misses during existence/idempotency probes, optional
configuration reads, and cleanup do not mark spans as errors or record exception
events. These spans remain visible with `graphdb.object.status=not_found` and
`graphdb.object.not_found_expected=true`. Required reads (including query index
objects) and other failures still report errors. This classification does not
change API results, object-store metrics, or retry behavior, and needs no extra
configuration.

See [Production Security Boundary](../security-deployment.md) for listener
separation, gateway tenant binding, RBAC, and TLS.

## Production Operating Rules

- Keep exactly one active writer per tenant in local coordination. In the 1.3
  PostgreSQL-CAS profile, 2–8 writers may receive the same tenant; scale is
  intended across tenants and is not a single-tenant linear-throughput claim.
  Do not mix an uncoordinated 1.0 writer into the shared prefix.
- Run multiple readers independently from the same object storage prefix.
- Use `min_version` for read-after-write flows that need freshness.
- Watch commit tail and keep auto compact enabled.
- Run index health checks routinely; use `?deep=true` only for explicit deep
  validation.
- Run restore drills, integrity audit, and GC on a schedule.
- Treat object store latency and 429 backpressure as collector slow-down
  signals, not data loss.
- For CMDB collector workloads, size batches at 200-500 logical groups before
  increasing per-tenant writer concurrency. Small batches multiply commit,
  manifest, idempotency, and collector metadata object writes.
- Retry `429` with the same `batch_id` and `idempotency_key`, plus exponential
  backoff and jitter. A retry of the same source page must not create a new
  idempotency key.
- Keep `GRAPHDB_INSTANCE_ID` stable across a process restart and remount the
  original WAL volume. Before downgrading a WAL writer to direct mode, stop new
  WAL admission and wait for its pending WAL to finalize; pending WAL blocks
  downgrade.
