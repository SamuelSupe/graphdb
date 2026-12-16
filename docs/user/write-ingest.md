# Write And Ingest

This reference retains 2.x local-disk examples and includes the **3.3.0** rules for WAL receipt recovery and writer takeover. For 3.x object storage, follow the [deployment guide](release-deployment.md) and [OpenAPI contract](../openapi.yaml).

[中文](write-ingest.zh-CN.md)

GGraphDB has three write paths:

- `POST /v1/commits`: direct atomic graph mutation.
- `POST /v1/ingest/batches`: collector-oriented batch ingestion with source,
  cursor, idempotency, partial failure, dead-letter, and collector status.
- `POST /v1/imports`: asynchronous CSV or JSONL bulk import built on ingestion
  batches, with task checkpoints and resumability.

All three require `X-Tenant-ID`. The current runtime uses `mode=all`.

Version 2.4.3 persists active management metadata before a new
tenant's first manifest, including direct commits, ingestion and `init-tenant`.
Metadata failures fail initialization and can be retried; existing disabled or
deleted tenants remain blocked. Existing heads do not incur a metadata rewrite
on each commit. Missing metadata in older standalone tenants follows the
[online recovery rules](../product-operations.zh-CN.md).

These are general graph write APIs. The request and file examples below use
CMDB-style collector data where that makes the ingestion and reconciliation
behavior concrete; other domains can omit CI types and source governance.

## Direct Commit

Request shape:

```json
{
  "expected_version": 0,
  "idempotency_key": "cmdb-sync-001",
  "mutations": {
    "upsert_entity_types": [],
    "upsert_relation_types": [],
    "upsert_entities": [],
    "upsert_edges": [],
    "delete_entities": [],
    "delete_entity_requests": [],
    "delete_edges": [],
    "delete_edge_requests": []
  }
}
```

`upsert_entity_types` and `delete_entity_types` are the domain-neutral 1.1
names. The 1.0 names `upsert_ci_types` and `delete_ci_types` remain accepted and
use the same persisted structures. Do not send both names for the same mutation.

`expected_version` is optional. When set, the commit is accepted only if the
tenant manifest is currently at that version.

`idempotency_key` is optional but recommended for upstream retry. Reusing the
same key with the same payload returns the stored result; reusing it with a
different payload returns `idempotency_conflict`.

For partitioned graphs, `422 mutation_budget_exceeded` means the commit
published no changes. Home Raft protocol 13 lets the same key and payload run
again after the graph version advances. An explicit `expected_version` must
still match.

The 32 MiB commit request limit counts the entire received body, including JSON
whitespace. Raft removes outer JSON ASCII whitespace before journal replication;
field values and JSON validation retain their existing semantics.

Example:

```sh
curl -sS -X POST "$WRITER/v1/commits" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d @examples/commit-cmdb.json
```

The optional `write_queue_timeout_ms` and `write_execution_timeout_ms` query
parameters override the corresponding server defaults for one direct commit.
Each accepts a single integer from 1 to 600,000 milliseconds. Invalid values
return HTTP 400 before the commit is applied.

## Entities

Entity fields:

- `id`: stable entity id.
- `kind`: application-defined entity kind, for example `host`, `service`, or
  `database` in the CMDB examples.
- `fields`: schemaless JSON object.
- `source`, `external_id`, `confidence`, `source_priority`: optional source metadata.
- `identity_keys`: optional identity metadata used by CI type identity rules.

Array field merge:

- Define array fields as `{"type":"array","merge_strategy":"append_unique"}`
  in the CI type to append unique incoming values by default.
- Use a field name suffix `!` to force replace for that write, for example
  `"tags!": ["blue"]`.
- `!` only changes array merge vs replace. It does not bypass source priority.

Example:

```json
{
  "id": "host:aws:i-001",
  "kind": "host",
  "labels": ["asset", "production"],
  "source": "aws",
  "external_id": "i-001",
  "confidence": 0.9,
  "fields": {
    "hostname": "app-01",
    "region": "us-east-1",
    "tags!": ["prod"]
  }
}
```

`labels` is a top-level 1.1 convenience field. GGraphDB normalizes and stores it
inside the 1.0-compatible fields map, so it can be queried with `labels
CONTAINS "production"` without changing the persisted entity layout.

## Relation Types And Edges

Relation type fields:

- `name`: relation type.
- `from_kind` / `to_kind`, or `from_kinds` / `to_kinds`.
- `directed`: whether direction is semantically meaningful.
- `cardinality`: `many_to_many`, `one_to_many`, `many_to_one`, `one_to_one`.
- `impact_direction`: used by impact queries.

Edges use `(type, from, to)` as canonical identity. Incoming `edge.id` is kept
as source alias; GGraphDB rewrites the stored edge id to a stable canonical id.

Example:

```json
{
  "id": "collector-edge-123",
  "type": "runs_on",
  "from": "service:api",
  "to": "host:aws:i-001",
  "source": "aws",
  "fields": {
    "status": "active"
  }
}
```

To move an edge endpoint, delete the old `(type, from, to)` and create a new
edge. Endpoint fields are identity, not mutable fields.

Optional relation property schemas are managed separately from relation types:

```sh
curl -sS -X PUT "$WRITER/v1/relation-schemas/cites" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d '{
    "strict": true,
    "fields": {
      "confidence": {"type": "number", "required": true},
      "source": {"type": "string", "default": "unknown"}
    }
  }'
```

The referenced relation type must already exist. Defaults and validation apply
to direct commits, ingestion batches, and file-import batches. Delete its
property schema before deleting the relation type.

## Source Policy

Source policy is tenant scoped:

```sh
curl -sS -X PUT "$WRITER/v1/source-policy" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d @examples/source-policy.json
```

Priority rules:

- If `source` exists in policy, policy priority overrides request
  `source_priority`.
- If policy exists but source is unknown, `default_priority` is used.
- If no policy exists, request `source_priority` is used.

Field priority rules:

- `field_priorities` can give selected canonical entity fields an absolute
  effective priority for a source, without changing the entity-level
  `source_priority`.
- `source + kind + field` rules override source-global field rules.
- Field priorities run after field aliases, so configure canonical field names.
- Direct commit entities without `source` do not use field priorities. Ingest
  entities inherit the batch `source` first, then field priorities are applied.

Field alias rules:

- `field_aliases` maps incoming top-level `entity.fields` names to canonical
  field names before merge, indexing, no-op detection, query, scan, and export.
- `source + kind` rules are applied before source-global fallback rules.
- Direct commit entities without `source` do not use aliases. Ingest entities
  inherit the batch `source` first, then aliases are applied.
- If canonical and alias are both present in one payload, canonical wins. A
  different alias value is returned as a suppressed conflict with
  `alias_field`.
- Multiple aliases for the same canonical field are resolved by alias field
  name sort order, so the result is deterministic.
- Aliases do not support nested paths, wildcard matching, regex, or value/type
  conversion. Query DSL and scan/export APIs always use canonical fields.

Field merge rules:

- Higher priority overwrites lower priority.
- Equal priority uses higher `confidence`.
- Equal priority and confidence keeps last-write-wins behavior.
- Lower priority writes are suppressed, not failed.

Suppressed conflicts appear in commit and ingest responses. They are not
dead-lettered.

## Deletes

Admin-force deletes:

- `delete_entities`: list of entity ids.
- `delete_edges`: list of canonical edge ids or known aliases.

Source-aware deletes:

- `delete_entity_requests`
- `delete_edge_requests`

Use source-aware edge delete for collectors:

```json
{
  "type": "runs_on",
  "from": "service:api",
  "to": "host:aws:i-001",
  "source": "aws",
  "reason": "collector no longer observes relation"
}
```

Low-priority delete requests cannot remove higher-priority edge existence; they
return suppressed conflicts.

## Ingestion Batch

Request shape:

```json
{
  "source": "aws",
  "collector_id": "collector-a",
  "batch_id": "aws-batch-001",
  "idempotency_key": "aws-batch-001",
  "cursor": "next-source-cursor",
  "expected_version": 42,
  "failure_mode": "best_effort",
  "preconditions": [
    {"resource_type": "entity", "id": "host:aws:i-001", "op": "exists"},
    {"resource_type": "entity", "id": "host:aws:i-001", "field": "state", "op": "eq", "value": "ready"}
  ],
  "items": [
    {
      "external_id": "i-001",
      "entity": {
        "id": "host:aws:i-001",
        "kind": "host",
        "fields": {"hostname": "app-01"}
      }
    }
  ]
}
```

Transactional options are evaluated against the graph snapshot used for the
mutation. `expected_version` is an optional tenant-version CAS guard;
`failure_mode` is `best_effort` by default and may be set to `atomic`; atomic
requests publish no graph version when an item is invalid, a precondition fails,
or source governance suppresses a mutation. `preconditions` accepts at most 256
entity/edge checks. Use `exists` or `not_exists` without a field, or compare a
field with `eq`, `ne`, `lt`, `lte`, `gt`, or `gte` and a JSON `value`. Set
`value_from` to `accepted_at` instead of `value` when the comparison must use the
WAL acceptance timestamp; `value` and `value_from` are mutually exclusive.

In direct mode, successful requests return `200`; ordinary item-level failures
return `207`, a stale `expected_version` returns `409`, a failed precondition
returns `412`, and atomic validation or suppression returns `422` or `409`
respectively. In WAL mode, the initial response is `202` after durable local
takeover; these statuses are reported by the terminal `result` in the status
resource (or by `Prefer: wait=committed`). The terminal result includes
`error_code` (`version_conflict`, `precondition_failed`,
`atomic_validation_failed`, or `atomic_suppressed`) when applicable.

Supported item payloads:

- `entity`
- `edge`
- `delete_entity`
- `delete_edge`
- `relation_type`
- `ci_type`
- `entity_type` (1.1 alias of `ci_type`)

Response fields:

- `applied`: items included in a commit.
- `failed`: invalid items or commit failures.
- `suppressed`: lower-priority field/delete conflicts.
- `skipped`: the batch did not create a graph-data commit.
- `skip_reason`: `logical_noop` when the resulting logical graph is unchanged,
  or `idempotent_replay` when an earlier batch result is replayed.
- `cursor`: returned collector cursor.
- `error_code`: terminal request error classification, when the request is
  rejected by version/precondition/atomic semantics.
- `failures`: item-level errors.
- `conflicts`: suppressed conflicts and failed commit reasons.

### Successful batch receipt retention

WAL writers order attempts for the same batch by acceptance time. An exact retry
of a committed batch records its acceptance time separately so delayed recovery
cannot make an earlier failure current again. These records and failure markers
are removed with the tenant. They do not extend the original receipt lifetime.
On stores without conditional deletion, a downgraded writer may still report
an earlier failure that the current writer recognizes as resolved.

Standalone writers automatically retain successful ingest receipts for 12 hours
by default. `GRAPHDB_INGEST_RECEIPT_GC_ENABLED` defaults to `true` and
`GRAPHDB_INGEST_RECEIPT_MAX_AGE` to `12h`. Tenant setting
`maintenance.ingest_receipt_max_age_seconds` inherits this policy when omitted;
a positive value overrides the window, and explicit `0` opts the tenant out.
Disabling the global switch stops automatic receipt cleanup. Background
maintenance and tenant GC must be enabled; cleanup is eventual. The window
starts at persisted `finished_at`, and replay
does not renew it. Within retention, the same batch or idempotency key still
returns the stored result or identity conflict, and status lookup is unchanged.
This policy does not remove failed or incomplete receipts. After GC physically
removes an expired receipt, status returns `404` and its old identity may be
treated as a new request. Complete upstream retries and status confirmation
within the configured window. Receipt GC keeps the batch and idempotency records
needed by pending local WAL or Raft-accepted requests until those requests finish.
Raft also rechecks pending requests before publishing a prepared GC task. During
a rolling upgrade, resume receipt GC once all replicas have upgraded and caught up.
Replaying older GC commands preserves their original behavior.
`/v1/commits` idempotency records are outside
this policy. With `GRAPHDB_INGEST_COLLECTOR_STATUS_MATERIALIZED=false`, GraphDB
keeps batch receipts for collectors without a persisted status to rebuild cursors
and cumulative counts after restart. Separate idempotency-key copies can still
expire. Collectors already using a persisted status continue updating it because
older batches may have been reclaimed. GC removes expired per-collector batch
receipts only after their persisted status covers them. See [GC](tasks-maintenance.md#gc) for configuration.

### Per-writer WAL CAS cohorts

With `GRAPHDB_COORDINATION=local`, a
flush containing at least two non-atomic mutation requests from one writer with
present, identical `expected_version` values is a CAS cohort. The writer
compares that value and every request precondition once against the common graph
snapshot at flush start. Each request keeps an independent result; changed
requests receive consecutive logical versions in that writer's WAL order, while
the changed cohort is built with one copy-on-write apply, one commit segment,
and one candidate manifest. A request-local precondition failure only fails
that request. If the shared expected version is stale, every cohort member
returns `version_conflict` (HTTP `409`) and no graph version is published.
Atomic requests, different expected-version values, and requests with
preconditions but no expected version are isolation barriers; requests before
and after a barrier can still form their own cohort or ordinary fast batch. A
batch-apply fallback reuses the already-checked cohort guards rather than
rechecking them against versions created earlier in the same flush.

### WAL acceptance and status

Version 3.3.0 persists WAL segments and checkpoints in object storage. References to local files and fsync below apply only to 2.x.

`graphdb serve` defaults to synchronous `200/207` ingestion. The standalone
Compose configuration selects `GRAPHDB_INGEST_MODE=wal` with sync durability.
For a standalone binary deployment, set `GRAPHDB_INGEST_MODE=wal` to enable
the same path. Requests are first appended to one
process-wide segmented WAL, so tenants share group fsync while the default
single graph-write worker preserves per-tenant FIFO order. One tenant flush
keeps the logical commit order of its requests, writes those commits to one
Parquet commit segment, and publishes the manifest once.

Sync durability returns `202 Accepted`, `Location`, and a status URL after the
WAL fsync. A collector can save the batch identity and `status_url`, continue
submitting batches, and check for `committed` or `failed` separately. Use the
same idempotency key when retrying an ambiguous submission. Send
`Prefer: wait=committed` when the caller needs the terminal result before
proceeding. On standalone WAL this wakes the tenant's flush through the accepted
batch, skipping the normal batching interval. Earlier batches and retry backoff
still apply. With adaptive flushing on S3, an acceptance already in progress
for the same tenant can join the group for up to 50 ms after the first batch
enters the queue, bounded by the flush interval. With no such peer the batch
is scheduled immediately. Cancellation, timeout, service failure, or forced shutdown ends
the wait without revoking durable acceptance. A service failure returns its
storage error instead of a request timeout. Keep `Location` for a status query
after recovery, or retry with the same batch identity:

```sh
curl -sS "$WRITER/v1/ingest/batches/aws/collector-a/aws-batch-001" \
  -H 'X-Tenant-ID: demo'
```

The acceptance body identifies the local instance;
the `Location` header and `status_url` carry the same local status resource:

```http
HTTP/1.1 202 Accepted
Location: /v1/ingest/batches/aws/collector-a/aws-batch-001
Content-Type: application/json

{
  "writer_id": "writer-a",
  "batch_id": "aws-batch-001",
  "state": "accepted",
  "durability": "durable",
  "accepted_at": "2026-07-30T00:00:00Z",
  "estimated_flush_at": "2026-07-30T00:00:10Z",
  "status_url": "/v1/ingest/batches/aws/collector-a/aws-batch-001"
}
```

If the writer stops abruptly after a durable `202`, a replacement with a
different instance ID may be ready while it waits for the old WAL lease to
expire and takes over the stream. During that window, `status_url` can return
a temporary `404`. Poll with backoff up to your recovery deadline. If you
resubmit, preserve the tenant, source, collector, batch ID, idempotency key
and payload. After receipt GC, a `404` can also mean that resubmission would
create a new write.

Poll until `state` is `committed` or `failed`. When `recovery_pending=true`,
the current writer is rebuilding WAL state for a known batch. The terminal
status embeds the final result.

```json
{
  "writer_id": "writer-a",
  "tenant_id": "demo",
  "source": "aws",
  "collector_id": "collector-a",
  "batch_id": "aws-batch-001",
  "state": "committed",
  "durability": "durable",
  "result": {"batch_id": "aws-batch-001", "version": 43, "applied": 1, "failed": 0}
}
```

#### Local-disk WAL configuration and recovery in 2.x

Main settings are `GRAPHDB_INGEST_WAL_DIR` (default
`${GRAPHDB_DATA_DIR}/wal/ingest`), `GRAPHDB_INGEST_WAL_DURABILITY=sync|os`,
`GRAPHDB_INGEST_WAL_BUFFER_BYTES=4MiB`,
`GRAPHDB_INGEST_WAL_FSYNC_INTERVAL=5ms`,
`GRAPHDB_INGEST_WAL_MAX_BYTES=10GiB`,
`GRAPHDB_INGEST_QUEUE_MEMORY_MAX_BYTES=256MiB`,
`GRAPHDB_INGEST_FLUSH_INTERVAL=10s`,
`GRAPHDB_INGEST_FLUSH_MAX_REQUESTS=256`,
`GRAPHDB_INGEST_FLUSH_MAX_BYTES=8MiB`,
`GRAPHDB_INGEST_FLUSH_WORKERS=1`, and
`GRAPHDB_INGEST_SHUTDOWN_TIMEOUT=30s`.

Standalone Compose passes through `GRAPHDB_INGEST_FLUSH_INTERVAL`. For a
lower-volume tenant, a shorter interval reduces the time a batch waits for a
flush. It also gives the worker less time to group batches.

Recovery finishes before HTTP starts and holds an exclusive process lock on the
WAL directory. Middle corruption fails closed; only an incomplete final record
in the last segment is truncated. A durable accepted request continues after
client disconnect. The fsynced PREPARED commit plan in the WAL prevents another
graph version when recovering a manifest published before ingest metadata was
finalized. The first flush that encounters a historical loose-commit tail folds
it into the segment; later flushes do not pay that migration cost again.

The WAL reserves space for terminal records. If an older volume has exhausted
that reserve, recovery can append one bounded terminal record per recovered
pending request and reclaim old segments. A batch reaches `failed` if its
accepted request and prepared plan together exceed what the WAL can hold even
in isolation. Temporary pressure from other pending batches remains retryable.

In ordinary Raft HA and tenant-sharded HA, a permanent purge invalidates WAL
receipts from the earlier tenant generation. A recreated tenant can reuse batch
IDs. To check for a specific acceptance, pass its original `accepted_lsn` as
the query parameter of the same name.

Raft HA on protocol 13 can set
`GRAPHDB_HA_INGEST_RECEIPT_RETENTION` on every replica. The default is `0s`.
The setting applies to newly accepted WAL batches in non-sharded HA and
tenant-sharded HA. Retention starts when a batch
becomes `committed` or `failed`. Keep the full `status_url` from acceptance.
Before reclaim, a matching managed alias returns the original acceptance and
a different payload using that alias returns 409. After reclaim, the original
URL returns 404 and the batch ID or alias can be reused. Pending batches and
earlier receipts without a deadline keep their original policy. If collector
status is derived from batch history, it reflects the retained history.
In tenant-sharded HA, keep both `accepted_epoch` and `accepted_lsn` when
present in the returned URL. A tenant move keeps the original URL and expiry time.

#### Sparse-tenant operation

Per-tenant GC and index catch-up wait for one minute of ingest idleness. When
the commit tail reaches the compaction threshold, automatic maintenance may
compact already-published data while ingest remains active; unpublished WAL
requests stay queued and retry on the new snapshot. Heavy background task
execution is single-concurrency by default.

`/v1/metrics` exposes `graphdb_ingest_wal_*`, `graphdb_ingest_queue_*`, and
`graphdb_ingest_flush_*` metrics for append/fsync activity, WAL memory and disk
usage, written/durable LSNs, pending work and oldest age, status-cache
hits/evictions, flush latency and request/commit/segment/manifest counts, and
recovery results. These metrics use only fixed status labels; tenant, source,
collector, and batch identifiers are deliberately excluded.

JSON logs include `ingest_wal_recovery`, `ingest_wal_accepted`,
`ingest_flush_started`, `ingest_flush_completed`, WAL rotate/prune/fsync
failures, and shutdown events. Tenant, batch, LSN, flush ID, latency, and error
details remain in logs. When `GRAPHDB_OTLP_ENDPOINT` is set, accept, WAL
append/group write, flush, batch apply, publish, and metadata-finalization spans
are exported over OTLP/HTTP. Asynchronous group writes and flushes use OTel
links to the originating request span. Accepted records persist that trace
context, so recovery can retain the association after a restart.

### Local WAL publication

One process owns the data directory and preserves per-tenant WAL order.
`202 Accepted` follows WAL fsync; the returned local status URL reports
publication and finalization. It may show `recovery_pending` during restart.
Temporary storage failures remain retryable; semantic and lifecycle conflicts
can finalize as failed. Preserve the data directory and instance ID, and drain
pending WAL before downgrading. See [local disk operations](../local-disk.md).

Collector batch sizing for CMDB workloads:

- Start with 200 logical CMDB groups per batch, then move toward 500 when the
  local disk and request timeout budget are stable.
- Prefer larger batches over many small concurrent batches. Every batch has
  fixed commit, manifest, idempotency, and collector metadata cost.
- When `batch_id` already identifies the collector checkpoint, reuse the same
  value as `idempotency_key`; the writer can then store one coalesced ingest
  record instead of two metadata objects.
- Keep retrying the same `batch_id` and `idempotency_key` after a `429`, with
  exponential backoff and jitter. Do not generate a new idempotency key for a
  retry of the same source page.
- Increase collector HTTP timeouts when moving from 200 to 500 groups because
  each group commonly expands to multiple entities and edges.

Collector status:

```sh
curl -sS "$WRITER/v1/ingest/collectors/aws/collector-a" \
  -H 'X-Tenant-ID: demo'
```

Dead letters:

```sh
curl -sS "$WRITER/v1/ingest/deadletters/aws" -H 'X-Tenant-ID: demo'
curl -sS -X POST "$WRITER/v1/ingest/deadletters/aws/replay?limit=10" -H 'X-Tenant-ID: demo'
```

## CSV And JSONL Import

JSONL contains one existing ingestion item per non-empty line:

```jsonl
{"external_id":"doc-1","entity":{"id":"document:1","kind":"document","labels":["article"],"fields":{"title":"Graph Storage"}}}
{"external_id":"cite-1","edge":{"type":"cites","from":"document:1","to":"document:2","fields":{"confidence":0.95}}}
```

```sh
curl -sS -X POST \
  "$WRITER/v1/imports?source=knowledge-base&collector_id=files&batch_size=500&on_error=continue" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/x-ndjson' \
  --data-binary @graph.jsonl
```

CSV requires `record_type`. Entity/node and edge/relationship rows use the
reserved columns below; any other non-empty column becomes a typed property.
`labels` accepts a JSON string array or pipe-delimited text.

```csv
record_type,id,entity_type,labels,relation_type,from,to,title,confidence
entity,document:1,document,article|published,,,,Graph Storage,
edge,,,,cites,document:1,document:2,,0.95
```

```sh
curl -sS -X POST "$WRITER/v1/imports?format=csv&on_error=abort" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: text/csv' \
  --data-binary @graph.csv
```

Supported CSV `record_type` values are `entity`/`node`, `edge`/`relationship`,
`delete_entity`/`delete_node`, `delete_edge`/`delete_relationship`,
`entity_type`, and `relation_type`. Type-definition rows carry their JSON in a
`payload` or `definition` column.

The endpoint returns `202` with a normal `bulk_import` task and a `Location`
header. Poll `/v1/tasks/{id}` for checkpoint, progress, issue samples, and the
final counts. `format` can be inferred from JSONL/CSV content type; `batch_size`
defaults to 500 and is capped at 5000; `on_error` is `abort` or `continue`.
The current upload limit is 32 MiB and only one bulk import runs per tenant.

## Content Hash / No-op Writes

Commits and ingestion apply mutations to the current graph. If the resulting
data logical content hash matches the stored current graph, GGraphDB skips writing a new commit
and returns `skipped=true`. This avoids commit tail growth for repeated
collector payloads.

## Write Backpressure

Write admission can return `429` with structured reasons:

```json
{
  "error": "write backpressure",
  "code": "write_backpressure",
  "retry_after_ms": 2000,
  "reasons": [
    {
      "code": "commit_tail_too_long",
      "current": 301,
      "threshold": 1500,
      "message": "compact required"
    }
  ]
}
```

Collectors should honor `Retry-After`, retry with the same `idempotency_key`,
and reduce concurrency if the same reason repeats.

Common reasons:

- object store latency or errors.
- manifest CAS conflicts.
- a replicated/remote index rebuild, or other blocking maintenance. Local ordered rebuilds allow ingest publication.
- commit tail too long.
- tenant entity/edge/object/byte quota exceeded.

WAL flush thresholds also bound each unprepared coalesced group. If an aggregate
PREPARED record exceeds the WAL frame/segment size, the service splits the group
before any plan is durable; prepared recovery groups retain their original
atomic publication. Commit-tail pressure still requires compaction once the
actual tail is full.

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

## 2.4.4 write protection

Before accepting an ingest batch, the new implementation validates URL path escaped byte lengths: at most 255 bytes for `source`, and 247 bytes for `collector_id`, `batch_id`, and `idempotency_key`; NUL is not allowed. Invalid requests return `400 / bad_request` without entering the WAL. Previously accepted invalid requests without a durable publication plan automatically receive a durable `failed` outcome so subsequent valid batches can proceed. Their original status URL remains queryable. New identity matching requires Raft protocol 4 after all voters have been upgraded; single-node writes enable it automatically. Historical commits retain their original replay semantics, and previously merged entities are not automatically separated.
