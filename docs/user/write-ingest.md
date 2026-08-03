# Write And Ingest

[中文](write-ingest.zh-CN.md)

GraphDB has three write paths:

- `POST /v1/commits`: direct atomic graph mutation.
- `POST /v1/async_commits`: low-latency in-memory buffering followed by a
  threshold-triggered merged commit.
- `POST /v1/ingest/batches`: collector-oriented batch ingestion with source,
  cursor, idempotency, partial failure, dead-letter, and collector status.

All require `X-Tenant-ID`. In reader mode they return `405`.

## Direct Commit

Request shape:

```json
{
  "expected_version": 0,
  "idempotency_key": "cmdb-sync-001",
  "mutations": {
    "upsert_ci_types": [],
    "upsert_relation_types": [],
    "upsert_entities": [],
    "conditional_entities": [],
    "upsert_edges": [],
    "delete_entities": [],
    "delete_entity_requests": [],
    "delete_edges": [],
    "delete_edge_requests": []
  }
}
```

`expected_version` is optional. When set, the commit is accepted only if the
tenant manifest is currently at that version.

`idempotency_key` is optional but recommended for upstream retry. Reusing the
same key with the same payload returns the stored result; reusing it with a
different payload returns `idempotency_conflict`.

The optional `write_queue_timeout_ms` query parameter overrides the write
admission queue timeout for this request. When omitted, GraphDB uses
`GRAPHDB_WRITE_QUEUE_TIMEOUT`. Set it to `0` to wait without an admission queue
deadline; client cancellation still stops the wait. This parameter does not
change the commit execution timeout configured by `GRAPHDB_WRITE_EXECUTION_TIMEOUT`.

The optional `write_execution_timeout_ms` query parameter overrides
`GRAPHDB_WRITE_EXECUTION_TIMEOUT` for this request. It starts after admission
and request-body decoding, and includes tenant write-lock waiting and commit
storage work. Set it to `0` to disable the internal execution deadline; client
cancellation still applies.

Example:

```sh
curl -sS -X POST "$WRITER/v1/commits?write_queue_timeout_ms=10000&write_execution_timeout_ms=120000" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d @examples/commit-cmdb.json
```

## Async Commit

`POST /v1/async_commits` accepts the same `mutations` object, copies it into an
in-process buffer for the tenant, and returns `202` without waiting for object
storage:

```sh
curl -sS -X POST "$WRITER/v1/async_commits" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d '{"mutations":{"upsert_entities":[{"id":"host:1","kind":"host"}]}}'
```

The response reports the current buffered request, mutation, and approximate
byte counts. `flush_triggered=true` means this request crossed a threshold and
started a background flush; it does not mean persistence has completed.

Set `GRAPHDB_ASYNC_COMMIT_NOOP=true` only when requests should be deliberately
discarded. In this mode the endpoint skips mode and tenant checks, body decoding,
validation, metrics admission, and buffering, then returns `202` with
`accepted=true` and `noop=true`. The request data is not persisted.

Tenant lifecycle admission is controlled by
`GRAPHDB_ASYNC_COMMIT_LIFECYCLE_CHECK=cached`:

- `cached` is the default. It immediately rejects a disabled or deleted status
  held in an unexpired memory cache. A miss or expired entry is accepted without
  object-store I/O; the authoritative flush commit checks the current status
  before writing.
- `intake` performs the authoritative lifecycle check before accepting every
  request. It preserves immediate `403` and `410` responses but can add
  object-store and cache-lock latency.
- `flush` skips lifecycle checking during intake. Disabled or deleted tenants
  can receive `202`; the flush rejects and eventually drops those batches.

All modes retain the authoritative checks inside the storage commit path.

Buffers are isolated by tenant. GraphDB merges the mutation arrays from the
buffered requests and persists them as one atomic commit with one version when
the first threshold is reached:

- `GRAPHDB_ASYNC_COMMIT_MAX_DELAY=5s`
- `GRAPHDB_ASYNC_COMMIT_MAX_REQUESTS=100`
- `GRAPHDB_ASYNC_COMMIT_MAX_MUTATIONS=1000`
- `GRAPHDB_ASYNC_COMMIT_MAX_BYTES=64MiB`

GraphDB normally validates relation-type references before accepting an async
request. Entity-only requests skip this check, while relation-aware requests
load only the relation schema and reuse a bounded in-memory catalog. Set
`GRAPHDB_ASYNC_COMMIT_VALIDATE_RELATION_REFERENCES=false` to disable this admission
check. The authoritative flush still validates the complete commit, so an
invalid relation can then receive `202` and fail later during background
flush; monitor `async_commit_flush_dropped` when using this setting.

All tenants share a hard approximate buffer limit configured by
`GRAPHDB_ASYNC_COMMIT_TOTAL_MAX_BYTES=2GiB`; `0` disables this global limit.
The total includes pending batches, in-flight flushes, and batches temporarily
detached for synchronous commit merging. Before accepting a request that would
cross the limit, GraphDB evicts the oldest whole tenant pending batch and emits
an `async_commit_buffer_evicted` audit event. In-flight and synchronously
detached batches cannot be evicted. If evicting all pending batches still
cannot make room, the new request is rejected with `503` and is not reported
as accepted.

Failed background flushes keep the batch in memory and retry after
`GRAPHDB_ASYNC_COMMIT_RETRY_DELAY=1s`, up to
`GRAPHDB_ASYNC_COMMIT_MAX_RETRIES=1` retry after the initial attempt. Set the
retry limit to `0` to discard the batch immediately after its first failed
flush. Each attempt is bounded by `GRAPHDB_ASYNC_COMMIT_FLUSH_TIMEOUT=2m`.
Discarded batches produce an `async_commit_flush_dropped` audit event and a
flush span whose result is `dropped`. Graceful shutdown attempts to flush
pending batches and reports an error if it has to discard one.

By default, a synchronous `/v1/commits` request is persisted independently
while an older async batch remains buffered. Set
`GRAPHDB_ASYNC_COMMIT_MERGE_ON_COMMIT=true` to change this behavior. When
enabled, `/v1/commits` takes that tenant's still-pending async mutations,
places them before the synchronous mutations, and persists the combined data
as one commit and one version. The returned version therefore covers both
sets of mutations.

This switch only absorbs mutations that are still pending. A batch whose
background flush has already started remains a separate commit. If the
combined synchronous commit fails, the pending async batch is restored to the
tenant buffer. An idempotent replay also restores any newly pending async
batch instead of consuming it. `expected_version`, when supplied, applies to
the combined commit.

This path intentionally has no per-request version, expected-version check, or
idempotency record. A `202` response only confirms in-memory acceptance:
unflushed writes can be lost on a crash or forced termination, and a mutation
that fails validation can keep its merged batch pending. The merged data uses
the normal single-commit mutation-category order; callers must not rely on
delete/upsert ordering across separate async requests. Use `/v1/commits` when
the caller needs a durable acknowledgement, exact version, strict request
ordering or boundaries, optimistic concurrency, or idempotent retries.

## Entities

Entity fields:

- `id`: stable entity id.
- `kind`: CI kind, for example `host`, `service`, `database`.
- `fields`: schemaless JSON object.
- `source`, `external_id`, `confidence`, `source_priority`: source metadata.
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
  "source": "aws",
  "external_id": "i-001",
  "confidence": 0.9,
  "fields": {
    "hostname": "app-01",
    "region": "us-east-1",
    "tags": ["prod"],
    "labels!": ["owned"]
  }
}
```

## Relation Types And Edges

Relation type fields:

- `name`: relation type.
- `from_kind` / `to_kind`, or `from_kinds` / `to_kinds`.
- `directed`: whether direction is semantically meaningful.
- `cardinality`: `many_to_many`, `one_to_many`, `many_to_one`, `one_to_one`.
- `impact_direction`: used by impact queries.

Edges use `(type, from, to)` as canonical identity. Incoming `edge.id` is kept
as source alias; GraphDB rewrites the stored edge id to a stable canonical id.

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
  field names before merge, indexing, MD5 skip, query, scan, and export.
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

## Conditional Entity Mutations

`conditional_entities` reads the current entity, evaluates a condition, and
atomically applies either an exact field patch or a force delete while holding
the tenant write lock. A missing entity, a mismatched `kind`, or a false
condition is a successful no-op. If the commit makes no other change, the
response has `skipped=true` and the version does not advance.

Conditions support `and/or/not/eq/neq/in/gt/gte/lt/lte/exists`. A field can be
written as `last_report_at` or `fields.last_report_at`. `set_fields` performs
exact assignment and does not suppress empty values like a normal upsert;
`unset_fields` removes fields. Exactly one action is required: a field patch,
or `delete=true`. Deleting an entity also deletes all incident edges.

Lifecycle touch example:

```json
{
  "mutations": {
    "conditional_entities": [{
      "id": "urn:service:default:api",
      "kind": "service",
      "condition": {
        "op": "or",
        "children": [
          {"field": "last_report_at", "op": "exists", "value": false},
          {"field": "last_report_at", "op": "lt", "value": 1785146400}
        ]
      },
      "set_fields": {
        "last_report_at": 1785146400,
        "entity_status": "online"
      },
      "unset_fields": ["offline_at", "delete_at"],
      "source": "kodo",
      "source_priority": 100,
      "confidence": 1
    }]
  }
}
```

An offline transition can combine `entity_status=online`,
`lifecycle_managed=true`, and `last_report_at<=cutoff`. Expiry deletion can set
`delete=true` and combine `entity_status=offline`,
`lifecycle_protected=false`, and `delete_at<=now`. The mutation works with both
`/v1/commits` and `/v1/async_commits`. Within an async merged commit, regular
entity upserts run first, conditional field patches run in array order, and
conditional deletes run last in array order. A newer report touch can therefore
recover an entity and invalidate an earlier expiry delete in the same batch.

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

Supported item payloads:

- `entity`
- `edge`
- `delete_entity`
- `delete_edge`
- `relation_type`
- `ci_type`

Response fields:

- `applied`: items included in a commit.
- `failed`: invalid items or commit failures.
- `suppressed`: lower-priority field/delete conflicts.
- `skipped`: idempotent replay or MD5-identical graph write.
- `cursor`: returned collector cursor.
- `failures`: item-level errors.
- `conflicts`: suppressed conflicts and failed commit reasons.

Collector batch sizing:

- Start with 200 logical CMDB groups per batch, then move toward 500 when the
  object store and writer timeout budget are stable.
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

## MD5 Skip

Commits and ingestion apply mutations to the current graph. If the resulting
data MD5 matches the stored current graph, GraphDB skips writing a new commit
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
      "threshold": 300,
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
- index rebuild or maintenance task running.
- commit tail too long.
- tenant entity/edge/object/byte quota exceeded.
