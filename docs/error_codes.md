# Error Code Contract

Applies to **GGraphDB 2.7.8**. See [release validation](release-checklist.md#278-qualification) and [version boundaries](naming-and-compatibility.md).

All non-2xx HTTP errors use this envelope:

```json
{"error":"message","code":"stable_code","message":"message","retryable":false}
```

`error` is kept for backward compatibility. New clients should use `code`,
`message`, `retryable`, and optional `detail`.

The following top-level `code` values are stable:

| Code | Typical status | Retryable | Meaning |
| --- | --- | --- | --- |
| `bad_request` | 400 | no | Generic malformed request or invalid parameter. |
| `invalid_tenant` | 400 | no | Tenant ID format is invalid. |
| `tenant_required` | 400 | no | `X-Tenant-ID` is missing. |
| `tenant_disabled` | 403 | no | Tenant is disabled. |
| `tenant_deleted` | 410 | no | Tenant is soft-deleted. |
| `operation_disabled` | 405 | no | Operation is disabled in the current mode. |
| `not_found` | 404 | no | Requested resource does not exist. |
| `method_not_allowed` | 405 | no | HTTP method is not supported for the route. |
| `request_too_large` | 413 | no | Request body exceeds the configured limit. |
| `too_many_requests` | 429 | yes | Generic admission/backpressure rejection. |
| `internal_error` | 500 | no | Unclassified server-side error. |
| `invalid_json` | 400 | no | Request body is not a single valid JSON document. |
| `invalid_query` | 400/422 | no | Query DSL is invalid. |
| `query_limit_exceeded` | 429 | yes | Query admission or cost limit was exceeded. |
| `mutation_budget_exceeded` | 422 | no | Partitioned mutation planning exceeded its budget. With home Raft protocol 13, a direct commit may reuse the same key and body after the graph version advances. An accepted ingest batch retains its failed result. |
| `index_stale` | 400 | no | Persisted index is missing, stale, or unavailable. |
| `reader_not_fresh` | 503 | yes | The local read view is behind the required version. |
| `quota_exceeded` | 429 | no | Tenant entity or edge quota would be exceeded. |
| `lease_held` | 409 | yes | Writer lease is held by a different process, usually an accidental duplicate or stale writer. |
| `manifest_cas_conflict` | 409 | yes | Manifest CAS publish failed; retry may succeed. |
| `object_write_conflict` | 409 | yes | Object conditional write conflict. |
| `object_store_unavailable` | 503 | yes | The file access layer is unavailable or timing out. |
| `task_conflict` | 409 | no | Task state does not allow the requested operation. |
| `repair_required` | 409 | no | Operation requires repair before it can proceed. |
| `version_conflict` | 409 | no | Expected version precondition failed. In local WAL CAS cohorts this is compared against the shared flush baseline; stale cohort members each receive this terminal result and no graph version is published. |
| `precondition_failed` | 412 | no | An ingest entity or edge precondition did not match the graph snapshot selected for mutation. |
| `atomic_validation_failed` | 422 | no | Atomic ingest contained an invalid item, so no item was published. |
| `atomic_suppressed` | 409 | no | Source governance suppressed an atomic ingest mutation, so the whole request was rejected. |
| `idempotency_conflict` | 409 | no | Idempotency key belongs to a different request. |
| `idempotency_in_progress` | 409 | yes | Another request is still processing the same idempotency key. |
| `write_conflict` | 409 | yes | A direct/preconditioned write observed a changed tenant head. Inspect the local WAL status before retrying an accepted request. |
| `coordinator_unavailable` | 503 | yes | Reserved compatibility code; external coordination is unsupported in the local-disk edition. |
| `commit_tail_too_long` | 429 | yes | Commit tail is above the write threshold. |
| `index_rebuild_running` | 429 | yes | A replicated or remote index backfill blocks admission; local ordered rebuilds allow ingest publication. |
| `maintenance_task_running` | 429 | yes | Maintenance work is blocking ordinary writes. |
| `write_admission_queue_timeout` | 429 | yes | Write admission queue timed out. |
| `write_backpressure` | 429 | yes | Generic write backpressure category. |
| `request_timeout` | 504 | yes | Request execution timed out. |
| `raft_unavailable` | 503/504 | yes | Raft leader, quorum, application, or snapshot capacity is unavailable, or Raft maintenance interrupted a read before its response began. Use the HA entry point, follow `Retry-After` when present, and retain write idempotency on retries. |
| `write_outcome_unknown` | 502/503/504 | no | A submitted or forwarded mutation may have committed but its result was not observed. Check its batch/idempotency status; repeat only the exact request with the same durable identity. |
| `tenant_generation_changed` | 409 | no | Restore or purge replaced the tenant incarnation. Obtain a new generation before using min_version or retrying fenced mutations. |
| `ingest_queue_full` | 503 | yes | Replicated accepted requests reached their byte budget. |
| `request_canceled` | 499 | no | Client or caller canceled the request. |

Write backpressure responses may include `reasons[]` with more specific reason
codes. Those reason codes are intentionally scoped to the backpressure detail
payload and do not replace the top-level contract above.

Unclassified storage failures return HTTP 500 / `internal_error` with a generic
message, without internal filesystem paths. Known validation errors remain 400;
known transient storage/dependency errors retain their 429/503/504 contracts.
Metadata failures after commit/ingest graph publication retain HTTP 500 /
`internal_error`, a generic message and `retryable:false`, even for an underlying
dependency outage: the graph may already be committed.
Unsupported mutation Content-Type returns HTTP 415 / `bad_request` before execution.
Do not blindly replay an uncertain non-idempotent mutation after a 500: check its
batch or idempotency status first. Tenant scope denial uses 403 / `operation_disabled`.

Writes to a published tenant missing management metadata, or data access to an
`initializing` tenant, return 409 / `repair_required` with `retryable:false`.
Explicitly repair missing legacy metadata after checking the intended lifecycle
state, or resume the original incomplete lifecycle operation. Ordinary retries
and `enable` do not complete a partial create, clone, restore or migration.

An accepted shard migration (`202`) may subsequently fail source or install
validation; inspect the catalog's `move.error`. Missing tenant management metadata
is a rejected migration input, not permission to initialize the destination as
active. Restore or explicitly initialize the source metadata with its intended
lifecycle state before retrying. Invalid transfer installation retains the
existing internal HTTP 409 conflict response; it does not replace target data or
incarnation controls. The offline copier returns `ErrInvalidArgument` for missing
management metadata, including when overwrite is requested. It also rejects an
`initializing` source. These errors use the existing API error codes.

The protocol-5 large-graph preview additionally returns these codes.

- `graph_busy` returns 429 and allows retries when the graph reaches its concurrency budget or installs a maintenance fence.
- `graph_layout_changed` returns a retryable 409 when a read must resolve the current partition placement.
- `graph_conflict` returns a non-retryable 409 when a graph operation conflicts with the generation or operation state.
- `partition_corrupt` returns a non-retryable 500 when a required page or directory fails validation.
