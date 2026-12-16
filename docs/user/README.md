# GGraphDB 3.2.1 user guide

[简体中文](README.zh-CN.md) · [OpenAPI](../openapi.yaml) · [Version compatibility](../naming-and-compatibility.md)

GGraphDB stores a tenant's property graph, commits, snapshots, indexes and
ingestion WAL on S3-compatible storage. Start with a temporary in-memory
service or a local Compose deployment to try the HTTP API.

## Choose a starting point

| Goal | Guide |
| --- | --- |
| Create a tenant, commit an edge and query its source | [Quickstart](quickstart.md) |
| Install a binary, connect to S3 or upgrade an earlier 3.x deployment | [Release deployment](release-deployment.md) |
| Size a deployment for limited S3 request rates and bandwidth | [S3 performance](s3-performance.md) |
| Inspect runtime status, graph data and tenant tasks | [Management console](../management-ui.md) |
| Use a client with batch polling and streaming | [Go and Python SDKs](sdk.md) |
| Look up operations and response fields | [OpenAPI](../openapi.yaml) |
| Try a richer dataset | [CMDB commit](../../examples/commit-cmdb.json) · [Collector batch](../../examples/ingest-cmdb.json) · [Shortest path](../../examples/query-cmdb-shortest-path.json) |

## Common HTTP conventions

### Listeners and roles

With the default [Compose configuration](../../docker-compose.yml), use the
following addresses. For one `all` process, set all three to its address.

```sh
export WRITER=http://127.0.0.1:8080
export READER=http://127.0.0.1:8082
export BASE=http://127.0.0.1:8080
```

Send mutations to an `all` or `writer` instance. A `reader` can serve queries
and rejects graph mutations. If you configure `GRAPHDB_ADMIN_ADDR`, use that
listener for management requests, including tenant creation and diagnostics.

### Tenant and request headers

Select the tenant on data requests and declare the content type for JSON bodies.

```http
X-Tenant-ID: demo
Content-Type: application/json
```

### Write and read a version

1. Put `idempotency_key` in the JSON body of `POST /v1/commits`. Keep the same
   payload and key when retrying. Record the returned `version` and `data_hash`.
2. For `POST /v1/ingest/batches`, HTTP 202 acknowledges the WAL batch. Poll
   `status_url` on the writer with the same tenant header. After `committed`,
   take `result.version` and check for item failures. An HTTP 207 response
   also requires inspecting the individual results.
3. Use the committed version as `min_version` on a subsequent read. If the
   reader cannot satisfy it, inspect `reader_not_fresh` and the retry hint.

If a writer stops after a durable 202, a replacement may return 404 for
that batch until it takes over the WAL stream. Keep the original batch ID,
payload and idempotency key. [Poll with backoff and a deadline](sdk.md#retry-guidance).
Once the receipt has expired and been removed, resubmission can create a new write.

### Read freshness

| Location | Parameters |
| --- | --- |
| Query JSON body | `min_version`, `allow_stale` |
| URL query | `?min_version=123&allow_stale=true` |
| HTTP headers | `X-GraphDB-Min-Version`, `X-GraphDB-Allow-Stale` |

`allow_stale=true` permits an older visible version while respecting a supplied
minimum. To inspect a specific retained graph after the quickstart, run these
requests against the service holding the `demo` tenant.

```sh
curl -fsS "$BASE/v1/history?limit=10" -H 'X-Tenant-ID: demo'
curl -fsS "$BASE/v1/graph/at?version=1" -H 'X-Tenant-ID: demo'
```

History lists retained metadata. Reconstruction also needs the underlying
objects. Set `maintenance.retain_history_window_seconds` in the tenant
configuration to retain a time window. A graph branch created through
`POST /v1/tenants/{tenant_id}/branch-at` has its own version sequence.
Use an unused target name. An existing tenant at version 0 already owns
its name. To resume an interrupted branch, use the same source, version,
graph contents and target.

## Check operations

Use `/v1/readiness` to check dependencies and WAL state. Management endpoints
include `/v1/ops/dr/probe` for a recovery check and `/v1/ops/cost` for object
operations, bytes, lease contention and cache counters. Check the probe's
`healthy` field even after HTTP 200. The counters describe this process
and do not apply a cloud provider's prices.

For `GET /v1/tenant-usage`, check `stale` and `checked_at` even on HTTP 200.
If the last sample contained at least 1,000 objects and has expired, the
request waits up to one minute for a refresh before returning the previous
sample with `stale` set to `true`. The first scan has no cached fallback.

## Earlier releases

The [2.8.1 user guide](https://github.com/SamuelSupe/graphdb/blob/v2.8.1/docs/user/README.md)
preserves the local-disk, replica and router workflows. Pages marked 2.x
are historical references. Use the 3.2.1 guides above for this branch.
