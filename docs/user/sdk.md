# Go And Python SDK

[中文](sdk.zh-CN.md)

GGraphDB provides lightweight Go and Python SDKs over the HTTP API. They do not
import service `internal` packages and are safe to vendor into collectors,
internal services, and operations tools.

The Go and Python SDKs are version `3.2.1` and use the HTTP `/v1` API.
Both support direct results (`200` or `207`), asynchronous WAL acceptance
(`202`), status polling, version checks, preconditions and atomic batches.

In the Go SDK, `Stream.Close()` releases the response immediately. To consume
the full NDJSON response, iterate until `Next` returns false and check `Err()`
before closing the stream.

SDK scope:

- tenant lifecycle, S3 snapshot backup/restore, and backup automation status/reset.
- direct commits, ingestion batches, and CSV/JSONL imports.
- entity-type aliases and relation property schemas.
- source policy and tenant config.
- entity lookup, list entities/edges, export streams.
- GraphQL and JSON Query DSL.
- saved query and running query control.
- task, index health/rebuild, reader freshness, writer lease, audit/repair.
- structured API errors with code and retry hints.

Send mutations to an `all` or `writer` instance. For read-after-write access
through a separate `reader`, pass the committed `version` as `min_version`
on the same tenant. A WAL acceptance has no committed version yet. Wait for
the batch result first. The SDKs do not automatically retry mutations with
uncertain outcomes.

Restores default to same-tenant backups. Private platform migrations
must explicitly declare the source using Python
`restore_tenant("target", backup_key, source_tenant_id="source")` or Go
`RestoreTenantFromSource(ctx, "target", "source", backupKey, false, false)`.
These platform calls omit the tenant header; a tenant-scoped caller cannot
override its source. See [object backups](../object-backup.md).

## Tenant pages

Go uses `ListTenantPage(ctx, TenantListOptions{Limit: 25, Query: "team"})`. Python
uses `list_tenants(limit=25, q="team")`. Both return matching `total` and optional
`next_cursor`; keep the query and pass that last tenant ID for the next live page.
Go's zero limit defaults to 50; the server accepts 1–200. The original Go
`ListTenants` and Python call without paging parameters retain full-list behavior.
Search matches IDs, not names; legacy discovery is opt-in and scans objects.

## Go SDK

Package:

```go
import graphdb "github.com/SamuelSupe/graphdb/v3/sdk/go/graphdb"
```

Create a client:

```go
client, err := graphdb.NewClient(
    "https://graphdb.example.com",
    graphdb.WithTenant("demo"),
    graphdb.WithBearerToken(token),
)
if err != nil {
    return err
}
```

The [Compose setup](../../README.md#start) exposes the writer on port 8080
and the reader on 8082. With a single `all` instance, use its URL for both.

```go
writer, _ := graphdb.NewClient("http://127.0.0.1:8080", graphdb.WithTenant("demo"))
reader, _ := graphdb.NewClient("http://127.0.0.1:8082", graphdb.WithTenant("demo"))
defer writer.Close()
defer reader.Close()
```

### Go: Direct Commit

```go
result, err := writer.Commit(ctx, graphdb.Mutations{
    UpsertEntityTypes: []graphdb.EntityType{{
        Name: "host",
        Fields: map[string]graphdb.FieldSpec{
            "tags": {Type: "array", MergeStrategy: "append_unique"},
        },
    }},
    UpsertRelationTypes: []graphdb.RelationType{{
        Name: "runs_on", FromKind: "service", ToKind: "host", Directed: true,
    }},
    UpsertEntities: []graphdb.Entity{
        {ID: "host:1", Kind: "host", Labels: []string{"asset"}, Source: "agent", Fields: graphdb.Fields{"hostname": "app-01", "tags": []any{"agent"}}},
        {ID: "service:api", Kind: "service", Source: "manual", Fields: graphdb.Fields{"name": "api"}},
    },
    UpsertEdges: []graphdb.Edge{{
        ID: "collector-edge-1", Type: "runs_on", From: "service:api", To: "host:1",
    }},
}, &graphdb.CommitOptions{IdempotencyKey: "batch-001"})
if err != nil {
    return err
}
fmt.Println(result.Version, result.Skipped, result.Suppressed)
```

For array fields declared with `MergeStrategy: "append_unique"`, repeated
writes append unique elements. Use a `!` suffix to force replace in one write:

```go
_, err = writer.Commit(ctx, graphdb.Mutations{
    UpsertEntities: []graphdb.Entity{{
        ID: "host:1", Kind: "host",
        Fields: graphdb.Fields{"tags!": []any{"manual"}},
    }},
}, nil)
```

### Go: Ingestion

`Ingest` is the compatibility convenience call: it sends `Prefer:
wait=committed` and returns the terminal `IngestResult`, whether the server
completed the request directly or first returned a WAL `202`. Include the
transactional options in the request when a collector needs a version guard,
conditional mutation, or all-or-nothing behavior:

```go
expectedVersion := int64(42)
request := graphdb.IngestRequest{
    Source: "aws", CollectorID: "collector-a",
    BatchID: "aws-001", IdempotencyKey: "aws-001", Cursor: "cursor-002",
    ExpectedVersion: &expectedVersion,
    FailureMode: "best_effort",
    Preconditions: []graphdb.IngestPrecondition{
        {ResourceType: "entity", ID: "host:aws:i-001", Op: "exists"},
        {ResourceType: "entity", ID: "host:aws:i-001", Field: "state", Op: "eq", Value: "ready"},
    },
    Items: []graphdb.IngestItem{{
        ExternalID: "i-001",
        Entity: &graphdb.Entity{
            ID: "host:aws:i-001", Kind: "host",
            Fields: graphdb.Fields{"hostname": "app-01"},
        },
    }},
}
result, err := writer.Ingest(ctx, request)
if err != nil {
    return err
}
fmt.Println(result.Version, result.ErrorCode, result.Applied, result.Failed)
```

For non-blocking WAL admission, use `SubmitIngest` and retain the returned
status URL. Direct mode places the terminal result in `Result` with status
`200` or `207`; WAL mode places the durable acceptance in `Accepted` with
status `202`. `SubmitIngest` reads `status_url` and falls back to the HTTP
`Location` header. Poll that relative URL with the same writer client.

```go
submission, err := writer.SubmitIngest(ctx, request)
if err != nil {
    return err
}
if submission.StatusCode == 202 {
    accepted := submission.Accepted
    status, err := writer.WaitIngest(ctx, accepted.StatusURL, &graphdb.IngestWaitOptions{
        PollInterval: 250 * time.Millisecond,
    })
    if err != nil {
        return err
    }
    if status.State != "committed" || status.Result == nil {
        return fmt.Errorf("ingest %s: %s", status.State, status.LastError)
    }
    fmt.Println(status.Result.Version)
} else {
    fmt.Println(submission.StatusCode, submission.Result.Version)
}
```

`GetIngestStatus` performs one status read when a caller wants to own the poll
loop. Terminal states are `committed` and `failed`; intermediate states include
`accepted`, `prepared`, `published`, and `retrying`. A `202` acknowledges WAL
acceptance. The graph version becomes available after publication. Terminal conditional
failures are represented by `IngestResult.ErrorCode` (`version_conflict`,
`precondition_failed`, `atomic_validation_failed`, or `atomic_suppressed`).

### Go: Schema And File Import

```go
catalog, err := writer.PutRelationSchema(ctx, graphdb.RelationSchema{
    RelationType: "cites",
    Strict: true,
    Fields: map[string]graphdb.FieldSpec{
        "confidence": {Type: "number", Required: true},
    },
})
if err != nil {
    return err
}
fmt.Println(catalog.Revision)

task, err := writer.StartImport(ctx, strings.NewReader(jsonl), graphdb.ImportOptions{
    Format: "jsonl", Source: "knowledge-base", CollectorID: "files",
    BatchSize: 500, OnError: "continue",
})
```

Use `ListEntityTypes`, `ListRelationSchemas`, and the normal task methods to
inspect type metadata, schemas, and import progress.

### Go: Query

```go
response, err := reader.Query(ctx, graphdb.QueryRequest{
    Op: "match", Kind: "host",
    Where: []graphdb.Filter{{Field: "hostname", Op: "prefix", Value: "app-"}},
    Project: []string{"id", "hostname"},
    Limit: 100,
    MinVersion: result.Version,
})
```

GraphQL:

```go
response, err := reader.GraphQL(ctx, graphdb.GraphQLRequest{
    Query: `query Find($request: QueryRequest!) {
        graph(request: $request) { version results stats }
    }`,
    OperationName: "Find",
    Variables: map[string]any{
        "request": map[string]any{"op": "match", "kind": "host", "limit": 100},
    },
})
```

The deprecated `GQL` and `GQLStream` methods preserve the 1.0 `FIND`/`MATCH`
text DSL. They are not GraphQL. Legacy NDJSON example:

```go
stream, err := reader.GQLStream(ctx, `FIND host LIMIT 1000`)
if err != nil {
    return err
}
defer stream.Close()
for {
    var item map[string]any
    if !stream.Next(&item) {
        break
    }
    fmt.Println(item)
}
if err := stream.Err(); err != nil {
    return err
}
```

For query, GQL, entity, edge and snapshot streams, consume to EOF. Go reports a
missing completion marker through `Stream.Err()` as `io.ErrUnexpectedEOF`.
Python raises `EOFError`. On a terminal error frame, Go's `Next` returns
false and `Err` reports an `*APIError`. Python raises `GraphDBAPIError` at
that point. Closing early cancels consumption.

### Go: Error Handling

```go
_, err = writer.Commit(ctx, mutations, &graphdb.CommitOptions{IdempotencyKey: key})
var apiErr *graphdb.APIError
if errors.As(err, &apiErr) {
    if apiErr.StatusCode == 429 && apiErr.RetryAfter > 0 {
        time.Sleep(apiErr.RetryAfter)
        // retry with the same idempotency key
    }
}
```

## Python SDK

Install from the repo:

```sh
python3 -m pip install -e sdk/python
```

Create a client:

```python
from graphdb_sdk import GraphDBClient

writer = GraphDBClient("http://127.0.0.1:8080", tenant_id="demo")
reader = GraphDBClient("http://127.0.0.1:8082", tenant_id="demo")
```

### Python: Direct Commit

```python
result = writer.commit(
    {
        "upsert_entity_types": [{"name": "host"}],
        "upsert_entities": [
            {
                "id": "host:1",
                "kind": "host",
                "labels": ["asset"],
                "source": "agent",
                "fields": {"hostname": "app-01"},
            }
        ]
    },
    idempotency_key="batch-001",
)
print(result["version"], result.get("skipped"))
```

### Python: Ingestion

```python
batch = {
    "source": "aws",
    "collector_id": "collector-a",
    "batch_id": "aws-001",
    "idempotency_key": "aws-001",
    "cursor": "cursor-002",
    "expected_version": 42,
    "failure_mode": "best_effort",
    "preconditions": [
        {"resource_type": "entity", "id": "host:aws:i-001", "op": "exists"},
        {"resource_type": "entity", "id": "host:aws:i-001", "field": "state", "op": "eq", "value": "ready"},
    ],
    "items": [
        {
            "external_id": "i-001",
            "entity": {
                "id": "host:aws:i-001",
                "kind": "host",
                "fields": {"hostname": "app-01"},
            },
        }
    ],
}
result = writer.ingest(batch)
print(result["version"], result.get("error_code"), result["applied"], result["failed"])
```

`ingest` is the blocking compatibility convenience call and waits for the
terminal result when the server initially acknowledges a WAL request with
`202`. For explicit admission and polling, use `submit_ingest`, retain the
returned `status_url`/instance information, and call `get_ingest_status` or
`wait_ingest`. Direct mode returns the terminal result with HTTP `200` or
`207`; WAL mode returns an acceptance with HTTP `202`. A terminal response may
contain `error_code` values `version_conflict`, `precondition_failed`,
`atomic_validation_failed`, or `atomic_suppressed`.

### Python: Schema And File Import

```python
catalog = writer.put_relation_schema("cites", {
    "strict": True,
    "fields": {"confidence": {"type": "number", "required": True}},
})

task = writer.start_import(
    jsonl_data,
    "jsonl",
    source="knowledge-base",
    collector_id="files",
    batch_size=500,
    on_error="continue",
)
```

Use `list_entity_types()`, `list_relation_schemas()`, and `get_task(task["id"])`
to inspect metadata and import progress.

### Python: Query

```python
response = reader.query({
    "op": "match",
    "kind": "host",
    "where": [{"field": "hostname", "op": "prefix", "value": "app-"}],
    "project": ["id", "hostname"],
    "limit": 100,
    "min_version": result["version"],
})
```

GraphQL:

```python
response = reader.graphql(
    "query Find($request: QueryRequest!) { graph(request: $request) { version results stats } }",
    {"request": {"op": "match", "kind": "host", "limit": 100}},
    "Find",
)
```

The deprecated `gql` and `stream_gql` methods preserve the 1.0 text DSL.
Legacy NDJSON example:

```python
with reader.stream_gql("FIND host LIMIT 1000") as stream:
    for item in stream:
        print(item)
```

### Python: Error Handling

```python
from graphdb_sdk import GraphDBAPIError

try:
    writer.commit(mutations, idempotency_key="batch-001")
except GraphDBAPIError as err:
    if err.status_code == 429 and err.retry_after_ms:
        # sleep and retry with the same idempotency key
        pass
```

## Source Policy Example

Go:

```go
_, err := writer.PutSourcePolicy(ctx, graphdb.SourcePolicy{
    DefaultPriority: 0,
    Sources: []graphdb.SourcePolicyItem{
        {Name: "manual", Priority: 1000},
        {Name: "agent", Priority: 100},
        {Name: "aws", Priority: 50},
    },
    FieldAliases: []graphdb.FieldAliasRule{
        {
            Source: "aws",
            Kind: "host",
            Aliases: map[string]string{
                "privateIpAddress": "private_ip",
                "instanceName": "hostname",
            },
        },
    },
    FieldPriorities: []graphdb.FieldPriorityRule{
        {
            Source: "aws",
            Kind: "host",
            Fields: map[string]int{"hostname": 1200, "private_ip": 900},
        },
    },
})
```

Python:

```python
writer.put_source_policy({
    "default_priority": 0,
    "sources": [
        {"name": "manual", "priority": 1000},
        {"name": "agent", "priority": 100},
        {"name": "aws", "priority": 50},
    ],
    "field_aliases": [
        {
            "source": "aws",
            "kind": "host",
            "aliases": {
                "privateIpAddress": "private_ip",
                "instanceName": "hostname",
            },
        },
    ],
    "field_priorities": [
        {
            "source": "aws",
            "kind": "host",
            "fields": {"hostname": 1200, "private_ip": 900},
        },
    ],
})
```

## Operational Calls

`PutTenantConfig` and `put_tenant_config` replace the tenant configuration.
Read the current `Config` (Python `["config"]`), edit the desired fields and
submit that full object to preserve other settings. For example, keep
`maintenance.retain_history_window_seconds` when changing `maintenance.keep_snapshots`.
Both SDKs pass these settings through as nested maps or dictionaries.

Go:

```go
health, _ := reader.IndexHealth(ctx, false)
task, _ := writer.StartTask(ctx, "compact", nil)
freshness, _ := reader.ReaderFreshness(ctx)
```

Python:

```python
health = reader.index_health()
task = writer.start_task("compact")
freshness = reader.reader_freshness()
```

## Retry Guidance

For writes and ingestion:

- Always set `idempotency_key`.
- On `429`, honor SDK retry hints and retry the same payload with the same key.
- After a WAL `202`, poll the returned `status_url` or use the blocking ingest
  helper. Check `failed` and `failures` for individual items before proceeding.
- Go `WaitIngest` and Python `wait_ingest` surface HTTP `404` to the caller.
  During [writer takeover](write-ingest.md), retry polling a recently accepted
  batch with backoff and a deadline. Keep the original batch ID and payload.
- On `idempotency_conflict`, do not retry with the same key unless the payload
  is exactly the original payload.
- Suppressed source-priority conflicts are returned in the successful response;
  they are not SDK exceptions.
