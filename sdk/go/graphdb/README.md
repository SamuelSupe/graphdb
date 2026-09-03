# GGraphDB Go SDK

Import path inside this repository:

```go
import graphdb "gitlab.jiagouyun.com/guance/graphdb/sdk/go/graphdb"
```

Example:

```go
client, err := graphdb.NewClient("http://127.0.0.1:38080", graphdb.WithTenant("demo"))
if err != nil {
    panic(err)
}

result, err := client.Commit(ctx, graphdb.Mutations{
    UpsertEntities: []graphdb.Entity{{
        ID: "host:1", Kind: "host", Fields: graphdb.Fields{"hostname": "app-01"},
    }},
}, &graphdb.CommitOptions{IdempotencyKey: "batch-001"})
```

`Client.Ingest` waits for `committed`; use `Client.SubmitIngest` plus
`Client.GetIngestStatus` or `Client.WaitIngest` for the default asynchronous
WAL path.

Use `client.AsyncCommit(ctx, mutations)` when in-memory acceptance is
sufficient and the caller does not require a durable per-request version.

See [../../docs/user/sdk.md](../../../docs/user/sdk.md) for the full user
guide.
