# GGraphDB Go SDK

Version **3.2.0** for the GGraphDB 3.x object-storage release line.

For a local build, run `go mod edit -replace github.com/SamuelSupe/graphdb/v3=/absolute/path/to/GraphDB` in the consuming module and run `go mod tidy` after importing the SDK. The following command requires a published tag.

```sh
go get github.com/SamuelSupe/graphdb/v3/sdk/go/graphdb@v3.2.0
```

Start the [Compose environment](../../../README.md#start) and create the
`demo` tenant. This example writes to the default writer on port 8080.

```go
package main

import (
    "context"
    "fmt"
    "time"

    "github.com/SamuelSupe/graphdb/v3/sdk/go/graphdb"
)

func main() {
    client, err := graphdb.NewClient("http://127.0.0.1:8080", graphdb.WithTenant("demo"))
    if err != nil {
        panic(err)
    }
    defer client.Close()
    ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
    defer cancel()
    result, err := client.Commit(ctx, graphdb.Mutations{
        UpsertEntities: []graphdb.Entity{{
            ID: "host:1", Kind: "host", Fields: graphdb.Fields{"hostname": "app-01"},
        }},
    }, &graphdb.CommitOptions{IdempotencyKey: "go-demo-001"})
    if err != nil {
        panic(err)
    }
    fmt.Println(result.Version)
}
```

`Client.Ingest` waits for a terminal result. In WAL mode, use
`Client.SubmitIngest` for asynchronous submission and poll the returned
`Accepted.StatusURL` with `Client.GetIngestStatus` or `Client.WaitIngest`
after HTTP 202. Direct mode returns the result in `Result`.

See the [SDK guide](../../../docs/user/sdk.md) for read-after-write examples.

Consume query, GQL, entity, edge and snapshot streams through EOF and check
`Stream.Err()`. A missing final completion marker returns `io.ErrUnexpectedEOF`.
On a terminal error frame, `Next` returns false and `Err` reports an `*APIError`.
Closing early cancels consumption.
