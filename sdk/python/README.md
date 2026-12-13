# GGraphDB Python SDK

Version **3.1.1** for the GGraphDB 3.x object-storage release line.

Install from the repository root with Python 3.10 or later.

```sh
python3 -m pip install -e sdk/python
```

Start the [Compose environment](../../README.md#start) and create the
`demo` tenant. This example writes to the default writer on port 8080.

```python
from graphdb_sdk import GraphDBClient

with GraphDBClient("http://127.0.0.1:8080", tenant_id="demo", timeout=30) as client:
    result = client.commit({
        "upsert_entities": [
            {"id": "host:1", "kind": "host", "fields": {"hostname": "app-01"}}
        ]
    }, idempotency_key="python-demo-001")
    print(result["version"])
```

`client.ingest()` waits for a terminal result. In WAL mode, use
`client.submit_ingest()` for asynchronous submission and poll the returned
`status_url` with `client.get_ingest_status()` or `client.wait_ingest()`
after HTTP 202. Direct mode returns the result immediately.

Consume query, GQL, entity, edge and snapshot streams to the end. A missing
final completion marker raises `EOFError`. On a terminal error frame, iteration
raises `GraphDBAPIError` directly. Closing early cancels consumption.

See the [SDK guide](../../docs/user/sdk.md) for read-after-write examples.
