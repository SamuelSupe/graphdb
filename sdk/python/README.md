# GGraphDB Python SDK

Install locally:

```sh
python3 -m pip install -e sdk/python
```

Example:

```python
from graphdb_sdk import GraphDBClient

client = GraphDBClient("http://127.0.0.1:38080", tenant_id="demo")
result = client.commit({
    "upsert_entities": [
        {"id": "host:1", "kind": "host", "fields": {"hostname": "app-01"}}
    ]
}, idempotency_key="batch-001", write_queue_timeout_ms=10000,
   write_execution_timeout_ms=120000)
```

`client.ingest()` waits for `committed`; use `client.submit_ingest()` plus
`client.get_ingest_status()` or `client.wait_ingest()` for the default
asynchronous WAL path.

Use `client.async_commit(mutations)` when in-memory acceptance is sufficient
and the caller does not require a durable per-request version.

See [../../docs/user/sdk.md](../../docs/user/sdk.md) for the full user guide.
