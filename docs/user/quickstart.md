# GGraphDB 3.2.0 quickstart

[简体中文](quickstart.zh-CN.md) · [Release deployment](release-deployment.md) · [Go and Python SDKs](sdk.md)

## 1. Start one environment

Run these commands from the 3.2.0 source checkout. Stopping the in-memory service discards all data.

```sh
go build -mod=readonly -o bin/graphdb ./cmd/graphdb
GRAPHDB_ADDR=127.0.0.1:8080 GRAPHDB_STORAGE=memory ./bin/graphdb serve
```

For persistent data, run Compose from the same source root instead.

```sh
docker compose up -d --build
```

[Compose](../../docker-compose.yml) starts MinIO with a named data volume,
an `all` instance on port 8080 and a read-only instance on 8082. The demo
credentials are for local use. For an existing S3 bucket, see
[release deployment](release-deployment.md).

## 2. Check readiness

In another shell, run these commands once startup completes.

```sh
base=http://127.0.0.1:8080
curl -fsS "$base/v1/health"
curl -fsS "$base/v1/readiness"
```

Expect `status` to be `ok` and then `ready`. If readiness reports HTTP 503,
inspect the object store, coordination and WAL fields before sending writes.
The [management console](http://127.0.0.1:8080/ui/) is on the same listener
by default. With `GRAPHDB_ADMIN_ADDR` set, use the management listener for
the console and tenant creation.

## 3. Create a tenant and commit a graph

Use a fresh demo environment. The request below is the inline form of
[examples/commit.json](../../examples/commit.json). It connects Alice to ACME.

```sh
curl -fsS "$base/v1/tenants" -H 'Content-Type: application/json' \
  -d '{"tenant_id":"demo","name":"Demo"}'

curl -fsS "$base/v1/commits" -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' -d '{
    "idempotency_key":"demo-commit-001",
    "mutations":{
      "upsert_relation_types":[
        {"name":"works_at","from_kind":"person","to_kind":"company","directed":true,"cardinality":"many_to_one"}
      ],
      "upsert_entities":[
        {"id":"person:alice","kind":"person","fields":{"name":"Alice","age":31}},
        {"id":"company:acme","kind":"company","fields":{"name":"ACME"}}
      ],
      "upsert_edges":[
        {"id":"edge:alice-acme","type":"works_at","from":"person:alice","to":"company:acme","fields":{"role":"engineer"}}
      ]
    }
  }'
```

The first commit on an empty tenant returns `version: 1`. Repeating the
identical commit returns the same version and `idempotent_replay: true`.
Use a new key for a different payload.

## 4. Read the committed version

Pass the returned version as `min_version`. To query the Compose reader,
set `base=http://127.0.0.1:8082` first.

```sh
curl -fsS "$base/v1/query" -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d '{"op":"match","kind":"person","filters":{"name":"Alice"},"limit":10,"min_version":1}'
```

Look for `person:alice` in `results`. For a separate batch submitted to
`POST /v1/ingest/batches` in WAL mode, HTTP 202 acknowledges receipt.
Poll the returned `status_url` on the writer with the tenant header and
use `result.version` after `committed`, or send `Prefer: wait=committed`
with the batch and check the returned result.

Stop the foreground service with Ctrl+C. For Compose, run `docker compose down`
from the checkout to stop the services and preserve the MinIO volume.
