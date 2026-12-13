# GGraphDB 3.2.0

[简体中文](README.zh-CN.md) · [v3.2.0 release](https://github.com/SamuelSupe/graphdb/releases/tag/v3.2.0) · [User guide](docs/user/README.md) · [OpenAPI](docs/openapi.yaml) · [Architecture](docs/architecture.en.md)

GGraphDB is a multi-tenant property graph database. Store entities, relationships, snapshots and indexes in S3-compatible storage. Query them using the JSON DSL, GraphQL or the built-in bilingual console.

The `3.0` branch tracks object-storage releases. Use an explicit 3.x tag and the Go module `github.com/SamuelSupe/graphdb/v3`. GitHub **Latest** continues to follow the local-disk 2.x line on `main`. HTTP routes remain under `/v1`.

## What's new in 3.2.0

- WAL can accept two requests concurrently per tenant by default. It narrows to one under pressure. Multi-slot WAL windows can flush bursts early at 12 queued batches. [Explicit limits](docs/user/release-deployment.md) can retain the shared write gate.
- Build WAL checkpoints off the append path. Coordinated deployments confirm the recovery archive before retiring segments. All WAL shards share the queue budget.
- Verify simple ingest changes against a commit fingerprint before serving an incremental read. Coalesce bounded index targets when builds are busy.
- Set `GRAPHDB_MEMORY_BUDGET_BYTES` to size caches, maintenance and WAL admission together. Inspect reverse index usage and write traffic by purpose.

See the [architecture](docs/architecture.en.md), [validation results in Chinese](docs/architecture-3.2-validation.zh-CN.md) and [version notes](release/object-storage.md). For upgrades from 3.0.0 or 3.1.x, [drain writes and back up the complete deployment](docs/user/release-deployment.md#upgrade-and-recovery). A 2.x data directory requires a separate migration.

## Start

For a temporary instance, build with Go 1.27.3 and use the memory backend. Stopping it discards the data.

```sh
go build -mod=readonly -o bin/graphdb ./cmd/graphdb
GRAPHDB_ADDR=127.0.0.1:8080 GRAPHDB_STORAGE=memory bin/graphdb serve
```

For a persistent local demo, run `docker compose up -d --build` instead. The [Compose file](docker-compose.yml) uses MinIO, a bucket initializer, an `all` node on port 8080 and a reader on 8082. It needs access to the MinIO and mc container images. The default credentials are for development. To use your own S3 bucket, see [release deployment](docs/user/release-deployment.md).

Open the [console](http://127.0.0.1:8080/ui/) or use another shell to check the service.

```sh
base=http://127.0.0.1:8080
curl -fsS "$base/v1/health"
curl -fsS "$base/v1/readiness"
```

## Write and query

Start with an empty deployment on one combined listener. The [example commit](examples/commit.json) contains a body-level `idempotency_key`. Reuse the same key and payload when retrying it.

```sh
curl -fsS "$base/v1/tenants" -H 'Content-Type: application/json' \
  -d '{"tenant_id":"demo","name":"Demo"}'
curl -fsS "$base/v1/commits" -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' --data @examples/commit.json
curl -fsS "$base/v1/query" -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' --data @examples/query-match.json
```

`POST /v1/commits` publishes synchronously. For `POST /v1/ingest/batches`, the server defaults to `direct`. In `wal` mode with `sync` durability, HTTP 202 confirms a durable batch. Follow its `status_url` until terminal or send `Prefer: wait=committed` and check the result for failed items. Use the published `version` as `min_version` for a reader that must observe the write.

## History and branching

```sh
curl -fsS "$base/v1/history" -H 'X-Tenant-ID: demo'
curl -fsS "$base/v1/graph/at?version=1" -H 'X-Tenant-ID: demo'
curl -fsS "$base/v1/tenants/demo/branch-at" -H 'Content-Type: application/json' \
  -d '{"target_tenant_id":"demo-copy","version":1}'
```

Choose exactly one of `version` and `at` (RFC 3339). Branching requires permission for both tenants and an unused target. With split listeners, send tenant management calls to the management endpoint. Configure `maintenance.retain_history_window_seconds` before relying on historical reads. A version listed in history may require older snapshots or commits. A missing or ambiguous replay chain can return HTTP 404.

## Deployment roles

| Setting | Behavior |
| --- | --- |
| `GRAPHDB_MODE=all` | Combined service with writes, reads, tasks and maintenance |
| `GRAPHDB_MODE=writer` | Accepts writes under a per-tenant lease and processes WAL work |
| `GRAPHDB_MODE=reader` | Serves queries from shared storage and rejects graph mutations |
| `GRAPHDB_COORD_MODE=s3cas` | Default. Uses object-store conditional writes to publish control state |
| `GRAPHDB_COORD_MODE=embedded` | Single coordinator owner. Keep its local state on a persistent volume |
| `GRAPHDB_COORD_MODE=remote` | Separate coordinator service. Give each Raft member its own persistent directory |

[Production templates](deploy/production/README.md) · [Console](docs/management-ui.md) · [SDKs](docs/user/sdk.md) · [Release checks](docs/release-checklist.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · [Apache 2.0](LICENSE)
