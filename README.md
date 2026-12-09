# GGraphDB 3.0

**A cloud-native, pure object-storage multi-tenant property graph database with a built-in bilingual management console.**

> **Release track**: `3.0` is the cloud-native object-storage architecture line (`branch: 3.0`, module `github.com/SamuelSupe/graphdb/v3`). The `2.x` local-disk/Raft line on `main` remains the primary `Latest` release series.

[简体中文](README.zh-CN.md) · [Architecture](docs/architecture.md) · [OpenAPI](docs/openapi.yaml)

Manage entities, relationships, and source-governed ingestion; query the graph with JSON DSL or GraphQL. **GGraphDB 3.0** stores all graph snapshots, commit logs, Parquet derived indexes, single-writer leases, and group-commit ingest WAL segments on **S3-compatible object storage** (AWS S3, Cloudflare R2, GCS, MinIO, RustFS, Ceph RGW), paired with either **S3 conditional writes (`s3cas`)** or the **built-in dual-mode control-plane coordinator (`embedded` / 3-node Raft `remote`)** for zero-S3-CAS hot-path coordination and S3-backed disaster recovery.

[Start](#start) · [Write and query](#write-and-query) · [Deployment roles](#deployment-roles) · [Architecture](#architecture-highlights)

## What's New in 3.0.0

- **Pure Object-Storage Engine (`GRAPHDB_STORAGE=s3`)**: Immutable Parquet commits, sharded snapshots, and derived indexes live directly in S3, with atomic root publication via either `PutObject` conditional writes (`s3cas`) or the built-in coordinator (`embedded` / `remote`).
- **Dual-Mode Built-in Coordinator (`GRAPHDB_COORD_MODE=embedded|remote|s3cas`)**: Run zero-external-dependency control-plane coordination with `embedded` or a 3-node Raft cluster (`graphdb coord serve`), eliminating S3 CAS on the hot path while continuously archiving control metadata to S3 for cold DR rebuild (`graphdb coord rebuild`).
- **Stateless `all` / `writer` / `reader` Role Separation (`GRAPHDB_MODE`)**: Scale stateless `reader` replicas horizontally against shared S3 storage with Watch-driven cache invalidation, while `writer` (or `all`) nodes enforce single-writer safety per tenant via `WriterLease` TTL + `FenceEpoch`, active background lease renewal, zero-wait shutdown handover, and automatic failover.
- **Zero-Disk Object-Storage Group-Commit WAL (`GRAPHDB_INGEST_MODE=wal`)**: Coalesces concurrent HTTP `202` ingestion batches into immutable CRC32-framed S3 WAL segment objects with `fenceEpoch` fencing, asynchronously flushes them into tenant graph versions in FIFO order, compacts epoch-watermarked checkpoints, and automatically recovers expired orphan writer WAL streams.
- **HTTP `Range` + `If-Match` Random-Access Parquet Reader**: Prefetches the 256 KiB Parquet footer/tail and fetches only required column/row-group blocks via bounded LRU cache + optional ephemeral container SSD/tmpfs cache (`GRAPHDB_READER_INDEX_CACHE_DIR`), protected by pre-allocation row-budget OOM guards.
- **Reader-Safe Grace-Period GC (`GRAPHDB_GC_GRACE_PERIOD`)**: Combines persistent Parquet reader heartbeats/watermarks with a configurable minimum object age grace window (default `5m`) so stateless readers never hit transient `404`s during root flips.

| Area | Capabilities in 3.0.0 |
| --- | --- |
| Management UI | Embedded English / Simplified Chinese console at `/ui/`; no separate frontend service |
| Graph writes & governance | Atomic conditional entity mutations, identity merge, source priority, idempotency, collector cursors |
| Graph queries | JSON DSL & GraphQL: match, pattern, distinct neighbors, traversal, impact, shortest path, streaming |
| Primary storage | S3-compatible object storage (`s3`) + in-memory backend (`memory`) for embedded testing |
| Coordination | `s3cas` object-CAS `WriterLease` or built-in `embedded` / 3-node Raft `remote` coordinator + S3 DR |
| Ingest WAL | `direct` synchronous commits or zero-local-disk `wal` group-commit S3 segments |
| Deployment | Stateless `all`, `writer`, and `reader` containers on Kubernetes, ECS, Cloud Run, or Compose |

## Start

### 1. Run with Docker Compose (MinIO + Stateless Writer & Reader)

```sh
docker compose up -d --build
```

This starts an S3-compatible `minio` bucket alongside a stateless `graphdb-writer` (`:8080`, `GRAPHDB_INGEST_MODE=wal`) and `graphdb-reader` (`:8082`, `GRAPHDB_MODE=reader`) with zero persistent local volumes on the GraphDB containers.

<details>
<summary>Run binary directly against any S3 endpoint</summary>

```sh
go build -o bin/graphdb ./cmd/graphdb
GRAPHDB_STORAGE=s3 \
GRAPHDB_S3_ENDPOINT=http://127.0.0.1:9000 \
GRAPHDB_S3_BUCKET=graphdb \
GRAPHDB_S3_ACCESS_KEY_ID=minioadmin \
GRAPHDB_S3_SECRET_ACCESS_KEY=minioadmin \
GRAPHDB_MODE=all \
GRAPHDB_INGEST_MODE=wal \
bin/graphdb serve
```

For quick local development without an S3 bucket, use `GRAPHDB_STORAGE=memory bin/graphdb serve`.

</details>

### 2. Open the console

Open **[http://127.0.0.1:8080/ui/](http://127.0.0.1:8080/ui/)**. Choose a tenant in the top bar and switch between English and Simplified Chinese in the sidebar.

### 3. Check liveness and S3 readiness

```sh
curl -fsS http://127.0.0.1:8080/v1/health
curl -fsS http://127.0.0.1:8080/v1/ready
```

## Write and query

### 1. Create a tenant

```sh
curl -fsS -X POST http://127.0.0.1:8080/v1/tenants \
  -H 'Content-Type: application/json' \
  -d '{"tenant_id":"demo","name":"Demo"}'
```

### 2. Write example graph data

```sh
curl -fsS -X POST http://127.0.0.1:8080/v1/commits \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-commit-001' \
  --data @examples/commit.json
```

### 3. Query with JSON DSL (from Writer or Stateless Reader)

```sh
curl -fsS -X POST http://127.0.0.1:8080/v1/query \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  --data @examples/query-match.json
```

| Contract | Meaning |
| --- | --- |
| `X-Tenant-ID` | Selects the tenant for data APIs |
| `version` | Pass the write response's version as `min_version` when a stateless reader must observe that write |
| `data_hash` | Commit digest, identified as `sha256-shards-v2:<hex>` |
| WAL acceptance | `GRAPHDB_INGEST_MODE=wal` persists group-commit segments to S3 before returning HTTP `202`; `Prefer: wait=committed` waits for the published graph version |

## Deployment roles

| Role (`GRAPHDB_MODE`) | Responsibilities | Scaling model |
| --- | --- | --- |
| `all` | Serves both reads and writes, renews tenant `WriterLease`s, flushes S3 WAL, and runs background compaction/GC | Single-service simplicity or tenant-routed active/standby |
| `writer` | Dedicated write, WAL ingestion, async task, compaction, and GC fleet; automatically takes over expired leases & orphan WAL streams | 1 active writer per tenant (fenced by `WriterLease` CAS), hot standby failover |
| `reader` | Pure read-only query/GraphQL/stream fleet (`405` on mutations); publishes reader heartbeats and optionally caches Parquet pages in memory/ephemeral SSD | Horizontal auto-scaling (`1..N` stateless replicas) |

## Architecture highlights

See [docs/architecture.md](docs/architecture.md) for full details on object layout, `WriterLease` CAS fencing, Group-Commit S3 WAL, HTTP `Range` Parquet decoding, and reader-safe GC.

## Development

All builds, static checks, and tests run in Linux (OrbStack):

| Check | Command |
| --- | --- |
| Unit & integration tests | `go test ./...` |
| Race detector verification | `go test -race ./internal/... ./sdk/go/...` |
| Static analysis | `go vet ./...` |
| Python SDK tests | `pytest sdk/python` |

[Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)

GGraphDB is licensed under the [Apache License 2.0](LICENSE).
