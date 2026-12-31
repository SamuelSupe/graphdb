# GGraphDB

**A multi-tenant property graph database, with a built-in management console.**

[简体中文](README.zh-CN.md) · [Website](https://samuelsupe.github.io/graphdb/) · [Help center](https://samuelsupe.github.io/graphdb/docs/) · [Stable download](https://github.com/SamuelSupe/graphdb/releases/tag/v2.9.0) · [Documentation](docs/README.md) · [Release notes](release/local-disk.md)

Manage entities, relationships and source-governed ingestion; query the graph with
JSON DSL or GraphQL. Start with one process and one local disk. Add independent
Raft replicas for high availability or tenant-sharded Raft groups for horizontal
expansion. Object storage and PostgreSQL are not required at runtime; S3-compatible
storage is optional for snapshot backups.

[Start](#start) · [Write and query](#write-and-query) · [Choose a deployment](#deployment-options) · [Validation](#validation-and-limits)

## Releases

**[2.9.0](https://github.com/SamuelSupe/graphdb/releases/tag/v2.9.0)** generalizes operational limits, CMDB/Kodo domain presets, query/cache/router bounds, Raft/sharding topologies, observability/backup parameters, and HTTP security controls (fail-closed admin auth, multi-token rotation, CORS, `/v1/capabilities`), adds dynamic schema-typed GraphQL and bidirectional distinct neighbors, and replaces cross-layer error string matching with typed sentinel errors.

**[2.8.3](https://github.com/SamuelSupe/graphdb/releases/tag/v2.8.3)** upgrades Go dependencies to eliminate all 39 Trivy CVEs, pins release builds to Go 1.27.5, and hardens security, concurrency, and correctness across storage, Parquet/codec, directory locks, backups, HTTP/console, queries, Raft HA, sharding, partitioned WAL, Go/Python SDKs, and operational tools.

**[2.8.2](https://github.com/SamuelSupe/graphdb/releases/tag/v2.8.2)** reduces work on cold [distinct-neighbor queries](docs/distinct-neighbors.md). Background index retries skip repairs that have already finished and reserve memory before replay. Standalone tenant purges now handle concurrent receipt cleanup and interrupted deletion.

**[2.8.1](https://github.com/SamuelSupe/graphdb/releases/tag/v2.8.1)** adds conditional entity updates and deletes, [distinct-neighbor pagination and counts](docs/distinct-neighbors.md), background WAL checkpoints, and a flat layout for new Parquet indexes. Successful ingest receipts on standalone deployments now default to a [12-hour retention window](docs/user/write-ingest.md#successful-batch-receipt-retention).

Version 2.8.1 also verifies legacy commit replay against the stored graph digest, preserving historical entity and edge provenance when new writes follow an upgrade. [Data compatibility and Raft protocol 15](docs/naming-and-compatibility.md#raft-protocols-and-upgrades)

**[2.7.8](https://github.com/SamuelSupe/graphdb/releases/tag/v2.7.8)** reduces contention during cold graph reads and moves oversized direct-ingest index updates to bounded background catch-up.

**[2.7.6](https://github.com/SamuelSupe/graphdb/releases/tag/v2.7.6)** reduces standalone WAL batching delay and work in queries and scans. It preserves replay and version checks for concurrent direct ingestion, refreshes stale read routes after shard migration, and retains the 2.7.3 data format.

**[2.7.3](https://github.com/SamuelSupe/graphdb/releases/tag/v2.7.3)** hardens Raft apply and backpressure, graph and query execution, and Go SDK stream closure.

**[2.7.2](https://github.com/SamuelSupe/graphdb/releases/tag/v2.7.2)** fixes occasional JSON and NDJSON response truncation in tenant-sharded clusters, corrects sorted path pagination and edge-based neighbor aggregations, and completes the final NDJSON record for partitioned graph queries.

**[2.7.1](https://github.com/SamuelSupe/graphdb/releases/tag/v2.7.1)** fixes index health reporting after a reverse index catalog write fails during a full rebuild or an incremental update.

**[2.7.0](https://github.com/SamuelSupe/graphdb/releases/tag/v2.7.0)** converges core storage, WAL, backup, and query IR subsystems, adds Raft ReadIndex, inline snapshot transfer, retained Raft log-tail indexing, and sharded copy-on-write adjacency/partition maps, expands Raft protocol support to 1–14 (defaulting to protocol 1), and delivers comprehensive stability, durability, lock-ordering, query, HTTP, and SDK hardening.

**[2.6.5](https://github.com/SamuelSupe/graphdb/releases/tag/v2.6.5)** fixes a local-disk GC failure during concurrent writes and preserves completed partition GC work on recovery. It also reports interrupted HTTP streams in Prometheus and detects incomplete reads in the Go and Python SDKs.

**[2.6.1](https://github.com/SamuelSupe/graphdb/releases/tag/v2.6.1)** returns a complete, retryable HTTP 503 when Raft maintenance cancels a read before its response starts. Writes on interrupted streams remain bounded.

**[2.6.0](https://github.com/SamuelSupe/graphdb/releases/tag/v2.6.0)** includes opt-in large-graph sharding and partitioned WAL. Raft defaults to protocol 1. Protocol 12 requires explicit activation on the home group. See [activation and upgrade limits](docs/partition-wal-ingestion.zh-CN.md#显式启用与升级) and [2.6.0 validation](https://github.com/SamuelSupe/graphdb/blob/v2.6.0/release/local-disk.md#持续写入验证).

**[2.5.1](https://github.com/SamuelSupe/graphdb/releases/tag/v2.5.1)** enables durable asynchronous WAL ingestion in standalone Compose and splits oversized index catch-up into ordered incremental updates. Release binaries use **Go 1.27.5**.

| Area | Capabilities in 2.9.0 |
| --- | --- |
| Management UI | Embedded English / Simplified Chinese console at `/ui/`; no separate frontend service |
| Daily workflows | Chart overview, structured forms and details, query workbench, ingestion and maintenance |
| Large tenant registries | Server-side tenant ID search and bounded pages for tenant selection and cluster placements |
| Graph writes and queries | Atomic conditional entity mutations, bidirectional distinct-neighbor pages/counts, dynamic typed GraphQL, and freshness-aware schema reads |
| Local storage | Flat paths for new Parquet indexes, background WAL checkpoints, configurable GC/WAL budgets, and resumable index and empty-directory cleanup |
| Reliability | Durable receipt publication, WAL replay, manifest protection, ReadIndex linearizable reads, and fail-closed admin auth with token rotation |
| Deployment | Standalone direct/WAL, 1/3/5/7-node Raft replicas and tenant-sharded Raft groups, with opt-in large-graph partitioning and partitioned WAL |

See [release checks](docs/release-checklist.md#290-qualification) for evidence and [version boundaries](docs/naming-and-compatibility.md) for compatibility.

## Start

### 1. Run the service

From the repository root, with the Go version in [go.mod](go.mod):

```sh
go build -o bin/graphdb ./cmd/graphdb
GRAPHDB_DATA_DIR=./.graphdb bin/graphdb serve
```

Prefer a packaged binary? Follow [release deployment](docs/user/release-deployment.md) to download and verify it.

<details>
<summary>Container alternative</summary>

Run from the repository root. The standalone Compose deployment has one service and one persistent volume. Ingest batches use the local WAL and return HTTP 202 after fsync. Use `GRAPHDB_INGEST_MODE=direct` for synchronous ingestion without a WAL, or send `Prefer: wait=committed` to wait for a WAL batch's terminal result.

```sh
docker compose up -d --build
```

</details>

### 2. Open the console

Open **[http://127.0.0.1:8080/ui/](http://127.0.0.1:8080/ui/)**. Choose a tenant in
the top bar and a language at the bottom of the sidebar. With split listeners,
open the management port. See the [console guide](docs/management-ui.md).

### 3. Check the service

In another terminal:

```sh
curl -fsS http://127.0.0.1:8080/v1/health
```

Health is a liveness check. Use the [readiness checks](docs/local-disk.md#readiness-and-memory-budgets) before sending production traffic.

## Write and query

Keep the service running. Execute these commands from the repository root so the
[example files](examples/) resolve correctly. They use the default combined listener.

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

### 3. Query with JSON DSL

```sh
curl -fsS -X POST http://127.0.0.1:8080/v1/query \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  --data @examples/query-match.json
```

For GraphQL, follow the [GraphQL examples](docs/graphql.md). The console also
provides a query workbench with table, JSON and graph result views.

| Contract | Meaning |
| --- | --- |
| `X-Tenant-ID` | Selects the tenant for data APIs |
| `version` | Pass the write response's version as `min_version` when the read must observe that write |
| `data_hash` | Commit digest, identified as `sha256-shards-v2:<hex>` |
| WAL acceptance | `GRAPHDB_INGEST_MODE=wal` enables WAL; HTTP 202 confirms acceptance, and `Prefer: wait=committed` waits for the terminal result |

## Capabilities

| Workflow | Supported operations |
| --- | --- |
| Model and govern | Entity/relationship types, field constraints, identity keys, source priority, idempotency and collector state |
| Query | Match, pattern, neighbors, traversal, impact, shortest path, aggregation, pagination and streaming |
| Store and ingest | Direct commits, durable WAL ingestion, Parquet commits, snapshots and persistent indexes |
| Operate | Import/export, saved queries, tenant lifecycle, backup/restore, repair, compaction, GC and persistent tasks |
| Integrate and observe | Go/Python SDKs, Prometheus metrics, JSON logs and optional OTLP traces |

## Deployment options

| Deployment | Use when | Start here |
| --- | --- | --- |
| Standalone | One process with synchronous local direct/WAL writes | [Local disk guide](docs/local-disk.md) · [Compose](docker-compose.yml) |
| Raft | Majority persistence and leader failover; each replica holds a full copy on its own disk | [Three-replica guide](docs/raft-ha.zh-CN.md) · [Compose](docker-compose.raft.yml) |
| Sharded Raft | Independent catalog/shard groups, tenant placement and explicit migration | [Sharding guide](docs/sharding.zh-CN.md) · [Compose](docker-compose.sharded.yml) |

All three support direct and WAL ingestion. Standalone leaves `GRAPHDB_RAFT_*`
unset; Raft requires the complete node configuration. Sharding adds catalog/shard
roles and `serve-router`. Separate deployments need separate ports and directories.

**Directory ownership.** One process exclusively owns each data directory. Stop
it before running offline CLI tools on that directory; use HTTP for live
administration. Linux and macOS local filesystems are supported. Separate
reader/writer processes and shared network filesystems are unsupported.

**Upgrade and recovery.** Stop the old standalone 2.0/2.1/2.2 process before reusing
its directory. Raft directories cannot become standalone by removing settings,
and standalone data cannot bootstrap a replica. Use API imports or backup restore
into a new directory when moving between deployments. Raft upgrades follow the
[qualified rolling window](docs/raft-rolling-upgrade.zh-CN.md). No 1.x migration is provided.

**Backups and access.** Standalone supports built-in S3 scheduling; Raft uses
external scheduling of cluster backup APIs. The [backup worker](docs/backup-automation.md)
provides retries, verification, isolated drills and Compose/systemd examples for
both. Configure authentication, tenant authorization and TLS at your
[gateway](docs/security-deployment.md) before exposing the service.

## Validation and limits

Development testing exercised power loss during shared graph-file publication, first receipt database creation and WAL replay. The [2.5.0 power-cut record](https://github.com/SamuelSupe/graphdb/blob/v2.7.2/docs/validation-v2.5.0.md), exact-tag gates and packaged evidence define release qualification.

Across three same-host HTTP repetitions of a 16,000-string array, median `append_unique` latency fell from approximately **4.25 seconds in v2.4.3 to 7 milliseconds** in the candidate. This focused comparison does not establish production throughput, overall write P99 or capacity. [Historical tail measurements](https://github.com/SamuelSupe/graphdb/blob/v2.7.2/docs/performance-tail-validation-2026-10-20.zh-CN.md) remain relevant.

**Upgrade boundary.** Standalone startup persists local directory format v2 before enabling packed receipts. Keep a complete pre-upgrade runtime backup and restore it into a separate directory for rollback. Raft defaults to protocol 1. See [version boundaries](docs/naming-and-compatibility.md). Cross-host reliability, day-scale stability and production capacity remain unqualified.

<details>
<summary>Storage and publication design</summary>

Data files are synced before manifest/catalog publication. A bounded four-worker
write path coalesces directory syncs with file, byte and time budgets; Parquet
random reads select columns and row groups. Bounded caches invalidate on local
publication. GC protects active read views; destructive lifecycle operations wait
for them to finish.

Raft prepares maintenance outside the application barrier where the protocol
permits, pauses conflicting writes for the maintenance tenant, uses separate
bounded control queues and migrates with disk-backed chunks. Publication, graph
decoding and rollback still consume resources. See [architecture](docs/architecture.en.md).

</details>

## Documentation

| I want to… | Read |
| --- | --- |
| Browse all guides | [Documentation index](docs/README.md) · [User guide](docs/user/README.md) |
| Use the console | [Management UI](docs/management-ui.md) |
| Build a query or client | [Query capabilities](docs/query_capabilities.md) · [GraphQL](docs/graphql.md) · [OpenAPI](docs/openapi.yaml) · [Go SDK](sdk/go/graphdb/README.md) · [Python SDK](sdk/python/README.md) |
| Maintain the service | [Product operations](docs/product-operations.zh-CN.md) · [Raft operations](docs/raft-operations.zh-CN.md) · [Diagnostic metrics](docs/diagnostics-metrics.zh-CN.md) |
| Check release evidence | [2.9.0 release checks](docs/release-checklist.md#290-qualification) · [Compatibility](docs/naming-and-compatibility.md) |

Some cluster operations guides are currently Chinese-only; the user guide and console documentation are bilingual.

## Development

Use OrbStack Linux with a Linux volume for backend runtime validation.

| Check | Command |
| --- | --- |
| Unit tests | `go test -mod=readonly ./...` |
| Static analysis | `go vet -mod=readonly ./...` |
| Full static release gate | `RELEASE_GATE_VERIFY_ONLY=1 scripts/release_gate.sh` |
| Runtime integration | `RELEASE_GATE_SKIP_STATIC=1 scripts/release_gate.sh` |
| 30-minute maintenance soak | `GRAPHDB_GATE_SOAK=1 RELEASE_GATE_SKIP_STATIC=1 scripts/release_gate.sh` |

The runtime gate exercises direct/WAL ingestion, graph APIs, maintenance and
restart consistency. Scripts manage their own processes and retain evidence in
the printed output directory.

[Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)

GGraphDB is licensed under the [Apache License 2.0](LICENSE).
