# GGraphDB 2.8.2 Release Deployment

[简体中文](release-deployment.zh-CN.md) · [User guide](README.md) · [Download](https://github.com/SamuelSupe/graphdb/releases/tag/v2.8.2)

Choose a deployment, verify the package, then start the service. Standalone uses
one process and one persistent local directory; each Raft replica owns a separate directory.

## Choose your deployment

| Mode | Packaged example | Operations guide |
| --- | --- | --- |
| Standalone | [docker-compose.yml](../../docker-compose.yml) | [Local disk, durability and recovery](../local-disk.md) |
| Single-group Raft | [docker-compose.raft.yml](../../docker-compose.raft.yml) | [Raft operations](../raft-operations.zh-CN.md) |
| Tenant-sharded Raft | [docker-compose.sharded.yml](../../docker-compose.sharded.yml) | [Sharding and migration](../sharding.zh-CN.md) |

The steps below start standalone. Cluster deployment and qualification follow the
linked guides and [readiness report](../release-checklist.md#282-qualification).

## Install a release archive

For Linux, download the archive and its `.sha256` file for your architecture
from the [2.8.2 release](https://github.com/SamuelSupe/graphdb/releases/tag/v2.8.2).

| Host architecture | Archive |
| --- | --- |
| x86_64 (AMD64) | `graphdb-v2.8.2-linux-amd64.tar.gz` |
| aarch64 (ARM64) | `graphdb-v2.8.2-linux-arm64.tar.gz` |

```sh
archive=graphdb-v2.8.2-linux-amd64.tar.gz
sha256sum -c "$archive.sha256"
tar -xzf "$archive"
cd "${archive%.tar.gz}"
./graphdb version
GRAPHDB_DATA_DIR=/var/lib/graphdb-v2 ./graphdb serve
```

### Full archive

The full archive includes all binaries, deployment examples and gate evidence.
Follow these steps when using the full archive.

### 1. Download and verify

Download `graphdb-v2.8.2.tar.gz` and `graphdb-v2.8.2.tar.gz.sha256` from the
[2.8.2 release](https://github.com/SamuelSupe/graphdb/releases/tag/v2.8.2) into the same directory.

On Linux:

```sh
sha256sum -c graphdb-v2.8.2.tar.gz.sha256
tar -xzf graphdb-v2.8.2.tar.gz
cd v2.8.2
sha256sum -c SHA256SUMS
```

On macOS, use `shasum -a 256 -c` in place of `sha256sum -c` for both checks.

### 2. Select the binary

| Platform | Binary |
| --- | --- |
| Linux amd64 | `bin/graphdb-linux-amd64` |
| Linux arm64 | `bin/graphdb-linux-arm64` |
| macOS Apple Silicon | `bin/graphdb-darwin-arm64` |

### 3. Start the service

For Linux amd64, after unpacking:

```sh
bin/graphdb-linux-amd64 version
GRAPHDB_DATA_DIR=/var/lib/graphdb-v2 bin/graphdb-linux-amd64 serve
```

The service user must be able to write to the data directory. Use the matching
binary from the table and a writable directory on other platforms.

### 4. Verify and open

In another terminal, check liveness:

```sh
curl -fsS http://127.0.0.1:8080/v1/health
```

Open **[http://127.0.0.1:8080/ui/](http://127.0.0.1:8080/ui/)** and follow the
[write/query example](../../README.md#write-and-query). Check
[readiness](../local-disk.md#readiness-and-memory-budgets) before reopening traffic.

## Container alternative

From the repository root, or the unpacked archive's `v2.8.2/` directory:

```sh
docker compose up -d --build
```

Stop the service before using offline CLI tools on its directory. Use HTTP for live administration.

<a id="upgrade-from-20"></a>

## Upgrade an existing installation

| Existing installation | Upgrade rule |
| --- | --- |
| Standalone 2.0–2.8.1 | Stop the old process and reuse the compatible directory with 2.8.2 |
| Raft | Check the [qualified version and protocol window](../raft-rolling-upgrade.zh-CN.md#兼容窗口) before using it for a deployment. Other combinations use maintenance or migration |
| 1.x | Start with a fresh directory; no 1.x data migration is provided |

### Standalone upgrade checklist

1. Create and verify a complete pre-upgrade runtime backup including the data and WAL directories. A logical graph snapshot alone cannot preserve the receipt and coordination state.
2. Stop the old process. Never run two versions against the same directory.
3. Replace the binary and start 2.8.2 with the same `GRAPHDB_DATA_DIR` and prefix.
4. Check readiness, representative queries and WAL status before reopening traffic.

Standalone `serve` persists local directory format v2 before enabling packed
receipts. To return to an older binary, restore the complete pre-upgrade backup
into a separate directory. See [version boundaries](../naming-and-compatibility.md).

For tenants with a pre-2.7 commit tail, verify cold queries and the recorded graph
digest before resuming writes. [Historical replay compatibility](../naming-and-compatibility.md#data-and-api-contracts)

### Tenant-sharded upgrade

Upgrade each Raft group using the applicable procedure in the table above.
Drain and replace each Router in turn. After all Routers are ready, verify through
the load balancer that JSON query bodies decode completely and NDJSON streams
end with a `done: true` record. See [sharding operations](../sharding.zh-CN.md).

## Before exposing the service

| Need | Configuration |
| --- | --- |
| Authentication, tenant authorization, TLS | Configure the [gateway](../security-deployment.md) |
| Off-machine recovery | Configure [object snapshots](../object-backup.md) |
| Scheduled backups | Opt in to [standalone schedules and retention](../object-backup.md#automatic-backups), or use the [backup worker](../backup-automation.md) |
| Client compatibility | Use matching SDKs and the `data_hash` contract in [version boundaries](../naming-and-compatibility.md) |

### 2.4.2 WAL boundary migration

Keep a verified pre-upgrade backup. Opening an old v1 durable marker migrates it to two-slot v2; old binaries cannot read that marker. Drain WAL before downgrade and preserve the entire WAL directory in backup/restore; do not replace individual `.durable` or `.checkpoint` files. Complete replay or fresh-directory recovery with the new program when needed. Rebuilding legacy indexes does not qualify a whole WAL/Raft directory downgrade.

## 2.4.4 identity matching and rollback

Standalone new commits automatically use unambiguous identity encoding. Historical commits retain their replay semantics; already merged entities are not automatically separated. Upgraded no-op writes only convert indexes and preserve entity timestamps, versions and ownership. Keep a pre-upgrade backup: older binaries must not reopen directories after new-format writes. Raft still defaults to protocol 1; separately activate protocol 4 after upgrading every voter and router. Protocols 1–3 retain historical write semantics.
