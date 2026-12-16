# Deploy GGraphDB 3.2.1

[简体中文](release-deployment.zh-CN.md) · [Quickstart](quickstart.md) · [v3.2.1 release](https://github.com/SamuelSupe/graphdb/releases/tag/v3.2.1)

Download **v3.2.1** by tag for the object-storage edition. GitHub's
**Latest** release follows 2.x on `main`. The [2.8.2 deployment guide](https://github.com/SamuelSupe/graphdb/blob/v2.8.2/docs/user/release-deployment.md)
covers the earlier local-disk and Raft deployments.

## Install one archive

Choose one of the two procedures below. Start in an empty directory with
`curl` and `tar` available. Each archive has a matching `.sha256` file.
Continue only after the checksum passes and the binary reports version
`v3.2.1`. Keep the same shell for startup so the `graphdb` variable is set.

### Linux binary

| Architecture | Release asset |
| --- | --- |
| x86_64 | `graphdb-v3.2.1-linux-amd64.tar.gz` |
| aarch64 | `graphdb-v3.2.1-linux-arm64.tar.gz` |

```sh
case "$(uname -m)" in
  x86_64) arch=amd64 ;;
  aarch64|arm64) arch=arm64 ;;
  *) echo 'Unsupported architecture' >&2; exit 1 ;;
esac
archive="graphdb-v3.2.1-linux-$arch.tar.gz"
url="https://github.com/SamuelSupe/graphdb/releases/download/v3.2.1/$archive"
curl -fL -o "$archive" "$url" &&
curl -fL -o "$archive.sha256" "$url.sha256" &&
sha256sum -c "$archive.sha256" &&
tar -xzf "$archive" &&
graphdb="$PWD/${archive%.tar.gz}/graphdb" &&
"$graphdb" version
```

### Full archive

`graphdb-v3.2.1.tar.gz` includes source, SDKs and these executables.

| Platform | Extracted path |
| --- | --- |
| Linux AMD64 | `v3.2.1/bin/graphdb-linux-amd64` |
| Linux ARM64 | `v3.2.1/bin/graphdb-linux-arm64` |
| macOS Apple Silicon | `v3.2.1/bin/graphdb-darwin-arm64` |

Use `shasum` as shown or substitute `sha256sum -c "$archive.sha256"`
on Linux if `shasum` is unavailable.

```sh
archive=graphdb-v3.2.1.tar.gz
case "$(uname -s)-$(uname -m)" in
  Linux-x86_64) platform=linux-amd64 ;;
  Linux-aarch64|Linux-arm64) platform=linux-arm64 ;;
  Darwin-arm64) platform=darwin-arm64 ;;
  *) echo 'Unsupported platform' >&2; exit 1 ;;
esac
url="https://github.com/SamuelSupe/graphdb/releases/download/v3.2.1/$archive"
curl -fL -o "$archive" "$url" &&
curl -fL -o "$archive.sha256" "$url.sha256" &&
shasum -a 256 -c "$archive.sha256" &&
tar -xzf "$archive" &&
graphdb="$PWD/v3.2.1/bin/graphdb-$platform" &&
"$graphdb" version
```

## Start with S3 storage

For a temporary in-memory instance or a Docker Compose demo with MinIO,
follow the [quickstart](quickstart.md). For an existing S3-compatible
endpoint, create a bucket and choose a fresh prefix for a new installation.
The example uses an existing local endpoint on port 9000. Adjust the endpoint,
region, bucket and prefix for your environment. The default `s3cas` mode
requires conditional object writes using `If-Match` and `If-None-Match`.

Provide credentials through the AWS SDK credential chain or inject
`GRAPHDB_S3_ACCESS_KEY_ID` and `GRAPHDB_S3_SECRET_ACCESS_KEY` together.
For temporary static credentials also inject `GRAPHDB_S3_SESSION_TOKEN`.

```sh
GRAPHDB_ADDR=127.0.0.1:8080 \
GRAPHDB_STORAGE=s3 \
GRAPHDB_S3_ENDPOINT=http://127.0.0.1:9000 \
GRAPHDB_S3_REGION=us-east-1 \
GRAPHDB_S3_BUCKET=graphdb \
GRAPHDB_PREFIX=graphdb-demo \
GRAPHDB_MODE=all \
GRAPHDB_COORD_MODE=s3cas \
GRAPHDB_INSTANCE_ID=demo-writer-1 \
GRAPHDB_INGEST_MODE=wal \
GRAPHDB_INGEST_WAL_SHARDS=1 \
"$graphdb" serve
```

In a second terminal, check both endpoints.

```sh
curl -fsS http://127.0.0.1:8080/v1/health
curl -fsS http://127.0.0.1:8080/v1/readiness
```

Look for `status: ready`, then [commit a graph and query it](quickstart.md).
The example binds to loopback. Configure your deployment's authentication,
tenant access controls and TLS before allowing external traffic.

## Choose roles and coordination

- `GRAPHDB_MODE=all` handles reads and writes. For separate services, send
  writes to a `writer` and queries to a `reader`. Use the same bucket, prefix
  and coordination mode across the deployment. Give each writer a distinct
  `GRAPHDB_INSTANCE_ID`.
- `GRAPHDB_COORD_MODE=s3cas` uses S3 conditional writes. `embedded` runs the
  coordinator in the service process and does not support a separate
  `reader`. Persist `GRAPHDB_COORD_DATA_DIR` when using local coordinator storage.
- `GRAPHDB_COORD_MODE=remote` connects to the coordinator service through
  `GRAPHDB_COORD_ENDPOINTS`. Start the `graphdb coord serve` processes
  before the clients. Keep a separate persistent data directory per member
  when using local coordinator storage.
- `GRAPHDB_INGEST_MODE=wal` enables asynchronous batch ingestion. The binary
  defaults to `direct`. The [SDK guide](sdk.md) explains how to check the
  terminal result after a WAL acknowledgment.
- `GRAPHDB_WRITE_MAX_PER_TENANT` defaults to `1` for regular writes. In WAL mode,
  `GRAPHDB_INGEST_WAL_MAX_PER_TENANT` sets a separate acceptance limit from `1` to `4`.
  If neither variable is set, WAL accepts up to `2` requests per tenant at a time.
  Setting only the regular limit preserves the shared gate. Set the WAL limit to
  `0` to restore sharing or `1` to serialize WAL acceptance separately.
- Under backlog, indexing or storage pressure, the separate gate serializes new
  WAL admissions for affected tenants. Both paths share global capacity and queue
  timeout rules. WAL releases capacity before an optional wait for commit.
  Compare time to a successful `min_version` read, pending bytes, index lag,
  throttling and memory at equal durability. More WAL shards do not split a tenant.
- A separate limit of `2` to `4` enables early dispatch at 12 queued batches per tenant.
  With S3 WAL optimizations active and `GRAPHDB_INGEST_FLUSH_INTERVAL` at most one
  second, the threshold is four batches. Overlapping follow-up groups normally wait
  up to 50 ms for batching, or less if the configured interval is shorter. A slow
  acceptance can leave a bounded extra wait for peers already joining the same tenant.
  Sparse arrivals can still wait for the configured interval (default `10s`). Shared
  mode and a separate limit of `1` preserve prior scheduling. Early publication can
  increase PUTs and acceptance latency. See [S3 tuning](s3-performance.md) and the
  [3.2 burst comparison in Chinese](../wal-burst-3.2.zh-CN.md).
- New entity and edge index pages enter the object byte caches on first read.
  A first read can incur an object GET. Measure read traffic and index catch-up
  alongside peak process RSS. The cache budgets do not bound the entire Go heap
  or include memory used by the object store.

<a id="upgrade-from-20"></a>

## Upgrade and recovery

**From standalone v2.8.2.** Follow the [offline migration and verification steps](upgrade-2.8.md) with a build of this branch that includes `upgrade-2.8`. The published v3.2.1 binary predates this tool.

**Other 2.x deployments.** The 3.x service cannot open a 2.x data directory. Keep the
original installation intact. Plan and verify a separate logical migration
to a new bucket or prefix before cutting over.

**From 3.0.0, 3.1.x or 3.2.0.** Schedule a maintenance window and upgrade
all nodes together. Mixed-version operation and in-place downgrade are
unverified.

1. Pause producers and drain in-flight requests. For WAL writers, check
   `ingest_wal.pending` in `/v1/readiness` on each writer until it reaches zero.
   Reconcile outstanding batch receipts, including failed items. Record
   representative tenant versions and query results.
2. Stop GraphDB services gracefully, then stop every remote coordinator.
   Back up the complete object prefix, including WAL segments, checkpoints
   and receipts, plus coordinator data, configuration and member identities.
   Verify the backup before replacing any executable.
3. Replace all service and coordinator binaries with 3.2.1 while stopped.
   Preserve the bucket, prefix, coordination mode, member configuration,
   `GRAPHDB_INGEST_WAL_SHARDS` and each configured `GRAPHDB_INSTANCE_ID`.
4. Start the remote coordinators first, then the write services and readers.
   Check readiness, WAL recovery, tenant versions and representative queries.
   Verify an idempotent write and a reader query with `min_version` before
   reopening traffic.

Version 3.2.1 records exact retries of committed WAL batches separately
from the original receipt. On storage without conditional delete, an older writer may still
report an earlier failure after a successful retry.

If recovery requires the previous release, isolate the new deployment and
restore the verified pre-upgrade state to a separate environment. Reconcile
writes accepted after the backup before switching traffic. Do not point the
older binaries at state already modified by 3.2.1.
