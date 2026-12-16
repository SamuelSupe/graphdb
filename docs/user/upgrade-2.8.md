# Migrate a standalone GGraphDB v2.8.2 installation to 3.x

[简体中文](upgrade-2.8.zh-CN.md) · [Deployment and recovery](release-deployment.md) · [v2.8.2 offline archives](https://github.com/SamuelSupe/graphdb/blob/v2.8.2/docs/product-operations.zh-CN.md#完整运行状态灾备)

Schedule a write outage. The source must be **standalone v2.8.2** in `direct` or `wal` mode. Use a fresh S3 bucket or prefix, the default `s3cas` coordinator and a 3.x binary with the `upgrade-2.8` command. **The published v3.2.1 binary predates this command.** To build from branch `3.0` with Go 1.27.3, run `go build -mod=readonly -o ./graphdb-3 ./cmd/graphdb` at the repository root. Check `./graphdb-3 help`.

Raft replica archives, in-place upgrades, mixed-version operation and live catch-up are unsupported. Never copy a 2.x data directory into the 3.x primary store. Rehearse with an isolated prefix and measure backup, verification, upload and index build time before scheduling production work.

## 1. Freeze the source and create an archive

1. Pause producers, automatic retries and scheduled maintenance. Record the tenant list, graph versions, representative query results, collector cursors and outstanding batch IDs. Drain in-flight requests and queued or running tasks. For WAL, wait for `ingest_wal.pending` in `GET /v1/readiness` to reach zero. Reconcile every HTTP 202 with its final result, including failed items.
2. Shut down v2.8.2 cleanly and keep its data intact. Run these commands in the original service environment. The output path must be new and outside the data and WAL directories.

```sh
/opt/graphdb-2.8.2/graphdb version
/opt/graphdb-2.8.2/graphdb runtime-backup /backup/source-282.runtime
```

Verify version `2.8.2`. The manifest omits the exact binary version. Keep the original `GRAPHDB_DATA_DIR`, `GRAPHDB_PREFIX`, `GRAPHDB_INGEST_MODE` and `GRAPHDB_INGEST_WAL_DIR`. Switching to direct mode for backup can omit an external WAL, which the importer cannot detect. A regular tenant backup omits receipts and saved queries.

## 2. Preflight and apply on the destination

Use a separate environment with the 3.x service stopped. Configure the S3 endpoint, region, bucket, credentials and addressing style as described in the [deployment guide](release-deployment.md). The store must support conditional writes.

```sh
export GRAPHDB_STORAGE=s3 GRAPHDB_COORD_MODE=s3cas GRAPHDB_MODE=all
export GRAPHDB_PREFIX=graphdb-3-migration
archive=/backup/source-282.runtime
./graphdb-3 upgrade-2.8 --archive "$archive" --all-tenants
./graphdb-3 upgrade-2.8 --archive "$archive" --all-tenants --apply
```

For one tenant, replace both occurrences of `--all-tenants` with `--tenant acme`. Tenant IDs are preserved. The importer checks the entire archive and WAL even for one tenant. The `--max-bytes` limit covers the uncompressed stream and defaults to 1 TiB. Allow space under `TMPDIR` for the selected tenants and unpacked receipts. Graphs load one tenant at a time. Allow memory for the largest graph and its index build.

- The default read-only preflight checks the archive SHA-256, WAL, lifecycle, graph and receipts. Review the JSON version, data hash and counts for entities, edges, receipts, templates and index definitions. A fresh target returns `ready`. Preflight does not exercise write permissions.
- With `--apply`, the tool checks the whole batch before writing one tenant at a time. Normal writes are blocked during `initializing`. It rebuilds indexes, reloads the stored graph, checks the digest and associated records, verifies index health and publishes the tenant. Expect `migrated`. A completed purge with only its marker left returns `skipped_purged`. Incomplete recovery, deletion or residual data after purge blocks the run.
- After interruption, keep writes paused and repeat the command with the **same archive, destination and arguments**. Allow any previous lease to expire. Verified completed tenants return `already_migrated`. Resumed tenants report `resumed: true`. Publication is per tenant. A different archive digest, an unrelated destination tenant or a changed graph version prevents replacement. If the source needs WAL recovery or a new backup, start again under a fresh prefix.

## 3. Verify, cut over and plan rollback

Start 3.x with producers still paused. Compare tenants and their status, snapshots, queries, index health, cursors and receipts. Route traffic and resume from reconciled cursors only after verification. HTTP stays under `/v1`. The Go SDK import path is `github.com/SamuelSupe/graphdb/v3/sdk/go/graphdb`.

| Data | Result |
| --- | --- |
| Latest committed graph, version, model, tenant metadata and disabled status, configuration, source policy and relation schemas | Preserved. Earlier graph history stays on the source |
| Custom indexes and saved queries | Definitions and templates are copied. Indexes are rebuilt |
| Commit deduplication, batch receipts and aliases, collector checkpoints and dead letters | Retained records are copied. Unmaterialized cursors can be derived from retained batches |
| Failed WAL attempts | Preserved under their original writer identity. Keep the same WAL owner and routing for these lookups |
| Historical tasks, old WAL files, leases, backup schedules and service settings | Excluded. Reconfigure as needed |

Expired or collected receipts cannot be reconstructed. Reconcile retries before releasing any backlog. Keep the original binary, settings, data and archive. Before new writes, stop 3.x and route traffic back to the source if needed. After new writes, pause and reconcile the changes first. Switching back directly would lose those changes.
