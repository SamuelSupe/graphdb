# GGraphDB release checklist

## 3.2.1 object-storage release

Qualify a reviewed commit on branch `3.0`. Use Linux with Go 1.27.3, Node 24, Python 3, curl, Git and GNU tar. On macOS use an OrbStack Linux machine. The tag workflow in this checkout targets 2.x. Release 3.x manually with the steps below.

### Verification on a disposable bucket

Configure an empty test bucket and inject `GRAPHDB_TEST_BACKUP_S3_ENDPOINT`, `GRAPHDB_TEST_BACKUP_S3_BUCKET`, `GRAPHDB_TEST_BACKUP_S3_ACCESS_KEY_ID` and `GRAPHDB_TEST_BACKUP_S3_SECRET_ACCESS_KEY` through the environment. Use a path-style service with conditional write support. Test objects remain under unique prefixes. Size the bucket for the soak and remove only the disposable test resources afterwards. Keep credentials, logs and captures out of Git and release packages.

```sh
export GRAPHDB_GATE_OUTPUT="$(mktemp -d)"
export GRAPHDB_GATE_UPGRADE_FROM=/path/to/verified-v3.2.0/graphdb
export GRAPHDB_GATE_UPGRADE_282=/path/to/verified-v2.8.2/graphdb
GRAPHDB_GATE_SOAK=1 scripts/release_gate.sh
```

- Verify workspace hygiene, frozen versions, Go modules, build, vet, uncached Go tests with and without the race detector, Node console tests and Python tests. Inspect skipped tests. `RELEASE_GATE_VERIFY_ONLY=1` stops after these checks. `RELEASE_GATE_SKIP_STATIC=1` runs integration only when the preceding checks ran separately.
- For builds with `upgrade-2.8`, supply the verified v2.8.2 binary in `GRAPHDB_GATE_UPGRADE_282`. Inspect `upgrade-2.8.2.log` for direct and WAL sources, per-tenant and bulk import, compacted and empty graphs, disabled tenants, collector recovery, rejection of an outstanding WAL, destination conflicts, replay, subsequent writes and cold restart. Omitting the variable skips this cross-version check.
- Confirm reader visibility and write rejection, exclusive writer leases, takeover after SIGKILL following a durable 202, retry deduplication and cold restart. With `GRAPHDB_GATE_UPGRADE_FROM` set, compare snapshots and receipts across a stopped 3.2.0 to 3.2.1 upgrade, then check historical reads, branching and restart. Repeat with a verified 3.1.1 binary and a fresh output directory to check the previous minor release.
- Verify Python live-server tests, direct and WAL end-to-end checks, 4 writers and 16 readers, then compare complete snapshots across each restart. `GRAPHDB_GATE_SOAK=1` adds a 30-minute run with compaction, GC and index rebuild. Review `soak-report.txt`, including errors, reader lag, index health and maintenance results.
- Exercise the [production templates](../deploy/production/README.md), coordinator election, cold restart, archive-only recovery and a fresh reader. In Chrome, inspect the overview, diagnostic details, cluster and connection pages in both languages. Record which infrastructure and architectures were actually exercised.

### Package and publish

```sh
scripts/package_v3.sh dist
(cd dist && sha256sum -c graphdb-v3.2.1.tar.gz.sha256 && tar -xzf graphdb-v3.2.1.tar.gz)
(cd dist/v3.2.1 && sha256sum -c SHA256SUMS)
```

The packager builds from `git archive HEAD` and stamps the full commit and commit date. It creates three archives and a checksum file for each. Check both Linux archives against their counterparts in the full archive. Run `graphdb version` and repeat the integration gate with `GRAPHDB_GATE_BINARY` set to the absolute path of the extracted Linux server and a fresh output directory.

Confirm the remote `3.0` branch can fast-forward and the tag is unused. Push the branch and annotated tag together. Stage the six assets in a draft release with [release notes](../release/object-storage.md). Verify asset sizes and SHA-256 digests before publishing a stable release with `--latest=false`. Confirm the published tag peels to the branch commit, all six assets can be verified, and GitHub Latest still follows 2.x.

---

# Historical 2.x release checklist

The sections below describe the local-disk series on `main`. Their workflows, artifacts and deployment checks are specific to that line.

## 2.8.1 qualification

The [tag workflow](https://github.com/SamuelSupe/graphdb/actions/workflows/release.yml?query=branch%3Av2.8.1)
covers standalone direct and WAL ingestion, restart recovery, standalone and
Raft mixed workloads, S3 backup and empty-directory restore, TLS gateway roles,
Raft and tenant sharding, rolling upgrades, partitioned WAL recovery, and native
Linux AMD64 and ARM64 archive smoke tests. The [full archive](https://github.com/SamuelSupe/graphdb/releases/tag/v2.8.1)
contains gate reports under `release/evidence/`. The Raft and sharding fixtures
use separate containers on a single host.

The Go race suite exercises digest-verified legacy replay, direct and WAL
publication, interrupted commit recovery, and cold load, incremental replay,
and compaction of the mixed history. A three-voter test checks protocol 15
commit tags after a group restart.

## 2.7.8 qualification

The [tag workflow](https://github.com/SamuelSupe/graphdb/actions/workflows/release.yml?query=branch%3Av2.7.8)
qualifies direct and WAL ingestion, restart and mixed workloads, S3 backup and
restore, TLS gateway roles, Raft and tenant sharding, partitioned WAL recovery
and upgrades, and packaged Linux AMD64 and ARM64 execution. Check the workflow
and `release/evidence/` in the [full archive](https://github.com/SamuelSupe/graphdb/releases/tag/v2.7.8)
for the exact build. See the [2.7.8 release notes](https://github.com/SamuelSupe/graphdb/releases/tag/v2.7.8) for
the standalone changes and upgrade instructions.

## 2.7.6 qualification

The [tag workflow](https://github.com/SamuelSupe/graphdb/actions/workflows/release.yml?query=branch%3Av2.7.6)
qualifies direct and WAL ingestion, restart and mixed workloads, S3 backup and
restore, TLS gateway roles, Raft and tenant sharding, partitioned WAL recovery
and upgrades, and packaged Linux AMD64 and ARM64 execution. Check the workflow
and `release/evidence/` in the [full archive](https://github.com/SamuelSupe/graphdb/releases/tag/v2.7.6)
for the exact build. See the [2.7.6 release notes](https://github.com/SamuelSupe/graphdb/releases/tag/v2.7.6) for
the standalone changes and upgrade instructions.

## 2.7.3 qualification

Use the [tag workflow](https://github.com/SamuelSupe/graphdb/actions/workflows/release.yml?query=branch%3Av2.7.3)
and `release/evidence/` in the [full archive](https://github.com/SamuelSupe/graphdb/releases/tag/v2.7.3)
to verify the packaged build. The tag gate covers standalone direct and WAL
ingest, restart and mixed workloads, S3 backup and restore, the TLS gateway,
Raft and tenant sharding, partitioned WAL recovery and upgrades, and Linux
AMD64 and ARM64 execution. The same-host Raft tests qualify the covered
scenarios on independent containers. See the [2.7.3 release notes](https://github.com/SamuelSupe/graphdb/releases/tag/v2.7.3)
for changes and upgrade instructions.

## 2.7.2 qualification

The [2.7.2 release notes](https://github.com/SamuelSupe/graphdb/releases/tag/v2.7.2) describe query correctness and
response integrity fixes. Check sorted path pagination with a path limit,
neighbor grouping and aggregation over edge fields, and final NDJSON metadata
for partitioned graph queries.

For tenant sharding, compare direct Router traffic and traffic through HAProxy.
Exercise fresh and reused connections, including while indexes rebuild. Read
each JSON body to completion and check every NDJSON stream for a final
`done: true` record. Validate result order, aggregate values, and pagination
cursors.

The [2.7.2 tag run](https://github.com/SamuelSupe/graphdb/actions/runs/46151431480/attempts/2)
passed all 10 jobs after the static verification retry. The release archives
passed SHA-256 checks and native Linux AMD64 and ARM64 runtime verification.
See [Raft deployment qualification](raft-release-readiness.zh-CN.md) for the
validated upgrade window and deployment limits.

Earlier results, including any failures or waivers, remain in the
[historical qualification records](https://github.com/SamuelSupe/graphdb/blob/v2.7.2/docs/release-checklist.md#271-qualification).

## Runtime and compatibility

- [ ] Standalone accepts local storage, local coordination, and `all`; complete Raft configuration enables the separate replicated path.
- [ ] The data directory is exclusively locked; clean exit and process death permit reopening.
- [ ] PostgreSQL-marked data is rejected without automatic takeover.
- [ ] The local Parquet/WAL format introduced in 2.0, `data_hash` and matching SDKs pass; existing 2.0/2.1/2.2 directory reuse is documented.
- [ ] `expected_version`, `min_version`, cursors, idempotency, and WAL state contracts pass.
- [ ] File/parent-directory sync and publication failures preserve a readable committed head.
- [ ] Restore/delete wait for active read views; GC defers pinned files without excluding new reads, including shared loads after HTTP cancellation.

## Verification

- [ ] Full unit/integration, vet, race, binary identity, and SDK gates pass.
- [ ] Real HTTP direct/WAL ingest, queries, export, backup, restore, and restart pass.
- [ ] The real TLS gateway rejects ordinary and encoded writes from readers, preserves authenticated tenant headers, and separates admin routes (`scripts/gateway_gate.sh`).
- [ ] S3 snapshot gate passes multipart publication/cancellation, corrupt backup rejection, retry after reopen, and restore on an empty local directory.
- [ ] Thirty-minute mixed workload with compact/GC/index rebuild passes, or its release-specific waiver and NOT COMPLETED status are explicitly recorded.
- [ ] Focused performance reports state fixed inputs, warmup/measurement durations, repetitions, latency, published throughput, resources, and page-cache conditions; omitted large comparisons are explicit.
- [ ] Record workload-specific capacity targets and measured results. Keep inconclusive results and regressions explicit. The [historical 2.1.2 envelope](../release/capacity-envelope.yaml) records its original scope.

## Deployment and artifact

- [ ] Compose starts GraphDB with a persistent local volume and no external storage service.
- [ ] The service account exclusively controls the data directory.
- [ ] Gateway authentication overwrites `X-Tenant-ID`; admin endpoints and pprof are private.
- [ ] English and Chinese instructions match the supported configuration.
- [ ] Binary checksums, source revision/diff, and verification reports are retained. Record the image digest when distributing an image; record a separate documentation revision when applicable.
- [ ] The release archive contains matching binaries, SDKs, OpenAPI, deployment examples, and evidence.

## Optional Raft and sharding release

- [ ] The candidate passes `scripts/raft_gate.sh` using real containers; retain the image ID, binary SHA256, per-scenario results and logs.
- [ ] Standalone direct/WAL and Raft remain usable concurrently with independent directories.
- [ ] Live network isolation rejects reads/writes at the old leader while the majority continues; accepted writes survive takeover and reconnect.
- [ ] Large restore, replica replacement, shard addition, migration interruption/cancellation and old-directory role protection pass.
  The large-restore fixture allows 120 seconds to create its tenant and for each 4 MiB setup commit, and uses stable keys to retry those commits across leader changes. Ordinary and isolation probes retain their five-second client budget. Rolling gates observe gateway readiness after transfer before starting a non-idempotent operation. Background requests keep their 25-second identity-preserving retry budget.
- [ ] Thirty-minute Raft WAL mixed workload with compact, GC and index rebuild passes; record its actual size and rate without a capacity claim.
- [ ] Three independent fault domains pass host-loss/network/recovery qualification, or record NOT RUN with the release boundary explicitly restricted.
- [ ] Qualified rolling windows, separate protocol activation, unsupported downgrade combinations, protected private transport, redundant entry points and backup recovery are documented and validated for the deployment.
- [ ] Include both Raft Compose examples, HAProxy configuration, gate fixtures and reports in the extracted release archive; validate their configuration there.

See [Raft release readiness](raft-release-readiness.zh-CN.md) for current gaps and
[operations](raft-operations.zh-CN.md) for the qualified upgrade boundary.

## Main release

- [ ] Fast-forward GitHub `main` to the verified standalone/Raft implementation; preserve historical tags.
- [ ] Publish a new annotated tag matching `VERSION` on that commit.
- [ ] Publish after all required gates pass. A stable tag uses `latest=true`.
  A SemVer prerelease tag uses `--prerelease --latest=false`.
- [ ] Verify remote main/tag, workflow conclusions and SDK/module versions; verify GitHub Pages when site content changes.
- [ ] Download published assets, verify both checksum layers and execute the matching binary.
