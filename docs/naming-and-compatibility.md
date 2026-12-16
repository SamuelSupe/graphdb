# GGraphDB versions and compatibility

[简体中文](naming-and-compatibility.zh-CN.md) · [Deployment and upgrades](user/release-deployment.md) · [Published releases](https://github.com/SamuelSupe/graphdb/releases)

## Version identifiers

| Identifier | Object-storage edition |
| --- | --- |
| Git branch and release tag | `3.0` and `v3.2.1` |
| Product, Go SDK, Python SDK and OpenAPI version | `3.2.1` |
| Go module | `github.com/SamuelSupe/graphdb/v3` |
| Go SDK import | `github.com/SamuelSupe/graphdb/v3/sdk/go/graphdb` |
| HTTP API namespace | `/v1/...` |
| Logical graph digest | `sha256-shards-v2:<64 lowercase hex digits>` |

Pin the tag when downloading. GitHub **Latest** follows the 2.x local-disk
series on `main`. The HTTP namespace and digest algorithm have independent
versions. A shared API path or digest format does not imply storage compatibility.

## Installation and upgrades

- **New installation.** Use a fresh S3 bucket or prefix. `GRAPHDB_STORAGE=memory`
  is for disposable tests. The default `s3cas` coordinator relies on conditional
  object writes. The `embedded` and `remote` modes can also have persistent
  coordinator state outside the graph objects.
- **From 3.0.0, 3.1.x or 3.2.0.** Plan a maintenance window. Drain pending WAL batches and
  back up the complete prefix and coordinator state. Preserve writer IDs,
  WAL shard counts and coordinator membership. Follow the
  [upgrade and recovery procedure](user/release-deployment.md#upgrade-and-recovery)
  for the shutdown order and post-upgrade checks. Mixed-version operation
  and in-place downgrade are unverified. Version 3.2.1 records resolved WAL
  retries separately. On stores without conditional delete, an older writer
  can show an obsolete failure after rollback. Restore the pre-upgrade backup
  in isolation if you need to revert.
- **From standalone v2.8.2.** Branch builds with `upgrade-2.8` can import an [offline archive into a new S3 prefix](user/upgrade-2.8.md). The published v3.2.1 binary predates this tool.
- **Other 2.x or 1.x installations.** Plan a separate logical migration. A local data directory,
  replica directory or historical backup bucket cannot be used directly as
  the 3.x primary store. Retain the source installation until the migrated
  data, queries and application behavior have been verified.

## Data and API contracts

- **Writes.** Put `idempotency_key` in the JSON request. Retry the same payload
  with the same key while the recorded result is retained. Use
  `expected_version` to guard against intervening changes.
- **Ingestion.** `POST /v1/ingest/batches` can return HTTP 202 in WAL mode.
  Poll the returned `status_url` with the tenant header or send
  `Prefer: wait=committed`. Check the terminal result for item failures.
- **Reads.** Pass a committed `version` as `min_version` for the same tenant.
  This is a lower bound. To request an exact retained version, use
  `GET /v1/graph/at?version=...`. A time-based read uses `at` instead.
- **Digests.** The commit's `data_hash` identifies logical graph content,
  independent of version and operational timestamps. Archive checksums
  verify file bytes. Use the [OpenAPI contract](openapi.yaml) for response fields.
- **Query formats.** Send JSON DSL to `POST /v1/query` and GraphQL documents to
  `POST /v1/query/graphql`. The deprecated `/v1/query/gql` route accepts the
  legacy `FIND` and `MATCH` text language.

## Historical material

The [2.8.1 compatibility guide](https://github.com/SamuelSupe/graphdb/blob/v2.8.1/docs/naming-and-compatibility.md)
records previous local-disk formats, replay rules, Raft protocol windows and
rollback constraints. Those deployment procedures and performance results
apply to the builds they describe. In 3.x, Raft may coordinate metadata in
`remote` mode while the graph remains on S3.

## Build toolchain

The module declares Go 1.25.0 and selects Go 1.27.3 as its toolchain.
Use Go 1.27.3 for release builds and check `graphdb version` for the product
version, commit, build date and compiler. The [Python SDK](../sdk/python/README.md)
requires Python 3.10 or newer.
