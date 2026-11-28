# GGraphDB Documentation

[简体中文](README.zh-CN.md) · [Project home](../README.md) · [Download](https://github.com/SamuelSupe/graphdb/releases/tag/v2.7.2)

The stable release is **2.7.2**. See the [release notes](../release/local-disk.md) for the query fixes and upgrade steps.
User guides and console documentation have English and Simplified Chinese versions;
some cluster operations guides are currently Chinese-only.

## Suggested reading paths

| Your goal | Suggested order |
| --- | --- |
| Try the database | [Quick start](user/quickstart.md) → [Console](management-ui.md) → [Usage manual](user/usage-manual.md) |
| Integrate business data | [Data model](user/data-model.md) → [Ingestion](user/write-ingest.md) → [Queries](user/read-query.md) → [SDKs](user/sdk.md) |
| Prepare a deployment | [Release deployment](user/release-deployment.md) → [Security](security-deployment.md) → [Backup/restore](object-backup.md) → [Release checks](release-checklist.md#272-qualification) |

## User guides

### Get started

| Task | English guide | 中文 |
| --- | --- | --- |
| Run a first example | [Quick start](user/quickstart.md) | [快速开始](user/quickstart.zh-CN.md) |
| Install a published binary | [Release deployment](user/release-deployment.md) | [发行版部署](user/release-deployment.zh-CN.md) |
| Explore in the browser | [Management console](management-ui.md) | [管理控制台](management-ui.zh-CN.md) |
| Follow the full workflow | [Usage manual](user/usage-manual.md) | [使用手册](user/usage-manual.zh-CN.md) |
| Find API conventions | [User guide](user/README.md) | [用户指南](user/README.zh-CN.md) |

### Model, ingest and query

| Task | English guide | 中文 |
| --- | --- | --- |
| Design entities and relationships | [Data model](user/data-model.md) | [数据模型](user/data-model.zh-CN.md) |
| Write commits and collector batches | [Write and ingest](user/write-ingest.md) | [写入与采集](user/write-ingest.zh-CN.md) |
| Read, traverse and aggregate | [Read and query](user/read-query.md) | [读取与查询](user/read-query.zh-CN.md) |
| Scan or export data | [Scan and export](user/scan-export.md) | [扫描与导出](user/scan-export.zh-CN.md) |
| Build a Go or Python client | [SDK guide](user/sdk.md) | [SDK 指南](user/sdk.zh-CN.md) |

### Operate and recover

| Task | English guide | 中文 |
| --- | --- | --- |
| Configure tenant lifecycle and paging | [Tenants and configuration](user/tenant-config.md) | [租户与配置](user/tenant-config.zh-CN.md) |
| Plan service operations | [Deployment and operations](user/deploy-ops.md) | [部署与运维](user/deploy-ops.zh-CN.md) |
| Manage tasks and maintenance | [Tasks and maintenance](user/tasks-maintenance.md) | [任务与维护](user/tasks-maintenance.zh-CN.md) |
| Diagnose API failures | [Troubleshooting](user/errors-troubleshooting.md) | [故障排查](user/errors-troubleshooting.zh-CN.md) |
| Understand disk durability | [Local disk guide](local-disk.md) | [本地磁盘指南](local-disk.zh-CN.md) |
| Back up and restore snapshots | [Object backups](object-backup.md) | [对象备份](object-backup.zh-CN.md) |
| Schedule standalone or Raft backups | [Backup automation](backup-automation.md) | [自动备份](backup-automation.zh-CN.md) |

## Cluster and production operations

| Task | Documentation |
| --- | --- |
| Configure replicas or shards | [Three-replica Raft](raft-ha.zh-CN.md) · [Tenant sharding and migration](sharding.zh-CN.md) |
| Operate or upgrade a cluster | [Raft operations](raft-operations.zh-CN.md) · [Rolling upgrade window](raft-rolling-upgrade.zh-CN.md) |
| Protect and diagnose the service | [Production security](security-deployment.md) · [Product operations](product-operations.zh-CN.md) · [Diagnostic metrics](diagnostics-metrics.zh-CN.md) |
| Check deployment qualification | [Release and deployment readiness](raft-release-readiness.zh-CN.md) |

## Reference documents

| Topic | Documentation |
| --- | --- |
| Positioning and architecture | [Database introduction](database-introduction.md) · [中文](database-introduction.zh-CN.md) · [Architecture](architecture.en.md) |
| Large-graph sharding | [Design](large-graph-sharding-design.zh-CN.md) · [Implementation and limits](large-graph-sharding-implementation.zh-CN.md) · [Activation and upgrades](partition-wal-ingestion.zh-CN.md#显式启用与升级) · [Validation](https://github.com/SamuelSupe/graphdb/blob/v2.7.2/docs/performance-wal-gc-2026-11-18.zh-CN.md) |
| API contracts | [API map](user/api-map.md) · [中文](user/api-map.zh-CN.md) · [OpenAPI](openapi.yaml) · [Error codes](error_codes.md) |
| Query languages | [Query capabilities](query_capabilities.md) · [GraphQL](graphql.md) · [中文](graphql.zh-CN.md) · [Legacy text DSL](gql.md) |
| Versions and gaps | [Naming and compatibility](naming-and-compatibility.md) · [中文](naming-and-compatibility.zh-CN.md) · [Product gaps](product_function_gaps.md) |
| 2.7.2 release evidence | [Release checks](release-checklist.md#272-qualification) · [Release assets](https://github.com/SamuelSupe/graphdb/releases/tag/v2.7.2) |

SDK and OpenAPI versions in this checkout are 2.7.2. Module `/v2`, HTTP `/v1` and separate Raft protocol
identifiers follow their own contracts; do not substitute the product version.

## Historical releases

Earlier validation reports and design records are available in the
[documentation tree from before cleanup](https://github.com/SamuelSupe/graphdb/tree/v2.7.2/docs). See the
[release history](https://github.com/SamuelSupe/graphdb/releases) for published notes and downloads.
