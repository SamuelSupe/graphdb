# GGraphDB 3.4.0

[English](README.md) · [v3.4.0 发行版](https://github.com/SamuelSupe/graphdb/releases/tag/v3.4.0) · [用户指南](docs/user/README.zh-CN.md) · [OpenAPI](docs/openapi.yaml) · [架构](docs/architecture.md)

GGraphDB 是多租户属性图数据库。实体、关系、快照和索引保存在 S3 兼容对象存储中，支持 JSON DSL、GraphQL 和内置中英文管理控制台。

对象存储版本在 `3.0` 分支维护。请使用明确的 3.x 标签和 Go 模块 `github.com/SamuelSupe/graphdb/v3`。GitHub **Latest** 继续指向 `main` 上的 2.x 本地磁盘版本。HTTP API 路径仍为 `/v1`。

## 3.4.0 更新

- 全面泛化 3.x 运行时并与 v2.9.0 默认行为对齐：支持 `cmdb-v1`（默认）/ `none` 关系模式预设（全局与租户级）、`minimal` 最小治理模式、动态 Typed GraphQL（`GET /v1/query/graphql/schema`、`POST /v1/query/graphql?schema=typed`）、`GET /v1/capabilities`、双向去重邻居查询、可配置查询上限与规划器代价模型，以及默认 fail-closed 管理鉴权、多 Token 轮换与 CORS 白名单。
- 引入对象存储能力接口（`StoreCapabilities` / `LevelLister` / `StrictPageLister` / `BlockCacheProvider`）解耦具体 `*S3Store` 依赖，并全面参数化 S3 传输与能力开关、Object WAL 合并窗口/载荷上限/重试预算、Parquet 压缩编解码、Writer Forwarding 请求体上限与 SSRF 拦截列表、内存池预算比例及 Coordinator Raft/Engine/RPC 运行参数。
- 升级至 Go 1.27.5 并清零 Trivy 依赖 CVE，移植 v2.8.3 存储、HTTP、GraphQL、管理控制台与 Go/Python SDK 安全与稳定性加固。

详见[版本说明](release/object-storage.md)和[架构与配置](docs/architecture.md)。从较早的 3.x 版本升级前请[排空写入并备份完整部署](docs/user/release-deployment.zh-CN.md#升级与恢复)。v2.8.2 单机版请使用 v3.4.0 发布包中的 `upgrade-2.8` 命令，按[离线迁移指南](docs/user/upgrade-2.8.zh-CN.md)升级。

在 S3 请求速率或带宽受限的环境中，参阅本分支的 [S3 性能调优与上线检查](docs/user/s3-performance.zh-CN.md)。

## 快速启动

本地体验可用 Go 1.27.5 构建内存实例。进程退出后数据清空。

```sh
go build -mod=readonly -o bin/graphdb ./cmd/graphdb
GRAPHDB_ADDR=127.0.0.1:8080 GRAPHDB_STORAGE=memory bin/graphdb serve
```

需要持久化的本地演示可执行 `docker compose up -d --build`。[Compose 文件](docker-compose.yml)启动 MinIO、建桶任务、8080 端口的读写节点和 8082 端口的只读节点。该方式需要能拉取 MinIO 和 mc 镜像，默认凭据仅供本地开发。已有 S3 桶时可直接按[发行版部署](docs/user/release-deployment.zh-CN.md)配置。

打开[控制台](http://127.0.0.1:8080/ui/)，也可在另一个终端检查服务。

```sh
base=http://127.0.0.1:8080
curl -fsS "$base/v1/health"
curl -fsS "$base/v1/readiness"
```

## 写入和查询

以下示例使用空环境，数据和管理接口共用一个监听地址。[示例提交](examples/commit.json)已在请求体中设置 `idempotency_key`，重试时请复用同一键和请求内容。

```sh
curl -fsS "$base/v1/tenants" -H 'Content-Type: application/json' \
  -d '{"tenant_id":"demo","name":"Demo"}'
curl -fsS "$base/v1/commits" -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' --data @examples/commit.json
curl -fsS "$base/v1/query" -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' --data @examples/query-match.json
```

`POST /v1/commits` 同步发布图版本。`POST /v1/ingest/batches` 默认使用 `direct`。在 `wal` 模式和 `sync` 持久化配置下，HTTP 202 表示批次已持久化受理。请按 `status_url` 查询终态，或发送 `Prefer: wait=committed` 等待发布，并检查失败项。读节点需要立即读到本次写入时，请将已发布的 `version` 传给 `min_version`。

## 读取历史和创建分支

```sh
curl -fsS "$base/v1/history" -H 'X-Tenant-ID: demo'
curl -fsS "$base/v1/graph/at?version=1" -H 'X-Tenant-ID: demo'
curl -fsS "$base/v1/tenants/demo/branch-at" -H 'Content-Type: application/json' \
  -d '{"target_tenant_id":"demo-copy","version":1}'
```

`version` 和 RFC 3339 时间 `at` 必须且只能提供一个。创建分支需要同时拥有源、目标租户的权限，目标租户名必须未使用。分离监听时，请将租户管理请求发送到管理端口。依赖历史读取前先配置 `maintenance.retain_history_window_seconds`。列表中记录的版本可能依赖更早的快照或提交，重放链缺失或无法唯一确定时可能返回 HTTP 404。

## 部署模式

| 配置 | 行为 |
| --- | --- |
| `GRAPHDB_MODE=all` | 同时处理读写、任务与维护 |
| `GRAPHDB_MODE=writer` | 持有租户写租约，接收写入并处理 WAL |
| `GRAPHDB_MODE=reader` | 从共享存储读取图，拒绝图数据变更 |
| `GRAPHDB_COORD_MODE=s3cas` | 默认使用对象存储条件写发布控制状态 |
| `GRAPHDB_COORD_MODE=embedded` | 单实例持有协调器，本地协调状态需使用持久卷 |
| `GRAPHDB_COORD_MODE=remote` | 使用独立协调服务，每个 Raft 成员使用独立的持久目录 |

[生产模板](deploy/production/README.md) · [控制台](docs/management-ui.zh-CN.md) · [SDK](docs/user/sdk.zh-CN.md) · [发布检查](docs/release-checklist.md) · [贡献说明](CONTRIBUTING.md) · [安全说明](SECURITY.md) · [Apache 2.0](LICENSE)
