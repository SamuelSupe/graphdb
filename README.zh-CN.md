# GGraphDB 3.0

**纯对象存储云原生多租户属性图数据库，内置中英文管理控制台。**

> **版本轨道说明**：`3.0` 为纯对象存储云原生架构分支（分支 `3.0`，Go 模块 `github.com/SamuelSupe/graphdb/v3`）。`main` 分支上的 `2.x` 系列继续作为主版本（`Latest` Release）。

[English](README.md) · [整体架构](docs/architecture.md) · [OpenAPI](docs/openapi.yaml)

管理实体、关系与来源治理，通过 JSON DSL 或 GraphQL 查询图数据。**GGraphDB 3.0** 将所有图快照、提交记录、Parquet 派生索引、单写者租约（`WriterLease`）以及 Group-Commit 采集 WAL 段持久化在 **S3 兼容对象存储**（AWS S3、Cloudflare R2、GCS、MinIO、RustFS、Ceph RGW）上，并支持 **S3 条件写（`s3cas`）** 或 **自研双模控制面协调器（`embedded` / 3 节点 Raft `remote`）**，在热路径免 S3 CAS 依赖的同时提供完整 S3 归档与冷灾备重建能力。

[快速启动](#启动) · [写入与查询](#写入与查询) · [无状态角色分离](#无状态角色分离) · [架构要点](#架构要点)

## 3.0.0 核心特性

- **纯对象存储持久化引擎（`GRAPHDB_STORAGE=s3`）**：不可变 Parquet 提交、分片快照与派生索引直接存储于 S3，支持通过对象存储条件写（`s3cas`）或自研控制面协调器（`embedded`/`remote`）完成原子发布。
- **自研双模控制面协调器（`GRAPHDB_COORD_MODE=embedded|remote|s3cas`）**：内置轻量级 KV/Lease/Watch 协调器并支持 3 节点 Raft 高可用集群（`graphdb coord serve`），消除热路径对 S3 条件写的强依赖，同时后台异步归档控制面对象至 S3 并支持冷灾备一键重建（`graphdb coord rebuild`）。
- **无状态 `all` / `writer` / `reader` 角色分离（`GRAPHDB_MODE`）**：`reader` 节点无状态横向弹性扩容并支持 Watch 驱动的多级缓存实时失效；`writer`（或 `all`）节点基于 `WriterLease` TTL + `FenceEpoch` 实现每租户单写者隔离、后台自动续租、优雅停机零等待释放与故障自动接管。
- **零本地持久盘的对象存储 Group-Commit WAL（`GRAPHDB_INGEST_MODE=wal`）**：在内存自适应微批窗口内将并发请求合并为带 CRC32 校验帧与 `fenceEpoch` 围栏的不可变 S3 WAL 段对象，持久化成功后返回 HTTP `202`，后台按租户 FIFO 异步刷入图版本、折叠带代次水位的检查点，并自动接管崩溃节点的孤儿 WAL 流。
- **HTTP `Range` + `If-Match` 按需随机读取 Parquet**：预取末尾 256 KiB Parquet Footer，按列裁剪和行组统计仅拉取命中的数据块，内置预分配行数预算防 OOM 校验，配合 16 块 LRU 缓存与可选容器临时盘/内存盘缓存（`GRAPHDB_READER_INDEX_CACHE_DIR`）。
- **面向无状态读节点的宽限期 GC（`GRAPHDB_GC_GRACE_PERIOD`）**：结合持久化 Parquet 读节点心跳水位线与最小对象存活宽限期（默认 `5m`），彻底消除共享对象存储上根指针切换瞬间的并发读 `404`。

| 领域 | 3.0.0 提供的能力 |
| --- | --- |
| 管理 UI | `/ui/` 内嵌英文／简体中文控制台，无需独立前端服务 |
| 图写入与来源治理 | 原子条件实体变更、身份键自动合并、来源优先级、幂等回执与采集游标 |
| 图查询 | JSON DSL 与 GraphQL：匹配、路径模式、去重邻居分页与计数、遍历、影响分析、最短路径、流式输出 |
| 主存储后端 | S3 兼容对象存储（`s3`）+ 内存后端（`memory`，用于开发与单元测试） |
| 分布式协调 | `s3cas` 对象存储 CAS 租约，或自研 `embedded` / 3 节点 Raft `remote` 协调器 + S3 灾备重建 |
| 采集 WAL | `direct` 同步提交或零本地持久盘的 `wal` 对象存储 Group-Commit 段日志 |
| 云原生部署 | 无状态 `all`、`writer`、`reader` 容器，原生适配 Kubernetes、ECS、Cloud Run 与 Compose |

## 启动

### 1. 使用 Docker Compose 启动（MinIO + 无状态 Writer 与 Reader）

```sh
docker compose up -d --build
```

默认编排自动启动 S3 兼容的 `minio` 存储桶，以及零本地数据卷的 `graphdb-writer`（`:8080`，`GRAPHDB_INGEST_MODE=wal`）和 `graphdb-reader`（`:8082`，`GRAPHDB_MODE=reader`）。

<details>
<summary>直接运行二进制连接任意 S3 对象存储</summary>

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

本地快速体验或无 S3 环境测试可使用 `GRAPHDB_STORAGE=memory bin/graphdb serve`。

</details>

### 2. 打开控制台

访问 **[http://127.0.0.1:8080/ui/](http://127.0.0.1:8080/ui/)**。顶部选择租户，侧栏底部切换中英文语言。

### 3. 检查存活与对象存储就绪状态

```sh
curl -fsS http://127.0.0.1:8080/v1/health
curl -fsS http://127.0.0.1:8080/v1/ready
```

## 写入与查询

### 1. 创建租户

```sh
curl -fsS -X POST http://127.0.0.1:8080/v1/tenants \
  -H 'Content-Type: application/json' \
  -d '{"tenant_id":"demo","name":"Demo"}'
```

### 2. 写入示例图数据

```sh
curl -fsS -X POST http://127.0.0.1:8080/v1/commits \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-commit-001' \
  --data @examples/commit.json
```

### 3. 使用 JSON DSL 查询（可发往 Writer 或无状态 Reader）

```sh
curl -fsS -X POST http://127.0.0.1:8080/v1/query \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  --data @examples/query-match.json
```

| 契约 | 含义 |
| --- | --- |
| `X-Tenant-ID` | 指定数据 API 操作的租户 |
| `version` | 无状态读节点需要写后读一致性时，将写入返回的 `version` 作为 `min_version` 传入 |
| `data_hash` | 提交图摘要，标识为 `sha256-shards-v2:<hex>` |
| WAL 受理 | `GRAPHDB_INGEST_MODE=wal` 将微批段条件写入 S3 后返回 HTTP `202`；`Prefer: wait=committed` 等待图版本发布 |

## 无状态角色分离

| 角色 (`GRAPHDB_MODE`) | 职责 | 扩缩容模型 |
| --- | --- | --- |
| `all` | 同时服务读写请求、自动续租 `WriterLease`、异步刷写 S3 WAL 并执行后台压实与 GC | 单服务极简部署，或按租户一致性哈希路由的主备部署 |
| `writer` | 专职写入、WAL 接入、异步任务、压实与 GC；自动接管过期租约与孤儿 WAL 流 | 每租户同一时刻单活跃 Writer（由对象 CAS 租约保护），无状态热备故障接管 |
| `reader` | 纯只读查询／GraphQL／流式节点（写接口返回 `405`）；上报读心跳并可利用内存或容器临时 SSD 缓存 Parquet 页 | 面向读吞吐无状态水平弹性扩缩容（`1..N` 副本） |

## 架构要点

完整对象键布局、`WriterLease` CAS 选主与脑裂防护、对象存储 Group-Commit WAL、HTTP `Range` 随机读 Parquet 与宽限期 GC 设计见 [整体架构](docs/architecture.md)。

## 开发

所有构建、静态检查与测试均在 OrbStack Linux 环境中执行：

| 检查 | 命令 |
| --- | --- |
| 单元与集成测试 | `go test ./...` |
| 并发竞态检测 | `go test -race ./internal/... ./sdk/go/...` |
| 静态分析 | `go vet ./...` |
| Python SDK 测试 | `pytest sdk/python` |

[贡献指南](CONTRIBUTING.md) · [安全说明](SECURITY.md)

GGraphDB 采用 [Apache License 2.0](LICENSE) 开源许可证。
