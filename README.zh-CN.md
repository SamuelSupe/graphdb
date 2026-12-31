# GGraphDB

**多租户属性图数据库，内置中英文管理控制台。**

[English](README.md) · [官网](https://samuelsupe.github.io/graphdb/zh/) · [帮助中心](https://samuelsupe.github.io/graphdb/zh/docs/) · [下载稳定版](https://github.com/SamuelSupe/graphdb/releases/tag/v2.9.0) · [文档中心](docs/README.zh-CN.md) · [发行说明](release/local-disk.md)

管理实体、关系与来源治理，通过 JSON DSL 或 GraphQL 查询图数据。从一个进程、
一块本地磁盘开始；需要高可用时增加独立 Raft 副本，需要横向扩展时使用租户分片。
运行时无需对象存储或 PostgreSQL；S3 兼容存储可用于可选的快照备份。

[快速启动](#启动) · [写入与查询](#写入与查询) · [选择部署](#部署方式) · [验证范围](#验证与限制)

## 发行版本

**[2.9.0](https://github.com/SamuelSupe/graphdb/releases/tag/v2.9.0)** 全面泛化运行时配置、CMDB/Kodo 领域预设、查询/缓存/Router 上限、Raft/分片拓扑、可观测性/备份参数及 HTTP 安全策略（管理鉴权默认 fail-closed、多令牌轮换、CORS 与 `/v1/capabilities`），新增动态类型化 GraphQL 与双向去重邻居查询，并以结构化哨兵错误替换跨层错误字符串匹配。

**[2.8.3](https://github.com/SamuelSupe/graphdb/releases/tag/v2.8.3)** 升级 Go 依赖清零全部 39 个 Trivy CVE，将发行构建工具链升级至 Go 1.27.5，并对存储、Parquet/编解码、目录锁、备份、HTTP/控制台、查询、Raft、分片、分区 WAL、Go/Python SDK 与运维工具脚本完成安全、正确性与稳定性加固。

**[2.8.2](https://github.com/SamuelSupe/graphdb/releases/tag/v2.8.2)** 减少[去重邻居查询](docs/distinct-neighbors.md)首次读页和解码的开销。后台索引重试会跳过已追平的版本，冷回放前先申请维护内存。单机租户清空修复了并发清理回执和中途退出后同名重建的问题。

**[2.8.1](https://github.com/SamuelSupe/graphdb/releases/tag/v2.8.1)** 新增条件实体更新与删除、[去重邻居分页与计数](docs/distinct-neighbors.md)、后台 WAL 检查点，并默认以平铺路径写入新的 Parquet 索引。单机成功采集批次回执默认[保留 12 小时](docs/user/write-ingest.zh-CN.md#成功批次回执的保留期)。

2.8.1 使用已存储的图摘要校验历史提交重放，使升级后的新写入能够保留旧实体和边的来源信息。[数据兼容性与 Raft 协议 15](docs/naming-and-compatibility.zh-CN.md#raft-协议与升级)

**[2.7.8](https://github.com/SamuelSupe/graphdb/releases/tag/v2.7.8)** 减少冷图读取时的解码争用，并将大型 direct 写入后的索引更新移至有界后台队列。

**[2.7.6](https://github.com/SamuelSupe/graphdb/releases/tag/v2.7.6)** 缩短单机 WAL 批次等待，减少查询与扫描开销。并发 direct 写入保留幂等重放与期望版本检查，Router 可刷新迁移后失效的读路由。沿用 2.7.3 数据格式。

**[2.7.3](https://github.com/SamuelSupe/graphdb/releases/tag/v2.7.3)** 改善 Raft 应用与反压、图写入和查询执行，并修复 Go SDK 关闭流时可能阻塞的问题。

**[2.7.2](https://github.com/SamuelSupe/graphdb/releases/tag/v2.7.2)** 修复租户分片集群偶发截断 JSON 和 NDJSON 响应的问题，修正路径排序分页及基于边属性的邻居聚合，并补全大图分片查询的 NDJSON 最终记录。

**[2.7.1](https://github.com/SamuelSupe/graphdb/releases/tag/v2.7.1)** 修复全量重建或增量更新中反向索引目录写入失败后，索引健康检查仍可能显示为 `ready` 的问题。

**[2.7.0](https://github.com/SamuelSupe/graphdb/releases/tag/v2.7.0)** 收敛核心存储、WAL、备份与查询 IR 子系统，新增 Raft ReadIndex、内联快照传输、压缩后 Raft 日志尾保留索引及分片 COW 邻接/分区映射，扩展 Raft 协议支持至 1–14（默认仍为协议 1），并完成全链路稳定性、持久化、锁序、查询、HTTP 与 SDK 加固。

**[2.6.5](https://github.com/SamuelSupe/graphdb/releases/tag/v2.6.5)** 修复并发写入期间本地磁盘 GC 失败的问题，并在分片 GC 恢复时保留已完成的进度。Prometheus 可采集中断的 HTTP 响应流数量，Go 和 Python SDK 可识别未完整返回的结果。

**[2.6.1](https://github.com/SamuelSupe/graphdb/releases/tag/v2.6.1)** 修复 Raft 维护取消读请求时可能出现的 502。尚未开始响应的读取会收到完整、可重试的 HTTP 503。已经开始写入的流式响应仍有写入时限。

**[2.6.0](https://github.com/SamuelSupe/graphdb/releases/tag/v2.6.0)** 支持显式启用大图分片和分片 WAL，默认 Raft 协议为 1。协议 12 需在 home group 显式激活。配置和升级限制见[启用及升级说明](docs/partition-wal-ingestion.zh-CN.md#显式启用与升级)，实测和使用边界见[2.6.0 持续写入验证](https://github.com/SamuelSupe/graphdb/blob/v2.6.0/release/local-disk.md#持续写入验证)。

**[2.5.1](https://github.com/SamuelSupe/graphdb/releases/tag/v2.5.1)** 在单机 Compose 中默认启用持久化 WAL 异步接入，并将超出合并预算的索引增量分段追平。发行二进制使用 **Go 1.27.5**。

| 领域 | 2.9.0 提供的能力 |
| --- | --- |
| 管理 UI | `/ui/` 内嵌英文／简体中文控制台，无需独立前端服务 |
| 日常操作 | 图表概览、结构化表单与详情、查询工作台、数据接入和维护 |
| 大量租户 | 服务端租户 ID 搜索，租户切换和集群归属使用有界分页 |
| 图写入与查询 | 原子条件实体变更、双向去重邻居分页与计数、动态类型化 GraphQL、支持新鲜度约束的类型目录读取 |
| 本地存储 | 新 Parquet 索引使用平铺路径、后台 WAL 检查点、可配置 GC/WAL 预算、可续跑的索引与空目录回收 |
| 稳定性 | 回执持久发布、WAL 重放、manifest 保护、ReadIndex 线性一致读、管理路由 fail-closed 鉴权与令牌轮换 |
| 部署 | 单机 direct/WAL、1/3/5/7 节点独立 Raft 副本、按租户分片的 Raft 组，可选启用大图分片和分片 WAL |

验证证据见[发布验收](docs/release-checklist.md#290-qualification)，兼容规则见[版本边界](docs/naming-and-compatibility.zh-CN.md)。

## 启动

### 1. 运行服务

在仓库根目录执行，Go 版本以 [go.mod](go.mod) 为准：

```sh
go build -o bin/graphdb ./cmd/graphdb
GRAPHDB_DATA_DIR=./.graphdb bin/graphdb serve
```

使用预编译程序时，按[发行版部署](docs/user/release-deployment.zh-CN.md)下载并校验。

<details>
<summary>使用容器启动</summary>

在仓库根目录执行。单机 Compose 包含一个服务和一个持久化卷。采集批次先写入本地 WAL，fsync 后返回 HTTP 202。需要无 WAL 的同步接入时设置 `GRAPHDB_INGEST_MODE=direct`，需要等待 WAL 批次终态时发送 `Prefer: wait=committed`。

```sh
docker compose up -d --build
```

</details>

### 2. 打开控制台

访问 **[http://127.0.0.1:8080/ui/](http://127.0.0.1:8080/ui/)**。顶部选择租户，
侧栏底部切换语言。分离监听器时使用管理端口，详见[控制台指南](docs/management-ui.zh-CN.md)。

### 3. 检查服务

在另一个终端执行：

```sh
curl -fsS http://127.0.0.1:8080/v1/health
```

Health 检查进程存活。接入生产流量前，执行[就绪检查](docs/local-disk.zh-CN.md#就绪与内存预算)。

## 写入与查询

保持服务运行，在仓库根目录执行以下命令，以便正确读取[示例文件](examples/)。
这些示例使用默认的合并监听器。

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

### 3. 使用 JSON DSL 查询

```sh
curl -fsS -X POST http://127.0.0.1:8080/v1/query \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  --data @examples/query-match.json
```

GraphQL 的完整示例见 [GraphQL 指南](docs/graphql.zh-CN.md)。控制台查询工作台
也支持表格、JSON 和关系图结果视图。

| 契约 | 含义 |
| --- | --- |
| `X-Tenant-ID` | 指定数据 API 操作的租户 |
| `version` | 查询必须观察某次写入时，将写入响应的版本作为 `min_version` |
| `data_hash` | 提交摘要，算法标识为 `sha256-shards-v2:<hex>` |
| WAL 受理 | `GRAPHDB_INGEST_MODE=wal` 启用 WAL；HTTP 202 表示受理，`Prefer: wait=committed` 等待终态结果 |

## 核心能力

| 使用场景 | 支持的操作 |
| --- | --- |
| 建模与治理 | 实体／关系类型、字段约束、身份键、来源优先级、幂等写入和采集游标 |
| 查询 | 匹配、路径模式、邻居、遍历、影响分析、最短路径、聚合、分页和流式查询 |
| 存储与接入 | direct 提交、持久化 WAL、Parquet 提交、快照和持久化索引 |
| 运维 | 导入导出、保存查询、租户生命周期、备份恢复、修复、压实、GC 和持久化任务 |
| 集成与观测 | Go/Python SDK、Prometheus 指标、JSON 日志和可选 OTLP 链路 |
| 正确性 | 恢复来源默认隔离、浏览器写入保护、版本游标与可取消 WAL 等待 |

## 部署方式

| 部署 | 适用需求 | 从这里开始 |
| --- | --- | --- |
| 单机 | 一个进程，同步持久化本地 direct/WAL 写入 | [本地磁盘指南](docs/local-disk.zh-CN.md) · [Compose](docker-compose.yml) |
| Raft | 多数派持久化与 Leader 接管；每个副本在独立磁盘保留完整数据 | [三副本指南](docs/raft-ha.zh-CN.md) · [Compose](docker-compose.raft.yml) |
| 分片 Raft | 独立目录组／数据分片、租户归属与显式迁移 | [分片指南](docs/sharding.zh-CN.md) · [Compose](docker-compose.sharded.yml) |

三种部署均支持 direct 和 WAL。单机不设置 `GRAPHDB_RAFT_*`；Raft 必须完整配置
节点参数；分片增加目录组／数据分片角色及 `serve-router`。独立部署使用不同端口和目录。

**目录独占。** 每个数据目录只能由一个进程使用。对该目录执行离线 CLI 前必须停止
服务，在线管理使用 HTTP API。支持 Linux/macOS 本地文件系统；不支持独立读写进程
或共享网络文件系统。

**升级与恢复。** 单机 2.0/2.1/2.2 停止旧进程后可沿用原目录。Raft 副本目录不能
通过删除配置切换成单机，单机数据也不能直接作为副本。跨部署迁移使用 API 导入或
备份恢复到新目录。Raft 升级遵循[已验收的滚动窗口](docs/raft-rolling-upgrade.zh-CN.md)。不提供 1.x 迁移。

**备份与访问。** 单机支持内置 S3 调度，Raft 使用外部调度调用集群备份 API。
[自动备份 worker](docs/backup-automation.zh-CN.md)为两者提供重试、核验、隔离演练
及 Compose/systemd 示例。对外开放前，在[网关](docs/security-deployment.zh-CN.md)
配置认证、租户授权和 TLS。

## 验证与限制

开发阶段覆盖了复用图文件、首次建回执库和 WAL 重放时的虚拟机断电恢复。断电场景见 [2.5.0 验证记录](https://github.com/SamuelSupe/graphdb/blob/v2.7.2/docs/validation-v2.5.0.md)，本版资格见标签门禁和包内证据。

在同机直接 HTTP 重复写入 16,000 项字符串数组的三次采样中，`append_unique` 中位耗时从 v2.4.3 的约 **4.25 秒降至 7 毫秒**。这是局部回归对照，不代表生产吞吐、整体写入 P99 或容量保证；[历史长尾记录](https://github.com/SamuelSupe/graphdb/blob/v2.7.2/docs/performance-tail-validation-2026-10-20.zh-CN.md)仍需参考。

**升级边界。** 单机在启用打包回执前持久化本地目录格式 v2。请保留升级前的完整运行状态备份，回退时恢复到独立目录。Raft 默认使用协议 1。详见[版本边界](docs/naming-and-compatibility.zh-CN.md)。跨宿主机可靠性、日级稳定性和生产容量仍未验收。

<details>
<summary>存储与发布设计</summary>

先同步数据文件，再发布 manifest/catalog。四个有界工作线程按文件、字节和时间
预算合并目录同步；Parquet 随机读取选择列和行组；有界缓存随本地发布失效。
GC 保护活跃读视图，破坏性的生命周期操作等待读视图结束。

Raft 在协议允许时把维护准备移出应用屏障，仅暂停维护租户的冲突写入；控制消息
使用独立有界队列，迁移按块落盘。发布、图解码和回滚仍消耗资源。详见[整体架构](docs/architecture.md)。

</details>

## 文档与验证

| 我想要…… | 阅读入口 |
| --- | --- |
| 浏览全部指南 | [文档中心](docs/README.zh-CN.md) · [用户指南](docs/user/README.zh-CN.md) |
| 使用控制台 | [管理 UI](docs/management-ui.zh-CN.md) |
| 编写查询或客户端 | [查询能力](docs/query_capabilities.md) · [GraphQL](docs/graphql.zh-CN.md) · [OpenAPI](docs/openapi.yaml) · [Go SDK](sdk/go/graphdb/README.md) · [Python SDK](sdk/python/README.md) |
| 维护服务 | [产品运维](docs/product-operations.zh-CN.md) · [Raft 运维](docs/raft-operations.zh-CN.md) · [诊断指标](docs/diagnostics-metrics.zh-CN.md) |
| 核对发行证据 | [2.9.0 发布验收](docs/release-checklist.md#290-qualification) · [兼容规则](docs/naming-and-compatibility.zh-CN.md) |

用户指南与控制台文档提供中英文版本；部分集群运维专题目前仅有中文。

## 开发

后端运行验证使用 OrbStack Linux，并将数据库数据放在 Linux 本地卷。

| 检查 | 命令 |
| --- | --- |
| 单元测试 | `go test -mod=readonly ./...` |
| 静态分析 | `go vet -mod=readonly ./...` |
| 完整静态发行门禁 | `RELEASE_GATE_VERIFY_ONLY=1 scripts/release_gate.sh` |
| 运行集成验证 | `RELEASE_GATE_SKIP_STATIC=1 scripts/release_gate.sh` |
| 三十分钟维护长测 | `GRAPHDB_GATE_SOAK=1 RELEASE_GATE_SKIP_STATIC=1 scripts/release_gate.sh` |

运行门禁覆盖 direct/WAL、图 API、维护和重启一致性。脚本只管理自己创建的进程，
在输出目录保留验证证据。

[贡献指南](CONTRIBUTING.md) · [安全说明](SECURITY.md)

GGraphDB 采用 [Apache License 2.0](LICENSE) 开源许可证。
