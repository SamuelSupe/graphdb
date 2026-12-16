# GGraphDB 3.2.1 用户指南

[English](README.md) · [OpenAPI](../openapi.yaml) · [版本兼容性](../naming-and-compatibility.zh-CN.md)

GGraphDB 将租户的属性图、提交、快照、索引和采集 WAL 保存在 S3 兼容对象存储中。
可先用临时内存服务或本地 Compose 部署体验 HTTP API。

## 按目标选择指南

| 目标 | 阅读入口 |
| --- | --- |
| 创建租户、提交一条关系并查询起点实体 | [快速上手](quickstart.zh-CN.md) |
| 安装程序、连接 S3 或从较早的 3.x 版本升级 | [发行版部署](release-deployment.zh-CN.md) |
| 评估 S3 请求量、带宽和写入积压 | [S3 性能调优与上线检查](s3-performance.zh-CN.md) |
| 检查运行状态、图数据和租户任务 | [管理控制台](../management-ui.zh-CN.md) |
| 在客户端轮询批次状态、流式读取 | [Go 和 Python SDK](sdk.zh-CN.md) |
| 查询操作和响应字段 | [OpenAPI](../openapi.yaml) |
| 尝试更丰富的数据集 | [CMDB 提交](../../examples/commit-cmdb.json) · [采集批次](../../examples/ingest-cmdb.json) · [最短路径](../../examples/query-cmdb-shortest-path.json) |

## HTTP 约定

### 监听器与角色

以下地址对应默认 [Compose 配置](../../docker-compose.yml)。只运行一个 `all`
实例时，将三个地址都设为该实例的地址。

```sh
export WRITER=http://127.0.0.1:8080
export READER=http://127.0.0.1:8082
export BASE=http://127.0.0.1:8080
```

将变更请求发给 `all` 或 `writer` 实例。`reader` 可处理查询，拒绝图数据变更。
配置了 `GRAPHDB_ADMIN_ADDR` 时，创建租户、查看诊断等管理操作请使用管理监听器。

### 租户与请求头

数据请求通过请求头选择租户。使用 JSON 请求体时还需指定内容类型。

```http
X-Tenant-ID: demo
Content-Type: application/json
```

### 写入并读取版本

1. 在 `POST /v1/commits` 的 JSON 请求体中填写 `idempotency_key`。
   重试时保持请求内容和幂等键一致。记录返回的 `version` 和 `data_hash`。
2. 对于 `POST /v1/ingest/batches`，HTTP 202 表示 WAL 已接收批次。
   在写入端带相同租户头轮询 `status_url`。状态为 `committed` 后，
   读取 `result.version` 并检查单条失败项。收到 HTTP 207 时也要逐项检查结果。
3. 后续读取使用已提交的版本作为 `min_version`。如果只读实例暂时无法满足该要求，
   请检查 `reader_not_fresh` 和重试提示。

如果写入节点持久化批次并返回 202 后停机，新节点在接管 WAL 流之前可能暂时
对该批次返回 404。保留原批次 ID、请求内容和幂等键，[在限定时间内退避轮询](sdk.zh-CN.md#重试建议)。
回执过期并被回收后，重发可能产生一次新写入。

### 读取新鲜度

| 位置 | 参数 |
| --- | --- |
| 查询 JSON 请求体 | `min_version`、`allow_stale` |
| URL 查询参数 | `?min_version=123&allow_stale=true` |
| HTTP 请求头 | `X-GraphDB-Min-Version`、`X-GraphDB-Allow-Stale` |

`allow_stale=true` 允许读取较旧的可见版本，仍会遵守显式设置的版本下限。
完成快速上手后，可在包含 `demo` 租户的服务上执行以下命令，查看保留的图版本。

```sh
curl -fsS "$BASE/v1/history?limit=10" -H 'X-Tenant-ID: demo'
curl -fsS "$BASE/v1/graph/at?version=1" -H 'X-Tenant-ID: demo'
```

历史列表展示保留的版本元数据。重建图还需要相应的底层对象。可通过租户配置
`maintenance.retain_history_window_seconds` 设置历史保留窗口。
通过 `POST /v1/tenants/{tenant_id}/branch-at` 创建的图分支拥有独立的版本序列。
请使用未占用的目标租户名，版本为 0 的现有租户也已占用名称。若分支创建中断，
再次请求时须保持源租户、版本、图内容和目标租户一致。

## 检查运行状态

通过 `/v1/readiness` 查看依赖项和 WAL 状态。管理接口 `/v1/ops/dr/probe` 用于检查
可恢复性，即使收到 HTTP 200 也要检查 `healthy` 字段。`/v1/ops/cost` 提供当前进程的
对象操作次数、字节数、租约争用和缓存计数，未按云厂商价格计算费用。

调用 `GET /v1/tenant-usage` 时，即使收到 HTTP 200 也要检查 `stale` 和 `checked_at`。
如果已过期的上次样本包含至少 1,000 个对象，前台请求最多等待一分钟刷新。
超时后接口会返回上次样本并标记 `stale` 为 `true`。首次扫描没有可回退的样本。

## 历史版本

[2.8.1 用户指南](https://github.com/SamuelSupe/graphdb/blob/v2.8.1/docs/user/README.zh-CN.md)
保留本地磁盘、副本和路由操作流程。标注 2.x 的页面仅供历史版本参考，
本分支请优先使用上面的 3.2.1 指南。
