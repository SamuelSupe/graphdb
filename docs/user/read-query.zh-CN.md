# 读取与查询

本文保留了 2.x 本地磁盘版示例，并补充 **3.2.1** 的时间分组与索引扫描预算规则。3.x 对象存储版的配置和接口请参照[部署指南](release-deployment.zh-CN.md)和 [OpenAPI](../openapi.yaml)。

[English](read-query.md)

查询 API 用于图遍历和过滤读取；运维抽取使用 scan/export API，详见
[扫描与导出](scan-export.zh-CN.md)。

## 实体查询

```sh
curl -sS "$READER/v1/entities/host:aws:i-001?min_version=12" \
  -H 'X-Tenant-ID: demo'
```

成功返回实体对象，不存在时返回 `404`。

## JSON Query DSL

入口：

- `POST /v1/query`
- `POST /v1/query/stream`

支持的 `op`：

- `match`
- `pattern`
- `neighbors`
- `traverse`
- `impact`
- `shortest_path`
- `explain`
- `profile`

示例：

```json
{
  "op": "match",
  "kind": "host",
  "where": [
    {"field": "hostname", "op": "prefix", "value": "app-"},
    {"field": "region", "op": "in", "value": ["us-east-1", "eu-west-1"]}
  ],
  "project": ["id", "hostname", "region"],
  "sort": [{"field": "hostname"}],
  "limit": 100,
  "timeout_ms": 3000,
  "cost_limit": 100000
}
```

响应：

```json
{
  "version": 12,
  "results": [],
  "next_cursor": "",
  "stats": {"scanned": 0, "visited": 0, "returned": 0, "cost": 0}
}
```

完整 JSON DSL 见 [query_capabilities.md](../query_capabilities.md)。

## GraphQL

GraphQL 接收标准 document 和 `QueryRequest` 变量：

```sh
curl -sS -X POST "$READER/v1/query/graphql" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d '{
    "query":"query Find($request: QueryRequest!) { graph(request: $request) { version results stats nextCursor } }",
    "operationName":"Find",
    "variables":{"request":{"op":"match","kind":"host","limit":100}}
  }'
```

schema、响应 envelope、错误、fragment 和当前边界见
[graphql.zh-CN.md](../graphql.zh-CN.md)。

## 旧文本 DSL

1.0 `FIND`/`MATCH` 文本 DSL 会编译为 JSON DSL。它过去使用的 `GQL` 名称
已经弃用；该入口不是 GraphQL。

```sql
FIND host
WHERE hostname PREFIX "app-" AND region IN ["us-east-1", "eu-west-1"]
PROJECT id, hostname, region
ORDER BY hostname ASC
LIMIT 100
```

HTTP：

```sh
curl -sS -X POST "$READER/v1/query/gql" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: text/plain' \
  --data-binary @query.gql
```

CLI：

```sh
go run ./cmd/graphdb gql demo query.gql
```

兼容语法见 [gql.md](../gql.md)。

## 图操作

有界图模式（本例精确匹配两步）：

```json
{
  "op": "pattern",
  "kind": "document",
  "where": [{"field": "labels", "op": "contains", "value": "article"}],
  "path": {
    "steps": [
      {
        "direction": "out",
        "relation_types": ["cites"],
        "node_kinds": ["document"],
        "where": [{"field": "status", "op": "eq", "value": "published"}]
      },
      {
        "direction": "in",
        "relation_types": ["authored_by"],
        "node_kinds": ["person"]
      }
    ]
  },
  "limit": 20
}
```

`pattern` 必须包含 1 到 8 步，返回精确满足该步数的完整路径。每一步可以
独立限制方向、关系类型、目标实体类型/属性和边属性；不支持无界重复、变量
绑定、可选模式或 join。

`pattern` 的 `path.max_paths` 限制所有分页累计返回的排序结果数，聚合涵盖全部匹配路径。
`traverse` 和 `impact` 的正数 `path.max_paths` 按默认路径顺序限定参与排序和聚合的匹配集合，翻页时沿用同一集合。

邻居：

```json
{
  "op": "neighbors",
  "id": "service:api",
  "direction": "out",
  "relation_type": "runs_on",
  "limit": 50
}
```

`neighbors` 的排序、分组和聚合优先使用邻居实体的同名字段。实体没有该字段时，
使用 `weight` 或 `relation_type` 等边字段。用 `fields.*` 或 `identity.*` 可明确引用实体字段。

遍历：

```json
{
  "op": "traverse",
  "id": "service:api",
  "direction": "out",
  "relation_types": ["depends_on", "runs_on"],
  "depth": 3,
  "path": {
    "end_kind": "database",
    "max_paths": 100
  },
  "limit": 100
}
```

影响分析：

```json
{
  "op": "impact",
  "id": "database:orders",
  "depth": 4,
  "path": {"end_kind": "service"},
  "limit": 100
}
```

最短路径：

```json
{
  "op": "shortest_path",
  "id": "service:checkout",
  "target_id": "database:orders",
  "direction": "out",
  "depth": 6
}
```

当索引 catalog 与可见图版本一致时，持久化正向和反向邻接 shard 让 lazy
read 可以执行 `out`、`in`、`both` 三种方向，而不必加载整张图。

对已物化的图，无逐步约束的常规方向最短路径可以从起点和终点同时搜索。多条路径等长时，仍按原遍历顺序选择结果。

## 过滤、投影、排序和聚合

支持：

- `eq`、`neq`、`in`
- `gt`、`gte`、`lt`、`lte`
- `exists`
- `prefix`、`contains`、`fuzzy`
- 使用 `and`、`or`、`not` 的 `where_expr`
- 路径/邻居边过滤的 `edge_where` 和 `edge_where_expr`

投影可以减少返回字段：

```json
"project": ["id", "kind", "hostname", "fields.owner"]
```

聚合：

```json
"aggregate": [
  {"op": "count"},
  {"name": "avg_cpu", "op": "avg", "field": "cpu"},
  {"name": "by_region", "op": "count_by", "field": "region"}
]
```

分组：

```json
"group_by": ["region"]
```

## 分页

使用 `limit` 和 `next_cursor`：

```sh
curl -sS -X POST "$READER/v1/query" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d '{"op":"match","kind":"host","limit":100}'
```

下一页提交带有返回 cursor 的相同查询：

```json
{"op":"match","kind":"host","limit":100,"cursor":"..."}
```

cursor 绑定查询结构，使用不同查询复用 cursor 会被拒绝，但图版本变化本身
不会使 cursor 失效。每页读取该次请求选定的图版本；跨提交分页不保证快照
一致性，数据变化可能导致漏项或重复。如果 cursor 指向的记录已不存在或
不再匹配查询，仍会拒绝继续分页。无显式排序的 match cursor 还会绑定内部
扫描顺序，客户端必须将 cursor 视为不透明值。

## 流式查询

使用 `POST /v1/query/stream` 或 `POST /v1/query/gql/stream` 获取
NDJSON。响应依次输出 meta 行、结果行和最终 done 行。
读取响应体出错或缺少最终 done 行时，应将结果视为不完整。
用最终行的 `next_cursor` 继续翻页。最终行也包含统计，以及查询请求的聚合、分组和分析结果。

普通 JSON 查询应读完整个 HTTP 响应体，再将其解析为一个 JSON 文档。

需要独占读状态的 Raft 维护操作会等待最多 1 秒，让在途读取结束，之后取消仍未结束的读取。POST 查询转发失败遵循读取错误契约。

## Explain 与 Profile

```json
{"op":"explain","target_op":"match","kind":"host","where":[{"field":"hostname","op":"eq","value":"app-01"}]}
```

```json
{"op":"profile","target_op":"match","kind":"host","where":[{"field":"region","op":"eq","value":"us-east-1"}]}
```

普通查询也可以设置 `profile=true`，返回计划和算子耗时。

## 保存的查询

保存：

```sh
curl -sS -X POST "$WRITER/v1/query/templates" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d @examples/query-template-hosts.json
```

列出：

```sh
curl -sS "$READER/v1/query/templates" -H 'X-Tenant-ID: demo'
```

执行：

```sh
curl -sS -X POST "$READER/v1/query/templates/hosts-by-region/run" \
  -H 'X-Tenant-ID: demo'
```

## 运行中查询控制

列出当前进程查询：

```sh
curl -sS "$READER/v1/queries/running" -H 'X-Tenant-ID: demo'
```

取消：

```sh
curl -sS -X DELETE "$READER/v1/queries/running/<query-id>" \
  -H 'X-Tenant-ID: demo'
```

时间元字段 `created_at` / `updated_at` 支持 RFC3339/Nano、`YYYY-MM-DD`（UTC 零点）
和整数 Unix 毫秒；非法值返回 `invalid_query`，包含 `neq`、`in`。范围／前缀保持实际值的大小写语义。
按时间元字段分组时，`having` 比较实际时间点，保留纳秒精度。分组键仍以 UTC 字符串返回。
扫描内存字段索引时，分页和聚合查询都会把检查过的索引键计入扫描量和查询成本。
`any`、数组、对象字段以及缺少图 schema 的冷 catalog 必要时回退实体扫描。加载图后，
能够由 schema 或实际值证明标量覆盖时可使用索引。`-0` 与 `0` 使用相同索引键，并兼容读取旧的负零键。

无排序字段索引分页在 JSON 和流式接口中均从游标定位并合并不可变 postings，解码缓存有容量上限。物化图的 neighbors 分页复用有序邻接视图；首次构建计入原始边扫描成本，后续页只计入实际访问候选。显式排序／聚合及 legacy 游标仍可能处理更多数据，并受查询成本限制。

路径结果的 sort/group_by/aggregate 字段取终点实体；length/depth、end_id仍保留路径含义。默认路径身份顺序及旧游标编码不变。timeout_ms=0仍表示不设超时，超出 Go duration 范围的数值会被拒绝；混合数字/文本过滤及 neq 对缺失值的语义不变。无类型字段的标量索引覆盖信息随写入维护，规划不再全图扫描。冷顺序构建不占用全图缓存锁，邻接顺序缓存最多256条/32MiB。旧 shard 分页保留原顺序/游标，在运行时类型索引可用时只检查目标 kind。返回值仍是调用方拥有的副本，原位修改图要求独占所有权。
