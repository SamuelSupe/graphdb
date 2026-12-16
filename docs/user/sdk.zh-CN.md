# Go 与 Python SDK

[English](sdk.md)

GGraphDB 提供基于 HTTP API 的轻量 Go 和 Python SDK。SDK 不导入服务端
`internal` 包，可以安全地 vendoring 到采集器、内部服务和运维工具。

Go 和 Python SDK 均为 `3.3.0`，使用 HTTP `/v1` 接口。两者都支持
direct 模式的终态结果（`200` 或 `207`）、WAL 异步接收（`202`）、
状态轮询、版本检查、前置条件和原子批量写入。

Go SDK 的 `Stream.Close()` 会立即释放响应。需要完整读取 NDJSON 时，
请遍历至 `Next` 返回 `false`，检查 `Err()`，再关闭流。

SDK 覆盖：

- 租户生命周期、S3 快照备份恢复和备份自动化状态/重置；
- 直接 commit、批量 ingest 和 CSV/JSONL 导入；
- 实体类型别名和关系属性 schema；
- source policy 和 tenant config；
- 实体查询、实体/边列表和导出流；
- GraphQL 和 JSON Query DSL；
- saved query 和运行中查询控制；
- task、索引健康/重建、reader freshness、writer lease、审计/修复；
- 带错误码和重试提示的结构化 API 错误。

写入请求发给 `all` 或 `writer` 实例。通过独立 `reader` 读取刚写入的数据时，
在同一租户的读取请求中将已提交的 `version` 作为 `min_version` 传入。
WAL 接收回执尚无已提交版本，请先等待批次结果。SDK 不自动重试结果不确定的变更。

恢复默认只接受同租户备份。私有平台跨租户迁移须显式声明来源，
Python 使用 `restore_tenant("target", backup_key, source_tenant_id="source")`，
Go 使用 `RestoreTenantFromSource(ctx, "target", "source", backupKey, false, false)`。
这些平台请求不带租户头；受限租户调用方无法覆盖来源。见[对象备份](../object-backup.zh-CN.md)。

## 租户分页

Go 使用 `ListTenantPage(ctx, TenantListOptions{Limit: 25, Query: "team"})`；Python
使用 `list_tenants(limit=25, q="team")`。返回匹配总数 `total` 和可选的 `next_cursor`；
保持搜索条件，用最后一条租户 ID 请求下一页。Go 的零 limit 默认 50，服务端接受
1–200 条。原 Go `ListTenants` 和不传分页参数的 Python 调用保持全量行为。搜索匹配
ID，不匹配名称；历史发现需显式启用，会扫描存储对象。分页读取实时数据。

## Go SDK

包：

```go
import graphdb "github.com/SamuelSupe/graphdb/v3/sdk/go/graphdb"
```

创建客户端：

```go
client, err := graphdb.NewClient(
    "https://graphdb.example.com",
    graphdb.WithTenant("demo"),
    graphdb.WithBearerToken(token),
)
if err != nil {
    return err
}
```

[Compose 环境](../../README.zh-CN.md) 默认通过 8080 端口提供写入服务，
通过 8082 端口提供独立读取服务。单个 `all` 实例可共用同一地址。

```go
writer, _ := graphdb.NewClient("http://127.0.0.1:8080", graphdb.WithTenant("demo"))
reader, _ := graphdb.NewClient("http://127.0.0.1:8082", graphdb.WithTenant("demo"))
defer writer.Close()
defer reader.Close()
```

### Go：直接 Commit

```go
result, err := writer.Commit(ctx, graphdb.Mutations{
    UpsertEntityTypes: []graphdb.EntityType{{
        Name: "host",
        Fields: map[string]graphdb.FieldSpec{
            "tags": {Type: "array", MergeStrategy: "append_unique"},
        },
    }},
    UpsertRelationTypes: []graphdb.RelationType{{
        Name: "runs_on", FromKind: "service", ToKind: "host", Directed: true,
    }},
    UpsertEntities: []graphdb.Entity{
        {ID: "host:1", Kind: "host", Labels: []string{"asset"}, Source: "agent", Fields: graphdb.Fields{"hostname": "app-01", "tags": []any{"agent"}}},
        {ID: "service:api", Kind: "service", Source: "manual", Fields: graphdb.Fields{"name": "api"}},
    },
    UpsertEdges: []graphdb.Edge{{
        ID: "collector-edge-1", Type: "runs_on", From: "service:api", To: "host:1",
    }},
}, &graphdb.CommitOptions{IdempotencyKey: "batch-001"})
if err != nil {
    return err
}
fmt.Println(result.Version, result.Skipped, result.Suppressed)
```

使用 `MergeStrategy: "append_unique"` 的数组字段会追加不重复值；加 `!`
强制某次写入替换：

```go
_, err = writer.Commit(ctx, graphdb.Mutations{
    UpsertEntities: []graphdb.Entity{{
        ID: "host:1", Kind: "host",
        Fields: graphdb.Fields{"tags!": []any{"manual"}},
    }},
}, nil)
```

### Go：Ingestion

`Ingest` 是兼容性便利调用：它发送 `Prefer: wait=committed`，无论服务端直接
完成还是先返回 WAL `202`，都等待并返回终态 `IngestResult`。需要版本保护、
条件 mutation 或 all-or-nothing 行为时，在请求中加入事务选项：

```go
expectedVersion := int64(42)
request := graphdb.IngestRequest{
    Source: "aws", CollectorID: "collector-a",
    BatchID: "aws-001", IdempotencyKey: "aws-001", Cursor: "cursor-002",
    ExpectedVersion: &expectedVersion,
    FailureMode: "best_effort",
    Preconditions: []graphdb.IngestPrecondition{
        {ResourceType: "entity", ID: "host:aws:i-001", Op: "exists"},
        {ResourceType: "entity", ID: "host:aws:i-001", Field: "state", Op: "eq", Value: "ready"},
    },
    Items: []graphdb.IngestItem{{
        ExternalID: "i-001",
        Entity: &graphdb.Entity{
            ID: "host:aws:i-001", Kind: "host",
            Fields: graphdb.Fields{"hostname": "app-01"},
        },
    }},
}
result, err := writer.Ingest(ctx, request)
if err != nil {
    return err
}
fmt.Println(result.Version, result.ErrorCode, result.Applied, result.Failed)
```

异步提交使用 `SubmitIngest`。direct 模式在 `Result` 中返回终态结果（`200`
或 `207`），WAL 模式在 `Accepted` 中返回接收回执（`202`）。SDK 优先读取
`status_url`，缺失时使用 HTTP `Location` 响应头。请使用同一个写入客户端
轮询返回的相对地址。

```go
submission, err := writer.SubmitIngest(ctx, request)
if err != nil {
    return err
}
if submission.StatusCode == 202 {
    accepted := submission.Accepted
    status, err := writer.WaitIngest(ctx, accepted.StatusURL, &graphdb.IngestWaitOptions{
        PollInterval: 250 * time.Millisecond,
    })
    if err != nil {
        return err
    }
    if status.State != "committed" || status.Result == nil {
        return fmt.Errorf("ingest %s: %s", status.State, status.LastError)
    }
    fmt.Println(status.Result.Version)
} else {
    fmt.Println(submission.StatusCode, submission.Result.Version)
}
```

需要自行控制轮询时，`GetIngestStatus` 只执行一次状态读取。终态为
`committed` 和 `failed`；中间状态包括 `accepted`、`prepared`、`published`、
`retrying`。`202` 表示 WAL 已接收请求，图版本将在发布后可用。终态条件
失败会在 `IngestResult.ErrorCode` 中返回：`version_conflict`、
`precondition_failed`、`atomic_validation_failed` 或 `atomic_suppressed`。

### Go：Schema 与文件导入

```go
catalog, err := writer.PutRelationSchema(ctx, graphdb.RelationSchema{
    RelationType: "cites",
    Strict: true,
    Fields: map[string]graphdb.FieldSpec{
        "confidence": {Type: "number", Required: true},
    },
})
if err != nil {
    return err
}
fmt.Println(catalog.Revision)

task, err := writer.StartImport(ctx, strings.NewReader(jsonl), graphdb.ImportOptions{
    Format: "jsonl", Source: "knowledge-base", CollectorID: "files",
    BatchSize: 500, OnError: "continue",
})
```

使用 `ListEntityTypes`、`ListRelationSchemas` 和普通 task 方法查看类型元数据、
schema 和导入进度。

### Go：查询

```go
response, err := reader.Query(ctx, graphdb.QueryRequest{
    Op: "match", Kind: "host",
    Where: []graphdb.Filter{{Field: "hostname", Op: "prefix", Value: "app-"}},
    Project: []string{"id", "hostname"},
    Limit: 100,
    MinVersion: result.Version,
})
```

GraphQL：

```go
response, err := reader.GraphQL(ctx, graphdb.GraphQLRequest{
    Query: `query Find($request: QueryRequest!) {
        graph(request: $request) { version results stats }
    }`,
    OperationName: "Find",
    Variables: map[string]any{
        "request": map[string]any{"op": "match", "kind": "host", "limit": 100},
    },
})
```

已弃用的 `GQL` 和 `GQLStream` 方法保留 1.0 `FIND`/`MATCH` 文本 DSL，
它们不是 GraphQL。旧 NDJSON 示例：

```go
stream, err := reader.GQLStream(ctx, `FIND host LIMIT 1000`)
if err != nil {
    return err
}
defer stream.Close()
for {
    var item map[string]any
    if !stream.Next(&item) {
        break
    }
    fmt.Println(item)
}
if err := stream.Err(); err != nil {
    return err
}
```

查询、GQL、实体、边和快照的流式读取都应消费到结尾。缺少完成标记时，Go 的
`Stream.Err()` 返回 `io.ErrUnexpectedEOF`，Python 迭代抛出 `EOFError`。
遇到终止错误帧时，Go 的 `Next` 返回 `false`，通过 `Err` 读取 `*APIError`，
Python 迭代直接抛出 `GraphDBAPIError`。提前关闭流会取消读取。

### Go：错误处理

```go
_, err = writer.Commit(ctx, mutations, &graphdb.CommitOptions{IdempotencyKey: key})
var apiErr *graphdb.APIError
if errors.As(err, &apiErr) {
    if apiErr.StatusCode == 429 && apiErr.RetryAfter > 0 {
        time.Sleep(apiErr.RetryAfter)
        // 使用相同幂等键重试
    }
}
```

## Python SDK

从仓库安装：

```sh
python3 -m pip install -e sdk/python
```

创建客户端：

```python
from graphdb_sdk import GraphDBClient

writer = GraphDBClient("http://127.0.0.1:8080", tenant_id="demo")
reader = GraphDBClient("http://127.0.0.1:8082", tenant_id="demo")
```

### Python：直接 Commit

```python
result = writer.commit(
    {
        "upsert_entity_types": [{"name": "host"}],
        "upsert_entities": [
            {
                "id": "host:1",
                "kind": "host",
                "labels": ["asset"],
                "source": "agent",
                "fields": {"hostname": "app-01"},
            }
        ]
    },
    idempotency_key="batch-001",
)
print(result["version"], result.get("skipped"))
```

### Python：Ingestion

```python
batch = {
    "source": "aws",
    "collector_id": "collector-a",
    "batch_id": "aws-001",
    "idempotency_key": "aws-001",
    "cursor": "cursor-002",
    "expected_version": 42,
    "failure_mode": "best_effort",
    "preconditions": [
        {"resource_type": "entity", "id": "host:aws:i-001", "op": "exists"},
        {"resource_type": "entity", "id": "host:aws:i-001", "field": "state", "op": "eq", "value": "ready"},
    ],
    "items": [
        {
            "external_id": "i-001",
            "entity": {
                "id": "host:aws:i-001",
                "kind": "host",
                "fields": {"hostname": "app-01"},
            },
        }
    ],
}
result = writer.ingest(batch)
print(result["version"], result.get("error_code"), result["applied"], result["failed"])
```

`ingest` 是阻塞式兼容便利调用：服务端先以 `202` 确认 WAL 请求时，它会等待
终态结果。需要显式接收并轮询时，使用 `submit_ingest`，保存返回的
`status_url`/实例信息，再调用 `get_ingest_status` 或 `wait_ingest`。direct
模式返回 HTTP `200` 或 `207` 的终态结果；WAL 模式返回 HTTP `202` acceptance。
终态响应可能包含 `error_code`：`version_conflict`、`precondition_failed`、
`atomic_validation_failed` 或 `atomic_suppressed`。

### Python：Schema 与文件导入

```python
catalog = writer.put_relation_schema("cites", {
    "strict": True,
    "fields": {"confidence": {"type": "number", "required": True}},
})

task = writer.start_import(
    jsonl_data,
    "jsonl",
    source="knowledge-base",
    collector_id="files",
    batch_size=500,
    on_error="continue",
)
```

使用 `list_entity_types()`、`list_relation_schemas()` 和
`get_task(task["id"])` 查看元数据和导入进度。

### Python：查询

```python
response = reader.query({
    "op": "match",
    "kind": "host",
    "where": [{"field": "hostname", "op": "prefix", "value": "app-"}],
    "project": ["id", "hostname"],
    "limit": 100,
    "min_version": result["version"],
})
```

GraphQL：

```python
response = reader.graphql(
    "query Find($request: QueryRequest!) { graph(request: $request) { version results stats } }",
    {"request": {"op": "match", "kind": "host", "limit": 100}},
    "Find",
)
```

已弃用的 `gql` 和 `stream_gql` 方法保留 1.0 文本 DSL。旧 NDJSON 示例：

```python
with reader.stream_gql("FIND host LIMIT 1000") as stream:
    for item in stream:
        print(item)
```

### Python：错误处理

```python
from graphdb_sdk import GraphDBAPIError

try:
    writer.commit(mutations, idempotency_key="batch-001")
except GraphDBAPIError as err:
    if err.status_code == 429 and err.retry_after_ms:
        # 休眠后使用相同幂等键重试
        pass
```

## Source Policy 示例

Go：

```go
_, err := writer.PutSourcePolicy(ctx, graphdb.SourcePolicy{
    DefaultPriority: 0,
    Sources: []graphdb.SourcePolicyItem{
        {Name: "manual", Priority: 1000},
        {Name: "agent", Priority: 100},
        {Name: "aws", Priority: 50},
    },
    FieldAliases: []graphdb.FieldAliasRule{
        {
            Source: "aws",
            Kind: "host",
            Aliases: map[string]string{
                "privateIpAddress": "private_ip",
                "instanceName": "hostname",
            },
        },
    },
    FieldPriorities: []graphdb.FieldPriorityRule{
        {
            Source: "aws",
            Kind: "host",
            Fields: map[string]int{"hostname": 1200, "private_ip": 900},
        },
    },
})
```

Python：

```python
writer.put_source_policy({
    "default_priority": 0,
    "sources": [
        {"name": "manual", "priority": 1000},
        {"name": "agent", "priority": 100},
        {"name": "aws", "priority": 50},
    ],
    "field_aliases": [
        {
            "source": "aws",
            "kind": "host",
            "aliases": {
                "privateIpAddress": "private_ip",
                "instanceName": "hostname",
            },
        },
    ],
    "field_priorities": [
        {
            "source": "aws",
            "kind": "host",
            "fields": {"hostname": 1200, "private_ip": 900},
        },
    ],
})
```

## 运维调用

`PutTenantConfig` 和 `put_tenant_config` 会替换整个租户配置。请先读取
`Config`（Python 为 `["config"]`），修改目标字段后再提交完整对象。
例如，调整 `maintenance.keep_snapshots` 时，应保留原来的
`maintenance.retain_history_window_seconds`。Go 用嵌套 map 传递这些字段，
Python 用嵌套字典。

Go：

```go
health, _ := reader.IndexHealth(ctx, false)
task, _ := writer.StartTask(ctx, "compact", nil)
freshness, _ := reader.ReaderFreshness(ctx)
```

Python：

```python
health = reader.index_health()
task = writer.start_task("compact")
freshness = reader.reader_freshness()
```

## 重试建议

写入和采集：

- 始终设置 `idempotency_key`；
- 429 时遵守 SDK 重试提示，用相同 payload 和相同 key 重试；
- 收到 WAL `202` 后，轮询返回的 `status_url` 或使用阻塞式采集接口。
  继续操作前，检查 `failed` 和 `failures` 以确认各条记录的处理结果。
- Go 的 `WaitIngest` 和 Python 的 `wait_ingest` 会向调用方返回 HTTP `404` 错误。
  [写入节点接管](write-ingest.zh-CN.md)期间，对刚受理的批次可在限定时间内退避轮询，
  保留原批次 ID 和请求内容。
- `idempotency_conflict` 表示 payload 不同，除非 payload 与原请求完全一致，
  不要继续使用同一个 key；
- 被抑制的 source-priority 冲突会在成功响应中返回，不会成为 SDK 异常。
