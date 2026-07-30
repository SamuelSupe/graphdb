# 写入与采集

[English](write-ingest.md)

GraphDB 有三条写入路径：

- `POST /v1/commits`：直接原子图变更。
- `POST /v1/async_commits`：先按租户暂存于进程内存，达到阈值后合并为一次
  commit。
- `POST /v1/ingest/batches`：面向采集器的批量写入，支持 source、cursor、
  幂等、部分失败、死信和采集器状态。

三者都需要 `X-Tenant-ID`；在 reader 模式都返回 `405`。

## 直接提交

请求结构：

```json
{
  "expected_version": 0,
  "idempotency_key": "cmdb-sync-001",
  "mutations": {
    "upsert_ci_types": [],
    "upsert_relation_types": [],
    "upsert_entities": [],
    "conditional_entities": [],
    "upsert_edges": [],
    "delete_entities": [],
    "delete_entity_requests": [],
    "delete_edges": [],
    "delete_edge_requests": []
  }
}
```

`expected_version` 可选；设置后只有租户 manifest 仍处于该版本时才接受
提交。`idempotency_key` 可选但建议使用。相同 key 和相同 payload 会返回
已保存结果；相同 key 配合不同 payload 会返回 `idempotency_conflict`。

示例：

```sh
curl -sS -X POST "$WRITER/v1/commits" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d @examples/commit-cmdb.json
```

## 异步 Commit

`POST /v1/async_commits` 接收与直接 commit 相同的 `mutations` 对象。服务把
请求复制到该租户的进程内缓存后立即返回 `202`，不会等待对象存储：

```sh
curl -sS -X POST "$WRITER/v1/async_commits" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d '{"mutations":{"upsert_entities":[{"id":"host:1","kind":"host"}]}}'
```

响应中的 `buffered_requests`、`buffered_mutations` 和 `buffered_bytes`
表示当前缓存或正在冲刷的数量。`flush_triggered=true` 只表示该请求触发了
后台冲刷，不表示已经持久化完成。

仅在需要主动丢弃请求时设置 `GRAPHDB_ASYNC_COMMIT_NOOP=true`。该模式会跳过
实例模式和租户检查、请求体解析、校验、写入准入指标以及内存缓存，直接返回
`202`、`accepted=true` 和 `noop=true`，请求数据不会持久化。

租户生命周期准入由
`GRAPHDB_ASYNC_COMMIT_LIFECYCLE_CHECK=cached` 控制：

- `cached` 为默认值。有效期内的内存缓存为 `disabled` 或 `deleted` 时立即拒绝；
  缓存未命中或已经过期时不访问对象存储，直接接收请求，flush 的权威提交会在写入前再次检查。
- `intake` 在每次返回 `202` 前执行权威生命周期检查，保留即时 `403`、`410`
  响应，但可能引入对象存储和缓存锁等待。
- `flush` 在接收阶段完全跳过生命周期检查。禁用或删除租户可能先收到 `202`，
  随后由 flush 拒绝并在达到重试上限后丢弃批次。

三种模式都不会移除存储提交路径中的权威可写检查。

缓存按租户隔离。达到以下任一阈值时，GraphDB 会合并缓存请求中的 mutation
数组，作为一个原子 commit 持久化，只产生一个 version：

- `GRAPHDB_ASYNC_COMMIT_MAX_DELAY=5s`
- `GRAPHDB_ASYNC_COMMIT_MAX_REQUESTS=100`
- `GRAPHDB_ASYNC_COMMIT_MAX_MUTATIONS=1000`
- `GRAPHDB_ASYNC_COMMIT_MAX_BYTES=64MiB`

GraphDB 默认会在接收异步请求前校验关系类型引用。纯实体请求会跳过该校验；
涉及边或关系类型的请求只加载关系 schema，并复用有界的内存目录缓存。设置
`GRAPHDB_ASYNC_COMMIT_VALIDATE_RELATION_REFERENCES=false` 可关闭这项准入校验。后台
flush 的权威提交仍会执行完整校验，因此无效关系可能先收到 `202`，随后在
后台 flush 时失败；使用该配置时应监控 `async_commit_flush_dropped`。

所有租户共享 `GRAPHDB_ASYNC_COMMIT_TOTAL_MAX_BYTES=2GiB` 配置的近似硬
上限；设置为 `0` 可关闭该全局限制。总量包含 pending batch、正在 flush 的
in-flight batch，以及为同步 commit 合并而临时取出的 batch。接收新请求会
导致超限时，GraphDB 会淘汰 `OldestAt` 最早的整个租户 pending batch，并
产生 `async_commit_buffer_evicted` 审计事件。in-flight 和同步合并中的 batch
不可淘汰；如果淘汰全部 pending batch 后仍无法容纳新请求，则以 `503` 拒绝
新请求，且不会把它报告为已接收。

后台写入失败时批次仍保留在内存中，并按
`GRAPHDB_ASYNC_COMMIT_RETRY_DELAY=1s` 重试；初次尝试后最多重试
`GRAPHDB_ASYNC_COMMIT_MAX_RETRIES=1` 次。将重试上限设置为 `0` 时，初次
flush 失败后立即丢弃该批次。单次冲刷最长
`GRAPHDB_ASYNC_COMMIT_FLUSH_TIMEOUT=2m`。丢弃批次会产生
`async_commit_flush_dropped` 审计事件，并把 flush span 的 result 标记为
`dropped`。优雅停机会尝试冲刷剩余批次；如果最终必须丢弃批次，则返回错误。

默认情况下，较早到达但仍在缓存中的异步批次不会影响同步
`/v1/commits`，两者分别持久化。设置
`GRAPHDB_ASYNC_COMMIT_MERGE_ON_COMMIT=true` 后，同步 commit 会取出该租户
仍处于 pending 状态的异步 mutation，把异步 mutation 放在同步 mutation
之前，合并成一个 commit 和一个 version；同步响应返回的 version 同时覆盖
两部分数据。

该开关只合并尚未开始 flush 的数据；已经进入后台 flush 的批次仍是独立
commit。合并后的同步提交失败时，取出的异步批次会恢复到租户缓存。同步请求
发生幂等重放时，后来进入缓存的新异步批次也会恢复，不会被误认为已经写入。
请求带有 `expected_version` 时，版本检查针对合并后的整个 commit。

该接口刻意不提供每个请求的 version、expected-version 检查或幂等记录。
`202` 只确认进入内存：进程崩溃或强制终止会丢失未落盘数据；无法通过校验的
mutation 也可能让其合并批次持续等待重试。合并数据按单个 commit 固有的
mutation 类别顺序执行，调用方不能依赖不同异步请求之间的 delete/upsert
先后顺序。如果调用方需要持久化确认、准确 version、严格顺序或请求边界、
乐观并发控制或幂等重试，应使用 `/v1/commits`。

## 实体

实体字段：

- `id`：稳定实体 ID。
- `kind`：CI 类型，例如 `host`、`service`、`database`。
- `fields`：无模式 JSON 对象。
- `source`、`external_id`、`confidence`、`source_priority`：来源元数据。
- `identity_keys`：由 CI type 身份规则使用的可选身份信息。

数组字段合并：

- 在 CI type 中定义 `{"type":"array","merge_strategy":"append_unique"}`，
  默认追加不重复值。
- 在字段名后加 `!` 强制本次写入替换，例如 `"tags!": ["blue"]`。
- `!` 只改变数组合并/替换行为，不绕过 source priority。

```json
{
  "id": "host:aws:i-001",
  "kind": "host",
  "source": "aws",
  "external_id": "i-001",
  "confidence": 0.9,
  "fields": {
    "hostname": "app-01",
    "region": "us-east-1",
    "tags": ["prod"],
    "labels!": ["owned"]
  }
}
```

## 关系类型和边

关系类型字段：

- `name`：关系类型名。
- `from_kind` / `to_kind`，或 `from_kinds` / `to_kinds`。
- `directed`：方向是否有语义。
- `cardinality`：`many_to_many`、`one_to_many`、`many_to_one`、
  `one_to_one`。
- `impact_direction`：影响分析的传播方向。

边以 `(type, from, to)` 作为规范身份。输入的 `edge.id` 作为来源别名
保留；GraphDB 会将保存的边 ID 改写为稳定的规范 ID。

```json
{
  "id": "collector-edge-123",
  "type": "runs_on",
  "from": "service:api",
  "to": "host:aws:i-001",
  "source": "aws",
  "fields": {
    "status": "active"
  }
}
```

移动边端点时，应删除旧的 `(type, from, to)`，再创建新边。端点是身份，
不是可变字段。

## Source Policy

Source policy 按租户生效：

```sh
curl -sS -X PUT "$WRITER/v1/source-policy" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d @examples/source-policy.json
```

优先级规则：

- policy 中存在 `source` 时，policy priority 覆盖请求中的
  `source_priority`。
- policy 存在但 source 未知时，使用 `default_priority`。
- 没有 policy 时，使用请求的 `source_priority`。

字段优先级：

- `field_priorities` 可以为指定规范实体字段设置 source 的绝对有效优先级，
  不改变实体级 `source_priority`。
- `source + kind + field` 规则覆盖 source 全局字段规则。
- 字段别名处理后才计算字段优先级，因此配置规范字段名。
- 没有 `source` 的直接提交实体不使用字段优先级；ingest 实体先继承批次
  source，再应用字段优先级。

字段别名：

- `field_aliases` 在合并、索引、MD5 skip、查询、scan 和 export 前，把
  输入的顶层 `entity.fields` 名称映射为规范字段名。
- `source + kind` 规则优先于 source 全局回退规则。
- 没有 `source` 的直接提交实体不使用别名；ingest 实体先继承批次 source。
- 同一 payload 同时提供规范名和别名时，规范名优先；不同的别名值作为
  带有 `alias_field` 的 suppressed conflict 返回。
- 同一规范字段存在多个别名时，按别名字段名排序解决，结果确定。
- 别名不支持嵌套路径、通配、正则或值/类型转换；Query DSL 和 scan/export
  始终使用规范字段名。

字段合并：

- 高优先级覆盖低优先级；
- 优先级相同则比较更高的 `confidence`；
- 优先级和 confidence 都相同则使用最后写入；
- 低优先级写入被 suppressed，不会失败。

suppressed conflict 会出现在 commit 和 ingest 响应中，不会进入死信。

## 实体条件 Mutation

`conditional_entities` 在租户写锁内读取当前实体、判断条件，并原子执行字段
patch 或强制删除。实体不存在、`kind` 不匹配或条件为 false 都是成功 no-op；
如果整个 commit 没有产生其他变化，响应中 `skipped=true`，version 不递增。

支持 `and/or/not/eq/neq/in/gt/gte/lt/lte/exists`。字段既可以写
`last_report_at`，也可以写 `fields.last_report_at`。patch 的
`set_fields` 是精确赋值，不会像普通 upsert 一样抑制空值；
`unset_fields` 会真正删除字段。`delete=true` 与字段 patch 必须二选一，
删除实体时会同时删除全部入边和出边。

生命周期 touch 示例：只有上报时间前进时恢复 online，并清理离线时间。

```json
{
  "mutations": {
    "conditional_entities": [{
      "id": "urn:service:default:api",
      "kind": "service",
      "condition": {
        "op": "or",
        "children": [
          {"field": "last_report_at", "op": "exists", "value": false},
          {"field": "last_report_at", "op": "lt", "value": 1785146400}
        ]
      },
      "set_fields": {
        "last_report_at": 1785146400,
        "entity_status": "online"
      },
      "unset_fields": ["offline_at", "delete_at"],
      "source": "kodo",
      "source_priority": 100,
      "confidence": 1
    }]
  }
}
```

转离线可组合 `entity_status=online`、`lifecycle_managed=true` 和
`last_report_at<=cutoff`；到期删除可设置 `delete=true`，并组合
`entity_status=offline`、`lifecycle_protected=false` 和
`delete_at<=now`。该 mutation 同时支持 `/v1/commits` 和
`/v1/async_commits`。异步合批时普通实体 upsert 先执行，随后按
`conditional_entities` 中的顺序执行字段 patch，最后再按数组顺序执行条件
删除。因此同一批里即使删除请求先到，更新的上报 touch 仍可先恢复实体并使
删除条件失效。

## 删除

管理员强制删除：

- `delete_entities`：实体 ID 列表；
- `delete_edges`：规范边 ID 或已知别名。

来源感知删除：

- `delete_entity_requests`
- `delete_edge_requests`

采集器应使用来源感知的边删除：

```json
{
  "type": "runs_on",
  "from": "service:api",
  "to": "host:aws:i-001",
  "source": "aws",
  "reason": "collector no longer observes relation"
}
```

低优先级删除不能移除高优先级边存在性，会返回 suppressed conflict。

## Ingestion Batch

请求结构：

```json
{
  "source": "aws",
  "collector_id": "collector-a",
  "batch_id": "aws-batch-001",
  "idempotency_key": "aws-batch-001",
  "cursor": "next-source-cursor",
  "items": [
    {
      "external_id": "i-001",
      "entity": {
        "id": "host:aws:i-001",
        "kind": "host",
        "fields": {"hostname": "app-01"}
      }
    }
  ]
}
```

支持的 item：

- `entity`
- `edge`
- `delete_entity`
- `delete_edge`
- `relation_type`
- `ci_type`

响应字段：

- `applied`：已纳入 commit 的 item；
- `failed`：无效 item 或提交失败；
- `suppressed`：低优先级字段/删除冲突；
- `skipped`：幂等重放或 MD5 相同的图写入；
- `cursor`：返回的采集器 cursor；
- `failures`：item 级错误；
- `conflicts`：被抑制冲突和提交失败原因。

采集批次建议：

- 从每批 200 个逻辑 CMDB 组开始，对象存储和 writer 超时稳定后再接近 500；
- 优先扩大批次，而不是并发大量小批次；每批都有固定的 commit、manifest、
  幂等和采集器元数据开销；
- 如果 `batch_id` 已代表采集器 checkpoint，复用它作为 `idempotency_key`，
  writer 可以合并为一个 ingest 元数据对象；
- 429 后复用相同 `batch_id` 和 `idempotency_key`，指数退避加抖动重试；
- 从 200 提升到 500 组时，应同步增加 HTTP 超时，因为每组通常会展开为
  多个实体和边。

采集器状态：

```sh
curl -sS "$WRITER/v1/ingest/collectors/aws/collector-a" \
  -H 'X-Tenant-ID: demo'
```

死信：

```sh
curl -sS "$WRITER/v1/ingest/deadletters/aws" -H 'X-Tenant-ID: demo'
curl -sS -X POST "$WRITER/v1/ingest/deadletters/aws/replay?limit=10" -H 'X-Tenant-ID: demo'
```

## MD5 Skip

commit 和 ingest 作用于当前图。如果结果 MD5 与当前已存图相同，GraphDB
会跳过新 commit 并返回 `skipped=true`，避免重复采集导致 commit tail
增长。

## 写入背压

写入准入可能以 `429` 返回结构化原因：

```json
{
  "error": "write backpressure",
  "code": "write_backpressure",
  "retry_after_ms": 2000,
  "reasons": [
    {
      "code": "commit_tail_too_long",
      "current": 301,
      "threshold": 300,
      "message": "compact required"
    }
  ]
}
```

采集器应遵守 `Retry-After`，使用相同 `idempotency_key` 重试；同一原因
反复出现时降低并发。

常见原因：

- 对象存储延迟或错误；
- manifest CAS 冲突；
- 索引重建或维护任务运行中；
- commit tail 过长；
- 租户实体/边/对象/字节配额超限。
