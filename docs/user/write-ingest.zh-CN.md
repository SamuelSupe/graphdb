# 写入与采集

[English](write-ingest.md)

GGraphDB 有四条写入路径：

- `POST /v1/commits`：直接原子图变更。
- `POST /v1/async_commits`：先按租户暂存于内存，达到阈值后合并持久化。
- `POST /v1/ingest/batches`：面向采集器的批量写入，支持 source、cursor、
  幂等、部分失败、死信和采集器状态。
- `POST /v1/imports`：基于 ingest batch 的异步 CSV/JSONL 批量导入，支持
  task checkpoint 和恢复。

四者都需要 `X-Tenant-ID`；在 reader 模式都返回 `405`。

这些都是通用图数据写入接口。下面的请求和文件示例在需要具体说明采集与
身份合并时使用 CMDB 风格数据；其他领域可以不使用 CI type 和 source governance。

## 直接提交

请求结构：

```json
{
  "expected_version": 0,
  "idempotency_key": "cmdb-sync-001",
  "mutations": {
    "upsert_entity_types": [],
    "upsert_relation_types": [],
    "upsert_entities": [],
    "upsert_edges": [],
    "delete_entities": [],
    "delete_entity_requests": [],
    "delete_edges": [],
    "delete_edge_requests": []
  }
}
```

`upsert_entity_types`、`delete_entity_types` 是领域中立的 1.1 名称；1.0 的
`upsert_ci_types`、`delete_ci_types` 仍然可用，并操作相同持久化结构。同一
mutation 不要同时发送两种名称。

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

可选查询参数 `write_queue_timeout_ms` 和 `write_execution_timeout_ms` 可以
仅为当前直接提交覆盖服务端默认超时。

## 异步提交缓存

`POST /v1/async_commits` 接收相同的 `mutations` 对象，将请求复制到租户级
内存缓存并立即返回 `202`。达到延迟、请求数、mutation 数或字节数阈值后，
后台会把缓存请求合并为一次提交。由于数据暂存在进程内存，进程异常退出时
尚未 flush 的请求可能丢失。

同一租户的 pending batch 会只保留一份完全相同的实体、边、关系类型和 CI
type upsert。flush 的请求数、mutation 数和字节数阈值按去重后的有效工作量
计算；响应与 tracing 会同时记录接收量和有效量。同一资源内容不同的更新仍
按原顺序保留，因此不会改变来源优先级和字段合并语义。

```sh
curl -sS -X POST "$WRITER/v1/async_commits" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d '{"mutations":{"upsert_entities":[{"id":"host:a","kind":"host"}]}}'
```

`GRAPHDB_ASYNC_COMMIT_LIFECYCLE_CHECK` 支持 `cached`（默认）、`intake` 和
`flush`。设置 `GRAPHDB_ASYNC_COMMIT_VALIDATE_RELATION_REFERENCES=false` 可
关闭准入阶段的关系引用校验，但 flush 时仍会执行权威提交校验。
`GRAPHDB_COMMIT_NOOP=true` 会主动丢弃已接受请求，仅适合受控流量测试。
该开关会让 `POST /v1/commits` 不处理请求并直接返回 `200`、`skipped=true`
和 `noop=true`；也会让 direct 和 WAL 模式的 `POST /v1/ingest/batches` 跳过
租户检查、请求解码、校验、WAL 追加和持久化，直接返回 `200`、
`skipped=true` 和 `skip_reason=noop`。
`GRAPHDB_ASYNC_COMMIT_NOOP` 已废弃，仅在未设置 `GRAPHDB_COMMIT_NOOP` 时作为
兼容别名使用。

## 实体

实体字段：

- `id`：稳定实体 ID。
- `kind`：由应用定义的实体类型；下方 CMDB 示例使用 `host`、`service`、`database`。
- `fields`：无模式 JSON 对象。
- `source`、`external_id`、`confidence`、`source_priority`：可选的来源元数据。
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
  "labels": ["asset", "production"],
  "source": "aws",
  "external_id": "i-001",
  "confidence": 0.9,
  "fields": {
    "hostname": "app-01",
    "region": "us-east-1",
    "tags!": ["prod"]
  }
}
```

`labels` 是 1.1 的顶层便捷字段。GGraphDB 会规范化标签并保存在兼容 1.0 的
fields map 内，因此不改变持久化实体布局，也可以使用 `labels CONTAINS
"production"` 查询。

## 关系类型和边

关系类型字段：

- `name`：关系类型名。
- `from_kind` / `to_kind`，或 `from_kinds` / `to_kinds`。
- `directed`：方向是否有语义。
- `cardinality`：`many_to_many`、`one_to_many`、`many_to_one`、
  `one_to_one`。
- `impact_direction`：影响分析的传播方向。

边以 `(type, from, to)` 作为规范身份。输入的 `edge.id` 作为来源别名
保留；GGraphDB 会将保存的边 ID 改写为稳定的规范 ID。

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

关系属性 schema 与关系类型分开管理：

```sh
curl -sS -X PUT "$WRITER/v1/relation-schemas/cites" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d '{
    "strict": true,
    "fields": {
      "confidence": {"type": "number", "required": true},
      "source": {"type": "string", "default": "unknown"}
    }
  }'
```

被引用的关系类型必须已存在。默认值和校验同时作用于 direct commit、ingest
batch 和文件导入批次；删除关系类型前先删除对应属性 schema。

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
  "expected_version": 42,
  "failure_mode": "best_effort",
  "preconditions": [
    {"resource_type": "entity", "id": "host:aws:i-001", "op": "exists"},
    {"resource_type": "entity", "id": "host:aws:i-001", "field": "state", "op": "eq", "value": "ready"}
  ],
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

事务选项会针对本次 mutation 使用的图快照进行判断。`expected_version` 是可选的
租户版本 CAS 保护；`failure_mode` 默认是 `best_effort`，也可以设置为
`atomic`；atomic 请求在 item 无效、前置条件失败或 source governance 抑制
mutation 时不会发布任何图版本。`preconditions` 最多 256 条，可对 entity/edge
做检查。不带 field 时使用 `exists` 或 `not_exists`；带 field 时可用 `eq`、
`ne`、`lt`、`lte`、`gt`、`gte` 与 JSON `value` 比较。若要将 WAL 接收时间作为
比较值，可用 `value_from: "accepted_at"` 代替 `value`；`value` 与
`value_from` 不能同时出现。

direct 模式成功返回 `200`；普通 item 级失败返回 `207`；过期的
`expected_version` 返回 `409`；前置条件失败返回 `412`；atomic 校验或抑制
分别返回 `422` 或 `409`。WAL 模式初始响应在本地 durable takeover 后返回
`202`，上述终态通过状态资源的 `result` 返回（也可以使用
`Prefer: wait=committed`）。终态结果在适用时包含 `error_code`：
`version_conflict`、`precondition_failed`、`atomic_validation_failed` 或
`atomic_suppressed`。

支持的 item：

- `entity`
- `edge`
- `delete_entity`
- `delete_edge`
- `relation_type`
- `ci_type`
- `entity_type`（`ci_type` 的 1.1 别名）

响应字段：

- `applied`：已纳入 commit 的 item；
- `failed`：无效 item 或提交失败；
- `suppressed`：低优先级字段/删除冲突；
- `skipped`：该批次未创建图数据 commit；
- `skip_reason`：`logical_noop` 表示应用后的逻辑图未变化，
  `idempotent_replay` 表示返回此前批次的幂等重放结果；
- `cursor`：返回的采集器 cursor；
- `error_code`：版本、前置条件或 atomic 语义拒绝时的终态错误分类；
- `failures`：item 级错误；
- `conflicts`：被抑制冲突和提交失败原因。

### 每个 writer 的 WAL CAS cohort

在 `GRAPHDB_COORDINATION=local` 或 `GRAPHDB_COORDINATION=postgres` 下，同一
writer 的一次 flush 中至少两个非 atomic mutation 请求存在且使用相同的
`expected_version` 时，这些请求组成 CAS cohort。写入方只针对 flush 开始时的
共同图快照比较一次该版本和各请求前置条件。每个请求仍保留独立结果；实际发生
变化的请求按该 writer 的 WAL 顺序获得连续逻辑版本，变化后的 cohort 使用一次
COW、一个 commit segment 和一个 manifest 候选发布。某个请求的前置条件失败只
终止该请求；共同 expected version 已过期时，cohort 中每个请求都返回
`version_conflict`（HTTP `409`），且不发布新的图版本。不同 expected version、
atomic，或没有 expected version 但带前置条件的请求作为隔离 barrier；barrier
前后的请求仍可分别形成 cohort 或走普通 fast batch。批量 apply 回退时复用已经
完成的 cohort 预检，不会针对同一 flush 中此前产生的版本再次逐请求比较。

### 本地 WAL 模式（1.2 兼容 profile）

默认 `GRAPHDB_INGEST_MODE=direct` 保持原来的同步 `200/207` 行为。单 writer、
`GRAPHDB_COORDINATION=local` 部署可以显式设置
`GRAPHDB_INGEST_MODE=wal`。该模式会先把请求追加到进程级分段 WAL；不同租户
可共享一次 group-fsync，而后台默认只使用一个 graph write worker，并保持
同租户 FIFO 顺序。同一租户的一次 flush 保留每个请求的逻辑 commit 顺序，
但把这些 commit 写入一个 Parquet commit segment，并只发布一次 manifest。

同步耐久模式在 WAL fsync 后返回 `202 Accepted`、`Location` 和状态 URL：

```json
{
  "batch_id": "aws-batch-001",
  "state": "accepted",
  "durability": "durable",
  "accepted_at": "2026-07-30T00:00:00Z",
  "estimated_flush_at": "2026-07-30T00:00:10Z",
  "status_url": "/v1/ingest/batches/aws/collector-a/aws-batch-001"
}
```

需要等待最终结果的兼容调用方可以发送 `Prefer: wait=committed`。查询状态：

```sh
curl -sS "$WRITER/v1/ingest/batches/aws/collector-a/aws-batch-001" \
  -H 'X-Tenant-ID: demo'
```

在 PostgreSQL-CAS profile 中，acceptance body 会返回稳定 owner；`Location`
header 和 `status_url` 指向同一个 owner 路由资源：

```http
HTTP/1.1 202 Accepted
Location: /v1/ingest/writers/writer-a/aws/collector-a/aws-batch-001
Content-Type: application/json

{
  "writer_id": "writer-a",
  "batch_id": "aws-batch-001",
  "state": "accepted",
  "durability": "durable",
  "accepted_at": "2026-07-30T00:00:00Z",
  "estimated_flush_at": "2026-07-30T00:00:10Z",
  "status_url": "/v1/ingest/writers/writer-a/aws/collector-a/aws-batch-001"
}
```

轮询返回的资源，直到 `state` 变为 `committed` 或 `failed`。终态 status 会嵌入
最终结果；`recovery_pending=true` 表示 owner 正在重建 WAL 状态，批次仍可查询：

```json
{
  "writer_id": "writer-a",
  "tenant_id": "demo",
  "source": "aws",
  "collector_id": "collector-a",
  "batch_id": "aws-batch-001",
  "state": "committed",
  "durability": "durable",
  "result": {"batch_id": "aws-batch-001", "version": 43, "applied": 1, "failed": 0}
}
```

主要配置：

- `GRAPHDB_INGEST_WAL_DIR=${GRAPHDB_DATA_DIR}/wal/ingest`
- `GRAPHDB_INGEST_WAL_DURABILITY=sync|os`（默认 `sync`）
- `GRAPHDB_INGEST_WAL_BUFFER_BYTES=4MiB`
- `GRAPHDB_INGEST_WAL_FSYNC_INTERVAL=5ms`
- `GRAPHDB_INGEST_WAL_MAX_BYTES=10GiB`
- `GRAPHDB_INGEST_QUEUE_MEMORY_MAX_BYTES=256MiB`
- `GRAPHDB_INGEST_FLUSH_INTERVAL=10s`
- `GRAPHDB_INGEST_FLUSH_MAX_REQUESTS=256`
- `GRAPHDB_INGEST_FLUSH_MAX_BYTES=8MiB`
- `GRAPHDB_INGEST_FLUSH_WORKERS=1`
- `GRAPHDB_INGEST_SHUTDOWN_TIMEOUT=30s`

WAL 在 HTTP 监听前完成恢复并持有目录进程锁。损坏的中间记录会阻止启动；
只有最后一个 segment 的不完整尾记录会被截断。已经 durable accepted 的
请求即使客户端断开也会继续写入；manifest 已发布但 ingest metadata 尚未
完成的请求会用 WAL 中已 fsync 的 PREPARED 提交计划恢复，不会重复增加
graph version。首次遇到历史 loose commit 尾部时会将其并入 segment；该租户
随后不再承担这次迁移成本。

#### 稀疏多租户运行保障

每租户自动 maintenance 的 GC 和索引追赶会等待 ingest 空闲满 1 分钟。commit
tail 达到 compact 阈值时，可在 ingest 活跃期间压缩已经发布的数据；未发布 WAL
请求继续留在队列并在新 snapshot 上重试。后台重型任务默认单并发。

`/v1/metrics` 提供 `graphdb_ingest_wal_*`、`graphdb_ingest_queue_*` 和
`graphdb_ingest_flush_*` 指标，包括 append/fsync、WAL 内存与磁盘占用、
written/durable LSN、待处理请求与最老等待时间、状态缓存命中/淘汰、flush
延迟与请求/commit/segment/manifest 数，以及 recovery 结果。这些指标只有
固定状态类标签，不包含 tenant、source、collector 或 batch 等高基数标签。

进程日志会输出 `ingest_wal_recovery`、`ingest_wal_accepted`、
`ingest_flush_started`、`ingest_flush_completed`、WAL rotate/prune/fsync
失败和 shutdown 等 JSON 事件；租户、batch、LSN、flush ID、耗时和错误原因
留在日志中。设置 `GRAPHDB_OTLP_ENDPOINT` 后，accept、WAL append/group
write、flush、batch apply、publish 和 metadata finalize 会通过 OTLP/HTTP
导出。异步 group write 和 flush 使用 OTel links 关联原请求 span；accepted
记录还会保存 trace context，因此进程恢复后仍可关联原始写入请求。

### PostgreSQL-CAS 多 writer WAL（1.3 合同）

1.3 profile 把每个 writer 的独立本地 WAL 与 PostgreSQL head CAS 组合起来。
该能力仍受发行门禁约束；以下内容是合同，不宣称某个构建已经通过多 writer
或崩溃恢复矩阵。完整协议见
[1.3 设计文档](../ingest-wal-multiwriter-design.zh-CN.md)。

每个 writer 都必须配置 `GRAPHDB_COORDINATION=postgres`、
`GRAPHDB_WRITER_TOPOLOGY=cas`、`GRAPHDB_INGEST_MODE=wal`、generic S3 兼容
对象存储和唯一稳定的 `GRAPHDB_INSTANCE_ID`。每个 writer 必须挂载自己的持久
`GRAPHDB_INGEST_WAL_DIR`；两个 writer 绝不能共享 WAL 目录或卷。PostgreSQL
schema v5 只保存协调元数据（tenant head/generation、幂等 reservation/result、
collector state 和 batch metadata），不保存 ingest payload、WAL record、commit
segment 或图数据。图数据真源仍是对象存储。

完成静态校验并在本地 WAL `fsync` 后，writer 可以不等待 PostgreSQL 可达就返回
`202 Accepted`。响应包含 `writer_id` 和 owner-routed `status_url`。网关必须
根据稳定实例 ID 把 status URL 路由给 WAL 所有者；该 writer 正在恢复时，状态
仍须可查询，并可报告 `recovery_pending=true`。`202` 表示 writer 已持久接管，
不是图版本已经提交。

1.3 owner 路径为：

```text
GET /v1/ingest/writers/{writer_id}/{source}/{collector_id}/{batch_id}
```

旧的 `/v1/ingest/batches/{source}/{collector_id}/{batch_id}` 状态路径继续
保留以兼容已有客户端，但 owner-routed URL 不能发送给随机 writer。

WAL flush 按租户组成有界批次。单个 writer 保持本地 WAL FIFO；不同 writer 按
成功的 PostgreSQL head CAS 排序，不按 HTTP 到达时间排序。CAS、PostgreSQL 和
对象存储暂时错误都必须可重试：重新加载最新 head、重基、指数退避加抖动，并在
持续冲突后按请求/cohort barrier 缩小批次前缀。已接收请求不能仅因重试预算耗尽
而进入终态失败。PostgreSQL head CAS 失败的候选保持不可见，败方 writer 必须
重新加载新 head；败方 `expected_version` cohort 不与其他 writer 交换或合并
payload，也不重基到另一个 expected version，若该版本已过期则 cohort 成员全部
以 `version_conflict` 终止且不发布。确定性的语义错误和生命周期 fencing
（freeze/delete/restore）可以最终 `failed`；生命周期 fencing 优先于未发布 WAL，
但不会回滚已经 CAS 发布的版本。

该 profile 支持同一租户 2–8 个并发 writer。这是正确性和可用性边界，吞吐扩展
目标是跨租户，而不是单热点租户线性提速。PostgreSQL 不可用时不会回退到 local
coordination。writer 可以继续接收本地已持久的请求，直到 WAL 高水位；达到高水位
后，在再写入 payload 前拒绝新准入，同时继续排空 WAL 和提供 owner status。

滚动升级先以 direct 模式部署 1.3 二进制并验证现有 v5 协调平面，再逐个 writer
启用 WAL。降级前先停止新 WAL 准入，等待该 writer 的 WAL 全部 finalized，再切回
direct；存在 pending WAL 时禁止降级。1.2 direct 与 1.3 WAL 只能在文档化的上线
顺序和共享对象布局下混跑。

CMDB 采集场景的批次建议：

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

## CSV 与 JSONL 导入

JSONL 的每个非空行都是一个已有的 ingestion item：

```jsonl
{"external_id":"doc-1","entity":{"id":"document:1","kind":"document","labels":["article"],"fields":{"title":"Graph Storage"}}}
{"external_id":"cite-1","edge":{"type":"cites","from":"document:1","to":"document:2","fields":{"confidence":0.95}}}
```

```sh
curl -sS -X POST \
  "$WRITER/v1/imports?source=knowledge-base&collector_id=files&batch_size=500&on_error=continue" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/x-ndjson' \
  --data-binary @graph.jsonl
```

CSV 必须包含 `record_type`。entity/node 和 edge/relationship 行使用下方保留
列，其他非空列会成为带类型的属性；`labels` 支持 JSON 字符串数组或 `|`
分隔文本。

```csv
record_type,id,entity_type,labels,relation_type,from,to,title,confidence
entity,document:1,document,article|published,,,,Graph Storage,
edge,,,,cites,document:1,document:2,,0.95
```

```sh
curl -sS -X POST "$WRITER/v1/imports?format=csv&on_error=abort" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: text/csv' \
  --data-binary @graph.csv
```

CSV `record_type` 支持 `entity`/`node`、`edge`/`relationship`、
`delete_entity`/`delete_node`、`delete_edge`/`delete_relationship`、
`entity_type`、`relation_type`。类型定义行把 JSON 放在 `payload` 或
`definition` 列。

接口返回 `202`、普通 `bulk_import` task 和 `Location` header。轮询
`/v1/tasks/{id}` 获取 checkpoint、进度、问题样本和最终计数。`format` 可由
JSONL/CSV Content-Type 推断；`batch_size` 默认 500、最大 5000；`on_error`
为 `abort` 或 `continue`。当前上传上限是 32 MiB，每个租户同时只运行一个
bulk import。

## MD5 Skip

commit 和 ingest 作用于当前图。如果结果 MD5 与当前已存图相同，GGraphDB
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
      "threshold": 1500,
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
