# 写入与采集

本文保留了 2.x 本地磁盘版示例，并补充 **3.3.0** 的WAL 回执恢复与写入节点接管规则。3.x 对象存储版的配置和接口请参照[部署指南](release-deployment.zh-CN.md)和 [OpenAPI](../openapi.yaml)。

[English](write-ingest.md)

GGraphDB 有三条写入路径：

- `POST /v1/commits`：直接原子图变更。
- `POST /v1/ingest/batches`：面向采集器的批量写入，支持 source、cursor、
  幂等、部分失败、死信和采集器状态。
- `POST /v1/imports`：基于 ingest batch 的异步 CSV/JSONL 批量导入，支持
  task checkpoint 和恢复。

三者都需要 `X-Tenant-ID`；当前运行时使用 `mode=all`。

2.4.3会在新租户的首次 manifest 发布前持久化 active 管理元数据，
覆盖直接提交、批量摄取和 `init-tenant`。元数据写入失败则初始化失败，可在故障解除后重试；
已有 disabled/deleted 租户仍禁止写入。已有 head 的正常提交不会逐次重写管理元数据。
旧单机租户的元数据缺失按[在线自愈规则](../product-operations.zh-CN.md)处理。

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

分片图返回 `422 mutation_budget_exceeded` 时，提交未发布图变更。home Raft 协议 13
允许在图版本推进后用原幂等键和正文重新提交。若指定了 `expected_version`，它仍须匹配。

提交请求的 32 MiB 上限按完整接收体计算，包括 JSON 空白。Raft 在写入复制日志前
移除 JSON 外围的 ASCII 空白；字段值与 JSON 校验语义保持不变。

示例：

```sh
curl -sS -X POST "$WRITER/v1/commits" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d @examples/commit-cmdb.json
```

可选查询参数 `write_queue_timeout_ms` 和 `write_execution_timeout_ms` 可以
仅为当前直接提交覆盖服务端默认超时。每项接受一个 1 至 600,000 毫秒的整数，
无效值会在应用提交前返回 HTTP 400。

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

- `field_aliases` 在合并、索引、no-op detection、查询、scan 和 export 前，把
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

### 成功批次回执的保留期

WAL 写入节点按受理时间区分同一批次的不同尝试。已提交批次的精确重试会单独记录
受理时间，防止延迟接管或重启重放把较早的失败再次显示为当前状态。此记录和失败
标记随租户清理，不延长原始回执的有效期。对象存储不支持条件删除时，新版仍能
识别已解决的失败，原地换回旧写入程序可能显示旧失败。

单机 writer 的成功 ingest 回执默认由后台 GC 保留 12 小时，全局开关
`GRAPHDB_INGEST_RECEIPT_GC_ENABLED` 默认开启，默认窗口由
`GRAPHDB_INGEST_RECEIPT_MAX_AGE=12h` 配置。租户
`maintenance.ingest_receipt_max_age_seconds` 省略时继承全局策略，正数覆盖保留
秒数，显式 `0` 关闭该租户回执自动清理；全局开关关闭时不执行自动清理。
后台维护/租户 GC 必须启用，回收异步执行。保留期按持久化 `finished_at` 计算，
重放不会续期。保留期内，相同批次或幂等键
仍按原规则返回历史结果或报告身份冲突，批次状态查询不受影响。失败和未完成
回执不由此策略删除。过期回执被 GC 实际删除后，状态查询返回 `404`，旧身份
可能作为新请求处理；上游应在保留窗口内完成重试和结果确认。对于本地 WAL 或 Raft
已受理但尚未完成的请求，GC 会保留其依赖的批次回执和幂等记录，直到请求处理完成。
Raft 在发布准备式 GC 任务前也会重新核对待处理请求。滚动升级期间，等所有副本升级并追平后
再恢复回执 GC。历史 GC 命令重放时保持原有行为。此策略不改变 `/v1/commits` 的幂等记录。

当 `GRAPHDB_INGEST_COLLECTOR_STATUS_MATERIALIZED=false` 时，还没有持久化状态的采集器
需要保留批次回执，供重启后重建游标和累计计数。单独的幂等键副本仍可到期回收。
已有持久化状态的采集器会继续更新该状态，因为更早的批次可能已经回收。
GC 只清理已被持久化状态覆盖的过期批次。
配置方式见 [GC](tasks-maintenance.zh-CN.md#gc)。

### 每个 writer 的 WAL CAS cohort

在 `GRAPHDB_COORDINATION=local` 下，同一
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

### WAL 受理与状态查询

3.3.0 使用对象存储持久化 WAL 段和检查点。下文涉及本地文件和 fsync 的说明仅适用于 2.x。

`graphdb serve` 默认同步接入并返回 `200/207`。单机 Compose 默认启用同步落盘的 WAL，
直接运行单机二进制时可设置 `GRAPHDB_INGEST_MODE=wal` 启用同一路径。
该模式会先把请求追加到进程级分段 WAL；不同租户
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

采集端收到 202 后保存批次身份与 `status_url`，可以继续提交下一批，另行查询
`committed` 或 `failed`。提交结果不确定时使用原幂等键重试。
需要等待最终结果的调用方可以发送 `Prefer: wait=committed`。单机 WAL 会立即调度
该批及同租户的前序批次，跳过常规合批等待，保留失败重试的退避。开启 S3 自适应刷新时，
若同租户还有正在受理的并发请求，可以从首批入队起最多等待 50 毫秒，且不超过刷新间隔。
没有并发受理时立即调度。请求取消、超时、
服务故障或强制关闭会结束等待，但不会撤销已持久化接管的批次。服务故障按存储错误
返回，不会误报为请求超时。保留 `Location`，恢复后查询状态，或使用相同批次身份重试：

```sh
curl -sS "$WRITER/v1/ingest/batches/aws/collector-a/aws-batch-001" \
  -H 'X-Tenant-ID: demo'
```

acceptance body 返回本地实例标识；`Location` header 和 `status_url` 指向同一本地状态资源：

```http
HTTP/1.1 202 Accepted
Location: /v1/ingest/batches/aws/collector-a/aws-batch-001
Content-Type: application/json

{
  "writer_id": "writer-a",
  "batch_id": "aws-batch-001",
  "state": "accepted",
  "durability": "durable",
  "accepted_at": "2026-07-30T00:00:00Z",
  "estimated_flush_at": "2026-07-30T00:00:10Z",
  "status_url": "/v1/ingest/batches/aws/collector-a/aws-batch-001"
}
```

收到持久化的 `202` 后，如果原写入节点突然停止，使用不同实例 ID 的新节点可能
已就绪，但仍在等待原 WAL 租约到期和接管。在这段时间里，`status_url` 可能暂时
返回 `404`。请在恢复期限内退避轮询。需要重发时，保持租户、来源、采集器、
批次 ID、幂等键和请求内容不变。回执过期被回收后也会返回 `404`，此时重发
可能产生一次新写入。

轮询返回的资源，直到 `state` 变为 `committed` 或 `failed`。`recovery_pending=true`
表示当前节点正在重建已知批次的 WAL 状态。终态响应包含最终结果。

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

#### 2.x 本地磁盘版的 WAL 配置与恢复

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

单机 Compose 支持从环境变量或 `.env` 传入 `GRAPHDB_INGEST_FLUSH_INTERVAL`。低流量场景可用
`GRAPHDB_INGEST_FLUSH_INTERVAL=500ms docker compose up -d` 缩短调度等待，
较短的窗口也会减少同一次 flush 合并批次的机会。

WAL 在 HTTP 监听前完成恢复并持有目录进程锁。损坏的中间记录会阻止启动；
只有最后一个 segment 的不完整尾记录会被截断。已经 durable accepted 的
请求即使客户端断开也会继续写入；manifest 已发布但 ingest metadata 尚未
完成的请求会用 WAL 中已 fsync 的 PREPARED 提交计划恢复，不会重复增加
graph version。首次遇到历史 loose commit 尾部时会将其并入 segment；该租户
随后不再承担这次迁移成本。

WAL 为终态记录保留独立额度。旧卷已耗尽额度时，恢复过程可为每条已恢复的待决请求追加一条有界的终态记录，再回收旧段。单条受理记录和准备计划即使单独存放也超过 WAL 预算时，该批次进入 `failed`，可按原状态地址查询。其他待决批次造成的暂时空间不足仍走重试。

在普通 Raft HA 和按租户分片的 HA 中，硬清除后旧代次的 WAL 回执不再可查。重建租户后可以复用批次 ID。若状态查询必须对应原来的那次接收，请把接收响应中的 `accepted_lsn` 作为同名查询参数传入。

非分片和按租户分片的 Raft HA 在数据组所有副本启用协议 13 后，可用 `GRAPHDB_HA_INGEST_RECEIPT_RETENTION` 为新受理的 WAL 批次设置终态保留期，默认 `0s`。从批次进入 `committed` 或 `failed` 起算。客户端应保存完整的 `status_url`，包括返回的 `accepted_lsn` 和 `accepted_epoch`。租户迁移后原地址和到期时间继续有效。回收前，同内容使用已受管理的幂等键重试会取回原受理，不同内容返回 409。回收后原状态地址返回 404，批次 ID 和幂等键可复用。待决批次和此前未设置期限的回执沿用原有规则。从批次历史推导的采集器状态按仍保留的记录计算。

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

### 本地 WAL 发布

单进程独占数据目录，保持每个租户的 WAL 顺序。WAL fsync 后返回 `202 Accepted`，
本地状态 URL 报告发布和终态，重启恢复时可能显示 `recovery_pending`。
临时存储错误继续重试，确定性的语义或生命周期冲突可进入失败终态。
保留数据目录与实例 ID，降级前先排空待处理 WAL。详见[本地磁盘运维](../local-disk.zh-CN.md)。

CMDB 采集场景的批次建议：

- 从每批 200 个逻辑 CMDB 组开始，本地磁盘和请求超时稳定后再接近 500；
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

## Content Hash / No-op Writes

commit 和 ingest 作用于当前图。如果结果 logical content hash 与当前已存图相同，GGraphDB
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
- 副本／远程索引重建，或其他阻塞性维护；本地有序重建允许 ingest 继续发布；
- commit tail 过长；
- 租户实体/边/对象/字节配额超限。

WAL flush 的条数和字节阈值也限制每个未准备的合并组。合并 PREPARED 超过帧／段上限时，
只在计划尚未持久化前拆分；已准备的恢复组保持原子发布。实际 commit tail 满时仍须 compact。

WAL HTTP 请求在解码 JSON 前获取有界写入槽，但受理时不执行图发布背压检查。
commit tail、对象存储与 CAS 压力由 flush worker 检查；已受理批次重发仍能取得原确认。
WAL 磁盘／队列上限及租户生命周期检查保持生效。直接 ingest 仍在解码前检查发布背压。
未准备分组会拆分以利用剩余 commit-tail 容量，即使组大小未超过总上限；tail 满时仍等待
compact。已持久化 PREPARED 的组保留原子发布，不能拆开。

后台索引发布最多尝试三次，包含首次更新；只重试明确的对象存储不可用、CAS 冲突和
操作超时。每次重试前释放旧读视图、构建／内存预留及队列位置，然后重新捕获当前图，
在原 writer fence 下排队重建。八个后台 worker 的总限额包含正在退避的任务，避免重试
扩张为无界队列。永久错误或重试耗尽后，索引健康仍显示 stale，由自动维护或显式 rebuild
修复；已经发布的图提交仍然持久化。合并等待及前驱等待均响应取消，取消的队列项仍保留
前驱顺序屏障，后继不能提前发布。图已发布后的取消不会回滚已提交数据。

## 2.4.4 写入保护

新版本的批量摄取在确认接收前检查路径长度：按 URL path 转义后的字节数，`source` 最多 255 字节，`collector_id`、`batch_id`、`idempotency_key` 最多 247 字节，均不允许 NUL。无效请求返回 `400 / bad_request`，不进入 WAL。旧版已接收且尚未准备发布的此类请求会自动记录为 `failed`，后续合法批次继续处理；可通过原状态 URL 查询失败结果。身份编码、历史数据及 Raft 升级限制见[运维说明](../product-operations.zh-CN.md)。
