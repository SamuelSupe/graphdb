# PostgreSQL-CAS 多 writer Ingest WAL（1.3）

> 历史记录 / Historical record: 本文保留当时构建、版本及 PASS/FAIL/未运行结论。当前使用说明与发行状态见[文档入口](README.md)。

> Historical 1.x document. For current 2.3.0 deployment use [local disk](local-disk.md); PostgreSQL coordination and separate reader/writer modes are unsupported.


[English](ingest-wal-multiwriter-design.md)

## 状态与范围

本文是 GGraphDB 1.3 的实现合同。该合同仍受发行门禁约束：本文定义目标
合同和上线规则，但不宣称当前分支已经通过集成、崩溃恢复或容量证据。

WAL 只覆盖 `POST /v1/ingest/batches`。直接 commit、schema mutation、租户
生命周期操作和维护任务继续使用现有写入路径与 fencing 规则。

## 已冻结合同

| 范畴 | 1.3 规则 |
| --- | --- |
| WAL 所有权 | 每个 writer 在自己的持久卷上拥有独立的分段 WAL；不同 writer 不共享 WAL 卷。 |
| 持久性 | durable 确认只覆盖原 writer 进程故障，前提是原持久卷能够恢复；持久卷永久丢失不在保证内。 |
| 图数据权威 | 不可变图对象和对象存储中已发布的 manifest 仍是图数据真源。PostgreSQL 只保存协调状态，不是图或 WAL 存储。 |
| PostgreSQL 内容 | 只保存 tenant head/generation、幂等 reservation/result、collector 状态和批次协调元数据；payload、WAL record、commit segment 和图数据不写入 PG。 |
| 顺序 | 单 writer 内按 WAL LSN/FIFO；跨 writer 按成功的 PostgreSQL head CAS 顺序，不提供全局 HTTP 到达 FIFO。 |
| 已接收响应 | `202 Accepted` 表示 writer 已经持久接管请求，不是同步提交结果。 |
| 重试 | CAS、PostgreSQL 和对象存储暂时故障使用重基、退避和有界缩批重试；已接收请求不能因为重试预算耗尽而失败。 |
| 终态失败 | 确定性的请求、语义或生命周期 fencing 错误可以进入 `failed`，并必须在最终 batch result 中可见。 |
| owner 路由 | 稳定的 `GRAPHDB_INSTANCE_ID` 标识 WAL owner。状态 URL 必须路由回该 writer，包括该 writer 正在恢复 WAL 时。 |
| 支持拓扑 | 同一租户允许 2–8 个 writer 并发接收；扩展目标是跨租户，而不是单热点租户线性提速。 |
| 升级 | 1.2 direct writer 与 1.3 WAL writer 可在同一个 v5 PostgreSQL 协调合同上受控滚动混跑。 |

## 数据与协调流

```mermaid
flowchart LR
  Client[Ingest 客户端] --> W1[Writer A\n本地 WAL + fsync]
  Client --> W2[Writer B\n本地 WAL + fsync]
  W1 --> R1[有界租户批次\n重基/缩批]
  W2 --> R2[有界租户批次\n重基/缩批]
  R1 --> O[(S3/RustFS\n不可变 segment + manifest)]
  R2 --> O
  R1 -. 原子 head CAS + 元数据 .-> P[(PostgreSQL schema v5)]
  R2 -. 原子 head CAS + 元数据 .-> P
  O --> Readers[Reader 集群\n对象存储图数据]
```

WAL 准入先做静态校验，写入完整请求并等待 `fsync`，再返回 `202`；不要求
先完成 PostgreSQL 往返。PostgreSQL 暂时不可用时，writer 可以继续接收，直到
本地有界 WAL 高水位要求在写入下一条记录前返回 `429` 或 `503`。

每个 writer 按租户攒批。flush 读取最新 head 和 write context，按本地 WAL
顺序应用请求，把不可变候选对象写入对象存储，然后执行一个 PostgreSQL 事务。
该事务必须同时 CAS tenant head，并完成该批次的所有幂等结果、collector 更新、
legacy mirror outbox 和派生任务元数据。

在 `local` 或 PostgreSQL 协调下，单个 writer 的一次 flush 中，连续至少两个
非 atomic mutation 请求带有相同的 `expected_version` 时组成 CAS cohort。写入方
针对共同加载的图基线只比较一次该 expected version 和每个请求的前置条件；通过
的请求仍保留独立结果，并按该 writer 的 WAL 顺序获得连续逻辑版本。变化后的
cohort 只做一次 COW apply，写一个 commit segment，并发布一个 manifest 候选。
atomic、不同 expected version，或没有 expected version 但带前置条件的请求都是
隔离 barrier，因此 barrier 前后的请求仍可各自组成 cohort 或走普通 fast path。

共同 expected version 已过期时，该 writer 的 cohort 成员全部以 terminal
`version_conflict` 结束且不发布图版本。PostgreSQL writer 仍必须让完整候选赢得
tenant head CAS；跨 writer 只按成功的 head CAS 排序。败方重新加载新 head，但
不会与其他 writer 交换或合并 payload，也不会把 expected-version cohort 重基到
另一个 writer 的版本；若 expected version 已过期，败方 cohort 全部终止，候选
对象保持不可见。

## HTTP 确认与状态

1.3 WAL 响应在既有 batch 身份上增加 owner 身份：

```json
{
  "batch_id": "aws-batch-001",
  "state": "accepted",
  "durability": "durable",
  "accepted_at": "2026-08-31T10:00:00Z",
  "estimated_flush_at": "2026-08-31T10:00:10Z",
  "writer_id": "writer-a",
  "status_url": "/v1/ingest/writers/writer-a/aws/collector-a/aws-batch-001"
}
```

`Location` 和 `status_url` 指向 owner-routed batch status 资源。1.3 路径为
`/v1/ingest/writers/{writer_id}/{source}/{collector_id}/{batch_id}`。网关或服务
路由必须使用 `writer_id` 把查询发给拥有该 WAL 的 writer，不能随机负载均衡 owner
status 请求。旧路径 `/v1/ingest/batches/{source}/{collector_id}/{batch_id}` 继续
保留以兼容已有客户端。

需要等待最终结果时可发送：

```http
Prefer: wait=committed
```

等待会主动要求调度器尽快 flush 到该请求的 accepted LSN，不再等待完整的
`GRAPHDB_INGEST_FLUSH_INTERVAL`。同租户已受理请求仍按 WAL 顺序合并、串行发布，
失败重试仍遵守已有退避；普通 202 请求继续使用配置的批处理周期。

请求取消、超时、WAL 服务故障或强制关闭都会结束等待。服务故障按存储错误返回，
不会误报为请求超时。这不撤销持久化接管：保留 `Location`，恢复后查询状态，或复用
相同批次身份重试。正常关闭前已完成的结果仍可取得。

状态可以是 `accepted`、`prepared`、`retrying`、`published`、`committed` 或
`failed`。writer 启动恢复期间应返回 `recovery_pending: true`，不能把已经持久接管
的记录错误当成 404。客户端重试同一源页面时必须复用相同的 `batch_id` 和
`idempotency_key`。

## 发布协议

1. 不依赖 PostgreSQL 完成请求静态校验，把完整 payload 写入 writer 本地 WAL 并
   `fsync`。
2. 返回 `durability=durable`、稳定 `writer_id` 和 owner-routed status location
   的 `202`。
3. 按一个租户的本地 WAL 顺序形成有界批次；未解决的前序记录形成 FIFO barrier，
   后续记录不能越过它。
4. 读取 PostgreSQL 最新 head 和对象存储不可变 write context，生成有序 logical
   commits 与确定性的幂等结果。
5. 把 base revision/generation、write-context、每请求 commit/result、最终
   head/version 和 `DataMD5` 写入持久化的 `PREPARED` attempt；这些输入用于
   确定性重建候选对象，不直接持久化 candidate object key/hash。
6. 将不可变 commit segment 和候选 manifest 写入对象存储。
7. 在同一个 PostgreSQL 事务中完成 head CAS，并原子结束该批次的所有幂等
   reservation、collector 更新和协调元数据。
8. PostgreSQL CAS 成功后先完成必需的 ingest batch record；随后向 WAL 追加
   `PUBLISHED`，并追加终态 `FINALIZED` 或 `FAILED`。派生索引、物化 collector
   view、trace 和 metrics 可以异步修复，不能永久阻止安全完成的 WAL 回收。

没有 guard 的普通 CAS 失败不是损坏。下一次 attempt 重新加载新 head 并重基；持续
冲突时在请求和 cohort barrier 处缩小发布前缀，并使用指数退避和抖动。expected
version 已不再当前的 guarded 请求遵循上面的 cohort 终态规则，不会重基到另一个
版本。落败的候选对象保持不可见，经过安全宽限期后可由 GC 回收。

## 故障与生命周期规则

- PostgreSQL 或对象存储暂时故障时，已接收记录保持 pending、可重试，不会静默切换
  到 local coordination。
- 如果 PostgreSQL 或对象存储 coordination marker 探测仅返回暂时不可用/超时，
  WAL writer 可以 degraded 启动；先恢复本地 owner 身份和 WAL，再在依赖不可达
  期间提供 owner status 和 durable `202` 准入。required schema 或 coordination
  marker 缺失/不匹配属于语义错误，启动必须 fail closed。
- WAL 容量、pending age 和为状态记录预留的空间都是硬边界。达到高水位后，在写入
  下一条 accepted payload 前拒绝新准入；owner status 和恢复仍须可用。
- `PREPARED` 恢复要区分普通的过时 CAS attempt 与模糊事务。通过 head identity 和
  持久幂等结果决定重基、收尾或 repair。
- freeze、delete、restore fencing 优先于未发布 WAL；相关记录可以最终成为生命周期
  失败。已经通过 head CAS 的 version 不会被后续生命周期操作回滚。
- 进程重启后必须以相同稳定实例身份重新挂载原 WAL 卷。若该卷永久丢失，1.3 不
  承诺恢复此前已经确认的请求。

### 恢复内存边界

local 和 PostgreSQL WAL writer 均使用逐条扫描：校验 CRC/LSN 后只索引请求身份、
状态和磁盘位置，不常驻所有记录的原始 payload，也不在启动时展开所有待恢复图数据。
已 finalized/failed 的请求从索引移除；未完成请求保留原 ACCEPTED LSN，防止尚未
加载的 payload 被 prune。全部扫描和 owner 校验完成后才启动回放。

前缀分段清理可能移除已完成请求的 ACCEPTED，但其后续 PREPARED 和终态记录
仍留在其他未完成请求保留的分段中。恢复时只记录缺少 ACCEPTED 的批量 PREPARED
的 record ID 和首次 LSN，不保留其 payload。只有后续相同 ID 的 FINALIZED 或
FAILED 才能消除该缺口；仅有 PUBLISHED 不够。扫描结束仍存在缺口、终态前又有
同 ID 的新 ACCEPTED，或 prepared item 格式不完整，仍会在回放和清理前拒绝启动。
CRC/LSN 校验保持不变；混合批次中正常待恢复请求的计划仍按需加载，不会被一并
跳过。此类恢复不需要手工删除 WAL 文件。

回放时按需读取 ACCEPTED/PREPARED，所有恢复 worker 共享
`GRAPHDB_INGEST_QUEUE_MEMORY_MAX_BYTES`（默认 256MiB）的**编码输入量预算**；
普通请求同时受 flush 请求数和字节阈值限制。一次执行完成或进入重试后释放图 payload，
重试从最新持久化的 PREPARED 位置重新加载。未加载请求仍支持状态查询、幂等去重和
等待提交。pending bytes 仍表示全部未完成 ACCEPTED 的 WAL 字节量，用于准入背压，
不等于当前驻留内存。

已持久化的 PREPARED 组、相同 expected_version 的非 atomic CAS cohort 不能随意
拆分。单个请求或不可拆分组超过预算时，独占恢复加载窗口，并记录
`ingest_recovery_oversized_group`。因此此预算不是 RSS/Go heap 硬上限：还需为轻量索引、
单条 WAL 读取缓冲（payload 上限 64MiB）、JSON 展开及存储执行预留内存。扫描仍需读取
全部留存 WAL；本优化不把启动时间变成与 WAL 大小无关，也不改变 WAL 格式、owner
校验、durable `202` 或 SDK 合同。

## 配置与部署

协调 WAL profile 要求 generic S3 兼容对象存储、PostgreSQL 协调、CAS writer 拓扑
和稳定实例身份：

```ini
GRAPHDB_MODE=writer
GRAPHDB_STORAGE=s3
S3_PROVIDER=generic-s3
GRAPHDB_COORDINATION=postgres
GRAPHDB_WRITER_TOPOLOGY=cas
GRAPHDB_POSTGRES_DSN=postgres://<user>:<password>@<host>:5432/<db>
GRAPHDB_POSTGRES_SCHEMA=graphdb_coordination
GRAPHDB_COORDINATOR_NAMESPACE=<stable-cluster-id>
GRAPHDB_INSTANCE_ID=<stable-writer-id>
GRAPHDB_INGEST_MODE=wal
GRAPHDB_INGEST_WAL_DIR=/var/lib/graphdb/wal/ingest
GRAPHDB_INGEST_WAL_DURABILITY=sync
```

每个 writer 使用独立的持久读写卷和唯一的 `GRAPHDB_INSTANCE_ID`；绝不能把一个
WAL 目录挂载给两个 writer。滚动升级先用 direct 模式启动 1.3 二进制，验证 v5
协调平面，再逐个 writer 启用 WAL。降级前必须停止新 WAL 准入，等待该 writer 的
本地 WAL 全部 finalized，再切回 direct；存在 pending WAL 时禁止降级。

## 发行证据

在该 profile 宣布为正式发行能力前，验收矩阵必须覆盖同租户 2、4、8 writer，每个
writer 的 CAS cohort 与 atomic barrier，跨 writer 相同幂等身份，CAS 重基/缩批和
过期 expected-version 终止，PostgreSQL 故障与 WAL 高水位准入，从
`ACCEPTED` 到 `FINALIZED` 的崩溃切点，生命周期 fencing，owner 路由与
`recovery_pending`，以及 1.2 direct/1.3 WAL 混跑。没有 commit-bound 运行证据前，
不暗示任何性能数字。
