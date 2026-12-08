# 诊断指标与采集

适用于 **GGraphDB 2.7.8**；发行资格见[版本验证](release-checklist.md#278-qualification)，升级约束见[版本边界](naming-and-compatibility.zh-CN.md)。

单机 direct/WAL、单组 Raft、catalog、数据分片和 router 均提供本地诊断。数据库节点使用管理监听器 `GET /v1/metrics`、`GET /v1/diagnostics`；兼容单监听器部署也保留入口。router 使用自身监听器上的同名路径，必须携带 `Authorization: Bearer <router token>`，只接受 GET。

2.4.3将 HTTP 499（调用方取消）在外层 HTTP span 和 API span 均标记为错误；API 属性 `graphdb.api.result=canceled`，并保留实际 HTTP 状态码。不能将旧版外层 span 的非错误状态当作请求成功。

采集每个进程的私有地址，不能经过只选择 Leader 或 readiness 正常成员的负载均衡器。drain、quorum 丢失、catalog 不可达时仍能采集。指标采集不访问 Leader、请求读屏障、遍历持久化对象或获取共享应用屏障。磁盘检查使用文件系统状态调用；缓存仅遍历已受限的本地 leader/placement 缓存及当前 Raft 成员。

## 覆盖范围

| 排查方向 | 主要指标 |
| --- | --- |
| 请求与查询 | 中断流计入 HTTP 请求数和耗时，已发送的 HTTP 状态码保留。`graphdb_http_interrupted_streams_total` 单独统计服务端中断连接的次数。指标包括 `graphdb_http_requests_total`、`graphdb_http_request_duration_seconds`、`graphdb_queries_total`、查询耗时、慢查询、读版本及 catch-up；`graphdb_queries_running` 为本进程运行或等待准入的查询数 |
| 并发与排队 | `graphdb_admission_{enabled,active,waiting,global_limit,per_tenant_limit,queue_timeout_seconds}{pool}（query/read/write）`；已有读、写准入等待直方图和背压原因计数 |
| 存储容量 | `graphdb_filesystem_{inspection_success,total_bytes,available_bytes,minimum_free_bytes,write_ready}{role}（data/wal/raft）`；分别检查配置的真实目录。相同文件系统的各角色容量不能相加；JSON 中 `filesystem_id` 可识别共享磁盘。旧 `graphdb_disk_*` 数据磁盘指标继续保留 |
| inode（2.4.3） | `graphdb_filesystem_{inodes_known,total_inodes,available_inodes,minimum_free_inodes}{role}`；`inodes_known=0` 表示文件系统未提供有限 inode 总量或检查失败。`write_ready` 同时考虑字节与已知 inode 余量；不足时 diagnostics 标记 `disk_inodes_low`（独立 WAL/Raft 带角色前缀）。共享文件系统的 inode 数不能按角色相加 |
| 单机 WAL | 既有 WAL append、字节、fsync 耗时/失败、写入及持久化 LSN、磁盘/缓冲占用、接入积压数量/字节/最老年龄、flush 批量/耗时、恢复及去重指标 |
| Raft 状态 | `graphdb_raft_node_info`、`state`、`term`、`commit_index`、`applied_index`、`application_lag`、`leader_known`、`leader_changes_total`、`voters`、`learners`、`draining`、`protocol_version`、`failed`、`tick_seconds`、`election_timeout_seconds`；`status_observation_known`、`status_age_seconds` 表示状态采样有效性和年龄；`durable_commit_index`、`durable_application_lag` 为当前本地持久化提交位置和应用积压 |
| Raft 提案与应用 | `proposal_bytes`、`pending_proposals`、`pending_reads`、`application_bytes`、`application_commits_total`、`application_entries_total`；操作耗时和当前并发见下文 |
| 副本复制与发送 | `graphdb_raft_peer_{progress_known,match_index,next_index,replication_lag,recent_active,learner,paused,send_queue,control_send_queue,inflight_messages}{peer_id}`；`graphdb_raft_events_total{event="transport_queue_full"}` 记录有界发送队列丢弃 |
| 快照与 Raft 磁盘 | `graphdb_raft_snapshot_{index,bytes,failed}`、`graphdb_raft_storage_{inspection_success,bytes}`；快照捕获、构建、持久化、发送、恢复的耗时/失败；数据库大小包含可重用页面，不代表有效日志大小 |
| Raft 接入积压 | `graphdb_raft_ingest_{observation_known,pending_requests,pending_bytes,observed_timestamp_seconds}`；采用现有本地接入缓存，不在 scrape 时重建。缓存未初始化或被生命周期/恢复操作失效时 known=0，缺失数量不能当作零 |
| 维护及迁移 | 既有维护阶段耗时、内存池估算、任务失败转换及索引健康；`graphdb_ha_*` 提供 maintenance capture/prepare/poll、ingest flush poll、租户分配和各迁移阶段的操作统计；`maintenance_deferred/selected` 事件显示维护跳过及选择，`maintenance_prepare_conflict/maintenance_write_pause/maintenance_write_deferred` 显示准备失效、租户准入暂停及被暂停的新写入；`graphdb_ha_maintenance_writes_paused` 显示当前本地暂停状态，`migration_export_build` 操作及 `migration_export_chunk` 事件显示导出构建和块读取 |
| catalog | `graphdb_catalog_{observation_known,version,shards,draining_shards,move_errors,observed_timestamp_seconds}`、`tenants{state}`、`moves{phase}`；从已提交 catalog 操作及现有迁移巡检更新，不在采集时扫描 catalog |
| router 与发现 | `graphdb_router_{draining,placement_cache_entries,placement_cache_valid_entries,placement_cache_retained_entries,catalog_unavailable,catalog_last_success_timestamp_seconds}`；placement hit/miss/invalidation、`placement_stale_fallback`、代理响应类别、429 背压和传输失败事件；`graphdb_sharding_client_*` 提供 leader 缓存、最后成功发现时间、GET 重试和发现/请求耗时 |
| 进程与内存 | `graphdb_build_info`、`graphdb_process_start_time_seconds`、`graphdb_go_goroutines`、堆对象/累计分配字节、Go runtime 保留内存、GC 次数及 GC CPU 秒数；采集使用 `runtime/metrics`，不调用全量 `ReadMemStats` |

`graphdb_raft_tick_seconds` 表示心跳间隔，`graphdb_raft_election_timeout_seconds` 表示最短选举等待；随机化后的等待小于其两倍。排查换主时将持久化/传输长尾与这个窗口比较，不能把最短等待当作接管时延承诺。

指标的精确定义随 `/v1/metrics` 的 HELP 输出。未发生过的操作/事件可能尚无样本；累计 counter、直方图的 count/sum 及 leader 变化从进程启动计数，重启后归零。

inode 持续紧张时，可使用新增的本地文件/目录变化、空目录清理、GC 保留分类和活跃读视图观测；具体指标、日志字段、链路关联及统计边界见 [inode 诊断](inode-diagnostics.zh-CN.md)。

## 操作耗时

`graphdb_{raft,ha,router,sharding_client}_operation_seconds{operation,status}` 为直方图，提供 `_bucket`、`_sum` 和 `_count`；`*_operations_inflight{operation}` 为当前执行数。status 固定为 `ok/error/timeout/canceled`。操作名固定，不使用租户、URL、请求身份或错误内容作为标签。

有限耗时桶从 1ms 到 1800s，覆盖短请求与长时间快照/维护操作，超过上限进入 `+Inf` 桶。


`snapshot_cleanup` 独立记录旧快照文件清理，失败后每 5 秒重试。`graphdb_raft_snapshot_cleanup_failed=1`、JSON 的 `raft.snapshot_cleanup_error` 和 `problems` 中的 `raft_snapshot_cleanup_failed` 表示清理积压；它不会设置 `raft.error`、暂停写入或否定多数派就绪。仍应检查容量和权限。快照构建、持久化或恢复失败继续遵循原有保护。

`status_sample` 记录每秒一次的本地 Raft 状态采样。采样卡住时只有这个后台任务等待，周期诊断不重复向 Raft 发起同步状态请求；`status_age_seconds` 从采样开始计时，超过 10 秒时 JSON 增加 `raft_status_stale`。持续阻塞可同时观察 `operations_inflight{operation="status_sample"}` 和采样年龄。

Raft 主要操作为 `proposal`、`read_barrier`、`quorum_barrier`、`persist`、`configuration_persist`、`apply`、`snapshot_capture/build/persist/restore/send`、`message_send`、`control_send`。`proposal` 从节点提案入口到本地应用回应；业务拒绝的 HTTP 命令仍可能成功提交，应同时看 HTTP 状态。`apply` 包含一个有界日志窗口中的应用批次，不等于一条业务请求。`persist` 记录 Ready 持久化检查，包括无需磁盘事务的纯控制状态；这些快速检查会稀释百分位，排查慢盘应结合较慢耗时桶的增量、文件同步及 OS 指标。发送耗时包含编码后的传输准备和 HTTP 回应。`control_send` 记录独立发送的心跳、选主和响应消息，日志追加和快照仍使用数据队列；`send_queue` 为两个队列的合计，`control_send_queue` 为控制队列，两个队列分别最多 128 包。

router `proxy_read/write` 覆盖 Leader 查找及响应转发；4xx/5xx 记为 error，可用事件类别区分业务拒绝、背压和上游故障。sharding client `read/write_request` 计至 HTTP 响应头，响应体读取另由调用方处理；`leader_lookup` 包含缓存，`leader_discovery` 只记录网络发现。GET 重试沿用已有规则，指标不会引入写请求自动重放。

```promql
# Raft 提案 p99，按进程查看
histogram_quantile(0.99, sum by (job, instance, le) (
  rate(graphdb_raft_operation_seconds_bucket{operation="proposal",status="ok"}[5m])))

# 当前排队请求
graphdb_admission_waiting

# Leader 观察到的复制积压，排除未知进度
graphdb_raft_peer_replication_lag and (graphdb_raft_peer_progress_known == 1)

# 近五分钟发送错误/超时次数
sum by (job, instance) (increase(graphdb_raft_operation_seconds_count{
  operation=~"message_send|control_send|snapshot_send",status=~"error|timeout"}[5m]))
```

## 单机 WAL 受理与终态延迟

HTTP 202 的耗时衡量采集请求到 WAL 受理响应的时间。终态直方图
`graphdb_ingest_wal_terminal_duration_seconds` 从批次的 `accepted_at` 起算，
到后台完成 WAL 终态处理时记录，包含等待调度、发布和重试的时间。
重启后完成的批次也从原始受理时间起算，包含停机时间，可能拉高恢复窗口的 P99。
`state="committed"` 和 `state="failed"` 分开统计。每条已受理的 WAL 记录完成时记一次，
包括重新进入 WAL 后以幂等结果完成的重试。用
`graphdb_ingest_queue_oldest_seconds` 同时观察仍在等待的批次。

```promql
# 按实例查看 HTTP 202 受理 P99
histogram_quantile(0.99, sum by (instance, le) (
  rate(graphdb_http_request_duration_seconds_bucket{
    method="POST",route="POST /v1/ingest/batches",status="202"}[5m])))

# 按实例查看受理到提交 P99
histogram_quantile(0.99, sum by (instance, le) (
  rate(graphdb_ingest_wal_terminal_duration_seconds_bucket{state="committed"}[5m])))
```

## 观察边界与部署

### 本地写入等待与 WAL checkpoint

本地 `/v1/commits` 在持久化发布并将索引任务排入版本顺序后，可以释放租户的发布名额。
每租户额外允许的索引收尾请求数最多等于其写入并发上限；达到该上限后，后续提交仍持有
租户名额至完成。所有请求一直计入全局 `graphdb_admission_active{pool="write"}`，
并在索引和幂等收尾完成后才返回。因此本地写入的 `per_tenant_limit` 约束发布阶段，
包含索引收尾的请求总数最多为该值的两倍，且仍受全局上限约束。远程/复制路径不提前释放。

分析提交延迟时，区分 HTTP 的 `write_admission.acquire`、
`graphdb.storage.commit.index_wait_previous`、
`graphdb.storage.commit.index_resource_wait`、
`graphdb.storage.maintenance.memory_budget_wait`、
`graphdb.storage.maintenance.build_slot_wait` 与实际 `update_indexes`。
预算等待记录 `estimated_bytes/reserved_bytes/budget_bytes`，构建等待记录 `build_limit`，
这些属性均位于 `graphdb.maintenance.*` 下。嵌套阶段的分位数不能直接相加。

WAL checkpoint 先固定已持久化的前缀，再在后台扫描和编码；期间 writer 继续处理 append。
前缀文件在 checkpoint 完成前不会被其他 prune 删除；新记录保留为恢复后缀。安装和回收
仍保留必要的同步与持久化边界校验，不改变 WAL/checkpoint 的文件格式。
普通终态完成仅触发一个有界、可合并的清理请求，不占住 flush worker 等待 checkpoint；
空间压力、启动恢复和正常关闭仍明确等待需要的 checkpoint。

日志 `ingest_wal_checkpoint_started/completed/failed` 记录起始 LSN、段数量、总耗时或错误。
链路 `graphdb.storage.ingest_wal.checkpoint` 下的 `scan/write/install/prune` 分别区分
扫描、编码写入、安装边界同步和旧段回收。`wait_committed.force_flush` 表示同步请求触发
批量发布；它不改变持久化受理后的取消和重试语义。

[2.2.4 的离线恢复保护](https://github.com/SamuelSupe/graphdb/blob/v2.7.2/docs/product-p0-p1-review5-2026-10-03.zh-CN.md)在 CLI 错误中区分角色目录锁、Raft 数据库锁和归档目标子目录冲突；失败命令以非零状态退出。这些命令在 HTTP 服务之外运行，没有新增服务指标。Raft 启动的目录锁冲突也记录在启动日志；先检查所有角色目录的真实占用进程，不要删除锁文件绕过检查。

[2.2.4 的完整性保护](https://github.com/SamuelSupe/graphdb/blob/v2.7.2/docs/product-p0-p1-review4-2026-10-03.zh-CN.md)将已确认迁移分块的本地丢失/摘要变化作为副本应用故障；结合节点诊断的 `error`、应用位置和 `apply` 错误计数判断，不能只看提案是否多数派成功。Raft 快照图校验错误计入既有 `snapshot_build`（源端构建）或 `snapshot_restore`（接收端）操作失败，错误包含租户；源文件恢复或成员重建后再核对应用位置。合法的输入拒绝仍可能成功消费日志，需结合 409 和 catalog 的 `move.error`；缺少分块绑定的旧 importing 状态也返回 409，不是物理坏盘诊断。

数据前缀绑定不一致会在启动日志中报告原值和配置值；启动拒绝时没有新的 HTTP 指标。已运行节点收到前缀不符的命令，按 `apply` 故障观察；快照命名空间不符按上述构建/恢复故障观察。错误包含对象键或前缀，先核对全组 `GRAPHDB_PREFIX`，恢复原配置后检查应用位置和已确认数据。

`/v1/metrics` 和 `/v1/diagnostics` 使用最近一次本地 Raft 状态采样，JSON 提供 `status_known`、`status_age_seconds`、`status_observed_at`。term、配置、复制进度等值可能在存储或 Raft 阻塞期间变旧；本地错误、Leader ID、摘流状态及 `durable_commit_index/durable_application_lag` 直接读取当前进程状态。后两项只表示本地已经持久化的提交，不包含尚未持久化的 Raft 内存进度。`/v1/health`、私有控制接口和升级预检继续读取实时状态，阻塞时可能等待。文件系统检查等 OS 调用仍可能受到宿主机停顿影响。

Raft state/leader_known/recent_active 描述本地观测。副本 match 记录日志复制位置。用逐节点 applied_index/application_lag 判断应用积压时，同时检查采样年龄。从 2.7.3 起，写入确认前会先推进处理该写入的副本的实时应用位置。诊断采样仍可能滞后。`application_bytes` 统计已载入内存的应用数据，写入反压还会检查已持久化但尚未应用的日志量。Follower 无 Leader 的进度信息时 `progress_known=0`。catalog 和接入数量为本地缓存，应结合 known 字段和观测时间解读。

JSON 诊断保留构建、部署、协调、磁盘、WAL、Raft 和问题列表，并增加准入、查询数量、逐副本状态和已有接入/catalog 观察。HTTP 200 表示诊断接口可读，不能据此放流；router JSON 返回本地 drain/cache 状态，不主动探测集群，也不声称集群健康。数据库诊断的可选 `X-Tenant-ID` 任务查询会读取该租户最多 100 条任务，通用周期采集不带此头。

[采集配置示例](../deploy/prometheus/scrape.yml.example) 列出全部部署形态。只保留实际使用的 job，替换地址；单机示例使用生产模板的管理端口 8081，Raft 为 8082，分片节点需显式配置 `GRAPHDB_ADMIN_ADDR=:8082`。监控连接管理网络，router token 挂载为只读文件，不能把 Raft 8081 传输端口当作管理端口。每组配置固定 `raft_group` 标签，避免不同组的 peer_id 混淆。混部升级期间旧程序没有新增指标，两条磁盘告警切换到新 `graphdb_filesystem_*` 后需保留旧版本的监控直至完成升级。

[22 条告警示例](../deploy/prometheus/graphdb.rules.yml) 覆盖容量、Raft 状态采样失效/过期、应用/复制积压、持久化/传输、频繁选主、准入压力、迁移错误、router 上游故障、目录失联及单机 WAL 积压。目录失联指标表示最近一次读取结果，readiness 不主动探测时可能保留历史值；结合最后成功时间和实际请求判断。阈值与持续时间需依据实际容量和 SLO 调整；`up`/抓取丢失告警由监控平台提供。OS CPU、RSS、文件描述符、磁盘 IOPS/延迟和网络吞吐需配合 node_exporter/容器监控，不能把 Go runtime 保留内存当 RSS。在线接口不执行全图完整性审计，索引健康仍需周期运行既有检查。

指标基数保护：未匹配 HTTP 路径统一使用 unmatched；未知方法使用 OTHER。租户标签共用1024个已准入值的上限，其余及非法值汇总到 __other__，总计数不丢失。已有旧指标标签可能在升级后合并。
