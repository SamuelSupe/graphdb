# GGraphDB 2.x：deploy-ops

适用于 **GGraphDB 2.7.3**；[发行验证](../release-checklist.md#273-qualification)与[版本边界](../naming-and-compatibility.zh-CN.md)。

[English](deploy-ops.md)

默认部署使用单机单进程和持久化本地目录。新安装及替换 1.x 使用新目录；已有 2.0/2.1
目录可在停止旧进程后沿用。版本与兼容性见[版本边界](../naming-and-compatibility.zh-CN.md)。

同一发行程序支持独立副本目录的 [Raft](../raft-ha.zh-CN.md) 和[租户分片](../sharding.zh-CN.md)。集群管理与升级见 [Raft 运维手册](../raft-operations.zh-CN.md)；以下示例启动默认单机。

- [启动、写入和查询](../../README.zh-CN.md)
- [配置、目录独占、备份恢复与验证](../local-disk.zh-CN.md)
- [对象存储快照备份与按需恢复](../object-backup.zh-CN.md)
- [API 用户手册](README.zh-CN.md)

容器启动：

```sh
docker compose up -d --build
```

停止服务后才能对同一目录执行离线 CLI。在线操作使用 HTTP API。

2.4.3默认支持单机元数据在线自愈，无需额外配置。缺失或损坏的管理记录优先从恢复副本补回；无副本但 manifest 有效且无生效中的 purge 标记时按 active 重建。恢复字段、资源限制及 Raft 边界见[运维说明](../product-operations.zh-CN.md)。

## 自动 Profiling 上报

`graphdb serve` 默认通过 dd-trace-go 向 Datakit 上报 CPU、heap 和 goroutine
profile，独立于现有 OpenTelemetry tracing 和 `GRAPHDB_PPROF_ENABLED`。

- 启动时立即开始第一轮采集，每轮 CPU 采样 1 分钟，heap/goroutine 在该轮末尾取快照。
- 连续完成两轮上报后暂停；以服务启动时间为基准，每 15 分钟开始下一组。
  正常情况下约在第 1、2、16、17 分钟收到数据，实际时间含采集收尾和上传开销。
- 显式关闭增量 profile（即使设置了 `DD_PROFILING_DELTA=true`），上传 `heap.pprof`，
  其中 `alloc_*` 为进程累计分配，`inuse_*` 为当前存活内存。
- 每组最多上报两批不同数据；SDK 的网络重试可能增加 HTTP 请求次数。
  等待上报结果期间采集器仍可能运行；网络异常时整组最长 5 分钟，之后等待下一组。
  上报失败不影响业务 API，服务退出会取消尚未完成的采集和上传。

| 环境变量 | 默认值 / 含义 |
| --- | --- |
| `DD_PROFILING_ENABLED` | `true`；设为 `false` 可关闭自动采集上报 |
| `DD_SERVICE` | 未配置或为空时使用 `GRAPHDB_SERVICE_NAME`，再回退到 `graphdb` |
| `DD_AGENT_HOST` | `datakit-service.datakit` |
| `DD_TRACE_AGENT_PORT` | `9529`，有效范围 1–65535 |
| `DD_ENV` / `DD_VERSION` / `DD_TAGS` | 由 SDK 读取，附加到 profiling 数据 |

默认上报地址为 `http://datakit-service.datakit:9529/profiling/v1/input`。
端口变量统一使用 SDK 标准名称 **`DD_TRACE_AGENT_PORT`**。
无需开启公开 pprof HTTP 接口。
SDK 自带的 `metrics.json` 会随 profile 一起上传；默认关闭额外的 Go execution trace
和 SDK instrumentation telemetry，显式设置相应 SDK 环境变量可以覆盖这两个默认值。

启动后可搜索 `profiling_enabled`，每批结果搜索 `profiling_upload_completed`
（`status=ok/error`），配置或采集异常分别搜索 `profiling_start_failed`、
`profiling_collect_failed`、`profiling_window_timeout`。
自动 CPU 采集期间手动请求 `/debug/pprof/profile` 可能因 Go 进程只能同时运行一个
CPU profiler 而失败；需要连续手动采样时，可先关闭自动采集并重启。
