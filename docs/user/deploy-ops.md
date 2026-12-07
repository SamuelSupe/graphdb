# GGraphDB 2.x: deploy-ops

Applies to **GGraphDB 2.7.6**; see [release validation](../release-checklist.md#276-qualification) and [version boundaries](../naming-and-compatibility.md).

[中文](deploy-ops.zh-CN.md)

GGraphDB 2.x defaults to standalone with one process and a persistent local directory. New installations
and replacements of 1.x need a fresh directory; existing 2.0/2.1 directories can
be reused after stopping the old process. See [version boundaries](../naming-and-compatibility.md).

The same release supports optional [Raft](../raft-ha.zh-CN.md) and [tenant sharding](../sharding.zh-CN.md) with independent replica directories. For cluster administration and upgrades use the [Raft operations guide](../raft-operations.zh-CN.md). The examples below start standalone.

- [Start, write, and query](../../README.md)
- [Configuration, directory ownership, recovery, and validation](../local-disk.md)
- [Object-storage snapshots and on-demand restore](../object-backup.md)
- [API user guide](README.md)

Start the container:

```sh
docker compose up -d --build
```

Stop the service before using offline tools on its directory. Use HTTP for live administration.

Version 2.4.3 automatically repairs standalone management metadata during normal access, without extra configuration. A valid recovery copy preserves the original state and fields; without one, a valid manifest and no active purge fence permit reconstruction as active. See the [operations notes](../product-operations.zh-CN.md) for recovery semantics, resource limits and the Raft boundary.

## Automatic profiling uploads

`graphdb serve` enables dd-trace-go profiling independently of OpenTelemetry tracing
and `GRAPHDB_PPROF_ENABLED`. At startup, it collects two consecutive one-minute
CPU profiles, with heap and goroutine snapshots at the end of each round. It then
pauses until the next 15-minute cycle, measured from startup. Normally uploads
arrive near minutes 1, 2, 16, 17, plus collection and network overhead.

Delta profiles are explicitly disabled, even if `DD_PROFILING_DELTA=true`:
`heap.pprof` contains cumulative `alloc_*` and current `inuse_*` values. Each cycle
uploads at most two distinct batches; network retries may produce additional HTTP
requests. Collection may continue while uploads are pending. A cycle times out
after five minutes on failure, and shutdown cancels unfinished work. Profiling
failures do not prevent the business API from serving.

| Environment variable | Default / meaning |
| --- | --- |
| `DD_PROFILING_ENABLED` | `true`; set `false` to disable automatic profiling |
| `DD_SERVICE` | Falls back to `GRAPHDB_SERVICE_NAME`, then `graphdb`, when unset or empty |
| `DD_AGENT_HOST` | `datakit-service.datakit` |
| `DD_TRACE_AGENT_PORT` | `9529`; valid range 1–65535 |
| `DD_ENV` / `DD_VERSION` / `DD_TAGS` | SDK profiling metadata |

The default destination is `http://datakit-service.datakit:9529/profiling/v1/input`.
The port variable uses the SDK's standard name, `DD_TRACE_AGENT_PORT`.
No public pprof listener is required. The SDK includes
`metrics.json` alongside profiles. Extra Go execution traces and SDK instrumentation
telemetry default to disabled; their explicit SDK environment settings are honored.

Search logs for `profiling_enabled`, `profiling_upload_completed` (`status=ok/error`),
`profiling_start_failed`, `profiling_collect_failed`, or `profiling_window_timeout`.
Go permits only one CPU profiler at a time, so manual `/debug/pprof/profile`
requests can conflict with automatic CPU collection. Disable automatic profiling
and restart before sustained manual CPU profiling.
