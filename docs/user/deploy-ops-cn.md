# 部署与运维

[English](deploy-ops.md)

## 运行模式

```sh
GRAPHDB_MODE=all|writer|reader
```

- `all`：单个本地进程，适用于开发环境或小规模部署。
- `writer`：生产环境的写入和控制进程。
- `reader`：读取和查询进程。

生产环境的写入边界是每个租户只有一个活跃 Writer 进程。Writer lease 和
manifest CAS 用于防止意外启动的重复 Writer 或陈旧 Writer，它们不是多 Writer
调度器。

GraphDB 优雅退出时会先排空 HTTP 请求，然后退休仍与当前退出实例的 owner 和
fence 匹配的 Writer lease。存在活跃后台任务的 lease 和条件更新失败的 lease
将继续保留并等待过期；进程崩溃或被强制终止后的 lease 同样依赖过期机制释放。

各个 Reader 相互独立。它们维护本地缓存，但对象存储仍然是最终数据源。

## 对象存储

本地文件存储：

```sh
GRAPHDB_STORAGE=local
GRAPHDB_DATA_DIR=.graphdb
```

兼容 S3 的对象存储：

```sh
GRAPHDB_STORAGE=s3
S3_ENDPOINT=http://127.0.0.1:39000
S3_BUCKET=graphdb
S3_PATH_STYLE=true
S3_REGION=us-east-1
S3_ACCESS_KEY_ID=graphdbadmin
S3_SECRET_ACCESS_KEY=graphdbsecret
GRAPHDB_PREFIX=graphdb
```

每个租户的数据存储在以下路径：

```text
<GRAPHDB_PREFIX>/tenants/<tenant-id>/
```

## 重要环境变量

服务配置：

- `GRAPHDB_ADDR=:8080`
- `GRAPHDB_PREFIX=graphdb`
- `GRAPHDB_POLL_INTERVAL=15s`
- `GRAPHDB_READER_CACHE_IDLE_TTL=5m`（独立于轮询间隔；设为 `0` 可关闭空闲图缓存淘汰）
- `GRAPHDB_INSTANCE_ID=<stable-instance-name>`

查询准入：

- `GRAPHDB_QUERY_MAX_CONCURRENT=64`
- `GRAPHDB_QUERY_MAX_PER_TENANT=32`
- `GRAPHDB_QUERY_QUEUE_TIMEOUT=5s`

读取路径：

- `GRAPHDB_READ_MAX_CONCURRENT=128`
- `GRAPHDB_READ_MAX_PER_TENANT=64`
- `GRAPHDB_READ_QUEUE_TIMEOUT=500ms`
- `GRAPHDB_READ_OBJECT_MAX_CONCURRENT=128`
- `GRAPHDB_READ_OBJECT_SINGLEFLIGHT=true`
- `GRAPHDB_PARQUET_DECODE_MAX_CONCURRENT=2`
- `GRAPHDB_READER_INDEX_CACHE_MAX_BYTES=256MiB`
- `GRAPHDB_READER_ENTITY_PAGE_CACHE_ENTRIES=0`（继承 `GRAPHDB_READER_INDEX_CACHE_ENTRIES`；正数独立设置解码缓存条目数）
- `GRAPHDB_READER_ENTITY_PAGE_CACHE_MAX_BYTES=0`（自动预算最高 512MiB；正数可覆盖此上限）
- `GRAPHDB_READER_CATCHUP_TIMEOUT=20s`
- `GRAPHDB_SNAPSHOT_LOAD_CONCURRENCY=8`
- `GRAPHDB_COMMIT_SEGMENT_LOAD_CONCURRENCY=8`

已解码实体页与快照边分片共享此预算，它独立于原始索引字节缓存、完整图缓存。例如设置条目数 `8192`、字节预算 `2GiB`，并为其他缓存、在途解码和 GC 留出空间。预算为估算权重，不是预留内存或 RSS 上限；新参数为 0 时保留旧行为。

点查和查询实体扫描共享相同版本及 ETag 等完整校验身份的在途页解码，等待者可独立取消。超大页不清空热点缓存，点查仅复制实际返回实体。观测 `graphdb.index_lookup.decode_reuses`、`decode_shared_wait_ms` 及 `decoded_cache_*` 字段（相同前缀）；`decoded_cache_evictions_total` 和 `decoded_cache_oversized_total` 为进程缓存累计值。

完整图缓存的容量估算在全局锁外完成，冷加载和刷新仍受加载并发限制。已完成结果直接交付本次等待者，不因缓存淘汰或 TTL 到期而重做；新请求仍按 TTL 校验，交付仍检查失效代次、版本下限及更新版本。无需新增配置或更新 SDK。

新增 `graphdb.storage.reader_cache.prepare_entry`（容量计算耗时）与 `graphdb.storage.reader_cache.load_result`（结果复用及重试原因）span。属性前缀为 `graphdb.reader_cache.`：重点关注 `prepare_ms`、`entry_bytes`、`result_reused`、`result_reason`，以及缓存事件 `load_retry_<reason>`。

写入路径：

- `GRAPHDB_WRITE_MAX_CONCURRENT=32`
- `GRAPHDB_WRITE_MAX_PER_TENANT=1`
- `GRAPHDB_WRITE_QUEUE_TIMEOUT=2s`
- `GRAPHDB_WRITE_EXECUTION_TIMEOUT=5s`
- `GRAPHDB_COMMIT_NOOP=false`（控制 `/v1/commits`、`/v1/async_commits`，以及 direct 和 WAL 模式的 `/v1/ingest/batches`）
- `GRAPHDB_ASYNC_COMMIT_NOOP` 已废弃，仅在未设置 `GRAPHDB_COMMIT_NOOP` 时作为兼容别名使用
- `GRAPHDB_ASYNC_COMMIT_LIFECYCLE_CHECK=cached`
- `GRAPHDB_ASYNC_COMMIT_MAX_DELAY=5s`
- `GRAPHDB_ASYNC_COMMIT_MAX_REQUESTS=100`
- `GRAPHDB_ASYNC_COMMIT_MAX_MUTATIONS=1000`
- `GRAPHDB_ASYNC_COMMIT_MAX_BYTES=64MiB`
- `GRAPHDB_ASYNC_COMMIT_TOTAL_MAX_BYTES=2GiB`
- `GRAPHDB_ASYNC_COMMIT_MAX_RETRIES=1`
- `GRAPHDB_ASYNC_COMMIT_RETRY_DELAY=1s`
- `GRAPHDB_ASYNC_COMMIT_FLUSH_TIMEOUT=2m`
- `GRAPHDB_ASYNC_COMMIT_MERGE_ON_COMMIT=false`
- `GRAPHDB_ASYNC_COMMIT_VALIDATE_RELATION_REFERENCES=true`
- `GRAPHDB_WRITE_MAX_COMMIT_TAIL=20000`
- `GRAPHDB_WRITE_CACHE_MAX_TENANTS=128`
- `GRAPHDB_WRITE_CACHE_MAX_BYTES=4GiB`
- `GRAPHDB_ENTITY_PAGE_PACK_MAX_BYTES=32MiB`
- `GRAPHDB_INDEX_ENTITY_RECORDS=false`
- `GRAPHDB_INGEST_COLLECTOR_STATUS_MATERIALIZED=true`

如需严格串行化请求，请保持 `GRAPHDB_WRITE_MAX_PER_TENANT=1`。设置为 `2` 至
`4` 可以对背压检查和提交后的元数据收尾操作进行有限流水线处理；manifest 发布
仍受每租户单 Writer 锁保护。设置为 `0` 会关闭这一准入限制，仅应在受控测试中
使用。

Writer 图缓存最多保留 `GRAPHDB_WRITE_CACHE_MAX_TENANTS` 个活跃租户，并受
`GRAPHDB_WRITE_CACHE_MAX_BYTES` 估算内存上限共同约束；达到任一上限时按 LRU
淘汰租户。将任一配置设为 `0` 会关闭 Writer 图缓存。

可观测性：

- `GRAPHDB_SLOW_QUERY_THRESHOLD=500ms`
- `GRAPHDB_OTLP_ENDPOINT=http://otel-collector:4318/v1/traces`
- `GRAPHDB_OTLP_INSECURE=true`
- `GRAPHDB_SERVICE_NAME=graphdb`

## MinIO 本地环境

```sh
docker compose up --build
```

该命令会启动 MinIO、创建 `graphdb` bucket，并以 `all` 模式启动 GraphDB。

## RustFS 读写分离环境

```sh
docker compose -f docker-compose.rustfs.yml up --build
```

默认服务：

- `graphdb`：Writer，监听 `:38080`
- `graphdb-reader`：Reader，监听 `:38081`
- `rustfs`：对象存储，监听 `:39000`

可选的 Reader 扩容 profile：

```sh
docker compose -f docker-compose.rustfs.yml --profile scale-readers up --build
```

## Reader 新鲜度

单个 Reader：

```sh
curl -sS "$READER/v1/control/reader-freshness" -H 'X-Tenant-ID: demo'
```

Reader 集群就绪状态：

```sh
curl -sS "$READER/v1/control/reader-fleet-readiness?min_ready=1" \
  -H 'X-Tenant-ID: demo'
```

流量门控：

```sh
curl -sS "$READER/v1/control/reader-traffic-gate?min_ready=1" \
  -H 'X-Tenant-ID: demo'
```

只有当 Reader 能够报告所需版本，或者 Reader 集群门控返回 ready 时，才应将其
视为可以接收流量。如果没有外部路由器，每个 Reader 都可以将此端点暴露给部署
系统或负载均衡器作为健康检查端点。

## 指标、日志和链路追踪

指标：

```sh
curl -sS "$BASE/v1/metrics"
```

重要的指标系列包括 HTTP 延迟、查询延迟、写入背压、对象存储延迟、CAS 冲突、
commit tail 长度、Reader 可见版本以及索引健康状态。

HTTP access、写入/控制审计、数据摄取、索引重建、慢查询和背压事件均以 JSON
Lines 格式输出到 stdout。

设置 `GRAPHDB_OTLP_ENDPOINT` 后，链路数据会通过 OTLP/HTTP 导出。

## 生产运维规则

- 每个租户始终只保留一个活跃 Writer。
- 多个 Reader 应相互独立运行，并使用相同的对象存储 prefix。
- 需要保证写后读新鲜度的流程应使用 `min_version`。
- 监控 commit tail，并保持自动 compact 开启。
- 定期执行索引健康检查；仅在明确需要深度校验时使用 `?deep=true`。
- 按计划执行恢复演练、完整性审计和 GC。
- 将对象存储延迟和 `429` 背压视为采集器减速信号，而不是数据丢失。
- 在提高单租户 Writer 并发度之前，将采集器批次大小调整为每批 200 至 500 个
  逻辑 CMDB 分组。小批次会成倍增加 commit、manifest、幂等记录和采集器元数据
  对象的写入次数。
- 使用相同的 `batch_id` 和 `idempotency_key` 重试 `429`，同时采用指数退避和
  随机抖动。重试相同的源数据页时不得创建新的幂等键。
