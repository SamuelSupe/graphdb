import { object } from "./editions.js";

const code = (source, lang = "sh") => "```" + lang + "\n" + source + "\n```";

export function objectGuides(zh) {
  const t = (en, cn) => (zh ? cn : en);
  const link = (id, en, cn) => "[" + t(en, cn) + "](" + id + (zh ? ".zh-CN" : "") + ".md)";
  const quickstart = link("quickstart", "quick start", "快速开始");
  const api = link("api-map", "HTTP API", "HTTP API");
  const intro = t(
    "These requests use the `demo` tenant from the " + quickstart + ".",
    "以下命令使用" + quickstart + "中的 `demo` 租户。",
  );
  const header = " -H 'X-Tenant-ID: demo'";
  const json = " -H 'Content-Type: application/json'";
  const writer = "base=http://127.0.0.1:8080";
  const read = (url) => 'curl -fsS "$base/v1/' + url + '"' + header;
  return {
    "user/write-ingest": [
      t(
        "Create the `demo` tenant as shown in the " +
          quickstart +
          ". Send writes to an `all` or `writer` node.",
        "按" + quickstart + "创建 `demo` 租户。写入请求发给 `all` 或 `writer` 节点。",
      ),
      t("## Atomic commits", "## 原子提交"),
      t(
        "Run this from the v" +
          object.version +
          " source directory. The [sample commit](../../examples/commit.json) creates Alice, ACME and their `works_at` relationship.",
        "在 v" +
          object.version +
          " 源码目录运行以下命令。[示例提交](../../examples/commit.json)会创建 Alice、ACME 和一条 `works_at` 关系。",
      ),
      code(
        writer + "\n" + read("commits") + " \\\n " + json + " --data-binary @examples/commit.json",
      ),
      t(
        "Record `version` and `data_hash`. On a retry, keep the body and `idempotency_key` unchanged. A replay returns the original version. Use a new key for a different change.",
        "保存响应中的 `version` 和 `data_hash`。重试时保持提交内容和 `idempotency_key` 一致，回放会返回原版本。变更内容时请使用新键。",
      ),
      t("## Collector batches", "## 采集批次"),
      t(
        "Submit a [collector batch](../../examples/ingest-cmdb.json) to `POST /v1/ingest/batches`. With WAL enabled, HTTP 202 acknowledges receipt. Poll `status_url` on the writer with the same tenant header. Use `Prefer: wait=committed` to ask the writer to wait.",
        "将[采集批次](../../examples/ingest-cmdb.json)发给 `POST /v1/ingest/batches`。启用 WAL 时，HTTP 202 表示已接收。携带相同租户头，在写入端轮询 `status_url`。也可在提交时用 `Prefer: wait=committed` 请求等待提交。",
      ),
      t(
        "After `committed`, check individual failures and use `result.version` as the read floor. Inspect every item on HTTP 207. A replacement writer may return 404 during takeover. Retry with bounded backoff and keep the original batch ID and payload. After receipt expiry a replay may write again.",
        "等到 `committed` 后检查单项失败，用 `result.version` 作为读取版本下限。HTTP 207 也需逐项检查。切换写节点期间状态查询可能暂时返回 404，请在限定时间内退避轮询，保持原批次 ID 和内容。回执过期后重发可能产生新写入。",
      ),
      link("sdk", "SDK retry guidance", "SDK 重试指南") +
        " · " +
        link("read-query", "Read a committed version", "读取已提交版本"),
    ],
    "user/read-query": [
      intro,
      t("## Find Alice’s employer", "## 查询 Alice 的任职公司"),
      t(
        "Use port 8080 for the single process or 8082 for the Compose reader. In a fresh tenant the first commit has version 1. Replace `min_version` with the version returned by your own write.",
        "单进程使用 8080 端口。使用 Compose 的独立读节点时改为 8082。新租户第一次提交的版本为 1，实际应用请将 `min_version` 替换为写入返回的版本。",
      ),
      code(
        writer +
          "\n" +
          read("query") +
          " \\\n " +
          json +
          ' \\\n  -d \'{"op":"neighbors","id":"person:alice","direction":"out","relation_type":"works_at","min_version":1,"limit":10}\'',
      ),
      t(
        "Look for `company:acme` in the result. A reader below the requested version may report `reader_not_fresh`. Check reader progress and follow the retry hint. Even with `allow_stale=true`, an explicit minimum still applies.",
        "在结果中查找 `company:acme`。读节点尚未追上指定版本时可能返回 `reader_not_fresh`。检查读节点进度，根据提示重试。即使开启 `allow_stale=true`，显式指定的版本下限依然有效。",
      ),
      t("## Queries and streams", "## 查询与流式读取"),
      t(
        "Send GraphQL documents to `POST /v1/query/graphql`. For large results use `POST /v1/query/stream` and consume one JSON value per line. Use `GET /v1/export/snapshot/stream` for snapshot export. The `/v1/query/gql` route accepts the deprecated text DSL.",
        "将 GraphQL 文档发送到 `POST /v1/query/graphql`。结果较大时可用 `POST /v1/query/stream` 逐行读取 JSON。导出快照用 `GET /v1/export/snapshot/stream`。`/v1/query/gql` 用于兼容已弃用的文本 DSL。",
      ),
      t("## Grouping and scan costs", "## 分组与扫描成本"),
      t(
        "For `created_at` and `updated_at`, `having` compares timestamps at nanosecond precision. Group keys are returned as UTC strings. Path sorting, grouping and aggregation use fields from the endpoint entity. `length`, `depth` and `end_id` describe the path itself.",
        "按 `created_at` 或 `updated_at` 分组时，`having` 以纳秒精度比较时间，分组键以 UTC 字符串返回。路径排序、分组和聚合读取终点实体字段，`length`、`depth` 和 `end_id` 仍表示路径属性。",
      ),
      t(
        "Paginated and aggregate queries count examined in-memory index keys toward the scan budget. For neighbor pages the first request may scan edges to build an ordered view. Reusing the view charges only the candidates visited.",
        "分页和聚合都将检查过的内存索引键计入扫描预算。邻居分页首次构建有序视图时可能扫描原始边，复用视图后按实际访问的候选项计算查询成本。",
      ),
      t("## Exact historical reads", "## 精确读取历史版本"),
      t(
        "A minimum version can return a later graph. To reconstruct an exact version, use ",
        "版本下限允许返回更新的图。需要重建指定版本时，请参阅",
      ) +
        link("history", "history and branching", "历史读取与分支") +
        " · " +
        api,
    ],
    "user/history": [
      intro,
      t(
        "Set `maintenance.retain_history_window_seconds` before relying on time travel. The historical graph depends on the retained snapshots and commits.",
        "使用历史读取前，先通过 `maintenance.retain_history_window_seconds` 配置保留窗口。重建历史图依赖保留的快照和提交。",
      ),
      t("## Inspect a version", "## 查看指定版本"),
      code([writer, read("history?limit=10"), read("graph/at?version=1")].join("\n")),
      t(
        "Specify exactly one of `version` or `at` (RFC 3339). A listed version may return HTTP 404 if the replay chain is incomplete or ambiguous.",
        "`version` 与 RFC 3339 格式的 `at` 必须且只能提供一个。历史列表仅显示元数据，重放链缺失或无法唯一确定时，读取可能返回 HTTP 404。",
      ),
      t("## Branch into a fresh tenant", "## 在新租户中创建分支"),
      t(
        "Use the management listener if configured. You need access to both tenants. Pick an unused destination, even an existing version-zero tenant reserves its name.",
        "如果配置了独立管理端口，以下请求请改用管理地址。调用方需要同时拥有源和目标租户权限。目标名称必须未使用，版本为 0 的已有租户也会占用名称。",
      ),
      code(
        'curl -fsS "$base/v1/tenants/demo/branch-at"' +
          json +
          ' \\\n  -d \'{"target_tenant_id":"demo-copy","version":1}\'',
      ),
      t(
        "The new tenant has its own version sequence. If interrupted, retry with the same source, version, graph and destination. A branch copies graph data only. Keep a backup for disaster recovery.",
        "新租户使用独立的版本序列。中断后重试时，保持源租户、版本、图内容和目标租户一致。分支只复制图数据，灾备仍需单独保留备份。",
      ),
      api + " · " + link("tasks-maintenance", "Recovery checks", "恢复检查"),
    ],
    "object-backup": [
      t(
        "Configure an S3 backup repository before creating a tenant snapshot. A tenant backup captures a committed graph. For a full upgrade rollback, preserve the entire object prefix, WAL, configuration and coordinator state. See the [deployment guide](user/release-deployment.md).",
        "创建快照前先配置 S3 备份库。租户备份保存已提交的图。整套部署升级前还需保存完整对象前缀、WAL、配置和协调器状态，详见[部署指南](user/release-deployment.zh-CN.md)。",
      ),
      t("## Locate a snapshot", "## 查找快照"),
      t(
        "Start a backup with `POST /v1/tenants/{tenant_id}/backup` and check its task until completion. Record the `s3://` key in `backup_key`. The backup list is sorted by key. Compare timestamps before choosing a restore point.",
        "通过 `POST /v1/tenants/{tenant_id}/backup` 启动备份，跟踪任务直至成功。保存结果中以 `s3://` 开头的 `backup_key`。备份列表按键排序，选择恢复点时需核对时间。",
      ),
      t("## Validate recovery", "## 验证恢复"),
      t(
        "Run a restore drill via `POST /v1/tenants/{tenant_id}/restore-drill` before restoring. Check the task result. Restore defaults to the same tenant. A platform operator restoring from another tenant must explicitly provide `source_tenant_id`. Tenant-scoped callers cannot override the source.",
        "先通过 `POST /v1/tenants/{tenant_id}/restore-drill` 发起恢复演练，检查任务结果。恢复默认使用同租户备份。跨租户恢复需要平台权限并显式指定 `source_tenant_id`，租户范围内的调用方无法覆盖来源。",
      ),
      t(
        "[Go and Python SDKs](user/sdk.md) · [HTTP API](user/api-map.md)",
        "[Go 和 Python SDK](user/sdk.zh-CN.md) · [HTTP API](user/api-map.zh-CN.md)",
      ),
    ],
    "user/tasks-maintenance": [
      intro,
      t("## Readiness and recovery", "## 就绪与恢复检查"),
      t(
        "When listeners are separate, send administrative requests to `GRAPHDB_ADMIN_ADDR`. Inspect the storage, coordination and WAL status before routing traffic. Check the probe’s `healthy` field even on HTTP 200.",
        "配置了 `GRAPHDB_ADMIN_ADDR` 时，管理请求请使用独立管理地址。接入流量前检查存储、协调和 WAL 状态。恢复探测即使返回 HTTP 200 也要检查 `healthy` 字段。",
      ),
      code(
        [writer, 'curl -fsS "$base/v1/readiness"', read("ops/dr/probe"), read("ops/cost")].join(
          "\n",
        ),
      ),
      t(
        "Cost counters report object operations and bytes on this process. Use your provider’s rates to estimate charges.",
        "成本统计反映当前进程的对象请求次数与字节数。估算费用时需要结合存储服务商的计价方式。",
      ),
      t("## Tasks and indexes", "## 任务与索引"),
      code([read("tasks"), read("indexes/health")].join("\n")),
      t(
        "Use `GET /v1/tasks/{task_id}` for task progress. Check the index version after migration or recovery. Compare representative queries and scans with the source before cutover.",
        "用 `GET /v1/tasks/{task_id}` 跟踪任务。迁移或恢复后检查索引版本，切换流量前将代表性查询和扫描结果与源端对照。",
      ),
      "## Compact",
      t(
        "Use `POST /v1/compact` for synchronous compaction or submit a `compact` task to `POST /v1/tasks` and poll its task ID. Compaction packs small shards and compresses Parquet snapshot data. Check index catch-up and cold reads after completion.",
        "同步压实可用 `POST /v1/compact`。也可以向 `POST /v1/tasks` 提交 `compact` 任务，按任务 ID 查询进度。压实会合并小分片并压缩 Parquet 快照数据，完成后请检查索引追赶进度和冷读取。",
      ),
      link("s3-performance", "S3 performance", "S3 性能调优") +
        " · " +
        link("release-deployment", "Deployment and recovery", "部署与恢复") +
        " · " +
        api,
    ],
  };
}
