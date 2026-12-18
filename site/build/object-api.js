import { parse } from "yaml";
import { object } from "./editions.js";

// Keep translations keyed by operation. A changed contract must not silently
// attach a description to a different endpoint.
const groups = [
  [
    "Service status",
    "服务状态",
    {
      "GET /ui/": "打开双语管理控制台",
      "GET /openapi.yaml": "获取 OpenAPI 规范",
      "GET /v1/health": "检查进程存活和协调器状态",
      "GET /v1/readiness": "检查服务是否可以接收请求",
      "GET /v1/diagnostics": "查看进程、对象存储、写入准入和 WAL 诊断信息",
      "GET /v1/metrics": "通过管理端口导出 Prometheus 指标",
    },
  ],
  [
    "History and recovery",
    "历史与恢复",
    {
      "GET /v1/history": "列出当前租户保留的历史版本",
      "GET /v1/graph/at": "按版本或时间重建历史图",
      "POST /v1/tenants/{tenant_id}/branch-at": "从历史图创建新租户",
      "GET /v1/ops/dr/probe": "验证可恢复性，保留现有数据",
      "GET /v1/ops/cost": "查看各租户对象请求量、字节数和存储开销",
    },
  ],
  [
    "Writes and ingestion",
    "写入与采集",
    {
      "POST /v1/commits": "直接提交一次原子变更",
      "POST /v1/ingest/batches": "提交带有幂等标识的采集批次",
      "GET /v1/ingest/batches/{source}/{collector_id}/{batch_id}": "查询 WAL 批次状态或最终回执",
      "GET /v1/ingest/writers/{writer_id}/{source}/{collector_id}/{batch_id}":
        "按写入节点查询批次状态的旧路径，已停用",
      "POST /v1/imports": "上传 CSV 或 JSONL，启动可恢复的批量导入",
      "GET /v1/ingest/collectors/{source}/{collector_id}": "查看采集器已物化的状态",
      "GET /v1/ingest/deadletters/{source}": "列出来源的死信批次",
      "POST /v1/ingest/deadletters/{source}/replay": "重放未解决的死信批次",
    },
  ],
  [
    "Graph schema",
    "图模型",
    {
      "GET /v1/ci-types": "列出旧版 CI 类型元数据",
      "GET /v1/entity-types": "列出实体类型",
      "GET /v1/relation-types": "列出关系类型",
      "GET /v1/relation-schemas": "列出关系属性定义",
      "PUT /v1/relation-schemas/{relation_type}": "创建或替换关系属性定义",
      "DELETE /v1/relation-schemas/{relation_type}": "删除关系属性定义",
    },
  ],
  [
    "Queries",
    "查询",
    {
      "POST /v1/query": "执行 JSON DSL 查询",
      "POST /v1/query/stream": "逐行返回 JSON 查询结果",
      "POST /v1/query/graphql": "执行 GraphQL 文档",
      "POST /v1/query/gql": "执行旧版 FIND 或 MATCH 文本查询",
      "POST /v1/query/gql/stream": "逐行返回旧版文本查询结果",
      "GET /v1/query/templates": "列出查询模板",
      "POST /v1/query/templates": "创建或替换查询模板",
      "POST /v1/query/templates/{name}/run": "执行指定模板",
      "GET /v1/queries/running": "列出当前进程中正在执行的租户查询",
      "DELETE /v1/queries/running/{query_id}": "取消当前进程中的查询",
    },
  ],
  [
    "Tenants and backups",
    "租户与备份",
    {
      "GET /v1/tenants": "列出租户",
      "POST /v1/tenants": "创建或物化租户元数据",
      "GET /v1/tenant-usage": "查看租户对象数量、字节数和保留情况",
      "GET /v1/tenants/{tenant_id}": "读取租户状态和元数据",
      "PUT /v1/tenants/{tenant_id}": "替换租户展示信息",
      "DELETE /v1/tenants/{tenant_id}": "软删除租户",
      "POST /v1/tenants/{tenant_id}/disable": "禁用租户写入",
      "POST /v1/tenants/{tenant_id}/enable": "恢复已禁用或软删除的租户",
      "POST /v1/tenants/{tenant_id}/purge": "永久清除租户下的所有对象",
      "POST /v1/tenants/{tenant_id}/clone": "将当前快照克隆到新租户",
      "POST /v1/tenants/{tenant_id}/backup": "启动租户备份任务",
      "GET /v1/tenants/{tenant_id}/backups": "列出已完成的对象存储备份",
      "POST /v1/tenants/{tenant_id}/restore": "根据备份键启动恢复任务",
      "POST /v1/tenants/{tenant_id}/restore-drill": "启动恢复演练",
    },
  ],
  [
    "Scans and export",
    "扫描与导出",
    {
      "GET /v1/entities": "按类型、来源或分片分页读取实体",
      "GET /v1/entities/stream": "逐行返回当前实体",
      "GET /v1/entities/{id}": "按 ID 读取实体",
      "GET /v1/edges": "分页读取当前边",
      "GET /v1/edges/stream": "逐行返回当前边",
      "GET /v1/export/snapshot": "分页导出当前快照",
      "GET /v1/export/snapshot/stream": "流式导出当前快照",
    },
  ],
  [
    "Indexes",
    "索引",
    {
      "GET /v1/indexes": "获取持久化索引目录",
      "POST /v1/indexes": "创建二级索引定义",
      "GET /v1/indexes/definitions": "列出二级索引定义",
      "DELETE /v1/indexes/definitions/{name}": "删除二级索引定义并排队执行清理工作",
      "POST /v1/indexes/rebuild": "重建持久化索引",
      "GET /v1/indexes/health": "检查持久化索引健康状态",
      "GET /v1/indexes/tasks/{task_id}": "查看索引重建任务",
    },
  ],
  [
    "Coordination and maintenance",
    "协调与维护",
    {
      "GET /v1/control/reader-freshness": "查看读节点版本和提交尾部状态",
      "GET /v1/control/writer-lease": "读取当前写租约和隔离令牌",
      "GET /v1/control/reader-lag": "读取读节点进度的兼容路径",
      "GET /v1/control/reader-fleet-readiness": "查看本地读节点对该租户的就绪状态",
      "GET /v1/control/reader-traffic-gate": "检查本地读节点能否接收流量",
      "POST /v1/control/recover": "恢复连续的孤立提交",
      "GET /v1/control/integrity-audit": "审计清单、快照和索引完整性",
      "POST /v1/control/repair": "检查或执行租户修复",
      "POST /v1/control/cleanup-commits": "清理不再被引用的过期提交对象",
      "POST /v1/control/gc": "执行有上限的租户垃圾回收",
      "POST /v1/compact": "合并当前图数据并返回发布结果",
    },
  ],
  [
    "Settings and tasks",
    "配置与任务",
    {
      "GET /v1/source-policy": "读取来源优先级策略",
      "PUT /v1/source-policy": "替换来源优先级策略",
      "POST /v1/backup-automation/reset": "放弃当前自动备份周期",
      "GET /v1/backup-automation": "查看最近一次自动备份周期",
      "GET /v1/tenant-config": "查看租户运行时配置覆盖项",
      "PUT /v1/tenant-config": "替换租户运行时配置覆盖项",
      "GET /v1/tasks": "列出运维任务",
      "POST /v1/tasks": "创建运维任务",
      "GET /v1/tasks/{task_id}": "查看指定任务",
      "POST /v1/tasks/{task_id}/cancel": "取消排队中或运行中的任务",
      "POST /v1/tasks/{task_id}/retry": "重试失败或已取消的任务",
    },
  ],
];

export function objectApi(zh) {
  const spec = parse(object.read("docs/openapi.yaml"));
  if (spec.info.version !== object.version) throw new Error("OpenAPI version mismatch");
  const operations = new Map();
  for (const [path, methods] of Object.entries(spec.paths)) {
    for (const [method, op] of Object.entries(methods)) {
      if (/^(get|put|post|delete|patch|options|head|trace)$/.test(method))
        operations.set(method.toUpperCase() + " " + path, op);
    }
  }
  const result = [
    zh
      ? "对象存储版 v" +
        object.version +
        " 提供以下 HTTP 接口。租户请求请携带 `X-Tenant-ID`。查看[请求示例](quickstart.zh-CN.md)或下载[完整 OpenAPI 规范](../openapi.yaml)。"
      : "HTTP operations for the object storage edition v" +
        object.version +
        ". Send `X-Tenant-ID` for tenant requests. See the [request examples](quickstart.md) or download the [full OpenAPI contract](../openapi.yaml).",
  ];
  for (const [en, cn, translations] of groups) {
    result.push(
      "\n## " + (zh ? cn : en) + "\n",
      zh ? "方法 | 路径 | 用途" : "Method | Path | Purpose",
      "--- | --- | ---",
    );
    for (const [key, label] of Object.entries(translations)) {
      const op = operations.get(key);
      if (!op) throw new Error("Unknown API operation " + key);
      operations.delete(key);
      const [method, path] = key.split(" ");
      const status = op.deprecated ? (zh ? "（已弃用）" : " (deprecated)") : "";
      result.push("`" + method + "` | `" + path + "` | " + (zh ? label : op.summary) + status);
    }
  }
  if (operations.size) throw new Error("Missing translations for " + [...operations.keys()]);
  return result.join("\n");
}
