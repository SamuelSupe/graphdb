import { readdirSync, readFileSync } from "node:fs";
import { help } from "./shared.js";

// Navigation order is also the reading order for the previous/next links.
const sections = [
  [
    "rocket",
    "Get started",
    "开始使用",
    [
      ["user/quickstart", "Quick start", "快速开始"],
      ["database-introduction", "Introduction", "数据库简介"],
      ["user/release-deployment", "Install a release", "安装发行版"],
      ["management-ui", "Management console", "管理控制台"],
      ["user/usage-manual", "Usage manual", "使用手册"],
      ["user/README", "User guide", "用户指南"],
    ],
  ],
  [
    "waypoints",
    "Work with graphs",
    "图数据开发",
    [
      ["user/data-model", "Data model", "数据模型"],
      ["user/write-ingest", "Write and ingest", "写入与采集"],
      ["user/read-query", "Read and query", "读取与查询"],
      ["user/scan-export", "Scan and export", "扫描与导出"],
      ["user/sdk", "Go and Python SDKs", "Go 与 Python SDK"],
      ["distinct-neighbors", "Distinct neighbors"],
    ],
  ],
  [
    "braces",
    "API reference",
    "API 参考",
    [
      ["user/api-map", "HTTP API", "HTTP API"],
      ["graphql", "GraphQL", "GraphQL"],
      ["query_capabilities", null, "查询能力"],
      ["gql", null, "旧文本 DSL"],
      ["error_codes", "Error codes"],
    ],
  ],
  [
    "server",
    "Deployment",
    "部署与配置",
    [
      ["architecture", "Architecture", "系统架构"],
      ["user/deploy-ops", "Deployment and operations", "部署与运维"],
      ["user/tenant-config", "Tenant configuration", "租户与配置"],
      ["local-disk", "Local storage", "本地存储"],
      ["capacity", "Capacity planning", "容量规划"],
      ["security-deployment", "Production security", "生产安全"],
      ["raft-ha", null, "Raft 高可用"],
      ["sharding", null, "租户分片"],
    ],
  ],
  [
    "activity",
    "Operations",
    "运维与恢复",
    [
      ["user/tasks-maintenance", "Tasks and maintenance", "任务与维护"],
      ["object-backup", "Backup and restore", "备份与恢复"],
      ["backup-automation", "Backup automation", "自动备份"],
      ["user/errors-troubleshooting", "Troubleshooting", "故障排查"],
      ["diagnostics-metrics", null, "诊断指标"],
      ["raft-operations", null, "Raft 运维"],
      ["raft-rolling-upgrade", null, "滚动升级"],
      ["product-operations", null, "可靠性与运维"],
    ],
  ],
  [
    "book-marked",
    "Further reading",
    "更多资料",
    [
      ["README", "Documentation index", "文档索引"],
      ["naming-and-compatibility", "Compatibility", "版本兼容性"],
      ["release-checklist", "Release checklist"],
      ["product_function_gaps", null, "产品边界"],
    ],
  ],
  ["files", "Technical notes", "技术专题", []],
];

const chinese = new Set(["architecture", "query_capabilities", "gql", "product_function_gaps"]);
export function catalog() {
  const files = new Map();
  const byPath = new Map();
  const groups = sections.map(([symbol, en, cn]) => ({ symbol, names: [en, cn], items: [] }));
  const names = new Map();
  sections.forEach(([, , , items], index) =>
    items.forEach(([id, en, cn], order) => names.set(id, { index, en, cn, order })),
  );
  for (const file of readdirSync("../docs", { recursive: true }).sort()) {
    if (!/^[\w./-]+\.md$/.test(file)) continue;
    const stem = file.slice(0, -3);
    const id = stem.replace(/\.(zh-CN|en)$/, "");
    const zh = stem.endsWith(".zh-CN") || chinese.has(stem);
    const md = readFileSync("../docs/" + file, "utf8");
    const group = names.get(id);
    const label = (zh ? group?.cn : group?.en) || md.split("\n")[0].replace(/^#\s+/, "");
    const path = help(zh) + id.replace(/README$/, "index-guide") + "/";
    if (byPath.has(path)) throw new Error("Duplicate document " + path);
    const article = {
      path,
      id,
      zh,
      label,
      file,
      md,
      group: groups[group?.index ?? groups.length - 1],
    };
    files.set(file, article);
    byPath.set(path, article);
    article.group.items.push(article);
  }
  for (const group of groups) {
    group.items.sort((a, b) => (names.get(a.id)?.order ?? 0) - (names.get(b.id)?.order ?? 0));
  }
  return { files, byPath, groups };
}
