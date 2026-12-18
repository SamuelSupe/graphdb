import { readdirSync } from "node:fs";
import { execFileSync } from "node:child_process";
import { object, snapshot } from "./editions.js";
import { objectApi } from "./object-api.js";
import { objectGuides } from "./object-guides.js";

// Navigation order is also the reading order for the previous/next links.
const sections = [
  [
    "rocket",
    "Get started",
    "开始使用",
    [
      ["user/quickstart", "Quick start", "快速开始"],
      ["overview", "Project overview", "项目概览"],
      ["user/upgrade-2.8", "Migrate from 2.8.2", "从 2.8.2 迁移"],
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
      ["user/history", "History and branching", "历史读取与分支"],
      ["examples", "Example files", "示例文件"],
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
      ["user/s3-performance", "S3 performance", "S3 性能调优"],
      ["production", "Production Compose"],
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
      ["release-notes", "Release notes", "发行说明"],
      ["sdk-go", "Go SDK"],
      ["sdk-python", "Python SDK"],
      ["README", "Documentation index", "文档索引"],
      ["naming-and-compatibility", "Compatibility", "版本兼容性"],
      ["release-checklist", "Release checklist"],
      ["product_function_gaps", null, "产品边界"],
    ],
  ],
  ["files", "Technical notes", "技术专题", []],
];

const chinese = new Set(["architecture", "query_capabilities", "gql", "product_function_gaps"]);

function exampleList(ref) {
  const examples =
    ref === "main"
      ? readdirSync("../examples")
      : execFileSync("git", ["ls-tree", "--name-only", ref + ":examples"], { encoding: "utf8" })
          .trim()
          .split("\n");
  return examples
    .filter((file) => /^[\w-]+\.json$/.test(file))
    .map((file) => "- [" + file + "](" + file + ")")
    .join("\n");
}

export function catalog(edition) {
  const files = new Map();
  const byPath = new Map();
  const groups = sections.map(([symbol, en, cn]) => ({ symbol, names: [en, cn], items: [] }));
  const names = new Map();
  sections.forEach(([, , , items], index) =>
    items.forEach(([id, en, cn], order) => names.set(id, { index, en, cn, order })),
  );

  function add(file, slug, md = edition.read(file), archive) {
    const stem = file.replace(/^docs\//, "").slice(0, -3);
    const id = slug || stem.replace(/\.(zh-CN|en)$/, "");
    const zh = stem.endsWith(".zh-CN") || chinese.has(stem);
    const group = names.get(id);
    let label = (zh ? group?.cn : group?.en) || md.split("\n")[0].replace(/^#\s+/, "");
    if (archive) label = archive + " · " + label;
    const path =
      edition.docsRoot(zh) +
      (archive ? "archive/" + archive + "/" : "") +
      id.replace(/README$/, "index-guide") +
      "/";
    if (byPath.has(path)) throw new Error("Duplicate document " + path);
    const article = {
      edition,
      path,
      id,
      zh,
      label,
      file,
      md,
      archive,
      group: groups[group?.index ?? groups.length - 1],
    };
    if (!archive) {
      files.set(file, article);
      article.group.items.push(article);
    }
    byPath.set(path, article);
    return article;
  }

  const archives = new Map();
  function historical(tag, file) {
    const key = tag + ":" + file;
    if (!archives.has(key))
      archives.set(
        key,
        add(
          file,
          file.replace(/\.(zh-CN\.|en\.)?md$/, ""),
          file === "examples/README.md" ? "# Examples\n\n" + exampleList(tag) : snapshot(tag, file),
          tag,
        ),
      );
    return archives.get(key);
  }

  const cloud = edition === object;
  if (cloud) {
    // This tag also contains legacy local-disk manuals. Only advertise
    // guides that describe the object storage release.
    for (const id of [
      "README",
      "management-ui",
      "naming-and-compatibility",
      "user/README",
      "user/quickstart",
      "user/release-deployment",
      "user/s3-performance",
      "user/sdk",
      "user/upgrade-2.8",
    ]) {
      for (const ext of [".md", ".zh-CN.md"]) add("docs/" + id + ext);
    }
    for (const id of [
      "architecture",
      "architecture.en",
      "invariants.zh-CN",
      "architecture-3.2-validation.zh-CN",
      "object-storage-read-wal.zh-CN",
      "wal-admission-3.2.zh-CN",
      "wal-burst-3.2.zh-CN",
    ])
      add("docs/" + id + ".md");
    const checklist = "docs/release-checklist.md";
    add(checklist, null, edition.read(checklist).split("## 2.8.1 qualification")[0]);
    add("deploy/production/README.md", "production");
  } else {
    for (const file of readdirSync("../docs", { recursive: true }).sort()) {
      if (/^[\w./-]+\.md$/.test(file)) add("docs/" + file);
    }
    add("internal/storage/README.md", "storage");
  }
  add("sdk/go/graphdb/README.md", "sdk-go");
  add("sdk/python/README.md", "sdk-python");
  add("SECURITY.md", "security");
  add("CONTRIBUTING.md", "contributing");
  const release = "release/" + (cloud ? "object-storage" : "local-disk");
  const notes = edition.read(release + ".md");
  const [english, chineseNotes] = notes.split("## 中文说明");
  for (const zh of [false, true]) {
    const ext = zh ? ".zh-CN.md" : ".md";
    add("README" + ext, "overview");
    const localized = cloud && chineseNotes ? (zh ? chineseNotes.trim() : english) : notes;
    add(release + ext, "release-notes", localized);
    add("examples/README" + ext, "examples", exampleList(edition.ref));
    if (cloud) {
      add("docs/user/api-map" + ext, null, objectApi(zh));
      for (const [id, parts] of Object.entries(objectGuides(zh)))
        add("docs/" + id + ext, null, parts.join("\n\n"));
    }
  }
  for (const group of groups) {
    group.items.sort((a, b) => (names.get(a.id)?.order ?? 0) - (names.get(b.id)?.order ?? 0));
  }
  return { files, byPath, groups, historical };
}
