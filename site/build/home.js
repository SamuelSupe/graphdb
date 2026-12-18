import { home, help, icon, highlight, copyButton, repo, release, version } from "./shared.js";

const queries = [
  [
    "JSON DSL",
    "json",
    "POST /v1/query",
    `{
  "op": "neighbors",
  "id": "person:alice",
  "direction": "out",
  "relation_type": "works_at",
  "limit": 10
}`,
  ],
  [
    "GraphQL",
    "json",
    "POST /v1/query/graphql",
    `{
  "query": "query Find($req: QueryRequest!) { graph(request: $req) { results } }",
  "variables": {
    "req": { "op": "neighbors", "id": "person:alice",
             "direction": "out", "relation_type": "works_at", "limit": 10 }
  }
}`,
  ],
  [
    "Text DSL",
    "sql",
    "POST /v1/query/gql",
    `MATCH person
WHERE name = "Alice"
PATH
STEP OUT REL works_at NODE company
LIMIT 10`,
  ],
];

function queryPanel(zh) {
  return `<div class="workbench">
    <div class="codebar">
      <div class="query-options" role="group" aria-label="${zh ? "查询语言" : "Query language"}">
        ${queries.map(([label], i) => `<button aria-pressed="${!i}" aria-controls="query-${i}">${label}</button>`).join("")}
      </div>
      ${copyButton(zh)}
    </div>
    ${queries
      .map(
        ([, lang, endpoint, code], i) => `<div id="query-${i}" ${i ? "hidden" : ""}>
      <pre tabindex="0"><code>${highlight(code, lang)}</code></pre>
      <div class="endpoint">${icon("terminal")}${endpoint}</div>
    </div>`,
      )
      .join("")}
  </div>`;
}

function graph(zh) {
  const names = [
    ["boxes", "service:api"],
    ["server", "host:app-01"],
    ["database", "db:orders"],
  ];
  return `<div class="network" role="group" aria-label="${zh ? "示例依赖图，选择实体以高亮连接" : "Example graph. Select an entity to highlight its connections."}">
    <svg class="mesh" viewBox="0 0 760 600" aria-hidden="true"></svg>
    ${names.map(([symbol, name], i) => `<button class="node-label node-${i}" aria-pressed="false">${icon(symbol)}${name}</button>`).join("")}
  </div>`;
}

export function landing(zh) {
  const t = (en, cn) => (zh ? cn : en);
  const doc = help(zh);
  const features = [
    [
      "waypoints",
      t("Property graphs", "属性图模型"),
      t("Model entities and typed relationships.", "用实体和有向边描述业务关系。"),
      "user/data-model",
    ],
    [
      "code-xml",
      t("Graph queries", "图查询"),
      t("Traverse paths with JSON DSL or GraphQL.", "支持 JSON DSL 与 GraphQL。"),
      "user/read-query",
    ],
    [
      "layers",
      t("Tenant isolation", "多租户隔离"),
      t("Separate data, indexes and policies by tenant.", "按租户隔离数据、索引与策略。"),
      "user/tenant-config",
    ],
    [
      "hard-drive",
      t("Local storage", "本地持久化"),
      t("Store Parquet files on disk. Back up to S3.", "Parquet 落盘，支持 S3 快照备份。"),
      "local-disk",
    ],
  ];
  const deployments = [
    [
      t("Standalone", "单机部署"),
      t(
        "One Go process serves reads and writes from its own data directory. Explore the graph in the built-in console.",
        "一个 Go 进程处理读写，独占本地数据目录。通过内置控制台浏览和查询图数据。",
      ),
      doc + "local-disk/",
    ],
    [
      t("Raft replication", "Raft 高可用"),
      t(
        "Run three replicas with independent disks. A majority commits writes and elects a new leader after a failure.",
        "三个副本各自使用独立磁盘。写入经多数派确认，主节点故障后由集群重新选主。",
      ),
      help(true) + "raft-ha/",
    ],
    [
      t("Tenant sharding", "租户分片"),
      t(
        "Distribute whole tenants across Raft groups and route requests by tenant ID.",
        "将不同租户分配到多个 Raft 组，由路由服务按租户 ID 转发请求。",
      ),
      help(true) + "sharding/",
    ],
  ];
  const title = t("GGraphDB | Open-source graph database", "GGraphDB | 开源多租户图数据库");
  const description = t(
    "GGraphDB is an open-source, multi-tenant graph database. Model relationships, trace dependencies, and find paths across your data.",
    "GGraphDB 是一款开源的多租户属性图数据库。用实体和关系构建业务拓扑，追踪服务依赖，分析变更影响。",
  );
  const command = `git clone --branch v${version} ${repo}.git
cd graphdb
docker compose up -d --build`;
  return {
    zh,
    title,
    description,
    alternate: home(!zh),
    body: `<main id="main">
      <section class="hero" id="top">
        <div class="wrap">
          <div class="pitch">
            <h1>${t("See how your", "看清数据背后的")}<br><span>${t("data connects.", "每一层关系。")}</span></h1>
            <p>${description}</p>
            <div class="actions">
              <a class="btn primary" href="#quick-start">${t("Get started", "快速开始")} ${icon("arrow-right")}</a>
              <a class="btn secondary" href="${doc}">${icon("book-open")} ${t("Read the docs", "阅读文档")}</a>
            </div>
            <a class="release" href="${release}">${icon("git-branch")} v${version} <span>·</span> ${t("Release notes", "发行说明")} ${icon("arrow-up-right")}</a>
          </div>
          ${graph(zh)}
        </div>
      </section>
      <section class="features wrap" id="capabilities" aria-label="${t("Features", "产品特性")}">
        ${features
          .map(
            ([symbol, title, text, url]) => `<a href="${doc}${url}/">
          ${icon(symbol)}<h2>${title} ${icon("arrow-up-right")}</h2><p>${text}</p>
        </a>`,
          )
          .join("")}
      </section>
      <section id="queries" class="wrap split">
        <div class="intro">
          <h2>${t("Who does Alice work for?", "Alice 在哪家公司工作？")}</h2>
          <p>${t(
            "Start at Alice and follow the outgoing <code>works_at</code> edge. Switch languages to see how each query follows that relationship in the sample graph.",
            "从 Alice 出发，沿着 <code>works_at</code> 这条有向边找到她所在的公司。切换查询语言，比较同一张示例图的不同写法。",
          )}</p>
          <div class="sample"><span>${icon("user-round")}Alice</span><div>works_at</div><span>${icon("building-2")}ACME</span></div>
          <a class="text-link" href="${doc}user/read-query/">${t("Read the query guide", "查看查询指南")} ${icon("arrow-right")}</a>
        </div>
        ${queryPanel(zh)}
      </section>
      <section class="architecture" id="architecture"><div class="wrap split">
        <div class="intro">
          <h2>${t("From one process to a cluster.", "从单机到集群")}</h2>
          <p>${t("Start with a local directory. Add replicas when you need failover, or split tenants into groups as your workload grows.", "从一个本地数据目录起步。需要故障切换时增加副本，租户规模增长后再按组分片。")}</p>
          <a class="text-link" href="${doc}architecture/">${t("Explore the architecture", "了解系统架构")} ${icon("arrow-right")}</a>
        </div>
        <div class="deployments">
          ${deployments
            .map(
              ([name, text, url], i) => `<a href="${url}">
            <img width="100" height="78" src="${home(false)}cluster-${i}.svg" alt="">
            <div><h3>${name}</h3><p>${text}</p></div>${icon("arrow-up-right")}</a>`,
            )
            .join("")}
        </div>
      </div></section>
      <section id="quick-start" class="wrap split">
        <div class="intro">
          <h2>${t("Run your first graph.", "运行你的第一张图")}</h2>
          <p>${t("Start GGraphDB with Docker Compose. When the service is ready, open the console at <code>localhost:8080/ui/</code> to create a tenant and explore the sample data.", "用 Docker Compose 启动服务。就绪后打开 <code>localhost:8080/ui/</code>，创建租户并按指南写入示例数据。")}</p>
          <a class="text-link" href="${doc}user/quickstart/">${t("Follow the quick start", "查看完整步骤")} ${icon("arrow-right")}</a>
        </div>
        <div class="terminal workbench">
          <div class="codebar"><span>${icon("terminal")} Terminal</span>${copyButton(zh)}</div>
          <pre tabindex="0"><code>${highlight(command, "bash")}</code></pre>
        </div>
      </section>
    </main>`,
  };
}
