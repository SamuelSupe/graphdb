import { catalog } from "./catalog.js";
import { renderArticle } from "./markdown.js";
import { editions, object, other } from "./editions.js";
import { escape, icon, search } from "./shared.js";

function directory(zh, groups, edition) {
  const { help, version } = edition;
  const target = other(edition);
  const t = (en, cn) => (zh ? cn : en);
  const root = edition.docsRoot(zh);
  const starts = [
    [
      "rocket",
      "user/quickstart",
      t("Quick start", "快速开始"),
      t("Run a local instance and open the console.", "启动本地服务，打开管理控制台。"),
    ],
    edition === object
      ? [
          "waypoints",
          "user/upgrade-2.8",
          t("Migrate from 2.x", "从 2.x 迁移"),
          t("Move a standalone v2.8.2 backup to S3.", "将 v2.8.2 单机备份离线迁移到 S3。"),
        ]
      : [
          "waypoints",
          "user/usage-manual",
          t("Build a graph", "构建第一张图"),
          t("Create a tenant, write data and query it.", "创建租户，写入实体和关系并完成查询。"),
        ],
    [
      "braces",
      "user/api-map",
      t("API reference", "API 参考"),
      t("Look up HTTP endpoints and parameters.", "查找 HTTP 接口、请求方法和参数。"),
    ],
  ];
  const title = t("Documentation", "帮助中心");
  const description =
    edition === object
      ? t(
          "Deploy on S3, migrate a graph and read historical versions.",
          "配置 S3 对象存储，迁移图数据，按版本读取历史记录。",
        )
      : t(
          "Explore GGraphDB guides, API references and deployment instructions.",
          "查阅 GGraphDB 使用指南、API 参考与部署文档。",
        );
  return {
    zh,
    edition,
    title: title + " · GGraphDB v" + version,
    description,
    alternate: help(!zh),
    docs: true,
    body: `<main id="main" class="directory">
      <section class="docs-hero">
        <div class="docs-art" aria-hidden="true"></div>
        <h1>${title}</h1>
        <p>${description}</p>
        ${search(zh)}
        <div class="editions"><a href="${root}naming-and-compatibility/">v${version} · ${edition.name(zh)}</a>
          <a href="${target.help(zh)}">${target.major} · ${target.name(zh)} ${icon("arrow-right")}</a></div>
      </section>
      <div class="wrap">
        <section class="starts">
          ${starts
            .map(
              ([symbol, id, name, desc]) => `<a href="${root}${id}/">
            ${icon(symbol)}<h2>${name} ${icon("arrow-right")}</h2><p>${desc}</p>
          </a>`,
            )
            .join("")}
        </section>
        <section class="library">
          ${groups
            .map(
              ({ name, items, symbol }) => `<div class="shelf">
            <h2>${icon(symbol)}${name}</h2>
            <ul>${items.map((item) => `<li><a href="${item.path}">${escape(item.label)}</a></li>`).join("")}
            ${symbol === "braces" ? `<li><a href="${edition.docsRoot(false)}openapi.yaml">OpenAPI YAML ${icon("download")}</a></li>` : ""}
            </ul>
          </div>`,
            )
            .join("")}
        </section>
      </div>
    </main>`,
  };
}

export function searchDialog(zh, edition) {
  const prompt = zh ? "搜索文档、命令或 API" : "Search docs, commands or APIs";
  return `<dialog class="finder" data-index="${edition.docsRoot(zh)}search.json" aria-label="${prompt}">
    <div class="search-form">${icon("search")}<input autofocus spellcheck="false" autocomplete="off" type="search" placeholder="${prompt}" aria-label="${prompt}">
      <button class="icon-button" aria-label="${zh ? "关闭" : "Close"}">${icon("x")}</button></div>
    <div class="results" aria-live="polite"></div>
    <div class="search-help">${edition.major} · ${edition.name(zh)}　 ↑ ↓ ${zh ? "选择" : "Navigate"}　↵ ${zh ? "打开" : "Open"}　esc ${zh ? "关闭" : "Close"}</div>
  </dialog>`;
}

function reader(article, groups, order, counterpart) {
  const { zh, label, description, edition, toc, html } = article;
  const { help, version } = edition;
  const target = other(edition);
  const t = (en, cn) => (zh ? cn : en);
  const at = order.indexOf(article);
  const category = article.archive
    ? t("Archived documentation", "历史文档")
    : article.group.names[+zh];
  const pager = (item, prev) =>
    item
      ? `<a href="${item.path}" class="${prev ? "previous" : "next"}">
    <small>${prev ? t("Previous", "上一篇") : t("Next", "下一篇")}</small>
    ${escape(item.label)} ${icon(prev ? "arrow-left" : "arrow-right")}</a>`
      : "";
  const outline = toc.map(({ id, heading }) => `<a href="#${id}">${escape(heading)}</a>`).join("");
  return {
    zh,
    edition,
    ids: article.sections.map((s) => s.id).filter(Boolean),
    archive: article.archive,
    title: label + " · GGraphDB" + (article.archive ? "" : " v" + version),
    description,
    alternate: counterpart?.path || help(!zh),
    docs: true,
    article: true,
    body: `<main id="main" class="reader">
      <div class="mobile-tools">
        <button aria-expanded="false" aria-controls="sidebar">${icon("menu")} ${t("Guides", "文档目录")}</button>
        ${toc.length ? `<button aria-expanded="false" aria-controls="outline">${t("On this page", "本页目录")} ${icon("list")}</button>` : ""}
      </div>
      <nav class="sidebar" id="sidebar" aria-label="${t("Guides", "文档目录")}">
        <a class="docs-home" href="${help(zh)}">${icon("book-open")} ${t("Documentation", "帮助中心")} <small>v${version}</small></a>
        ${groups
          .map(
            ({ name, items, symbol }) => `<details ${items.includes(article) ? "open" : ""}>
          <summary>${icon(symbol)}${name}${icon("chevron-down")}</summary>
          ${items.map((item) => `<a href="${item.path}" ${item === article ? 'aria-current="page"' : ""}>${escape(item.label)}</a>`).join("")}
        </details>`,
          )
          .join("")}
        <a class="external" href="${target.help(zh)}">${target.major} · ${target.name(zh)} ${icon("arrow-right")}</a>
      </nav>
      <article>
        <div class="crumb"><a href="${help(zh)}">${t("Docs", "帮助中心")}</a>${icon("chevron-right")}${category}</div>
        <h1>${escape(label)}</h1>
        <div class="prose">${html}</div>
        <a class="source" href="${help(zh)}">${icon("book-open")} GGraphDB v${version} · ${edition.name(zh)}</a>
        <nav class="pager">${pager(order[at - 1], true)}${at < 0 ? "" : pager(order[at + 1], false)}</nav>
      </article>
      <aside class="outline" id="outline">
        ${toc.length ? `<b>${icon("list")} ${t("On this page", "本页目录")}</b>${outline}` : ""}
        <a class="back" href="#main">${icon("arrow-up")}${t("Back to top", "回到顶部")}</a>
      </aside>
    </main>`,
  };
}

export function documentation(pages, assets) {
  const catalogs = new Map(editions.map((edition) => [edition, catalog(edition)]));
  // Resolve references first. Historical articles may themselves link to
  // additional reports, so iterate the live map until all links are resolved.
  for (const { files } of catalogs.values()) {
    for (const article of files.values()) renderArticle(article, catalogs, assets);
  }
  for (const [edition, { byPath, groups }] of catalogs) {
    for (const article of byPath.values())
      if (article.archive) renderArticle(article, catalogs, assets);
    const { help, docsRoot } = edition;
    for (const zh of [false, true]) {
      const sections = groups
        .map(({ symbol, names, items }) => ({
          symbol,
          name: names[+zh],
          items: items.filter((item) => item.zh === zh),
        }))
        .filter((section) => section.items.length);
      const order = sections.flatMap((section) => section.items);
      pages.set(help(zh), directory(zh, sections, edition));
      const index = order.map(({ path, label, sections }) => ({ path, label, sections }));
      assets.set(docsRoot(zh) + "search.json", JSON.stringify(index));
      for (const article of byPath.values()) {
        if (article.zh !== zh) continue;
        const counterpart = byPath.get(article.path.replace(docsRoot(zh), docsRoot(!zh)));
        pages.set(article.path, reader(article, sections, order, counterpart));
      }
    }
  }
}
