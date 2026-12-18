import { readFileSync } from "node:fs";
import MarkdownIt from "markdown-it";
import { base, repo, editions, other } from "./editions.js";
import hljs from "highlight.js";

export const markdown = new MarkdownIt({ html: true });
export const escape = markdown.utils.escapeHtml;
const icons = new Map();
export function icon(name) {
  if (!icons.has(name)) {
    const svg = readFileSync(`node_modules/lucide-static/icons/${name}.svg`, "utf8");
    icons.set(name, svg.slice(svg.indexOf("<svg")).replace("<svg", '<svg aria-hidden="true"'));
  }
  return icons.get(name);
}

const github = `<svg aria-hidden="true" viewBox="0 0 24 24" fill="currentColor"><path d="M12 .7a11.6 11.6 0 0 0-3.67 22.6c.58.1.8-.25.8-.56v-2.16c-3.25.7-3.94-1.38-3.94-1.38-.53-1.35-1.3-1.71-1.3-1.71-1.07-.74.08-.72.08-.72 1.18.08 1.8 1.2 1.8 1.2 1.04 1.79 2.74 1.27 3.41.97.11-.76.41-1.27.75-1.56-2.6-.3-5.32-1.3-5.32-5.77 0-1.28.46-2.33 1.2-3.15-.12-.3-.52-1.49.12-3.1 0 0 .98-.32 3.2 1.2a11.2 11.2 0 0 1 5.84 0c2.23-1.52 3.2-1.2 3.2-1.2.64 1.61.24 2.8.12 3.1a4.56 4.56 0 0 1 1.2 3.15c0 4.48-2.73 5.47-5.33 5.76.42.37.79 1.08.79 2.18v3.18c0 .3.21.67.8.56A11.6 11.6 0 0 0 12 .7Z"/></svg>`;

export function copyButton(zh) {
  return `<button class="icon-button copy" aria-label="${zh ? "复制代码" : "Copy code"}">${icon("copy")}${icon("check")}</button>`;
}

export function highlight(code, lang) {
  return hljs.getLanguage(lang)
    ? hljs.highlight(code, { language: lang, ignoreIllegals: true }).value
    : escape(code);
}

function brand(zh, home) {
  return `<a class="brand" href="${home(zh)}"><img src="${base}mark.svg" width="36" height="36" alt="">GGraphDB</a>`;
}

export function search(zh) {
  const text = zh ? "搜索文档" : "Search docs";
  return `<button class="search" data-search aria-label="${text}">${icon("search")}<span>${text}</span><kbd>⌘ K</kbd></button>`;
}

function versionSwitch({ edition, zh, otherPath, commonIds }) {
  const links = editions.map((item) => {
    const active = item === edition;
    const label = item.major + " · " + item.name(zh) + " v" + item.version;
    return active
      ? `<span aria-current="true" aria-label="${label}" title="${label}">${item.major}</span>`
      : `<a href="${otherPath}" title="${label}" aria-label="${label}" data-version-link="${escape(commonIds.join(" "))}">${item.major}</a>`;
  });
  return `<div class="version-switch" role="group" aria-label="${zh ? "产品版本" : "Edition"}">${links.join("")}</div>`;
}

export function header(page) {
  const { zh, alternate, docs, edition } = page;
  const { home, help, release, version } = edition;
  const t = (en, cn) => (zh ? cn : en);
  const nav = docs
    ? [
        [help(zh), t("Docs", "帮助中心")],
        [edition.docsRoot(zh) + "user/quickstart/", t("Quick start", "快速开始")],
        [edition.docsRoot(zh) + "user/api-map/", t("API reference", "API 参考")],
        [home(zh), t("Website", "官网")],
      ]
    : [
        ["#capabilities", t("Features", "产品特性")],
        ["#queries", t("Queries", "查询示例")],
        ["#architecture", t("Architecture", "架构")],
        [help(zh), t("Documentation", "帮助文档")],
      ];
  return `
    <a href="#main" class="skip">${t("Skip to content", "跳到正文")}</a>
    <header class="masthead ${docs ? "docs-header" : ""}">
      <div class="wrap bar">
        <div class="identity">${brand(zh, home)}${versionSwitch(page)}</div>
        <nav id="nav" aria-label="${t("Main", "主导航")}">
          ${nav.map(([url, label]) => `<a href="${url}">${label}</a>`).join("")}
          <a class="mobile-only" href="${repo}">${github} GitHub</a>
          <a class="mobile-only" href="${release}">${icon("download")} ${t("Download", "下载")} v${version}</a>
        </nav>
        <div class="tools">
          ${docs ? search(zh) : ""}
          <a class="language" href="${alternate}" hreflang="${t("zh-CN", "en")}" aria-label="${t("简体中文", "English")}">${icon("languages")} ${t("中文", "EN")}</a>
          <button class="icon-button theme" aria-label="${t("Dark mode", "深色模式")}" aria-pressed="false">${icon("moon")}${icon("sun")}</button>
          <a class="github" href="${repo}" aria-label="GitHub">${github}</a>
          ${docs ? "" : `<a class="btn small" href="${release}">${icon("download")}${t("Download", "下载")}</a>`}
          <button class="icon-button menu" aria-label="${t("Menu", "菜单")}" aria-controls="nav" aria-expanded="false">${icon("menu")}${icon("x")}</button>
        </div>
      </div>
    </header>`;
}

export function footer(zh, edition) {
  const { home, help } = edition;
  const target = other(edition);
  return `<footer><div class="wrap">
    ${brand(zh, home)}
    <div class="links">
      <a href="${help(zh)}">${zh ? "帮助中心" : "Documentation"}</a>
      <a href="${target.home(zh)}">${target.major} ${target.name(zh)}</a>
      <a href="${edition.docsRoot(zh)}release-notes/">${zh ? "版本记录" : "Releases"}</a>
      <a href="${repo}">GitHub</a>
      <a href="${base}license.txt">Apache 2.0</a>
    </div></div></footer>`;
}
