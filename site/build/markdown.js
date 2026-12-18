import path from "node:path";
import GithubSlugger from "github-slugger";
import { renderMermaidSVG } from "beautiful-mermaid";
import { help, repo, escape, copyButton, highlight, markdown as md } from "./shared.js";

const rules = md.renderer.rules;
rules.table_open = (tokens, i, options, { article }) => {
  const type = article.id === "user/api-map" ? " api-table" : "";
  return `<div class="table-wrap${type}" tabindex="0"><table>`;
};
rules.table_close = () => "</table></div>";
rules.link_open = (tokens, i, options, { article, files }, renderer) => {
  const token = tokens[i];
  const href = token.attrGet("href");
  if (href && !/^(?:[a-z]+:|#|\/)/i.test(href)) {
    const [file, hash] = href.split("#");
    const target = path.join(path.dirname(article.file), file);
    const local = files.get(target)?.path;
    const source = path.join("docs", target);
    const url =
      target === "openapi.yaml"
        ? help(false) + target
        : local || repo + (file.endsWith("/") ? "/tree/main/" : "/blob/main/") + source;
    token.attrSet("href", url + (hash ? "#" + hash : ""));
  }
  return renderer.renderToken(tokens, i, options);
};

rules.fence = (tokens, i, options, { article, assets }) => {
  const { info, content } = tokens[i];
  const lang = info.split(/\s+/)[0];
  if (lang === "mermaid") {
    // Vertical flow keeps long diagrams legible in the article column.
    const chart = content.replace(/^(flowchart|graph) LR/, "$1 TD");
    const svg = renderMermaidSVG(chart, {
      font: "system-ui",
      accent: "#4168ff",
      padding: 18,
      layerSpacing: 27,
    }).replace(/@import url\([^)]+\);/g, "");
    const url = article.path + "diagram-" + i + ".svg";
    assets.set(url, svg);
    const label = article.label + (article.zh ? "，查看原图" : ", open full diagram");
    return `<figure class="diagram"><a href="${url}"><img src="${url}" alt="${escape(label)}"></a></figure>`;
  }
  return `<div class="code-block"><div class="codebar"><span>${escape(lang || "text")}</span>${copyButton(article.zh)}</div>
    <pre tabindex="0"><code>${highlight(content.trimEnd(), lang)}</code></pre></div>`;
};

function plain(token) {
  return (token.children || [])
    .map((item) => item.content)
    .join("")
    .replace(/\s+/g, " ")
    .trim();
}

export function renderArticle(article, files, assets) {
  const slugger = new GithubSlugger();
  const env = { article, files, assets };
  const source = article.md
    .replace(/^# .+\r?\n/, "")
    .replace(/^\[(English|中文|简体中文)\]\([^)]+\)\s*$/m, "");
  const tokens = md.parse(source, env);
  article.toc = [];
  article.sections = [{ heading: "", id: "", text: "" }];
  for (let i = 0; i < tokens.length; i++) {
    const token = tokens[i];
    if (token.type === "heading_open") {
      const heading = plain(tokens[i + 1]);
      const id = slugger.slug(heading);
      token.attrSet("id", id);
      article.sections.push({ heading, id, text: "" });
      if (token.tag === "h2") article.toc.push({ heading, id });
      i++;
    } else if (token.type === "inline" || token.type === "fence") {
      article.sections.at(-1).text +=
        " " + (token.type === "inline" ? plain(token) : token.content);
    }
  }
  article.html = md.renderer.render(tokens, md.options, env);
  article.description = article.sections[0].text.trim().slice(0, 155) || article.label;
}
