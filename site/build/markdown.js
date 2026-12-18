import path from "node:path";
import GithubSlugger from "github-slugger";
import { renderMermaidSVG } from "beautiful-mermaid";
import { entry, local, object, origin, snapshot, repo } from "./editions.js";
import { escape, copyButton, highlight, markdown as md } from "./shared.js";

const rules = md.renderer.rules;
rules.table_open = (tokens, i, options, { article }) => {
  const type = article.id === "user/api-map" ? " api-table" : "";
  return `<div class="table-wrap${type}" tabindex="0"><table>`;
};
rules.table_close = () => "</table></div>";
function resolveLink(href, { article, catalogs, assets }) {
  if (
    href === "https://github.com/etcd-io/raft/blob/main/README.md" ||
    href === "https://github.com/etcd-io/raft#features"
  )
    return "https://pkg.go.dev/go.etcd.io/raft/v3";
  const [url, hash] = href.split("#");
  if (!url) return href;
  let { edition, archive, zh } = article;
  // Absolute homepage links in published READMEs should stay in this edition.
  for (const language of [false, true]) {
    const home = origin + entry(language);
    if (url === home) return edition.home(language) + (hash ? "#" + hash : "");
    if (url === home + "docs/") return edition.help(language) + (hash ? "#" + hash : "");
  }
  let file;
  const github = url.match(
    /^https:\/\/github\.com\/SamuelSupe\/graphdb\/(?:blob|tree)\/([^/]+)\/(.+)$/i,
  );
  if (github) {
    const [, ref, source] = github;
    file = source;
    if ([object.ref, "3.0"].includes(ref)) {
      edition = object;
      archive = null;
    } else if (["main", "v" + local.version].includes(ref)) {
      edition = local;
      archive = null;
    } else if (/^v2\.[\w.-]+$/.test(ref)) {
      edition = local;
      archive = ref;
    } else return href;
  } else {
    if (/^(?:[a-z]+:|\/)/i.test(url)) return href;
    file = path.posix.join(path.posix.dirname(article.file), url);
  }
  if (!/^[\w./-]+$/.test(file) || file.split("/").includes(".."))
    throw new Error("Invalid linked file " + file);
  const { files, historical } = catalogs.get(edition);
  const suffix = hash ? "#" + hash : "";
  if (file === "docs" || file === "docs/") {
    if (!archive) return edition.help(zh) + suffix;
    file = "docs/README.md";
  }
  if (file === "scripts/invariants/") return repo + "/tree/" + edition.ref + "/" + file;
  if (file.endsWith("/")) file += "README.md";
  if (file === "docs/openapi.yaml" && !archive)
    return edition.docsRoot(false) + "openapi.yaml" + suffix;
  if (!archive) {
    const translated =
      zh &&
      /^(examples\/README|release\/)/.test(file) &&
      files.get(file.replace(/\.md$/, ".zh-CN.md"));
    const linked = translated || files.get(file);
    if (linked) return linked.path + suffix;
  }
  if (archive && file.endsWith(".md")) return historical(archive, file).path + suffix;
  if (/\.(json|ya?ml|example|sh|toml|txt)$/.test(file) || file === "LICENSE") {
    const url = edition.docsRoot(false) + "files/" + (archive ? archive + "/" : "") + file;
    if (!assets.has(url)) assets.set(url, archive ? snapshot(archive, file) : edition.read(file));
    return url + suffix;
  }
  return repo + "/blob/" + (archive || edition.ref) + "/" + file + suffix;
}

rules.link_open = (tokens, i, options, env, renderer) => {
  const token = tokens[i];
  const href = token.attrGet("href");
  if (href) token.attrSet("href", resolveLink(href, env));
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

export function renderArticle(article, catalogs, assets) {
  const slugger = new GithubSlugger();
  const env = { article, catalogs, assets };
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
