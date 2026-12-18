import { clusters } from "./clusters.js";
import { readFileSync } from "node:fs";
import { landing } from "./home.js";
import { documentation, searchDialog } from "./docs.js";
import { escape, header, footer } from "./shared.js";
import { base, editions, entry, local, object, origin, other } from "./editions.js";

export function createSite() {
  const pages = new Map();
  const assets = new Map();
  const libraries = ["@fontsource-variable/inter", "@fontsource/ibm-plex-mono", "lucide-static"];
  const licenses = libraries.map(
    (name) => name + "\n" + readFileSync("node_modules/" + name + "/LICENSE", "utf8"),
  );
  assets.set(base + "licenses.txt", licenses.join("\n\n"));
  clusters().forEach((svg, i) => assets.set(base + "cluster-" + i + ".svg", svg));
  assets.set(base + "license.txt", local.read("LICENSE"));
  for (const edition of editions) {
    for (const zh of [false, true]) pages.set(edition.home(zh), landing(zh, edition));
    assets.set(edition.docsRoot(false) + "openapi.yaml", edition.read("docs/openapi.yaml"));
  }
  documentation(pages, assets);
  for (const [path, page] of pages) {
    const { edition, zh } = page;
    const target = other(edition);
    const peer = page.article
      ? path.replace(edition.docsRoot(zh), target.docsRoot(zh))
      : page.docs
        ? target.help(zh)
        : target.home(zh);
    page.otherPath = pages.has(peer) ? peer : target.help(zh);
    page.commonIds = page.docs
      ? (page.ids || []).filter((id) => pages.get(peer)?.ids?.includes(id))
      : ["top", "capabilities", "architecture", "queries", "quick-start"];
  }
  // Render the actual 3.x pages at the four public entry points. Bookmarked
  // articles beneath the old directory URLs keep their original edition.
  for (const zh of [false, true]) {
    for (const suffix of ["", "docs/"]) {
      const canonical = object.home(zh) + suffix;
      pages.set(entry(zh) + suffix, { ...pages.get(canonical), canonical });
    }
  }
  return { pages, assets };
}

export function render(template, path, page) {
  const { zh, title, description, docs, article, edition, body } = page;
  const canonical = origin + (page.canonical || path);
  return template
    .replace('lang="en"', zh ? 'lang="zh-CN"' : 'lang="en"')
    .replace(
      "<!--metadata-->",
      () => `<title>${escape(title)}</title>
    ${page.archive ? '<meta name="robots" content="noindex">' : ""}
    <meta name="description" content="${escape(description)}">
    <meta property="og:title" content="${escape(title)}">
    <meta property="og:description" content="${escape(description)}">
    <meta property="og:url" content="${canonical}">
    <link rel="canonical" href="${canonical}">`,
    )
    .replace(
      "<!--content-->",
      () =>
        header(page) +
        body +
        (article ? "" : footer(zh, edition)) +
        (docs ? searchDialog(zh, edition) : ""),
    );
}
