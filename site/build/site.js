import { clusters } from "./clusters.js";
import { readFileSync } from "node:fs";
import { landing } from "./home.js";
import { documentation, searchDialog } from "./docs.js";
import { base, escape, header, footer, home, help } from "./shared.js";

export function createSite() {
  const pages = new Map();
  const assets = new Map();
  const libraries = ["@fontsource-variable/inter", "@fontsource/ibm-plex-mono", "lucide-static"];
  const licenses = libraries.map(
    (name) => name + "\n" + readFileSync("node_modules/" + name + "/LICENSE", "utf8"),
  );
  assets.set(base + "licenses.txt", licenses.join("\n\n"));
  clusters().forEach((svg, i) => assets.set(base + "cluster-" + i + ".svg", svg));
  for (const zh of [false, true]) pages.set(home(zh), landing(zh));
  documentation(pages, assets);
  assets.set(help(false) + "openapi.yaml", readFileSync("../docs/openapi.yaml", "utf8"));
  return { pages, assets };
}

export function render(template, path, page) {
  const { zh, title, description, docs, article, alternate, body } = page;
  const origin = "https://samuelsupe.github.io";
  return template
    .replace('lang="en"', zh ? 'lang="zh-CN"' : 'lang="en"')
    .replace(
      "<!--metadata-->",
      () => `<title>${escape(title)}</title>
    <meta name="description" content="${escape(description)}">
    <meta property="og:title" content="${escape(title)}">
    <meta property="og:description" content="${escape(description)}">
    <meta property="og:url" content="${origin + path}">
    <link rel="canonical" href="${origin + path}">`,
    )
    .replace(
      "<!--content-->",
      () =>
        header(zh, alternate, docs) +
        body +
        (article ? "" : footer(zh)) +
        (docs ? searchDialog(zh) : ""),
    );
}
