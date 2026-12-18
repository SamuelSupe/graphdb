import { defineConfig } from "vite";
import { createSite, render } from "./build/site.js";
import { base } from "./build/editions.js";

// Each article has its own HTML file for GitHub Pages deep links. Vite's
// fingerprinted scripts and styles are shared by every route.
function staticPages() {
  let site;
  const current = () => (site ??= createSite());
  return {
    name: "ggraphdb-pages",
    enforce: "post",
    generateBundle(_, bundle) {
      const { pages, assets } = createSite();
      const template = bundle["index.html"].source;
      for (const [path, page] of pages) {
        const source = render(template, path, page);
        if (path === base) bundle["index.html"].source = source;
        else
          this.emitFile({
            type: "asset",
            fileName: path.slice(base.length) + "index.html",
            source,
          });
      }
      for (const [path, source] of assets) {
        this.emitFile({ type: "asset", fileName: path.slice(base.length), source });
      }
    },
    configureServer(server) {
      server.watcher.add("../docs");
      server.watcher.on("all", (event, file) => {
        if (file.endsWith(".md") || file.endsWith(".yaml")) {
          site = null;
          server.ws.send({ type: "full-reload" });
        }
      });
      server.middlewares.use((req, res, next) => {
        const path = req.url.split("?")[0];
        if (!path.startsWith(base) || !current().assets.has(path)) return next();
        const types = { json: "application/json", svg: "image/svg+xml", yaml: "application/yaml" };
        res.setHeader("Content-Type", types[path.split(".").pop()] || "text/plain");
        res.end(current().assets.get(path));
      });
    },
    transformIndexHtml(html, ctx) {
      if (!ctx.server) return;
      const pathname = (ctx.originalUrl || ctx.path).split("?")[0].replace(/index\.html$/, "");
      const path = pathname.startsWith(base) ? pathname : base + pathname.slice(1);
      const page = current().pages.get(path);
      if (page) return render(html, path, page);
    },
  };
}

export default defineConfig({ base, plugins: [staticPages()] });
