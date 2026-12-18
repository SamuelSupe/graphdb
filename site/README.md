# GGraphDB website and help center

The Pages workflow builds this Vite project from `main`. The English site lives
at `/graphdb/` and the Chinese site at `/graphdb/zh/`. Append `docs/` to either
URL for the help center. The version comes from `../VERSION`.

## Local preview

Run these commands inside OrbStack from this directory with Node 24 and Python 3.

```sh
npm ci
npm run dev
```

For the production build and link checks, run the following commands.

```sh
npm run build
python3 check_pages.py
npm run preview
```

## Editing pages

Edit the landing page in `build/home.js`. The reader, directory and search
indexes use Markdown from `../docs/` and `../docs/user/`. Use a matching
`.zh-CN.md` suffix for Chinese translations. Files with ASCII slugs appear
under technical notes unless assigned to a section in `build/catalog.js`.
The catalog also records exceptions to the language suffix convention.

Relative Markdown links resolve to local pages when possible. Other repository
files link to GitHub. Mermaid diagrams, syntax highlighting and the two search
indexes are generated at build time. The site has no search service or CDN
dependency. The 3.x object-storage guides remain on the separate `3.0` branch.
