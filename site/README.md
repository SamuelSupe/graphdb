# GGraphDB website and help center

The Pages workflow publishes both editions from `main`. The original URLs
stay on the 2.x local-disk edition. The 3.x edition uses object storage.

| Edition | English | Simplified Chinese |
| --- | --- | --- |
| 2.x | [/graphdb/](https://samuelsupe.github.io/graphdb/) | [/graphdb/zh/](https://samuelsupe.github.io/graphdb/zh/) |
| 3.x | [/graphdb/v3/](https://samuelsupe.github.io/graphdb/v3/) | [/graphdb/v3/zh/](https://samuelsupe.github.io/graphdb/v3/zh/) |

Append `docs/` to any URL for its help center. Each edition and language has
a separate search index. The version switch keeps the language, article and
shared heading when possible. A document unique to one edition links to the
other edition's help directory.

## Local preview

Use a Git checkout with release tags, Node 24 and Python 3. Run the following
inside OrbStack from this directory. Fetch the release tags from the project
remote first if they are missing from a shallow checkout.

```sh
npm ci
npm run dev
```

Build and verify the complete static site before publishing.

```sh
npm run build
python3 check_pages.py
npm run preview
```

## Editing pages

- Edit the landing pages in `build/home.js`. Version numbers come from each
  edition's `VERSION` file. The local-disk build reads the working tree.
- The object storage build reads the release tag in `build/editions.js` using
  `git show`. To update it, change the pinned tag and review the 3.x allowlist
  in `build/catalog.js`. The tag also carries older local-disk manuals.
- Use `.zh-CN.md` for Chinese translations. The catalog defines reading order
  and exceptions to the naming convention. Object-storage tutorials live in
  `build/object-guides.js`. The 3.x API table uses the tagged OpenAPI operations
  with translations in `build/object-api.js`. A mismatch fails the build.
- Markdown references, tagged reports, examples, release notes, OpenAPI files
  and Mermaid diagrams resolve to static Pages resources. Historical reports
  keep their release tag and stay out of the current search indexes. Downloads,
  source code and workflow records can still point to GitHub.

The link checker verifies page anchors, all four indexes, version switch
destinations and OpenAPI separation. It also flags GitHub documentation links.
