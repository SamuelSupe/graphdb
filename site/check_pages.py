"""Check the generated GitHub Pages artifact, including deep links from search."""

import json
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urljoin, urlsplit


ROOT = Path(__file__).parent / "dist"
BASE = "/graphdb/"


class Page(HTMLParser):
    def __init__(self, source):
        super().__init__()
        self.ids = set()
        self.links = set()
        self.switch = None
        self.index = None
        self.feed(source)
        self.close()

    def handle_starttag(self, tag, attrs):
        attributes = dict(attrs)
        if "data-version-link" in attributes:
            self.switch = attributes["href"]
        if tag == "dialog":
            self.index = attributes.get("data-index")
        for name, value in attrs:
            if name == "id":
                self.ids.add(value)
            if name in ("href", "src") and value:
                self.links.add(value)


def check_pages():
    pages = {}
    for file in ROOT.rglob("index.html"):
        url = BASE + file.relative_to(ROOT).as_posix().removesuffix("index.html")
        pages[url] = Page(file.read_text(encoding="utf-8"))

    errors = []
    for section in ("", "zh/", "v3/", "v3/zh/"):
        prefix = BASE + section
        other = BASE + (section[3:] if section.startswith("v3/") else "v3/" + section)
        hub = prefix + "docs/"
        index = ROOT / hub.removeprefix(BASE) / "search.json"
        entries = json.loads(index.read_text(encoding="utf-8"))
        if prefix not in pages or hub not in pages or not entries:
            raise SystemExit(f"Missing home, docs or search results at {prefix}")
        for url, page in pages.items():
            if url != prefix and not url.startswith(hub):
                continue
            # Match a parallel article when available, otherwise show the directory.
            target = other + url.removeprefix(prefix)
            expected = target if target in pages else other + "docs/"
            if page.switch != expected:
                errors.append(f"{url} switches to {page.switch}, expected {expected}")
            if url.startswith(hub) and page.index != hub + "search.json":
                errors.append(f"{url} uses wrong search index {page.index}")

        for entry in entries:
            if not entry["path"].startswith(hub) or "/archive/" in entry["path"]:
                errors.append(f"{hub} contains out-of-scope result {entry['path']}")
            pages[hub].links.add(entry["path"])
            for section in entry["sections"]:
                if section["id"]:
                    pages[hub].links.add(entry["path"] + "#" + section["id"])

    for prefix in ("", "v3/"):
        spec = (ROOT / prefix / "docs/openapi.yaml").read_text(encoding="utf-8")
        if ("/v1/graph/at:" in spec) != (prefix == "v3/"):
            errors.append(f"Unexpected historical read support at {prefix}docs/openapi.yaml")

    for url, page in pages.items():
        for link in sorted(page.links):
            target = urlsplit(urljoin(url, link))
            if target.hostname in {"github.com", "raw.githubusercontent.com"}:
                if target.path.endswith((".md", ".mdx")) or "/docs/" in target.path + "/":
                    errors.append(f"{url} links to off-site documentation {link}")
            if target.scheme or target.netloc:
                continue
            path = unquote(target.path)
            if path in pages:
                if not target.fragment or unquote(target.fragment) in pages[path].ids:
                    continue
            elif path.startswith(BASE) and (ROOT / path.removeprefix(BASE)).is_file():
                continue
            errors.append(f"{url} → {link}")
    if errors:
        raise SystemExit("Site validation failed\n" + "\n".join(errors))
    print(f"Verified links, edition switching and search across {len(pages)} pages.")


if __name__ == "__main__":
    check_pages()
