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
        self.feed(source)
        self.close()

    def handle_starttag(self, tag, attrs):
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

    for prefix in (BASE, BASE + "zh/"):
        hub = prefix + "docs/"
        index = ROOT / hub.removeprefix(BASE) / "search.json"
        entries = json.loads(index.read_text(encoding="utf-8"))
        if prefix not in pages or hub not in pages or not entries:
            raise SystemExit(f"Missing home, docs or search results at {prefix}")
        for entry in entries:
            pages[hub].links.add(entry["path"])
            for section in entry["sections"]:
                if section["id"]:
                    pages[hub].links.add(entry["path"] + "#" + section["id"])

    errors = []
    for url, page in pages.items():
        for link in sorted(page.links):
            target = urlsplit(urljoin(url, link))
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
        raise SystemExit("Broken internal links\n" + "\n".join(errors))
    print(f"Verified links and search destinations across {len(pages)} pages.")


if __name__ == "__main__":
    check_pages()
