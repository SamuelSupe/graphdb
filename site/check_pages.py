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
        self.edition = None
        self.feed(source)
        self.close()

    def handle_starttag(self, tag, attrs):
        attributes = dict(attrs)
        if "data-version-link" in attributes:
            self.switch = attributes["href"]
        if tag == "span" and attributes.get("aria-current") == "true":
            self.edition = attributes.get("aria-label", "").split(" ")[0]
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
    for language in ("", "zh/"):
        default = BASE + language
        v2 = BASE + "v2/" + language
        v3 = BASE + "v3/" + language
        legacy_docs = default + "docs/"
        object_docs = v3 + "docs/"

        # Only the four unversioned entry points change editions. A bookmarked
        # article below /docs/ must still show its original 2.x instructions.
        for home, version, other, root, peer in (
            (default, "3.x", v2, object_docs, legacy_docs),
            (v3, "3.x", v2, object_docs, legacy_docs),
            (v2, "2.x", v3, legacy_docs, object_docs),
        ):
            hub = home + "docs/"
            if home not in pages or hub not in pages:
                raise SystemExit(f"Missing home or help directory for {home}")
            for url, destination in ((home, other), (hub, other + "docs/")):
                if pages[url].edition != version or pages[url].switch != destination:
                    errors.append(f"{url} expected {version} with switch to {destination}")
            edition_home = v3 if version == "3.x" else v2
            edition_hub = edition_home + "docs/"
            if edition_hub not in pages[home].links or edition_home not in pages[hub].links:
                errors.append(f"{home} has incorrect website or help links")
            if pages[hub].index != root + "search.json" or root + "user/quickstart/" not in pages[hub].links:
                errors.append(f"{hub} has incorrect search or quick start links")
            if home == default:
                continue

            for url, page in pages.items():
                if url == root or not url.startswith(root):
                    continue
                target = peer + url.removeprefix(root)
                expected = target if target in pages else other + "docs/"
                if page.edition != version or page.switch != expected:
                    errors.append(f"{url} expected {version} with switch to {expected}")
                if page.index != root + "search.json" or hub not in page.links:
                    errors.append(f"{url} has incorrect search or help links")

            index = ROOT / root.removeprefix(BASE) / "search.json"
            entries = json.loads(index.read_text(encoding="utf-8"))
            if not entries:
                errors.append(f"Missing search results at {hub}")
            for entry in entries:
                if not entry["path"].startswith(root) or "/archive/" in entry["path"]:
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
