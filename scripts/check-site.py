"""Check the executed examples and local links in the Quarto build."""

import json
import os
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urlsplit

import polars as pl
from polars.testing import assert_frame_equal


def check_examples():
    data = Path(os.environ["DATA_DIR"])
    for name in ("panel", "months", "leaders", "trend"):
        r = pl.read_parquet(data / f"r-{name}.parquet")
        py = pl.read_parquet(data / f"py-{name}.parquet")
        if name == "months":
            # R counts are signed, Polars counts are unsigned.
            py = py.cast({"n": pl.Int32})
        assert_frame_equal(r, py, check_exact=True)
        print(f"{name}: {r.height:,} rows matched")


class Page(HTMLParser):
    def __init__(self, html):
        super().__init__()
        self.ids = set()
        self.links = set()
        self.feed(html)

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if "id" in attrs:
            self.ids.add(attrs["id"])
        link = attrs.get("href") or attrs.get("src")
        if link:
            self.links.add(link)


def check_links():
    root = Path("_site").resolve()
    pages = {}
    errors = set()
    for path in root.rglob("*.html"):
        text = path.read_text(encoding="utf-8")
        if any(
            key in text
            for key in ("/Users/", "/private/tmp/", "/var/folders/")
        ):
            errors.add(f"{path.name} contains a local path")
        if "cell-output-stderr" in text or "building the font cache" in text:
            errors.add(f"{path.name} contains diagnostic output")
        pages[path] = Page(text)

    n = 0
    for path, page in pages.items():
        for link in page.links:
            url = urlsplit(link)
            if url.netloc or url.scheme:
                continue
            part = unquote(url.path)
            if part.startswith("/"):
                target = root / part.removeprefix("/ffiec.pq/").lstrip("/")
            else:
                target = path.parent / part if part else path
            target = target.resolve()
            if target.is_dir():
                target /= "index.html"
            anchor = unquote(url.fragment)
            if not target.is_relative_to(root) or not target.is_file():
                errors.add(f"{path.relative_to(root)} -> {link}")
            elif (
                anchor and target in pages and anchor not in pages[target].ids
            ):
                errors.add(f"{path.relative_to(root)} -> {link}")
            n += 1

    index = json.loads((root / "search.json").read_text(encoding="utf-8"))
    indexed = {entry["href"].split("#")[0] for entry in index}
    for page in (
        "getting-started.html",
        "cli.html",
        "articles/index.html",
        "reference/update_ffiec.html",
        "python/update_ffiec.html",
        "python/configure.html",
        "python/doctor.html",
        "python/reset_config.html",
    ):
        if page not in indexed:
            errors.add(f"Missing from search: {page}")
    if errors:
        raise SystemExit("\n".join(sorted(errors)))
    print(f"Checked {len(pages)} HTML files and {n:,} internal links.")


if __name__ == "__main__":
    check_examples()
    check_links()
