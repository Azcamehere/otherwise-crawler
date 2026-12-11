#!/usr/bin/env python3
"""Bounded topic-focused crawler; produces the archive collector's document schema.

Only registered public HTTPS sources are eligible. Fetching is explicit, rate
limited and robots-aware. Source classification is editorial, not inferred.
"""
import argparse
import csv
import datetime
import hashlib
import json
import re
import time
from collections import deque
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urljoin, urlsplit, urlunsplit
from urllib.request import Request, HTTPRedirectHandler, build_opener
from urllib.robotparser import RobotFileParser
from urllib.error import HTTPError, URLError

from archive_collect import HERE, STOP, classify, collect, terms
from corpus_graph import write_graph

AGENT = "OtherwiseResearch"
MAX_BYTES = 2 * 1024 * 1024


class Page(HTMLParser):
    """Extract visible prose and links, excluding common navigation and scripts."""

    IGNORE = {"script", "style", "nav", "header", "footer", "aside", "noscript", "template"}

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.hidden = []
        self.parts = []
        self.links = []
        self.language = ""

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "html":
            self.language = attrs.get("lang", "")
        if tag in self.IGNORE:
            self.hidden.append(tag)
        if not self.hidden:
            if tag == "a" and attrs.get("href"):
                self.links.append(attrs["href"])
            if tag in {"p", "div", "article", "section", "li", "h1", "h2", "h3", "br"}:
                self.parts.append("\n")

    def handle_endtag(self, tag):
        if self.hidden and self.hidden[-1] == tag:
            self.hidden.pop()
        elif not self.hidden and tag in {"p", "div", "article", "section", "li"}:
            self.parts.append("\n")

    def handle_data(self, data):
        if not self.hidden:
            self.parts.append(data)

    @property
    def text(self):
        return "\n".join(" ".join(line.split()) for line in "".join(self.parts).splitlines() if line.strip())


def canonical(url):
    """Retain query parameters (which may identify content); discard fragments."""
    try:
        u = urlsplit(url)
        if u.scheme != "https" or not u.hostname or u.username or u.password or u.port not in (None, 443):
            return None
    except ValueError:  # malformed port or bracketed host in a discovered link
        return None
    return urlunsplit(("https", u.hostname.lower(), u.path or "/", u.query, ""))


class NoRedirect(HTTPRedirectHandler):
    """Do not silently fetch a redirect target without checking its robots policy."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class Fetcher:
    """Fetch with a per-origin delay, conservative robots handling and size limit."""

    def __init__(self, delay=2):
        self.delay = max(1, delay)
        self.last = {}
        self.robots = {}
        self.opener = build_opener(NoRedirect())

    def request(self, url):
        host = urlsplit(url).netloc
        time.sleep(max(0, self.delay - (time.monotonic() - self.last.get(host, 0))))
        self.last[host] = time.monotonic()
        with self.opener.open(Request(url, headers={"User-Agent": AGENT + "/1.0"}), timeout=30) as r:
            body = r.read(MAX_BYTES + 1)
            if len(body) > MAX_BYTES:
                raise ValueError("response exceeds size limit")
            return r.headers.get_content_type(), body.decode(r.headers.get_content_charset() or "utf-8", errors="replace")

    def allowed(self, url):
        origin = "https://" + urlsplit(url).netloc
        if origin not in self.robots:
            parser = RobotFileParser()
            try:
                _, body = self.request(origin + "/robots.txt")
                parser.parse(body.splitlines())
            except HTTPError as exc:
                if exc.code in (404, 410):
                    parser.parse([])
                else:
                    return False
            except (URLError, OSError, ValueError):
                return False
            self.robots[origin] = parser
        parser = self.robots[origin]
        self.delay = max(self.delay, parser.crawl_delay(AGENT) or 0, parser.crawl_delay("*") or 0)
        return parser.can_fetch(AGENT, url)

    def page(self, url):
        if not self.allowed(url):
            return None
        kind, body = self.request(url)
        if kind not in {"text/html", "application/xhtml+xml"}:
            return None
        page = Page()
        page.feed(body)
        return page


def crawl(registry, topic, fetch, budget, depth=2, keywords=(), failures=None):
    """Traverse only the selected registry entries; bound attempts, not just successes.

    Keywords prioritize the evidence retained, not the classification. Links from
    off-keyword pages remain discoverable within the same source boundaries.
    """
    selected = [r for r in registry if topic in (r["sector"], r["field"], r["subfield"])]
    if not selected:
        raise ValueError("No registered sources for topic: " + topic)
    failures = failures if failures is not None else []
    queue = deque(("https://" + r["host"] + r["path"], 0) for r in selected)
    seen = set()
    attempts = 0
    wanted = {w.lower() for w in keywords if w.strip()}
    while queue and attempts < budget:
        raw, level = queue.popleft()
        url = canonical(raw)
        if not url or url in seen or classify(url, selected) is None:
            continue
        seen.add(url)
        attempts += 1
        try:
            page = fetch(url)
        except (HTTPError, URLError, OSError, ValueError) as exc:
            failures.append({"url": url, "error": str(exc)})
            continue
        if page is None:
            failures.append({"url": url, "error": "robots denied or unsupported content"})
            continue
        if level < depth:
            for link in page.links:
                try:
                    candidate = canonical(urljoin(url, link))
                except ValueError:
                    continue
                if candidate and candidate not in seen and classify(candidate, selected):
                    queue.append((candidate, level + 1))
        # Missing language metadata is not guessed. English only for this index.
        if page.language.lower().split("-")[0] != "en":
            continue
        if wanted and not wanted.intersection(terms(page.text)):
            continue
        yield {"warc-target-uri": url, "warc-date": datetime.datetime.now(datetime.timezone.utc).isoformat(),
               "warc-identified-content-language": "eng"}, page.text


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("topic", help="Registered sector, field or subfield")
    p.add_argument("--keyword", action="append", default=[])
    p.add_argument("--registry", type=Path, default=HERE / "archive-sources.tsv")
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--budget", type=int, default=100)
    p.add_argument("--depth", type=int, default=2)
    p.add_argument("--quota", type=int, default=30)
    args = p.parse_args()
    if not 1 <= args.budget <= 10000 or not 0 <= args.depth <= 5 or args.quota < 1:
        p.error("invalid crawl bounds")
    with args.registry.open(encoding="utf-8", newline="") as f:
        registry = list(csv.DictReader(f, delimiter="\t"))
    args.output.mkdir(parents=True, exist_ok=False)
    manifest = {"status": "incomplete", "topic": args.topic, "keywords": args.keyword,
                "budget": args.budget, "depth": args.depth, "quota": args.quota,
                "registry_sha256": hashlib.sha256(args.registry.read_bytes()).hexdigest(),
                "record_kind": "live_web_text", "distribution": "local research only"}
    path = args.output / "manifest.json"
    path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    failures = []
    count = 0
    records = crawl(registry, args.topic, Fetcher().page, args.budget, args.depth, args.keyword, failures)
    selected = [r for r in registry if args.topic in (r["sector"], r["field"], r["subfield"])]
    def documents():
        for doc in collect(records, selected, args.quota):
            doc["acquisition"] = "live_web"
            yield doc

    count = write_graph(documents(), args.output, STOP)["documents"]
    manifest.update(status="complete" if count and not failures else "partial", documents=count, failures=failures)
    path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    if not count:
        raise SystemExit("No eligible documents acquired")


if __name__ == "__main__":
    main()
