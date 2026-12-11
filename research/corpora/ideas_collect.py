#!/usr/bin/env python3
"""Where new ideas surface: crowdfunding, hacker, maker and startup communities, into graph-only research corpora.

--route kickstarter    Web Robots' monthly Kickstarter project dumps: project names and blurbs, grouped by category.
--route hackernews     Hacker News stories through the Algolia API, by search term.
--route reddit         Reddit posts through the Arctic Shift public archive API, by subreddit (no Reddit login, no scraping).
--route rss            RSS or Atom feeds given as FIELD=URL pairs.
--route stackexchange  A Stack Exchange data dump from archive.org (needs the optional `py7zr` package).

Short items (a blurb, a title, a post) are grouped into documents of --batch items from the same unit, so each document
is long enough for graph statistics. Only counts, graphs, vectors and per-document provenance are written, never item
text. Work units (a dump file, a search term, a subreddit, a feed) are split disjointly by `--shard I/N`.
"""
import argparse
import hashlib
import html
import io
import json
import re
import sys
import time
import xml.etree.ElementTree as ET
from pathlib import Path
from urllib.error import URLError
from urllib.parse import quote, urlsplit
from urllib.request import Request, urlopen

import shard as sharding
from archive_collect import STOP
from corpus_graph import write_graph, write_shard

AGENT = "OtherwiseResearch/1.0"
SECTOR = "invention"
KICKSTARTER_INDEX = "https://webrobots.io/kickstarter-datasets/"
ALGOLIA = "https://hn.algolia.com/api/v1/search?tags=story&hitsPerPage=100&page={page}&query={q}&numericFilters=points%3E%3D{points}"
ARCTIC = "https://arctic-shift.photon-reddit.com/api/posts/search?subreddit={sub}&limit=100&sort=desc&fields=id,title,selftext,created_utc,score{before}"
# Subreddit to registry field. Names are public communities where people look for the next idea.
SUBREDDITS = {"DIY": "diy", "electronics": "diy", "woodworking": "diy", "3Dprinting": "diy", "hacking": "hacking",
              "netsec": "hacking", "ReverseEngineering": "hacking", "startups": "startups", "Entrepreneur": "startups",
              "SideProject": "startups", "opensource": "foss", "selfhosted": "foss", "Futurology": "emerging_tech"}
DEFAULT_QUERIES = ["show hn", "open source", "diy", "hardware", "startup", "kickstarter", "invention"]
FIELDS = {"kickstarter": "crowdfunding", "hackernews": "startups", "reddit": None, "rss": None, "stackexchange": "diy"}
SUBFIELD = {"kickstarter": None, "hackernews": "hacker_news", "reddit": "reddit", "rss": "feeds", "stackexchange": "q_and_a"}


def plain(markup):
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", markup or ""))).strip()


def slug(text):
    return re.sub(r"[^a-z0-9]+", "_", text.lower()).strip("_") or "other"


def batches(items, size):
    """Group (subfield, text) items of one unit into documents of `size` items per subfield, dropping a trailing stub."""
    pending = {}
    for sub, text in items:
        pending.setdefault(sub, []).append(text)
        if len(pending[sub]) == size:
            yield sub, "\n".join(pending.pop(sub))
    for sub, texts in pending.items():
        if len(texts) >= max(2, size // 2):
            yield sub, "\n".join(texts)


def document(route, unit, index, field, sub, text, url):
    if len(text.split()) < 100:
        return None
    key = f"{route}/{unit}/{index}"
    return {"id": hashlib.sha256(key.encode()).hexdigest(), "url": url, "date": "", "warc_id": key, "sector": SECTOR,
            "field": field, "subfield": sub, "source": route, "rights": "derived_graph_only", "acquisition": route, "text": text}


def get(url, opener=None, limit=64 * 1024 * 1024, delay=0.0):
    time.sleep(delay)
    with (opener or urlopen)(Request(url, headers={"User-Agent": AGENT}), timeout=120) as response:
        return response.read(limit)


# ---- items per route: each yields (subfield, text) -------------------------------------------------------------

def kickstarter_items(url, opener=None, cap=50_000):
    """Stream a Web Robots Kickstarter .json.gz dump: one JSON object per line, each with a `data` project."""
    import gzip
    opener = opener or urlopen
    with opener(Request(url, headers={"User-Agent": AGENT}), timeout=300) as raw, gzip.GzipFile(fileobj=raw) as lines:
        for n, line in enumerate(lines):
            if n >= cap:
                return
            try:
                data = json.loads(line)["data"]
            except (ValueError, KeyError):
                continue
            category = re.search(r"'name': '([^']+)'", str(data.get("category", "")))
            text = f"{data.get('name', '')}. {data.get('blurb', '')}".strip(". ")
            if text:
                yield "kickstarter_" + slug(category.group(1) if category else "other"), text


def hackernews_items(query, points, pages, opener=None, delay=0.5):
    for page in range(pages):
        listing = json.loads(get(ALGOLIA.format(page=page, q=quote(query), points=points), opener, delay=delay))
        hits = listing.get("hits", [])
        if not hits:
            return
        for hit in hits:
            text = plain(" ".join(filter(None, [hit.get("title"), hit.get("story_text")])))
            if text:
                yield "hacker_news", text
        if page + 1 >= listing.get("nbPages", 0):
            return


def reddit_items(subreddit, min_score, pages, opener=None, delay=1.0):
    before = ""
    for _ in range(pages):
        rows = json.loads(get(ARCTIC.format(sub=quote(subreddit), before=before), opener, delay=delay)).get("data", [])
        if not rows:
            return
        for row in rows:
            body = row.get("selftext") or ""
            if body in ("[removed]", "[deleted]"):
                body = ""
            if (row.get("score") or 0) >= min_score:
                text = plain(f"{row.get('title', '')}. {body}")
                if text:
                    yield "reddit", text
        before = "&before=" + str(min(r["created_utc"] for r in rows))


def rss_items(url, opener=None, delay=1.0):
    root = ET.fromstring(get(url, opener, delay=delay))
    for item in list(root.iter("item")) + list(root.iter("{http://www.w3.org/2005/Atom}entry")):
        # itertext keeps the body of Atom XHTML content (nested elements); escaped HTML is plain text and passes through plain().
        parts = ["".join(child.itertext()) for child in item if child.tag.split("}")[-1] in ("title", "description", "summary", "content")]
        text = plain(" ".join(parts))
        if text:
            yield "feeds", text


def stackexchange_items(posts_xml):
    """Questions from a Stack Exchange Posts.xml (a path, or bytes), streamed: title and body, as plain text.
    Finished rows are cleared from the root so memory does not grow with the dump."""
    source = io.BytesIO(posts_xml) if isinstance(posts_xml, (bytes, bytearray)) else str(posts_xml)
    root = None
    for event, element in ET.iterparse(source, events=("start", "end")):
        if event == "start":
            if root is None:
                root = element
            continue
        if element.tag == "row":
            if element.get("PostTypeId") == "1":
                text = plain((element.get("Title") or "") + ". " + (element.get("Body") or ""))
                if text:
                    yield "q_and_a", text
            root.clear()


def kickstarter_dump(opener=None):
    page = get(KICKSTARTER_INDEX, opener).decode("utf-8", errors="replace")
    links = sorted(set(re.findall(r"https://s3\.amazonaws\.com/weruns/forfun/Kickstarter/Kickstarter_[\w.\-]+\.json\.gz", page)))
    if not links:
        raise ValueError("No Kickstarter dumps listed")
    return links[-1]


def run_unit(route, unit, args, failures, opener=None):
    """Documents for one work unit; a failing unit is recorded, never retried by another route."""
    field, subs = FIELDS[route], None
    try:
        if route == "kickstarter":
            items = kickstarter_items(unit, opener, args.items)
        elif route == "hackernews":
            items = hackernews_items(unit, args.min_score, args.pages, opener, args.delay)
        elif route == "reddit":
            items, field = reddit_items(unit, args.min_score, args.pages, opener, args.delay), SUBREDDITS[unit]
        elif route == "rss":
            name, _, url = unit.partition("=")
            items, field = rss_items(url, opener, args.delay), name
        else:
            raise ValueError("stackexchange needs a local Posts.xml: pass --posts")
        for index, (sub, text) in enumerate(batches(items, args.batch)):
            doc = document(route, unit, index, field, sub, text, unit if unit.startswith("http") else "")
            if doc:
                yield doc
    except (URLError, OSError, ValueError, KeyError, ET.ParseError) as exc:
        failures.append({"unit": f"{route}/{unit}", "error": str(exc)})


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("topic", help="Sector or field to collect, for example invention, crowdfunding, startups, diy")
    p.add_argument("--route", choices=["kickstarter", "hackernews", "reddit", "rss", "stackexchange"], required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--batch", type=int, default=30, help="items per document (default 30)")
    p.add_argument("--query", action="append", help="hackernews: search term (repeatable)")
    p.add_argument("--subreddit", action="append", help=f"reddit: subreddit (repeatable); default all of {', '.join(SUBREDDITS)}")
    p.add_argument("--feed", action="append", metavar="FIELD=URL", help="rss: feed to read, filed under a registry field (repeatable)")
    p.add_argument("--posts", help="stackexchange: path to an extracted Posts.xml (the 7z dump from archive.org)")
    p.add_argument("--pages", type=int, default=5, help="API pages per unit (default 5, 100 items each)")
    p.add_argument("--min-score", type=int, default=20, help="minimum points or score (default 20)")
    p.add_argument("--items", type=int, default=50_000, help="kickstarter: project lines read from the dump (default 50000)")
    p.add_argument("--delay", type=float, default=1.0)
    p.add_argument("--shard", metavar="I/N")
    args = p.parse_args()
    if not (1 <= args.batch <= 500 and 1 <= args.pages <= 100):
        p.error("batch must be 1 to 500 and pages 1 to 100")
    if args.shard:
        try:
            sharding.parse(args.shard)
        except ValueError as exc:
            p.error(str(exc))
    if args.route == "kickstarter":
        try:
            units = [kickstarter_dump()]
        except (URLError, OSError, ValueError) as exc:
            raise SystemExit(f"Cannot list Kickstarter dumps: {exc}")
    elif args.route == "hackernews":
        units = args.query or DEFAULT_QUERIES
    elif args.route == "reddit":
        units = args.subreddit or list(SUBREDDITS)
        unknown = [u for u in units if u not in SUBREDDITS]
        if unknown:
            p.error("unmapped subreddit (add it to SUBREDDITS): " + ", ".join(unknown))
    elif args.route == "rss":
        units = args.feed or []
        if not units or any("=" not in u or urlsplit(u.partition("=")[2]).scheme != "https" for u in units):
            p.error("give --feed FIELD=https://... at least once")
    else:
        if not args.posts:
            p.error("stackexchange needs --posts")
        units = ["stackexchange/" + Path(args.posts).name]
    owned = set(sharding.select(units, args.shard))
    units = [u for u in units if u in owned]
    digest = hashlib.sha256(json.dumps([args.route, SUBREDDITS if args.route == "reddit" else ""], sort_keys=True).encode()).hexdigest()
    args.output.mkdir(parents=True, exist_ok=False)
    manifest = {"status": "incomplete", "topic": args.topic, "route": args.route, "shard": args.shard, "units": units,
                "registry_sha256": digest, "record_kind": "idea_community_text", "distribution": "graphs and vectors only"}
    path = args.output / "manifest.json"
    path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    failures = []

    def docs():
        for unit in units:
            if args.route == "stackexchange":
                try:
                    stream = stackexchange_items(args.posts)
                    for i, (sub, text) in enumerate(batches(stream, args.batch)):
                        doc = document("stackexchange", unit, i, "diy", sub, text, "")
                        if doc:
                            yield doc
                except (OSError, ET.ParseError) as exc:
                    failures.append({"unit": unit, "error": str(exc)})
            else:
                yield from run_unit(args.route, unit, args, failures)

    selected = (d for d in docs() if args.topic in (d["sector"], d["field"], d["subfield"]))
    if args.shard:
        count = write_shard(selected, args.output, STOP, args.shard, args.topic, digest, units)
    else:
        count = write_graph(selected, args.output, STOP)["documents"]
    manifest.update(status="complete" if count and not failures else "partial" if count else "empty",
                    documents=count, failures=failures)
    path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(f"ideas/{args.route}: {len(units)} units, documents {count}, failures {len(failures)}", file=sys.stderr)
    for failure in failures[:10]:
        print("ideas failure: " + json.dumps(failure), file=sys.stderr)
    if not count and not args.shard:
        raise SystemExit("No eligible documents acquired")


if __name__ == "__main__":
    main()
