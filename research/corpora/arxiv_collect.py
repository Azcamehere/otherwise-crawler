#!/usr/bin/env python3
"""Stream arXiv titles and abstracts for the AI sector into graph-only corpora.

arXiv's metadata (title, abstract, categories) is released under CC0. The Atom API lists the newest submissions
matching each field's query; each entry's title and abstract are handed to ``corpus_graph`` and only graph, vector,
provenance and manifest files are written. Abstract text is held in memory and never written. Provenance keeps the
arXiv id, DOI where given, title, year, primary category and URL.

The API asks for one request every three seconds and one connection at a time, so a run is serial per shard.
Sharding (``--shard I/N``): the first ``--per-field`` distinct entries of each field are the same for every shard and
shard I keeps the ids it owns (``shard.owns``), so shards are disjoint and ``merge_shards.py`` can combine them.
"""
import argparse
import hashlib
import http.client
import json
import re
import sys
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path
from urllib.error import HTTPError, URLError

import shard as sharding

BASE = "http://export.arxiv.org/api/query"
AGENT = "otherwise-research-crawler (research corpus; github.com/azcamehere/otherwise-crawler)"
MAX_BYTES = 20_000_000
SOURCE = "arxiv_api"
SECTOR = "ai"
SUBFIELD = "preprint"
LICENSE = "CC0-1.0 (arXiv metadata)"
ATOM = "{http://www.w3.org/2005/Atom}"
ARXIV = "{http://arxiv.org/schemas/atom}"

# Field -> arXiv search_query. Fiction and nonfiction are not arXiv topics and come from other collectors.
FIELD_QUERIES = {
    "llm": 'cat:cs.CL AND (abs:"language model" OR abs:"LLM")',
    "neural_nets": '(cat:cs.LG OR cat:cs.NE OR cat:stat.ML) AND (abs:"neural network" OR abs:"deep learning")',
    "computer_vision": "cat:cs.CV",
    "agents_orchestration": '(cat:cs.MA OR cat:cs.AI) AND (abs:"agent" OR abs:"orchestration" OR abs:"tool use")',
    "prompting": 'abs:"prompt" AND (abs:"in-context" OR abs:"chain-of-thought" OR abs:"prompting")',
    "safety_alignment": '(abs:"alignment" OR abs:"AI safety" OR abs:"interpretability") AND (cat:cs.AI OR cat:cs.LG OR cat:cs.CL)',
    "hypothetical": 'cat:cs.AI AND (abs:"artificial general intelligence" OR abs:"superintelligence" OR abs:"consciousness")',
    "research_experimental": '(cat:cs.LG OR cat:cs.AI) AND (abs:"benchmark" OR abs:"ablation" OR abs:"empirical study")',
    "models_available": '(abs:"open-source" OR abs:"open weights" OR abs:"technical report") AND (abs:"language model" OR abs:"foundation model")',
    "robotics": "cat:cs.RO",
    "automation": 'cat:eess.SY OR abs:"industrial automation" OR abs:"robotic process automation"',
}


def registry_sha256():
    """Digest of the field-to-query mapping, so shards of a run agree on it."""
    return hashlib.sha256(json.dumps(FIELD_QUERIES, sort_keys=True).encode()).hexdigest()


class Client:
    """Polite arXiv client: fixed delay (default 3 s), Retry-After aware backoff on 429/5xx, bounded bodies."""

    def __init__(self, delay=3.0, retries=6, sleep=time.sleep, opener=urllib.request.urlopen):
        self.delay, self.retries, self.sleep, self.opener = max(0.0, delay), retries, sleep, opener

    def get(self, params, limit=MAX_BYTES):
        url = BASE + "?" + urllib.parse.urlencode(params)
        for attempt in range(self.retries + 1):
            if self.delay:
                self.sleep(self.delay)
            try:
                with self.opener(urllib.request.Request(url, headers={"User-Agent": AGENT}), timeout=60) as response:
                    body = response.read(limit + 1)
                if len(body) > limit:
                    raise ValueError("Response exceeds size bound")
                return body
            except HTTPError as exc:
                if (exc.code == 429 or exc.code >= 500) and attempt < self.retries:
                    try:
                        wait = float(exc.headers.get("Retry-After", 0) or 0)
                    except (TypeError, ValueError):
                        wait = 0.0
                    self.sleep(min(120.0, max(wait, 10.0 * 2 ** attempt)))
                    continue
                raise
            except (URLError, TimeoutError, http.client.HTTPException):
                if attempt < self.retries:
                    self.sleep(min(120.0, 10.0 * 2 ** attempt))
                    continue
                raise
        raise ValueError("retries exhausted")


def parse_feed(body):
    """Entries of an Atom response as dicts; the id is the arXiv identifier without version."""
    root = ET.fromstring(body)
    entries = []
    for entry in root.findall(ATOM + "entry"):
        url = (entry.findtext(ATOM + "id") or "").strip()
        match = re.search(r"arxiv\.org/abs/(.+?)(?:v\d+)?$", url)
        if not match:
            continue  # an error entry has no abs URL
        primary = entry.find(ARXIV + "primary_category")
        entries.append({
            "id": match.group(1),
            "title": " ".join((entry.findtext(ATOM + "title") or "").split()),
            "summary": " ".join((entry.findtext(ATOM + "summary") or "").split()),
            "published": (entry.findtext(ATOM + "published") or "")[:10],
            "doi": (entry.findtext(ARXIV + "doi") or "").strip(),
            "category": primary.get("term") if primary is not None else "",
        })
    return entries


def search_entries(get_page, field, page_size=100):
    """Yield the field's entries newest first, paging with ``start`` until a page comes back short or empty."""
    start = 0
    while True:
        entries = get_page(field, start, page_size)
        yield from entries
        if len(entries) < page_size:
            return
        start += page_size


def guarded(entries, field, failures):
    try:
        yield from entries
    except (HTTPError, URLError, OSError, ValueError, ET.ParseError, http.client.HTTPException) as exc:
        failures.append({"field": field, "error": "search: " + str(exc)})


def collect(fields, get_page, per_field, shard=None, stats=None, failures=None, owned_ids=None, page_size=100):
    """Yield one document per owned entry; abstracts are only ever held in memory."""
    stats = {} if stats is None else stats
    failures = [] if failures is None else failures
    owned_ids = set() if owned_ids is None else owned_ids
    count = lambda key, n=1: stats.__setitem__(key, stats.get(key, 0) + n)
    index, total = sharding.parse(shard) if shard else (1, 1)
    seen = set()
    for field in fields:
        candidates = 0
        for entry in guarded(search_entries(get_page, field, page_size), field, failures):
            if candidates >= per_field:
                break
            if entry["id"] in seen:
                count("skipped_duplicate")
                continue
            seen.add(entry["id"])
            candidates += 1
            if not sharding.owns(entry["id"], index, total):
                continue
            owned_ids.add(entry["id"])
            text = (entry["title"] + ". " + entry["summary"]).strip()
            if len(text.split()) < 20:
                count("skipped_short")
                continue
            count("entries_yielded")
            yield {"id": entry["id"], "sector": SECTOR, "field": field, "subfield": SUBFIELD, "source": SOURCE,
                   "url": "https://arxiv.org/abs/" + entry["id"], "doi": entry["doi"], "title": entry["title"],
                   "year": entry["published"][:4], "category": entry["category"], "license": LICENSE, "rights": LICENSE,
                   "acquisition": "arxiv", "text": text}


def select_fields(topic):
    if topic in ("ai", "all"):
        return sorted(FIELD_QUERIES)
    if topic in FIELD_QUERIES:
        return [topic]
    raise ValueError("Unknown topic: " + topic)


def main():
    from archive_collect import STOP
    from corpus_graph import budgeted, write_graph, write_shard
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("topic", nargs="?", default="ai", help="'ai' or one of: " + ", ".join(sorted(FIELD_QUERIES)))
    p.add_argument("--output", required=True, type=Path)
    p.add_argument("--per-field", type=int, default=500, help="newest distinct entries per field (default 500)")
    p.add_argument("--page-size", type=int, default=100)
    p.add_argument("--delay", type=float, default=3.0)
    p.add_argument("--min-df", type=int, default=2)
    p.add_argument("--budget-minutes", type=float, default=0, help="stop collecting after this long and write what was gathered "
                   "(status partial); 0 = no budget")
    p.add_argument("--shard", metavar="I/N", help="work on shard I of N (entries partitioned by arXiv id); writes "
                   "counts.jsonl and shard.json for merge_shards.py instead of a graph")
    args = p.parse_args()
    try:
        fields = select_fields(args.topic)
        if args.shard:
            sharding.parse(args.shard)
    except ValueError as exc:
        p.error(str(exc))
    if not 1 <= args.per_field <= 20000 or not 1 <= args.page_size <= 1000:
        p.error("per-field must be 1..20000 and page-size 1..1000")
    args.output.mkdir(parents=True, exist_ok=False)
    manifest = {"status": "incomplete", "topic": args.topic, "fields": fields, "per_field": args.per_field,
                "registry_sha256": registry_sha256(), "record_kind": "arxiv_abstract",
                "distribution": "local research only", "raw_text_retained": False}
    path = args.output / "manifest.json"
    path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    client = Client(args.delay)

    def get_page(field, start, size):
        params = {"search_query": FIELD_QUERIES[field], "start": start, "max_results": size,
                  "sortBy": "submittedDate", "sortOrder": "descending"}
        return parse_feed(client.get(params))

    stats, failures, owned = {}, [], set()
    docs = collect(fields, get_page, args.per_field, args.shard, stats, failures, owned, args.page_size)
    docs = budgeted(docs, args.budget_minutes, stats)
    if args.shard:
        count = write_shard(docs, args.output, STOP, args.shard, args.topic, manifest["registry_sha256"], owned)
    else:
        count = write_graph(docs, args.output, STOP, args.min_df)["documents"]
    manifest.update(status="complete" if count and not failures and not stats.get("budget_exhausted") else "partial",
                    documents=count, failures=failures, stages=stats)
    path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(f"arxiv: stages {stats}, documents {count}, failures {len(failures)}", file=sys.stderr)
    if not count and not args.shard:
        raise SystemExit("No eligible entries acquired")


if __name__ == "__main__":
    main()
