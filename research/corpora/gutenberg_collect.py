#!/usr/bin/env python3
"""Project Gutenberg ingestion into graph-only research corpora.

The public catalog (`pg_catalog.csv`) is classified by Library of Congress class (LoCC) into the registry's sector,
field and subfield names. A deterministic, hash-ordered sample of English texts per subfield is fetched, stripped of the
Project Gutenberg licence header and footer, and passed to `corpus_graph`. No book text is written: only counts, graphs
and sparse vectors, with per-book provenance (id, URL, content hash). Books are the unit of work, so `--shard I/N`
partitions them disjointly and `merge_shards.py` combines the shards exactly.
"""
import argparse
import csv
import hashlib
import io
import json
import re
import sys
import time
from collections import defaultdict
from pathlib import Path
from urllib.error import URLError
from urllib.request import Request, urlopen

import shard as sharding
from archive_collect import STOP
from corpus_graph import write_graph, write_shard

AGENT = "OtherwiseResearch/1.0"
CATALOG = "https://www.gutenberg.org/cache/epub/feeds/pg_catalog.csv"
TEXT = "https://www.gutenberg.org/cache/epub/{id}/pg{id}.txt"
CATALOG_LIMIT = 128 * 1024 * 1024  # the catalog is about 20 MB; a truncated catalog would silently sample a prefix
MAX_CHARS = 400_000  # the opening of a book is enough for graph statistics; also bounds memory and time
SOURCE = "gutenberg.org"

# (LoCC regex, sector, field, subfield); the first match wins, so specific classes precede general ones.
CLASSES = [
    (r"QH42[0-9]|QH43\d", "science", "genetics", "classic_texts"),
    (r"QA", "science", "mathematics", "classic_texts"),
    (r"QB|QC", "science", "physics", "classic_texts"),
    (r"QD", "science", "chemistry", "classic_texts"),
    (r"QE", "science", "earth_science", "classic_texts"),
    (r"QH|QK|QL|QP|QR", "science", "biology", "classic_texts"),
    (r"T[A-LN-S]", "science", "engineering", "classic_texts"),
    (r"TT|TX", "invention", "diy", "classic_texts"),
    (r"BC", "humanities", "logic", "classic_texts"),
    (r"B[DFHJ]?(?:\d|$)", "humanities", "philosophy", "classic_texts"),
    (r"P(?:[BCDEFGHJKLMN])?(?:\d|$)", "humanities", "linguistics", "classic_texts"),
    (r"J[A-Z]", "society", "politics", "classic_texts"),
    (r"H[B-C]", "business", "economics", "classic_texts"),
    (r"M", "creative", "music", "classic_texts"),
]
COMPILED = [(re.compile(pattern), *rest) for pattern, *rest in CLASSES]


def classify(locc):
    """Map a catalog LoCC cell (e.g. 'QA76; TK') to (sector, field, subfield) by its first class, or None."""
    first = (locc or "").split(";")[0].strip().upper()
    if not first:
        return None
    for pattern, sector, field, subfield in COMPILED:
        if pattern.match(first):
            return sector, field, subfield
    return None


def select(rows, topic, quota):
    """English texts classified under `topic`, at most `quota` per subfield, in stable hash order."""
    groups = defaultdict(list)
    for row in rows:
        if row.get("Type") != "Text" or (row.get("Language") or "").strip() != "en":
            continue
        place = classify(row.get("LoCC"))
        if not (row.get("Text#") or "").strip():
            continue
        if place is None or topic not in place:
            continue
        groups[place].append((row.get("Text#") or "").strip())
    chosen = []
    for place, ids in sorted(groups.items()):
        ids.sort(key=lambda i: hashlib.sha256(("gutenberg/" + i).encode()).hexdigest())
        chosen += [(place, i) for i in ids[:quota]]
    return chosen


def strip_licence(text):
    """Drop the Project Gutenberg header and footer; return the body, which may be the whole text if unmarked."""
    start = re.search(r"\*\*\* ?START OF (?:THE|THIS) PROJECT GUTENBERG EBOOK[^\n]*\n", text)
    end = re.search(r"\*\*\* ?END OF (?:THE|THIS) PROJECT GUTENBERG EBOOK", text)
    body = text[start.end():] if start else text
    if end and (not start or end.start() > start.end()):
        body = text[start.end() if start else 0:end.start()]
    return body[:MAX_CHARS]


def fetch(url, opener=None, limit=8 * 1024 * 1024, strict=False):
    """Read up to `limit` bytes. A book may be cut (its opening is enough); with `strict`, anything longer is an error."""
    opener = opener or urlopen
    request = Request(url, headers={"User-Agent": AGENT})
    with opener(request, timeout=120) as response:
        data = response.read(limit + 1)
    if strict and len(data) > limit:
        raise ValueError(f"{url} is larger than {limit} bytes; refusing a truncated copy")
    return data[:limit].decode("utf-8", errors="replace")


def documents(chosen, failures, opener=None, delay=1.0):
    """Yield one document per fetched book; record, never retry elsewhere, a book that cannot be read."""
    for (sector, field, subfield), book in chosen:
        url = TEXT.format(id=book)
        try:
            time.sleep(delay)
            body = strip_licence(fetch(url, opener))
        except (URLError, OSError, ValueError) as exc:
            failures.append({"book": book, "error": str(exc)})
            continue
        if len(body.split()) < 100:
            failures.append({"book": book, "error": "too short after stripping the licence"})
            continue
        yield {"id": hashlib.sha256(("gutenberg/" + book).encode()).hexdigest(), "url": url, "date": "",
               "warc_id": "gutenberg:" + book, "sector": sector, "field": field, "subfield": subfield,
               "source": SOURCE, "rights": "public_domain", "acquisition": "gutenberg", "text": body}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("topic", help="Sector, field or subfield, for example mathematics or humanities")
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--catalog", help="Local pg_catalog.csv instead of downloading it")
    p.add_argument("--quota", type=int, default=100, help="books per subfield (default 100)")
    p.add_argument("--delay", type=float, default=1.0, help="seconds between book requests (default 1)")
    p.add_argument("--shard", metavar="I/N", help="work on shard I of N: books are partitioned deterministically and "
                   "disjointly; writes counts.jsonl and shard.json for merge_shards.py instead of a graph")
    args = p.parse_args()
    if not 1 <= args.quota <= 5000:
        p.error("quota must be between 1 and 5000")
    if args.shard:
        try:
            sharding.parse(args.shard)
        except ValueError as exc:
            p.error(str(exc))
    try:
        if args.catalog:
            raw = Path(args.catalog).read_text(encoding="utf-8")
        else:
            raw = fetch(CATALOG, limit=CATALOG_LIMIT, strict=True)
    except (URLError, OSError, ValueError) as exc:
        raise SystemExit(f"Cannot read the Gutenberg catalog: {exc}")
    chosen = select(csv.DictReader(io.StringIO(raw)), args.topic, args.quota)
    if not chosen:
        p.error("No Gutenberg classes map to topic: " + args.topic)
    if args.shard:
        owned = set(sharding.select(["gutenberg/" + b for _, b in chosen], args.shard))
        chosen = [c for c in chosen if "gutenberg/" + c[1] in owned]
    args.output.mkdir(parents=True, exist_ok=False)
    digest = hashlib.sha256(json.dumps(CLASSES).encode()).hexdigest()
    manifest = {"status": "incomplete", "topic": args.topic, "quota": args.quota, "shard": args.shard,
                "registry_sha256": digest, "record_kind": "gutenberg_text", "distribution": "graphs and vectors only"}
    path = args.output / "manifest.json"
    path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    failures = []
    docs = documents(chosen, failures, delay=args.delay)
    if args.shard:
        count = write_shard(docs, args.output, STOP, args.shard, args.topic, digest, ["gutenberg/" + b for _, b in chosen])
    else:
        count = write_graph(docs, args.output, STOP)["documents"]
    manifest.update(status="complete" if count and not failures else "partial" if count else "empty",
                    documents=count, failures=failures)
    path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(f"gutenberg: {len(chosen)} books selected, documents {count}, failures {len(failures)}", file=sys.stderr)
    for failure in failures[:10]:
        print("gutenberg failure: " + json.dumps(failure), file=sys.stderr)
    if not count and not args.shard:
        raise SystemExit("No eligible books acquired")


if __name__ == "__main__":
    main()
