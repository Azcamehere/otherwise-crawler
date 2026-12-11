#!/usr/bin/env python3
"""Stream archived public web text into a local, source-stratified research corpus.

No archive text is published by this command. A source registry is an editorial
classification, not proof that every page belongs to a particular discipline.
"""
import argparse
import csv
import gzip
import hashlib
import io
import json
import re
import sys
import zlib
from collections import Counter, defaultdict
from pathlib import Path
from urllib.error import URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

import shard as sharding

HERE = Path(__file__).resolve().parent
MAX_RECORD = 16 * 1024 * 1024
STOP = frozenset("the a an and or of to in for on with by as is are was were be been being this that these those it its at from which who what where when how not no can could would should may might will have has had do does did we our you your they their them he she his her but if then than also such".split())


def wet_records(stream):
    """Yield complete UTF-8 conversion records, honoring byte Content-Length."""
    while True:
        line = stream.readline()
        if not line:
            return
        if not line.strip():
            continue
        if not line.startswith(b"WARC/"):
            raise ValueError("Expected WARC version")
        headers = {}
        while True:
            line = stream.readline()
            if not line:
                raise ValueError("Truncated WARC header")
            if not line.strip():
                break
            name, sep, value = line.partition(b":")
            if not sep:
                raise ValueError("Invalid WARC header")
            headers[name.decode("ascii").lower()] = value.strip().decode("utf-8")
        size = int(headers["content-length"])
        if not 0 <= size <= MAX_RECORD:
            raise ValueError("Unsupported WARC record size")
        body = stream.read(size)
        if len(body) != size:
            raise ValueError("Truncated WARC body")
        if headers.get("warc-type") == "conversion" and headers.get("warc-target-uri"):
            yield headers, body.decode("utf-8", errors="replace")


def classify(url, registry):
    """Use the most specific matching host and path; never classify by word frequency."""
    u = urlsplit(url)
    if u.scheme not in ("http", "https") or not u.hostname:
        return None
    host = u.hostname.lower()
    matches = [r for r in registry if (host == r["host"] or host.endswith("." + r["host"]))
               and (u.path == r["path"].rstrip("/") or u.path.startswith(r["path"]))]
    return max(matches, key=lambda r: (len(r["host"]), len(r["path"])), default=None)


def terms(text):
    """Count one occurrence per document; preserve phrase adjacency within lines."""
    found = set()
    for line in text.lower().splitlines():
        words = re.findall(r"[a-z][a-z0-9]*", line)
        for i in range(len(words)):
            for n in range(1, min(3, len(words) - i) + 1):
                phrase = words[i:i+n]
                if any(len(w) < 3 or w in STOP for w in phrase):
                    break
                found.add(" ".join(phrase))
    return found


def collect(records, registry, quota):
    """Deduplicate exact normalized content and cap each registered source."""
    seen = set()
    counts = Counter()
    for headers, text in records:
        source = classify(headers["warc-target-uri"], registry)
        if source is None or headers.get("warc-identified-content-language") != "eng":
            continue
        normalized = " ".join(text.split())
        if len(normalized.split()) < 100:
            continue
        digest = hashlib.sha256(normalized.encode()).hexdigest()
        key = (source["host"], source["path"])
        if digest in seen or counts[key] >= quota:
            continue
        seen.add(digest)
        counts[key] += 1
        yield {"id": digest, "url": headers["warc-target-uri"],
               "date": headers.get("warc-date", ""), "warc_id": headers.get("warc-record-id", ""),
               "sector": source["sector"], "field": source["field"], "subfield": source["subfield"],
               "source": "/".join(key), "rights": source["rights"], "text": text}


def index_documents(documents):
    """Average site rates within subfields, then subfield rates within fields.

    Missing terms contribute zero in sampled sites. Terms need two independent
    documents and two fields; no title or primary-engine scores are mixed in.
    """
    sizes = Counter()
    counts = defaultdict(Counter)
    for doc in documents:
        key = (doc["sector"], doc["field"], doc["subfield"], doc["source"])
        sizes[key] += 1
        for term in terms(doc["text"]):
            counts[term][key] += 1
    structure = defaultdict(lambda: defaultdict(list))
    for key in sizes:
        structure[key[:2]][key[2]].append(key)
    for term, hits in sorted(counts.items()):
        fields = {}
        for field, subs in structure.items():
            if sum(hits[k] for sites in subs.values() for k in sites) < 2:
                continue
            rate = sum(sum(hits[k] / sizes[k] for k in sites) / len(sites)
                       for sites in subs.values()) / len(subs)
            fields[":".join(field)] = rate
        if len(fields) < 2:
            continue
        yield {"term": term, "field_rates": "|".join(f"{f}={r:.8f}" for f, r in sorted(fields.items())),
               "qualifying_domain_df_over_size": "|".join(
                   f"{'/'.join(k)}:{v}/{sizes[k]}" for k, v in sorted(hits.items()))}


CRAWL = re.compile(r"CC-MAIN-\d{4}-\d{2}")
DATA = "https://data.commoncrawl.org/"


def crawl_files(crawl, files, opener=urlopen):
    """List a crawl's WET files, then keep a deterministic sample of `files` of them.

    Files are ordered by the SHA-256 of their path, so the sample is reproducible, independent of listing order,
    and spread across the crawl rather than clustered at its start. Sharding then splits the sample disjointly.
    """
    if not CRAWL.fullmatch(crawl):
        raise ValueError("crawl must look like CC-MAIN-2024-10")
    request = Request(f"{DATA}crawl-data/{crawl}/wet.paths.gz", headers={"User-Agent": "OtherwiseResearch/1.0"})
    with opener(request, timeout=60) as raw, gzip.GzipFile(fileobj=raw) as listing:
        paths = [line.decode("ascii").strip() for line in listing if line.strip()]
    if not paths or any(not p.startswith("crawl-data/" + crawl + "/") or ".." in p for p in paths):
        raise ValueError("Unexpected WET path listing")
    paths.sort(key=lambda p: hashlib.sha256(p.encode()).hexdigest())
    return [DATA + p for p in paths[:files]]


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("wet", nargs="*", help="Local WET/WET.GZ paths or explicit Common Crawl data URLs")
    p.add_argument("--crawl", help="Common Crawl id, for example CC-MAIN-2024-10; a deterministic sample of its WET files is used")
    p.add_argument("--files", type=int, default=20, help="WET files sampled from --crawl (default 20)")
    p.add_argument("--shard", metavar="I/N", help="process shard I of N of the WET files (disjoint by file path); "
                   "writes counts.jsonl and shard.json for merge_shards.py instead of a graph")
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--registry", type=Path, default=HERE / "archive-sources.tsv")
    p.add_argument("--quota", type=int, default=100, help="documents kept per registered source (per shard when sharded)")
    args = p.parse_args()
    if args.quota < 1:
        p.error("quota must be positive")
    if not args.wet and not args.crawl:
        p.error("give WET paths or --crawl")
    if args.crawl and not 1 <= args.files <= 5000:
        p.error("files must be between 1 and 5000")
    if args.shard:
        try:
            sharding.parse(args.shard)
        except ValueError as exc:
            p.error(str(exc))
    with args.registry.open(encoding="utf-8", newline="") as f:
        registry = list(csv.DictReader(f, delimiter="\t"))
    inputs = list(args.wet)
    if args.crawl:
        try:
            inputs += crawl_files(args.crawl, args.files)
        except (URLError, OSError, ValueError, EOFError, zlib.error) as exc:
            raise SystemExit(f"Cannot list {args.crawl}: {exc}")
    inputs = sharding.select(inputs, args.shard)
    args.output.mkdir(parents=True, exist_ok=False)
    manifest = {"status": "incomplete", "inputs": inputs, "quota": args.quota, "crawl": args.crawl, "shard": args.shard,
                "registry_sha256": hashlib.sha256(args.registry.read_bytes()).hexdigest(),
                "record_kind": "archived_web_text", "distribution": "local research only"}
    path = args.output / "manifest.json"
    path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    failures = []

    def records():
        for name in inputs:
            try:
                if name.startswith("https://"):
                    if urlsplit(name).hostname != "data.commoncrawl.org":
                        raise ValueError("Only explicit Common Crawl data URLs supported")
                    raw = urlopen(Request(name, headers={"User-Agent": "OtherwiseResearch/1.0"}), timeout=60)
                else:
                    raw = open(name, "rb")
                with raw:
                    with (gzip.GzipFile(fileobj=raw) if name.endswith(".gz") else io.BufferedReader(raw)) as stream:
                        yield from wet_records(stream)
            except (URLError, OSError, ValueError, EOFError, zlib.error) as exc:
                if name in args.wet and isinstance(exc, ValueError):
                    raise  # an explicit input that is malformed is the caller's error, not a transient failure
                failures.append({"file": name, "error": str(exc)})

    from corpus_graph import write_graph, write_shard
    if args.shard:
        stamp = args.crawl or "local"
        count = write_shard(collect(records(), registry, args.quota), args.output, STOP, args.shard, stamp,
                            manifest["registry_sha256"], inputs)
    else:
        count = write_graph(collect(records(), registry, args.quota), args.output, STOP)["documents"]
    manifest.update(status="complete" if count and not failures else "partial" if count else "empty",
                    documents=count, failures=failures)
    path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    for failure in failures[:10]:
        print("commoncrawl failure: " + json.dumps(failure), file=sys.stderr)
    if not count and not args.shard:
        raise SystemExit("No eligible documents acquired")


if __name__ == "__main__":
    main()
