#!/usr/bin/env python3
"""Stream full English Wikipedia article text into graph-only research corpora.

Article titles come from wikipedia_collect's category crawl. Full plain text is fetched in batches of up to 20
pageids (MediaWiki ``prop=extracts&explaintext=1``), handed to ``corpus_graph.write_graph`` (or ``write_shard``
under --shard) and discarded. Only graph/vector/provenance/manifest files are written; article text never touches
disk. Provenance records page title, pageid, revid and URL, with the licence
'CC BY-SA 4.0 (Wikipedia contributors); attribution by URL'.

Sharding partitions the enumerated ARTICLES (key ``wp<pageid>``), not seed categories, so shards are disjoint even
when one article sits in several categories (merge_shards.py rejects the same url in two shards). Every shard
therefore repeats the cheap title enumeration; only its own articles are fetched as full text.
"""
import argparse
import datetime
import hashlib
import json
import pathlib
import sys
import urllib.parse

import shard as sharding
import wikipedia_collect as wc

RIGHTS = "CC BY-SA 4.0 (Wikipedia contributors); attribution by URL"
BATCH = 20
MAX_CHARS = 200_000
MIN_WORDS = 50
ARTICLE = "https://en.wikipedia.org/wiki/"


def article_key(record):
    return "wp%d" % record["pageid"]


def article_url(title):
    return ARTICLE + urllib.parse.quote(title.replace(" ", "_"), safe="/:@!$&'()*+,;=~-._")


def fetch_batch(records, fetch):
    """Full text for up to BATCH records: {pageid: (extract, revid, url)}; follows excontinue until done."""
    if len(records) > BATCH:
        raise ValueError("at most %d titles per request" % BATCH)
    params = {"action": "query", "prop": "extracts|info", "explaintext": "1", "exlimit": "max", "inprop": "url",
              "pageids": "|".join(str(r["pageid"]) for r in records), "format": "json", "formatversion": "2",
              "maxlag": "5"}
    out = {}
    for _ in range(len(records) + 2):  # a continued query returns the remaining extracts
        data = fetch(dict(params))
        for page in (data.get("query") or {}).get("pages", []):
            if page.get("missing") or page.get("invalid"):
                continue
            slot = out.setdefault(page["pageid"], [None, page.get("lastrevid"), page.get("fullurl")])
            if page.get("extract"):
                slot[0] = page["extract"]
        cont = data.get("continue")
        if not cont:
            break
        params.update(cont)
    return {pid: tuple(v) for pid, v in out.items()}


def documents(records, fetch, max_chars=MAX_CHARS, stats=None, failures=None):
    """Yield one in-memory document per article; text is capped at `max_chars` and never written anywhere."""
    stats = {} if stats is None else stats
    failures = [] if failures is None else failures
    count = lambda key, n=1: stats.__setitem__(key, stats.get(key, 0) + n)
    for i in range(0, len(records), BATCH):
        batch = records[i:i + BATCH]
        try:
            got = fetch_batch(batch, fetch)
        except Exception as exc:  # network, HTTP or API failure: record and continue with the next batch
            failures.append({"pageids": [r["pageid"] for r in batch], "error": str(exc)})
            continue
        count("batches")
        for r in batch:
            text, revid, url = got.get(r["pageid"], (None, None, None))
            if not text or len(text.split()) < MIN_WORDS:
                count("skipped_empty_or_short")
                continue
            if len(text) > max_chars:
                text = text[:max_chars]
                count("truncated")
            count("articles")
            yield {"id": r["id"], "sector": r["sector"], "field": r["field"], "subfield": r["subfield"],
                   "source": "en.wikipedia.org", "title": r["title"], "pageid": r["pageid"], "revid": revid,
                   "url": url or article_url(r["title"]), "rights": RIGHTS, "acquisition": "wikipedia_api",
                   "record_kind": "wikipedia_fulltext", "text": text}


def registry_digest():
    return hashlib.sha256(json.dumps(wc.SEEDS, sort_keys=True).encode()).hexdigest()


def run(args, fetch, stop=None):
    from corpus_graph import budgeted, write_graph, write_shard
    if stop is None:
        from archive_collect import STOP as stop
    args.output.mkdir(parents=True, exist_ok=False)
    digest = registry_digest()
    manifest = {"status": "incomplete", "source": wc.API, "topic": args.topic, "collection_date": datetime.date.today().isoformat(),
                "per_category": args.per_category, "depth": args.depth, "max_articles": args.max_articles,
                "max_chars_per_article": args.max_chars, "shard": args.shard, "registry_sha256": digest,
                "record_kind": "wikipedia_fulltext", "language": "en", "license": RIGHTS,
                "raw_text_retained": False, "distribution": "local research only; derived graphs only"}
    path = args.output / "manifest.json"
    save = lambda: path.write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    save()
    records, _ = wc.collect(args.topic, args.per_category, args.depth, fetch)
    records = records[:args.max_articles]
    if args.shard:
        owned = set(sharding.select([article_key(r) for r in records], args.shard))
        records = [r for r in records if article_key(r) in owned]
    stats, failures = {}, []
    docs = budgeted(documents(records, fetch, args.max_chars, stats, failures), getattr(args, "budget_minutes", 0), stats)
    if args.shard:
        count = write_shard(docs, args.output, stop, args.shard, args.topic, digest, [article_key(r) for r in records])
    else:
        count = write_graph(docs, args.output, stop, args.min_df)["documents"]
    manifest.update(status="complete" if count and not failures and not stats.get("budget_exhausted") else "partial", documents=count, enumerated=len(records),
                    stages=stats, failures=failures)
    save()
    print(f"wikipedia_fulltext: {len(records)} articles, stages {stats}, documents {count}, failures {len(failures)}", file=sys.stderr)
    return count


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("topic", help="sector, field or subfield name from archive-sources.tsv")
    p.add_argument("--output", type=pathlib.Path, required=True, help="New output directory; refuses an existing one")
    p.add_argument("--per-category", type=int, default=50)
    p.add_argument("--depth", type=int, default=1, help="subcategory levels to follow (0-%d)" % wc.MAX_DEPTH)
    p.add_argument("--max-articles", type=int, default=500)
    p.add_argument("--max-chars", type=int, default=MAX_CHARS, help="per-article text cap in characters")
    p.add_argument("--delay", type=float, default=1.0)
    p.add_argument("--min-df", type=int, default=2)
    p.add_argument("--budget-minutes", type=float, default=0, help="stop collecting after this long and write what was gathered (status partial); 0 = no budget")
    p.add_argument("--shard", metavar="I/N", help="work on shard I of N articles; writes counts.jsonl and shard.json for merge_shards.py")
    args = p.parse_args(argv)
    if not 1 <= args.per_category <= 5000:
        p.error("per-category must be between 1 and 5000")
    if not 0 <= args.depth <= wc.MAX_DEPTH:
        p.error("depth must be between 0 and %d" % wc.MAX_DEPTH)
    if args.max_articles < 1 or args.max_chars < 1000 or args.min_df < 1:
        p.error("max-articles, max-chars (>=1000) and min-df must be positive")
    try:
        wc.select_seeds(args.topic)
        if args.shard:
            sharding.parse(args.shard)
    except ValueError as exc:
        p.error(str(exc))
    count = run(args, wc.make_fetch(max(0.5, args.delay)))
    if not count and not args.shard:
        raise SystemExit("No articles acquired")


if __name__ == "__main__":
    main()
