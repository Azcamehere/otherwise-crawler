#!/usr/bin/env python3
"""Targeted Wayback Machine ingestion into graph-only research corpora.

Captures are discovered with the Internet Archive CDX server for registered
source scopes, sampled evenly across capture years, replayed unmodified (``id_``)
and passed through the archive collector into ``corpus_graph.write_graph``.
No page text is written. Archive availability is not a content licence; review
rights before redistributing derived evidence. Blocked or excluded captures are
recorded as failures and are never retried by another route.
"""
import argparse
import csv
import datetime
import hashlib
import http.client
import json
import sys
import time
from collections import defaultdict
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from archive_collect import HERE, STOP, collect
import shard as sharding
from corpus_graph import write_graph, write_shard as write_counts
from topic_crawl import MAX_BYTES, Page, canonical
from translate_en import PINS, Translator, Unavailable

AGENT = "OtherwiseResearch/1.0"
CDX = "https://web.archive.org/cdx/search/cdx"
REPLAY = "https://web.archive.org/web/"


class ArchiveRedirect(HTTPRedirectHandler):
    """Follow only the archive's own nearest-capture redirects."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        u = urlsplit(newurl)
        if u.scheme == "https" and u.hostname == "web.archive.org" and u.path.startswith("/web/"):
            return super().redirect_request(req, fp, code, msg, headers, newurl)
        return None


class Archive:
    """Rate-limited Wayback client; honors Retry-After on throttling."""

    def __init__(self, delay=2.0):
        self.delay = max(1.0, delay)
        self.backoff = 5.0  # seconds, doubled on each retry after a refused or timed-out connection
        self.last = 0.0
        self.opener = build_opener(ArchiveRedirect())

    def get(self, url, retries=4):
        for attempt in range(retries + 1):
            time.sleep(max(0, self.delay - (time.monotonic() - self.last)))
            self.last = time.monotonic()
            try:
                with self.opener.open(Request(url, headers={"User-Agent": AGENT}), timeout=60) as r:
                    body = r.read(MAX_BYTES + 1)
                    if len(body) > MAX_BYTES:
                        raise ValueError("response exceeds size limit")
                    return r.headers.get_content_type(), body.decode(r.headers.get_content_charset() or "utf-8", errors="replace")
            except HTTPError as exc:
                if exc.code in (429, 503) and attempt < retries:
                    self.last = time.monotonic() + float(exc.headers.get("Retry-After", 30) or 30)
                    continue
                raise
            except (URLError, TimeoutError, http.client.HTTPException) as exc:
                # IncompleteRead and its kin (a response cut off mid-body) are HTTPException, not OSError, so they
                # escaped every caller's handler and killed a whole shard; treat them as transient like a timeout.
                if attempt < retries:
                    self.last = time.monotonic() + self.backoff * 2 ** attempt
                    continue
                if isinstance(exc, http.client.HTTPException):
                    raise URLError(exc) from exc
                raise
        raise ValueError("retries exhausted")


def cdx_url(source, limit, start=None, end=None):
    """CDX query for one registered scope: successful HTML only, one row per URL.

    collapse=urlkey, not digest: results are ordered by URL, so collapsing on digest spends the whole row limit on
    the many content versions of the first URL or two (a prefix query on a host returned 500 rows for 1-2 pages),
    and sampling then keeps one row per URL. Collapsing on the URL makes the limit count distinct pages."""
    params = [("url", source["host"] + source["path"]), ("matchType", "prefix"), ("output", "json"),
              ("fl", "timestamp,original,mimetype,statuscode,digest"),
              ("filter", "statuscode:200"), ("filter", "mimetype:text/html"),
              ("collapse", "urlkey"), ("limit", str(limit))]
    if start:
        params.append(("from", start))
    if end:
        params.append(("to", end))
    return CDX + "?" + urlencode(params)


def parse_cdx(body):
    rows = json.loads(body) if body.strip() else []
    return [dict(zip(rows[0], r)) for r in rows[1:]] if rows else []


def archived_key(original):
    """Canonical https key for a capture. The CDX `original` records how a page was crawled, not what the site
    serves: large sites were archived under http://host:80/ long after they moved to https. Treat http (port 80
    or none) as its https equivalent; replay still uses the stored original unchanged."""
    try:
        u = urlsplit(original)
    except ValueError:
        return None
    if u.scheme == "http" and u.port in (None, 80) and u.hostname and not (u.username or u.password):
        original = urlunsplit(("https", u.hostname, u.path, u.query, u.fragment))
    return canonical(original)


def sample_captures(rows, per_source):
    """One capture per original URL, taken evenly across years, deterministic order."""
    by_year = defaultdict(list)
    seen = set()
    for row in sorted(rows, key=lambda r: (r["timestamp"], r["original"])):
        url = archived_key(row["original"])
        if url and url not in seen:
            seen.add(url)
            by_year[row["timestamp"][:4]].append(row)
    picked = []
    queues = [by_year[y] for y in sorted(by_year)]
    while queues and len(picked) < per_source:
        for q in list(queues):
            if len(picked) >= per_source:
                break
            picked.append(q.pop(0))
            if not q:
                queues.remove(q)
    return picked


def replay_url(row):
    return f"{REPLAY}{quote(row['timestamp'])}id_/{row['original']}"


def capture_date(timestamp):
    return datetime.datetime.strptime(timestamp[:14].ljust(14, "0"), "%Y%m%d%H%M%S").replace(
        tzinfo=datetime.timezone.utc).isoformat()


def captures(registry, topic, query, fetch, per_source, failures, limit=500, start=None, end=None, stats=None, translator=None,
             empty_retries=2, pause=0.0, second_pass_pause=60.0):
    """Yield (headers, text) records in the archive collector's schema; `stats` counts each stage for diagnosis.

    A source whose CDX query raises is not given up on: it is queued and asked again once every other source is done
    (after `second_pass_pause` seconds), because an overloaded archive that refused it at the start has usually recovered
    by then. A run lost 5 of 18 creative sources to index timeouts that a later probe answered with 500 rows each."""
    stats = {} if stats is None else stats
    count = lambda key, n=1: stats.__setitem__(key, stats.get(key, 0) + n)
    selected = [r for r in registry if topic in (r["sector"], r["field"], r["subfield"])]
    if not selected:
        raise ValueError("No registered sources for topic: " + topic)
    def sample_source(source):
        # The CDX server answers an overloaded query with success and no rows (probe, 2026-12-07: the collector's own query
        # returned 500 rows for hosts that came back empty in a run), so an empty answer is asked again before it is believed.
        for attempt in range(empty_retries + 1):
            rows = sample_captures(parse_cdx(query(cdx_url(source, limit, start, end))), per_source)
            if rows or attempt == empty_retries:
                return rows
            count("cdx_empty_retried")
            time.sleep(pause)

    def replay_source(source, rows):
        count("sources_queried")
        count("captures_selected", len(rows))
        if not rows:
            stats.setdefault("sources_without_captures", []).append(source["host"] + source["path"])
        for row in rows:
            try:
                kind, body = fetch(replay_url(row))
            except (HTTPError, URLError, OSError, ValueError) as exc:
                failures.append({"url": row["original"], "timestamp": row["timestamp"], "error": str(exc)})
                continue
            if kind not in {"text/html", "application/xhtml+xml"}:
                count("skipped_not_html")
                continue
            page = Page()
            page.feed(body)
            text, origin = page.text, ""
            if page.language.lower().split("-")[0] != "en":
                # Missing or foreign lang metadata is never trusted: detect from the text, then translate.
                if translator is None:
                    count("skipped_not_english")
                    continue
                try:
                    detected = translator.detect(text)
                    if detected == "en":
                        count("detected_english")
                    else:
                        text, origin = translator.translate(text, detected), ":translated-" + detected
                        count("translated")
                except Unavailable:
                    count("skipped_untranslatable")
                    continue
                except (OSError, ValueError, RuntimeError) as exc:
                    failures.append({"url": row["original"], "timestamp": row["timestamp"], "error": "translation: " + str(exc)})
                    continue
            if len(" ".join(text.split()).split()) < 100:
                count("skipped_short")  # the collector would drop it silently; say so in the stage counts
                continue
            count("pages_yielded")
            yield {"warc-target-uri": archived_key(row["original"]), "warc-date": capture_date(row["timestamp"]),
                   "warc-identified-content-language": "eng",
                   "warc-record-id": f"wayback:{row['timestamp']}:{row['digest']}{origin}"}, text

    deferred = []
    for source in selected:
        try:
            rows = sample_source(source)
        except (HTTPError, URLError, OSError, ValueError):
            deferred.append(source)
            count("cdx_deferred")
            continue
        yield from replay_source(source, rows)
    for source in deferred:
        time.sleep(second_pass_pause)
        try:
            rows = sample_source(source)
        except (HTTPError, URLError, OSError, ValueError) as exc:
            failures.append({"source": source["host"] + source["path"], "error": str(exc)})
            continue
        count("cdx_recovered")
        yield from replay_source(source, rows)


def source_key(source):
    """Stable shard key of a registered source."""
    return source["host"] + source["path"]


def write_shard(documents, args, selected, registry_sha256):
    """Write this shard's exact counts (statistics only) and provenance for merge_shards.py."""
    return write_counts(documents, args.output, STOP, args.shard, args.topic, registry_sha256,
                        [source_key(r) for r in selected])


DEFAULT_FROM = "2018"  # CDX is oldest-first and older rows are 1990s captures that sample poorly


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("topic", help="Registered sector, field or subfield")
    p.add_argument("--registry", type=Path, default=HERE / "archive-sources.tsv")
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--per-source", type=int, default=20, help="Captures replayed per registered source")
    p.add_argument("--from", dest="start", default=DEFAULT_FROM,
                   help="CDX lower bound, YYYY[MMDD] (default %s: older captures are http and are dropped)" % DEFAULT_FROM)
    p.add_argument("--to", dest="end", help="CDX upper bound, YYYY[MMDD]")
    p.add_argument("--delay", type=float, default=2.0)
    p.add_argument("--cdx-limit", type=int, default=500, help="CDX rows fetched per source before sampling (default 500, max 10000)")
    p.add_argument("--no-translate", action="store_true", help="drop pages not tagged English instead of translating them")
    p.add_argument("--shard", metavar="I/N", help="work on shard I of N: sources are partitioned deterministically and "
                   "disjointly; writes counts.jsonl and shard.json for merge_shards.py instead of a graph")
    args = p.parse_args()
    if args.shard:
        try:
            sharding.parse(args.shard)
        except ValueError as exc:
            p.error(str(exc))
    if not 1 <= args.per_source <= 1000:
        p.error("per-source must be between 1 and 1000")
    if not args.per_source <= args.cdx_limit <= 10000:
        p.error("cdx-limit must be between per-source and 10000")
    with args.registry.open(encoding="utf-8", newline="") as f:
        registry = list(csv.DictReader(f, delimiter="\t"))
    selected = [r for r in registry if args.topic in (r["sector"], r["field"], r["subfield"])]
    if not selected:
        p.error("No registered sources for topic: " + args.topic)
    if args.shard:
        owned = set(sharding.select([source_key(r) for r in selected], args.shard))
        selected = [r for r in selected if source_key(r) in owned]
        registry = selected
    args.output.mkdir(parents=True, exist_ok=False)
    manifest = {"status": "incomplete", "topic": args.topic, "per_source": args.per_source,
                "from": args.start, "to": args.end,
                "registry_sha256": hashlib.sha256(args.registry.read_bytes()).hexdigest(),
                "record_kind": "wayback_web_text", "distribution": "local research only"}
    path = args.output / "manifest.json"
    path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    failures = []
    client = Archive(args.delay)
    stats = {}
    translator = None if args.no_translate else Translator()
    records = iter(()) if not selected else captures(
        registry, args.topic, lambda u: client.get(u)[1], client.get, args.per_source, failures,
        limit=args.cdx_limit, start=args.start, end=args.end, stats=stats, translator=translator, pause=30.0)

    def documents():
        for doc in collect(records, selected, args.per_source):
            doc["acquisition"] = "wayback"
            yield doc

    try:
        if args.shard:
            count = write_shard(documents(), args, selected, manifest["registry_sha256"])
        else:
            count = write_graph(documents(), args.output, STOP)["documents"]
    finally:
        if translator:
            translator.close()
    manifest.update(status="complete" if count and not failures else "partial", documents=count, failures=failures, stages=stats,
                    translation={"engine": "argos/ctranslate2", "pins": list(PINS), "models": translator.used} if translator else None)
    path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(f"wayback: {len(selected)} registered sources, stages {stats}, documents {count}, failures {len(failures)}", file=sys.stderr)
    for failure in failures[:10]:
        print("wayback failure: " + json.dumps(failure), file=sys.stderr)
    if not count and not args.shard:  # an empty shard is legitimate; merge_shards.py rejects an empty whole
        raise SystemExit("No eligible captures acquired")


if __name__ == "__main__":
    main()
