#!/usr/bin/env python3
"""Stream Creative Commons open-access full text from Europe PMC into graph-only corpora.

Europe PMC's REST search (cursorMark paging) lists open-access records whose licence is a Creative Commons licence;
each owned article's JATS full text is fetched, reduced to plain text in memory (title, abstract, body paragraphs;
references, figures, tables and formulas dropped) and handed to ``corpus_graph``. Only graph, vector, provenance
and manifest files are written; article text never touches disk. Provenance keeps PMCID, DOI, title, journal, year,
the record's licence string and a URL. Only licences starting with "cc" are kept.

Sharding (``--shard I/N``): the first ``--per-field`` qualifying candidates of each field are the same for every
shard; shard I fetches only the PMCIDs it owns (``shard.owns``), so shards are disjoint, their union equals an
unsharded run, and ``merge_shards.py`` can combine them.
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
from urllib.error import HTTPError, URLError
from pathlib import Path

import shard as sharding

BASE = "https://www.ebi.ac.uk/europepmc/webservices/rest/"
AGENT = "otherwise-research-crawler (research corpus; github.com/azcamehere/otherwise-crawler)"
MAX_BYTES = 2_000_000          # per-article full-text cap
MAX_SEARCH_BYTES = 20_000_000  # per search page cap
SOURCE = "europepmc_oa"
SUBFIELD = "research_article"

# Our science fields -> Europe PMC query fragments (MeSH headings and keywords), combined with OR.
FIELD_TERMS = {
    "biology": 'MESH:"Biology" OR MESH:"Cell Biology" OR MESH:"Ecology" OR MESH:"Evolution, Molecular" OR MESH:"Biodiversity"',
    "genetics": 'MESH:"Genetics" OR MESH:"Genomics" OR MESH:"Gene Expression" OR MESH:"Genome"',
    "medicine": 'MESH:"Medicine" OR MESH:"Clinical Trial" OR MESH:"Public Health" OR MESH:"Epidemiology"',
    "chemistry": 'MESH:"Chemistry" OR MESH:"Chemistry, Organic" OR MESH:"Chemistry, Physical" OR MESH:"Biochemistry"',
    "earth_science": 'MESH:"Geology" OR MESH:"Climate" OR MESH:"Oceans and Seas" OR MESH:"Atmosphere" OR MESH:"Earth, Planet"',
    "physics": 'MESH:"Physics" OR MESH:"Biophysics" OR MESH:"Quantum Theory" OR MESH:"Thermodynamics"',
    "engineering": 'MESH:"Biomedical Engineering" OR MESH:"Engineering" OR MESH:"Nanotechnology" OR MESH:"Robotics"',
    "mathematics": 'MESH:"Mathematics" OR MESH:"Statistics as Topic" OR MESH:"Models, Theoretical" OR MESH:"Algorithms"',
}
SKIP_TAGS = {"fig", "table-wrap", "ref-list", "xref", "supplementary-material", "disp-formula", "inline-formula",
             "graphic", "media", "label", "ack", "fn-group", "glossary", "app-group"}


def registry_sha256():
    """Digest of the field-to-query mapping, so shards of a run agree on it."""
    return hashlib.sha256(json.dumps(FIELD_TERMS, sort_keys=True).encode()).hexdigest()


def search_query(field):
    """Each OR term is parenthesised: a quoted heading containing "and" or a comma (MESH:"Oceans and Seas",
    MESH:"Earth, Planet") otherwise binds to its neighbours and shrinks the whole union (earth_science returned
    34 hits instead of thousands)."""
    terms = " OR ".join(f"({t})" for t in FIELD_TERMS[field].split(" OR "))
    return f"OPEN_ACCESS:Y AND LICENSE:cc* AND ({terms})"


class Client:
    """Polite Europe PMC client: fixed delay, Retry-After aware backoff on 429/5xx, bounded bodies."""

    def __init__(self, delay=0.5, retries=6, sleep=time.sleep, opener=urllib.request.urlopen):
        self.delay, self.retries, self.sleep, self.opener = max(0.0, delay), retries, sleep, opener

    def get(self, path, params=None, limit=MAX_SEARCH_BYTES):
        url = BASE + path + ("?" + urllib.parse.urlencode(params) if params else "")
        for attempt in range(self.retries + 1):
            if self.delay:
                self.sleep(self.delay)
            try:
                request = urllib.request.Request(url, headers={"User-Agent": AGENT})
                with self.opener(request, timeout=60) as response:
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
                    self.sleep(min(120.0, max(wait, 5.0 * 2 ** attempt)))
                    continue
                raise
            except (URLError, TimeoutError, http.client.HTTPException):
                # IncompleteRead (a body cut off mid-download) is an HTTPException, not an OSError.
                if attempt < self.retries:
                    self.sleep(min(120.0, 5.0 * 2 ** attempt))
                    continue
                raise
        raise ValueError("retries exhausted")


def search_page(client, field, cursor, page_size):
    params = {"query": search_query(field), "format": "json", "resultType": "core",
              "pageSize": page_size, "cursorMark": cursor}
    return json.loads(client.get("search", params))


def search_records(get_page, field, page_size=100):
    """Yield every record of the field's search, following cursorMark until it stops advancing."""
    cursor = "*"
    while True:
        page = get_page(field, cursor, page_size)
        records = page.get("resultList", {}).get("result", [])
        yield from records
        nxt = page.get("nextCursorMark")
        if not records or not nxt or nxt == cursor:
            return
        cursor = nxt


def cc_license(record):
    """The record's licence string when it is a Creative Commons licence, else None."""
    value = (record.get("license") or "").strip()
    return value if value.lower().startswith("cc") else None


def _blocks(node, out):
    for child in node:
        tag = child.tag if isinstance(child.tag, str) else ""
        if tag in SKIP_TAGS:
            continue
        if tag in {"p", "title"}:
            out.append(_inline(child))
        else:
            _blocks(child, out)


def _inline(node):
    parts = [node.text or ""]
    for child in node:
        if isinstance(child.tag, str) and child.tag not in SKIP_TAGS:
            parts.append(_inline(child))
        parts.append(child.tail or "")
    return " ".join("".join(parts).split())


def extract_text(xml):
    """Plain text (title, abstract, body paragraphs; no references, figures, tables or tags) from JATS bytes/str."""
    data = xml.decode("utf-8", errors="replace") if isinstance(xml, bytes) else xml
    if "<!ENTITY" in data:
        raise ValueError("Refusing XML with entity declarations")
    data = re.sub(r"<!DOCTYPE[^>\[]*>", "", data, count=1)
    data = re.sub(r"<\?xml[^>]*\?>", "", data, count=1)
    try:
        root = ET.fromstring(data)
    except ET.ParseError as exc:
        raise ValueError("Unparseable XML: " + str(exc)) from None
    lines = []
    title = root.find("./front/article-meta/title-group/article-title")
    if title is not None:
        lines.append(_inline(title))
    for abstract in root.findall("./front/article-meta/abstract"):
        if abstract.get("abstract-type") in {"graphical", "toc"}:
            continue
        _blocks(abstract, lines)
        if not [c for c in abstract if isinstance(c.tag, str)]:
            lines.append(_inline(abstract))
    body = root.find("./body")
    if body is not None:
        _blocks(body, lines)
    return "\n".join(line for line in lines if line)


def article_url(pmcid):
    return "https://europepmc.org/article/PMC/" + pmcid.removeprefix("PMC")


def guarded(records, field, failures):
    """Pass records through; a search that keeps failing ends that field and is recorded, not fatal to the shard.

    A 503 from the search endpoint (after the client's own retries) killed a whole shard four minutes in."""
    try:
        yield from records
    except (HTTPError, URLError, OSError, ValueError, http.client.HTTPException) as exc:
        failures.append({"field": field, "error": "search: " + str(exc)})


def collect(fields, get_page, get_xml, per_field, shard=None, stats=None, failures=None, owned_ids=None, page_size=100):
    """Yield one document per owned qualifying article; text is only ever held in memory.

    The first ``per_field`` distinct cc-licensed PMCID candidates of each field count toward the bound whichever
    shard owns them, so every shard sees the same candidate list.
    """
    stats = {} if stats is None else stats
    failures = [] if failures is None else failures
    owned_ids = set() if owned_ids is None else owned_ids
    count = lambda key, n=1: stats.__setitem__(key, stats.get(key, 0) + n)
    index, total = sharding.parse(shard) if shard else (1, 1)
    seen = set()
    for field in fields:
        candidates = 0
        for record in guarded(search_records(get_page, field, page_size), field, failures):
            if candidates >= per_field:
                break
            pmcid = record.get("pmcid") or ""
            if not re.fullmatch(r"PMC\d+", pmcid):
                count("skipped_no_pmcid")
                continue
            licence = cc_license(record)
            if licence is None:
                count("skipped_license")
                continue
            if pmcid in seen:
                count("skipped_duplicate")
                continue
            seen.add(pmcid)
            candidates += 1
            if not sharding.owns(pmcid, index, total):
                continue
            owned_ids.add(pmcid)
            try:
                text = extract_text(get_xml(pmcid))
            except (HTTPError, URLError, OSError, ValueError, http.client.HTTPException) as exc:
                failures.append({"id": pmcid, "error": str(exc)})
                continue
            if len(text.split()) < 20:
                count("skipped_short")
                continue
            journal = (record.get("journalInfo", {}).get("journal", {}).get("title")
                       or record.get("journalTitle") or "")
            count("articles_yielded")
            yield {"id": pmcid, "sector": "science", "field": field, "subfield": SUBFIELD, "source": SOURCE,
                   "url": article_url(pmcid), "pmcid": pmcid, "doi": record.get("doi") or "",
                   "title": " ".join((record.get("title") or "").split()), "journal": journal,
                   "year": record.get("pubYear") or "", "license": licence, "rights": licence,
                   "acquisition": "europepmc", "text": text}


def select_fields(topic):
    if topic in ("science", "all"):
        return sorted(FIELD_TERMS)
    if topic in FIELD_TERMS:
        return [topic]
    raise ValueError("Unknown topic: " + topic)


def main():
    from archive_collect import STOP
    from corpus_graph import budgeted, write_graph, write_shard
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("topic", nargs="?", default="science", help="'science' or one of: " + ", ".join(sorted(FIELD_TERMS)))
    p.add_argument("--output", required=True, type=Path)
    p.add_argument("--per-field", type=int, default=50, help="qualifying candidate articles per field (default 50)")
    p.add_argument("--page-size", type=int, default=100)
    p.add_argument("--delay", type=float, default=0.5)
    p.add_argument("--min-df", type=int, default=2)
    p.add_argument("--budget-minutes", type=float, default=0, help="stop collecting after this long and write what was gathered "
                   "(status partial); 0 = no budget")
    p.add_argument("--shard", metavar="I/N", help="work on shard I of N (articles partitioned by PMCID); writes "
                   "counts.jsonl and shard.json for merge_shards.py instead of a graph")
    args = p.parse_args()
    try:
        fields = select_fields(args.topic)
        if args.shard:
            sharding.parse(args.shard)
    except ValueError as exc:
        p.error(str(exc))
    if not 1 <= args.per_field <= 100000 or not 1 <= args.page_size <= 1000:
        p.error("per-field must be 1..100000 and page-size 1..1000")
    args.output.mkdir(parents=True, exist_ok=False)
    manifest = {"status": "incomplete", "topic": args.topic, "fields": fields, "per_field": args.per_field,
                "registry_sha256": registry_sha256(), "record_kind": "europepmc_cc_fulltext",
                "distribution": "local research only", "raw_text_retained": False}
    path = args.output / "manifest.json"
    path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    client = Client(args.delay)
    stats, failures, owned = {}, [], set()
    docs = collect(fields, lambda f, c, n: search_page(client, f, c, n),
                   lambda pmcid: client.get(f"{pmcid}/fullTextXML", limit=MAX_BYTES),
                   args.per_field, args.shard, stats, failures, owned, args.page_size)
    docs = budgeted(docs, args.budget_minutes, stats)
    if args.shard:
        count = write_shard(docs, args.output, STOP, args.shard, args.topic, manifest["registry_sha256"], owned)
    else:
        count = write_graph(docs, args.output, STOP, args.min_df)["documents"]
    manifest.update(status="complete" if count and not failures and not stats.get("budget_exhausted") else "partial", documents=count,
                    failures=failures, stages=stats)
    path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(f"europepmc: stages {stats}, documents {count}, failures {len(failures)}", file=sys.stderr)
    if not count and not args.shard:
        raise SystemExit("No eligible articles acquired")


if __name__ == "__main__":
    main()
