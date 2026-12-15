#!/usr/bin/env python3
"""DOAJ open-access articles (title + abstract + one full-text page) into graph-only corpora.

Articles are paged from the public DOAJ search API exactly as doaj_collect does. For each article the document text is
bibjson.title + bibjson.abstract; when the record links a 'fulltext' page, ONE page per article is also fetched
(https only, HTML only, 2 MB and 30 s bounds, polite per-host delay) and reduced to visible article text. A failed,
non-HTML, oversized or short (<1500 characters) fetch falls back to title + abstract. Text goes only to
corpus_graph.write_graph / write_shard and is never written to disk: the outputs are graph, vector, provenance and
manifest files (raw_text_retained false). Provenance records DOI, title, journal, year, license (when DOAJ supplies
one), the full-text URL or 'abstract', and used_fulltext. DOAJ lists open-access journals; check each article's
license before redistributing derived evidence.
"""
import argparse
import datetime
import hashlib
import http.client
import json
import pathlib
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from html.parser import HTMLParser

import shard as sharding
from doaj_collect import MAX_PAGES, PAGE_SIZE, SUBJECT_MAP, USER_AGENT, build_query, get_json, to_record, units

MAX_BYTES = 2_000_000
TIMEOUT = 30
MIN_FULLTEXT_CHARS = 1500
HTML_TYPES = {"text/html", "application/xhtml+xml"}
SKIP_TAGS = {"script", "style", "nav", "header", "footer", "aside", "noscript", "svg", "template", "head"}
BLOCK_TAGS = {"p", "div", "br", "li", "ul", "ol", "section", "article", "main", "h1", "h2", "h3", "h4", "h5", "h6",
              "tr", "table", "blockquote", "figure", "figcaption", "pre"}


class VisibleText(HTMLParser):
    """Collect visible text, dropping script/style/nav/header/footer/aside subtrees."""

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts = []
        self.skip = 0

    def handle_starttag(self, tag, attrs):
        if tag in SKIP_TAGS:
            self.skip += 1
        elif tag in BLOCK_TAGS and not self.skip:
            self.parts.append("\n")

    def handle_startendtag(self, tag, attrs):
        if tag in BLOCK_TAGS and not self.skip:
            self.parts.append("\n")

    def handle_endtag(self, tag):
        if tag in SKIP_TAGS:
            self.skip = max(0, self.skip - 1)
        elif tag in BLOCK_TAGS and not self.skip:
            self.parts.append("\n")

    def handle_data(self, data):
        if not self.skip:
            self.parts.append(data)


def html_to_text(markup):
    parser = VisibleText()
    parser.feed(markup)
    parser.close()
    lines = (" ".join(line.split()) for line in "".join(parser.parts).splitlines())
    return "\n".join(line for line in lines if line)


def clean_abstract(value):
    return html_to_text(str(value or "")) if "<" in str(value or "") else " ".join(str(value or "").split())


class HttpsOnly(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        if urllib.parse.urlsplit(newurl).scheme != "https":
            return None
        return super().redirect_request(req, fp, code, msg, headers, newurl)


class PageFetcher:
    """Bounded, polite single-page fetch. Returns text, or None with `reason` set."""

    def __init__(self, delay=2.0, opener=None, sleep=time.sleep, clock=time.monotonic):
        self.delay, self.sleep, self.clock = delay, sleep, clock
        self.opener = opener or urllib.request.build_opener(HttpsOnly()).open
        self.last = {}
        self.reason = ""

    def _wait(self, host):
        if host in self.last:
            remaining = self.delay - (self.clock() - self.last[host])
            if remaining > 0:
                self.sleep(remaining)
        self.last[host] = self.clock()

    def __call__(self, url):
        self.reason = ""
        parts = urllib.parse.urlsplit(url)
        if parts.scheme != "https" or not parts.hostname:
            self.reason = "not_https"
            return None
        self._wait(parts.hostname)
        request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept": "text/html"})
        try:
            with self.opener(request, timeout=TIMEOUT) as response:
                kind = response.headers.get_content_type()
                if kind not in HTML_TYPES:
                    self.reason = "not_html"
                    return None
                body = response.read(MAX_BYTES + 1)
                charset = response.headers.get_content_charset() or "utf-8"
        except (urllib.error.URLError, OSError, ValueError, http.client.HTTPException) as exc:
            # HTTPException covers InvalidURL (a publisher link with a space killed a whole shard) and IncompleteRead;
            # neither is an OSError or ValueError, and a bad link must fall back to the abstract, not abort the run.
            self.reason = "fetch_error:" + type(exc).__name__
            return None
        if len(body) > MAX_BYTES:
            self.reason = "too_large"
            return None
        try:
            text = html_to_text(body.decode(charset, errors="replace"))
        except (LookupError, ValueError):
            text = html_to_text(body.decode("utf-8", errors="replace"))
        if len(text) < MIN_FULLTEXT_CHARS:
            self.reason = "too_short"
            return None
        return text


def fulltext_url(item):
    for link in (item.get("bibjson") or {}).get("link") or []:
        if str(link.get("type")).lower() == "fulltext" and str(link.get("url") or "").startswith("https://"):
            return link["url"]
    return ""


def license_type(item):
    bib = item.get("bibjson") or {}
    lic = (bib.get("journal") or {}).get("license") or bib.get("license") or []
    if isinstance(lic, dict):
        lic = [lic]
    for entry in lic:
        value = entry.get("type") if isinstance(entry, dict) else entry
        if value:
            return str(value)
    return ""


def to_article(item, collection):
    rec = to_record(item, collection)
    if not rec:
        return None
    rec["abstract"] = clean_abstract((item.get("bibjson") or {}).get("abstract"))
    rec["license"] = license_type(item)
    rec["fulltext_url"] = fulltext_url(item)
    return rec


def page_articles(subject, collection, fetch):
    """Yield articles of one subject, newest first, until results run out (caller stops at its quota)."""
    for page in range(1, MAX_PAGES + 1):
        data = fetch(build_query(subject), {"page": page, "pageSize": PAGE_SIZE, "sort": "created_date:desc"})
        items = data.get("results") or []
        for item in items:
            rec = to_article(item, collection)
            if rec:
                yield rec
        if len(items) < PAGE_SIZE:
            return


def documents(selected, per_subject, fetch, pages, stats, delay, sleep, seen):
    for sector, field, subject in selected:
        kept = 0
        for rec in page_articles(subject, {"sector": sector, "field": field, "subject": subject}, fetch):
            if kept >= per_subject:
                break
            if rec["doi"] in seen:
                continue
            seen.add(rec["doi"])
            kept += 1
            stats["articles"] += 1
            stats["with_abstract"] += bool(rec["abstract"])
            stats["with_fulltext_link"] += bool(rec["fulltext_url"])
            body = None
            if rec["fulltext_url"]:
                body = pages(rec["fulltext_url"])
                if body is None:
                    stats["fallback_reasons"][pages.reason] = stats["fallback_reasons"].get(pages.reason, 0) + 1
            if body:
                stats["used_fulltext"] += 1
            text = "\n".join(p for p in (rec["title"], rec["abstract"], body) if p)
            yield {"id": rec["id"], "sector": sector, "field": field, "subfield": subject, "source": "doaj_fulltext",
                   "url": rec["doi"], "warc_id": "|".join((sector, field, subject)), "doi": rec["doi"],
                   "title": rec["title"], "journal": rec["journal"], "year": rec["year"], "license": rec["license"],
                   "fulltext_url": rec["fulltext_url"] if body else "abstract", "used_fulltext": bool(body),
                   "record_kind": "doaj_article_text", "text": text}
        sleep(delay)


def run(output, topic, per_subject, shard=None, fetch=get_json, pages=None, delay=1.0, sleep=time.sleep, min_df=2, budget_minutes=0):
    from archive_collect import STOP
    from corpus_graph import budgeted, write_graph, write_shard
    selected = [u for u in units() if topic in (u[0], u[1], "all")]
    if not selected:
        raise ValueError("Unknown topic; use a sector, field or 'all'")
    if shard:
        index, total = sharding.parse(shard)
        selected = [u for u in selected if sharding.owns("|".join(u), index, total)]
    output = pathlib.Path(output)
    output.mkdir(parents=True, exist_ok=False)
    pages = pages or PageFetcher(delay=max(delay, 1.0), sleep=sleep)
    stats = {"articles": 0, "with_abstract": 0, "with_fulltext_link": 0, "used_fulltext": 0, "fallback_reasons": {}}
    registry = json.dumps(sorted((list(k), v) for k, v in SUBJECT_MAP.items()), sort_keys=True)
    manifest = {"status": "incomplete", "source": "https://doaj.org/api/search/articles/", "topic": topic,
                "collection_date": datetime.date.today().isoformat(), "quota_per_subject": per_subject, "shard": shard,
                "record_kind": "doaj_article_text", "raw_text_retained": False, "language": "en",
                "fulltext_bounds": {"max_bytes": MAX_BYTES, "timeout_s": TIMEOUT, "min_chars": MIN_FULLTEXT_CHARS}}
    path = output / "manifest.json"
    save = lambda: path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    save()
    docs = budgeted(documents(selected, per_subject, fetch, pages, stats, delay, sleep, set()), budget_minutes, stats)
    if shard:
        count = write_shard(docs, output, STOP, shard, topic, hashlib.sha256(registry.encode()).hexdigest(),
                            ["|".join(u) for u in selected])
    else:
        count = write_graph(docs, output, STOP, min_df)["documents"]
    manifest.update(stats, documents=count, status=("partial" if stats.get("budget_exhausted") else "complete") if count else "empty")
    save()
    return manifest


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("topic", help="sector, field (see archive-sources.tsv) or 'all'")
    p.add_argument("--per-subject", type=int, default=50)
    p.add_argument("--shard", metavar="I/N", help="process shard I of N of the subject units (counts.jsonl + shard.json)")
    p.add_argument("--delay", type=float, default=2.0, help="polite delay between requests to one host, seconds")
    p.add_argument("--min-df", type=int, default=2)
    p.add_argument("--output", type=pathlib.Path, required=True, help="New output directory; refuses an existing one")
    p.add_argument("--budget-minutes", type=float, default=0, help="stop collecting after this long and write what was gathered (status partial); 0 = no budget")
    a = p.parse_args()
    if not 1 <= a.per_subject <= 5000:
        p.error("per-subject must be between 1 and 5000")
    try:
        manifest = run(a.output, a.topic, a.per_subject, a.shard, delay=a.delay, min_df=a.min_df, budget_minutes=a.budget_minutes)
    except (ValueError, FileExistsError) as exc:
        p.error(str(exc))
    print(f"doaj_fulltext: {manifest['documents']} documents, {manifest['used_fulltext']} with full text, "
          f"{manifest['with_abstract']} with abstract; no text retained", file=sys.stderr)


if __name__ == "__main__":
    main()
