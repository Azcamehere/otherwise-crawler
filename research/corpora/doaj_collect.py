#!/usr/bin/env python3
"""Collect a title-only article sample from the public DOAJ search API (no key needed).

Records follow the OpenAlex works.jsonl shape (id, doi, title, year, type, collection_subfield) plus journal and
subjects. Only titles and short bibliographic metadata are kept; record_kind is bibliographic_title.
Each LCC subject term is a Lucene query over bibjson.subject.term, restricted to English-language journals, and
paged with page/pageSize. DOAJ has no random sample, so results are in DOAJ relevance order, shuffled across
subjects only by the seed.
"""
import argparse
import csv
import datetime
import json
import pathlib
import random
import re
import time
import urllib.error
import urllib.parse
import urllib.request

import shard as sharding

HERE = pathlib.Path(__file__).resolve().parent
API = "https://doaj.org/api/search/articles/"
USER_AGENT = "otherwise-research-crawler (research corpus; github.com/azcamehere/otherwise-crawler)"
PAGE_SIZE = 50  # DOAJ caps pageSize at 50; a shorter page marks the last one
MAX_PAGES = 50

# Our sector/field (archive-sources.tsv taxonomy) -> DOAJ subject terms (LCC class names).
SUBJECT_MAP = {
    ("business", "economics"): ["Economic theory. Demography", "Economics as a science"],
    ("business", "finance"): ["Finance", "Banking"],
    ("business", "management"): ["Industrial management. Management science", "Business"],
    ("creative", "architecture"): ["Architecture", "City planning"],
    ("creative", "design"): ["Decorative arts", "Industrial design"],
    ("creative", "film"): ["Motion pictures", "Theater"],
    ("creative", "literature"): ["Literature (General)", "English literature"],
    ("creative", "music"): ["Music"],
    ("creative", "visual_art"): ["Visual arts", "Painting"],
    ("humanities", "linguistics"): ["Philology. Linguistics", "Language and literature"],
    ("humanities", "logic"): ["Logic", "Mathematical logic"],
    ("humanities", "philosophy"): ["Philosophy (General)", "Ethics"],
    ("invention", "crowdfunding"): ["Marketing. Distribution of products", "Finance"],
    ("invention", "diy"): ["Handicrafts. Arts and crafts", "Technology (General)"],
    ("invention", "emerging_tech"): ["Technology (General)", "Electronic computers. Computer science"],
    ("invention", "foss"): ["Computer software", "Electronic computers. Computer science"],
    ("invention", "hacking"): ["Computer security", "Computer networks"],
    ("invention", "startups"): ["Industrial management. Management science", "Business"],
    ("science", "biology"): ["Biology (General)", "Ecology"],
    ("science", "chemistry"): ["Chemistry", "Organic chemistry"],
    ("science", "earth_science"): ["Geology", "Meteorology. Climatology"],
    ("science", "engineering"): ["Engineering (General). Civil engineering (General)", "Mechanical engineering and machinery"],
    ("science", "genetics"): ["Genetics", "Biochemistry"],
    ("science", "mathematics"): ["Mathematics", "Analysis"],
    ("science", "medicine"): ["Medicine (General)", "Public aspects of medicine"],
    ("science", "physics"): ["Physics", "Astronomy"],
    ("society", "current_events"): ["Journalism. The periodical press, etc.", "Social sciences (General)"],
    ("society", "politics"): ["Political science", "International relations"],
}


def taxonomy(path=HERE / "archive-sources.tsv"):
    with path.open(encoding="utf-8", newline="") as f:
        return {(r["sector"], r["field"]) for r in csv.DictReader(f, delimiter="\t")}


def clean_doi(doi):
    doi = str(doi or "").strip().lower()
    doi = re.sub(r"^(https?://(dx\.)?doi\.org/|doi:)", "", doi)
    return doi if re.fullmatch(r"10\.\d{4,9}/\S+", doi) else ""


def build_query(subject):
    term = subject.replace("\\", "\\\\").replace('"', '\\"')
    return f'bibjson.subject.term:"{term}" AND bibjson.journal.language:"EN"'


def to_record(item, collection):
    bib = item.get("bibjson") or {}
    doi = clean_doi(next((i.get("id") for i in bib.get("identifier") or [] if str(i.get("type")).lower() == "doi"), ""))
    title = " ".join(str(bib.get("title") or "").split())
    if not doi or not title:
        return None
    journal = bib.get("journal") or {}
    langs = journal.get("language")
    if langs and not any(str(l).lower() in ("english", "en") for l in (langs if isinstance(langs, list) else [langs])):
        return None
    try:
        year = int(bib.get("year"))
    except (TypeError, ValueError):
        year = None
    return {
        "id": "doaj:" + doi, "doi": "https://doi.org/" + doi, "title": title, "year": year, "type": "article",
        "journal": " ".join(str(journal.get("title") or "").split()),
        "subjects": [str(s.get("term")) for s in bib.get("subject") or [] if s.get("term")],
        "collection_subfield": collection,
    }


def sample_subject(subject, quota, seed, fetch, collection=None, delay=0.0, sleep=time.sleep):
    """Page DOAJ articles for one subject until `quota` distinct DOIs are kept or results run out."""
    result = {}
    for page in range(1, MAX_PAGES + 1):
        data = fetch(build_query(subject), {"page": page, "pageSize": PAGE_SIZE, "sort": "created_date:desc"})
        items = data.get("results") or []
        for item in items:
            rec = to_record(item, collection or {})
            if rec:
                result.setdefault(rec["doi"], rec)
        if len(result) >= quota or len(items) < PAGE_SIZE:
            break
        if delay:
            sleep(delay)
    rng = random.Random(f"{seed}:{subject}")
    out = list(result.values())
    if len(out) > quota:  # seed picks which of the fetched works are kept
        out = sorted(rng.sample(out, quota), key=lambda r: r["doi"])
    return out


def get_json(query, params, opener=urllib.request.urlopen, sleep=time.sleep):
    url = API + urllib.parse.quote(query, safe="") + "?" + urllib.parse.urlencode(params)
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
    for attempt in range(5):
        try:
            with opener(request, timeout=60) as response:
                return json.load(response)
        except urllib.error.HTTPError as exc:
            if exc.code not in (429, 500, 502, 503, 504) or attempt == 4:
                raise
            try:
                delay = float(exc.headers.get("Retry-After", 2 ** attempt))
            except (ValueError, TypeError, AttributeError):
                delay = 2 ** attempt
            sleep(min(60, max(1, delay)))
    raise RuntimeError("Unreachable")


def units():
    return [(s, f, subj) for (s, f), subs in sorted(SUBJECT_MAP.items()) for subj in subs]


def run(output, topic, per_subject, seed, shard=None, fetch=get_json, delay=1.0, sleep=time.sleep):
    selected = [u for u in units() if topic in (u[0], u[1], "all")]
    if not selected:
        raise ValueError("Unknown topic; use a sector, field or 'all'")
    if shard:
        index, total = sharding.parse(shard)
        selected = [u for u in selected if sharding.owns("|".join(u), index, total)]
    output = pathlib.Path(output)
    output.mkdir(parents=True, exist_ok=False)
    manifest = {
        "source": API, "collection_date": datetime.date.today().isoformat(), "seed": seed,
        "topic": topic, "quota_per_subject": per_subject, "shard": shard, "language": "en",
        "work_types": ["article"], "record_kind": "bibliographic_title",
        "status": "incomplete", "subjects": {},
    }
    path = output / "manifest.json"
    save = lambda: path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    save()
    seen = set()
    with (output / "works.jsonl").open("w", encoding="utf-8") as out:
        for sector, field, subject in selected:
            works = sample_subject(subject, per_subject, seed, fetch,
                                   {"sector": sector, "field": field, "subject": subject}, delay, sleep)
            kept = 0
            for work in works:
                if work["doi"] in seen:
                    continue
                seen.add(work["doi"])
                out.write(json.dumps(work, ensure_ascii=False) + "\n")
                kept += 1
            out.flush()
            manifest["subjects"][f"{sector}/{field}/{subject}"] = {"sampled_valid": len(works), "kept": kept}
            save()
            sleep(delay)
    manifest["status"] = "complete"
    save()
    return manifest


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("topic", help="sector, field (see archive-sources.tsv) or 'all'")
    p.add_argument("--per-subject", type=int, default=100)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--shard", metavar="I/N", help="process shard I of N of the subject units")
    p.add_argument("--delay", type=float, default=1.0, help="polite delay between requests, seconds")
    p.add_argument("--output", type=pathlib.Path, required=True,
                   help="New output directory; refuses to overwrite an existing collection")
    a = p.parse_args()
    if not 1 <= a.per_subject <= 5000:
        p.error("per-subject must be between 1 and 5000")
    if a.shard:
        try:
            sharding.parse(a.shard)
        except ValueError as exc:
            p.error(str(exc))
    try:
        run(a.output, a.topic, a.per_subject, a.seed, a.shard, delay=a.delay)
    except (ValueError, FileExistsError) as exc:
        p.error(str(exc))


if __name__ == "__main__":
    main()
