#!/usr/bin/env python3
"""Collect a title-only, journal-article sample from the public Crossref REST API (no key needed).

Records follow the OpenAlex works.jsonl shape (id, doi, title, year, type, collection_subfield) plus journal and
subjects. Only titles and short bibliographic metadata are kept; record_kind is bibliographic_title.
Crossref cannot filter on subject, so each subject string is used as a relevance query (query.bibliographic) over
a seed-chosen publication-year window; the sample is therefore relevance-ranked, not uniform.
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
API = "https://api.crossref.org/works"
USER_AGENT = "otherwise-research-crawler (research corpus; github.com/azcamehere/otherwise-crawler)"
SELECT = "DOI,title,issued,subject,container-title,type,language"
ROWS = 100
MAX_PAGES = 50

# Our sector/field (archive-sources.tsv taxonomy) -> Crossref subject strings (ASJC-like names).
SUBJECT_MAP = {
    ("business", "economics"): ["Economics and Econometrics", "Economics, Econometrics and Finance"],
    ("business", "finance"): ["Finance", "Accounting"],
    ("business", "management"): ["Strategy and Management", "Management of Technology and Innovation"],
    ("creative", "architecture"): ["Architecture", "Building and Construction"],
    ("creative", "design"): ["Visual Arts and Performing Arts", "Industrial and Manufacturing Engineering"],
    ("creative", "film"): ["Communication", "Visual Arts and Performing Arts"],
    ("creative", "literature"): ["Literature and Literary Theory", "Language and Linguistics"],
    ("creative", "music"): ["Music"],
    ("creative", "visual_art"): ["Visual Arts and Performing Arts", "Conservation"],
    ("humanities", "linguistics"): ["Linguistics and Language", "Language and Linguistics"],
    ("humanities", "logic"): ["Logic", "Theoretical Computer Science"],
    ("humanities", "philosophy"): ["Philosophy", "History and Philosophy of Science"],
    ("invention", "crowdfunding"): ["Marketing", "Business and International Management"],
    ("invention", "diy"): ["Education", "Industrial and Manufacturing Engineering"],
    ("invention", "emerging_tech"): ["Artificial Intelligence", "Computer Science Applications"],
    ("invention", "foss"): ["Software", "Information Systems"],
    ("invention", "hacking"): ["Computer Networks and Communications", "Safety, Risk, Reliability and Quality"],
    ("invention", "startups"): ["Strategy and Management", "Management of Technology and Innovation"],
    ("science", "biology"): ["Ecology, Evolution, Behavior and Systematics", "Cell Biology"],
    ("science", "chemistry"): ["General Chemistry", "Organic Chemistry"],
    ("science", "earth_science"): ["Earth and Planetary Sciences", "Geology"],
    ("science", "engineering"): ["General Engineering", "Mechanical Engineering"],
    ("science", "genetics"): ["Genetics", "Molecular Biology"],
    ("science", "mathematics"): ["Mathematics", "Applied Mathematics"],
    ("science", "medicine"): ["General Medicine", "Public Health, Environmental and Occupational Health"],
    ("science", "physics"): ["General Physics and Astronomy", "Condensed Matter Physics"],
    ("society", "current_events"): ["Communication", "Sociology and Political Science"],
    ("society", "politics"): ["Political Science and International Relations", "Public Administration"],
}


def taxonomy(path=HERE / "archive-sources.tsv"):
    with path.open(encoding="utf-8", newline="") as f:
        return {(r["sector"], r["field"]) for r in csv.DictReader(f, delimiter="\t")}


def clean_doi(doi):
    doi = str(doi or "").strip().lower()
    doi = re.sub(r"^(https?://(dx\.)?doi\.org/|doi:)", "", doi)
    return doi if re.fullmatch(r"10\.\d{4,9}/\S+", doi) else ""


def to_record(item, collection):
    doi = clean_doi(item.get("DOI"))
    title = " ".join(str((item.get("title") or [""])[0]).split())
    if not doi or not title or item.get("type") != "journal-article":
        return None
    lang = str(item.get("language") or "")
    if lang and not lang.lower().startswith("en"):
        return None
    parts = ((item.get("issued") or {}).get("date-parts") or [[None]])[0]
    year = parts[0] if parts and isinstance(parts[0], int) else None
    return {
        "id": "crossref:" + doi, "doi": "https://doi.org/" + doi, "title": title, "year": year,
        "type": "article", "journal": " ".join(str((item.get("container-title") or [""])[0]).split()),
        "subjects": [str(s) for s in item.get("subject") or []],
        "collection_subfield": collection,
    }


def sample_subject(subject, quota, seed, fetch, collection=None, delay=0.0, sleep=time.sleep):
    """Cursor-page works for one subject string until `quota` distinct DOIs are kept or results run out."""
    rng = random.Random(f"{seed}:{subject}")
    start = rng.randint(1995, 2022)
    params = {
        "query.bibliographic": subject, "rows": ROWS, "select": SELECT, "cursor": "*",
        "filter": f"type:journal-article,from-pub-date:{start},until-pub-date:{start + 3}",
    }
    result = {}
    for _ in range(MAX_PAGES):
        message = fetch(dict(params)).get("message") or {}
        items = message.get("items") or []
        for item in items:
            rec = to_record(item, collection or {})
            if rec:
                result.setdefault(rec["doi"], rec)
        cursor = message.get("next-cursor")
        if len(result) >= quota or not items or not cursor:
            break
        params["cursor"] = cursor
        if delay:
            sleep(delay)
    return list(result.values())[:quota]


def get_json(params, opener=urllib.request.urlopen, sleep=time.sleep):
    request = urllib.request.Request(API + "?" + urllib.parse.urlencode(params),
                                     headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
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
    selected = [u for u in selected if sharding.owns("|".join(u), *sharding.parse(shard))] if shard else selected
    output = pathlib.Path(output)
    output.mkdir(parents=True, exist_ok=False)
    manifest = {
        "source": API, "collection_date": datetime.date.today().isoformat(), "seed": seed,
        "topic": topic, "quota_per_subject": per_subject, "shard": shard, "language": "en",
        "work_types": ["journal-article"], "record_kind": "bibliographic_title",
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
