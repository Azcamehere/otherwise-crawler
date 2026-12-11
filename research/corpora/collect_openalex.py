#!/usr/bin/env python3
"""Collect a stratified, title-only OpenAlex sample. No runtime engine dependency."""
import argparse
import csv
import datetime
import json
import os
import pathlib
import re
import time
import urllib.error
import urllib.parse
import urllib.request

HERE = pathlib.Path(__file__).resolve().parent
API = "https://api.openalex.org/works"

def read_subfields(path):
    with path.open(encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f, delimiter="\t"))

def sample_subfield(subfield_id, quota, seed, key, fetch):
    if not re.fullmatch(r"\d+", subfield_id):
        raise ValueError("Invalid subfield ID")
    result = {}
    pages = (quota + 99) // 100
    for page in range(1, pages + 1):
        params = {
            "filter": f"primary_topic.subfield.id:{subfield_id},language:en,type:article|review",
            "sample": quota, "seed": seed, "page": page, "per_page": 100,
            "select": "id,doi,title,publication_year,primary_topic,type",
        }
        batch = fetch(params, key)
        for work in batch:
            primary = work.get("primary_topic") or {}
            actual = str((primary.get("subfield") or {}).get("id", "")).rsplit("/", 1)[-1]
            if actual != subfield_id:
                raise ValueError(f"Unexpected primary subfield {actual} for {subfield_id}")
            wid = str(work.get("id") or "").rsplit("/", 1)[-1]
            title = " ".join(str(work.get("title") or "").split())
            if re.fullmatch(r"W\d+", wid) and title:
                result.setdefault(wid, {
                    "id": wid, "doi": work.get("doi") or "",
                    "title": title, "year": work.get("publication_year"),
                    "type": work.get("type"), "primary_topic": primary,
                })
        if len(batch) < 100:
            break
    return list(result.values())[:quota]

def fetch_works(params, key):
    request = urllib.request.Request(
        API + "?" + urllib.parse.urlencode(params),
        headers={"Authorization": "Bearer " + key, "Accept": "application/json"},
    )
    for attempt in range(4):
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                return json.load(response)["results"]
        except urllib.error.HTTPError as exc:
            if exc.code not in (429, 500, 502, 503, 504) or attempt == 3:
                raise
            try:
                delay = float(exc.headers.get("Retry-After", 2 ** attempt))
            except ValueError:
                delay = 2 ** attempt
            time.sleep(min(60, max(1, delay)))
    raise RuntimeError("Unreachable")

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--field", action="append", required=True,
                   help="OpenAlex numeric field ID from scholarly-fields.tsv; repeat as needed")
    p.add_argument("--per-subfield", type=int, default=100)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--output", type=pathlib.Path, required=True,
                   help="New output directory; refuses to overwrite an existing collection")
    args = p.parse_args()
    if not 1 <= args.per_subfield <= 1000:
        p.error("per-subfield must be between 1 and 1000")
    key = os.environ.get("OPENALEX_API_KEY")
    if not key:
        p.error("Set OPENALEX_API_KEY; no network collection without an explicit key")
    rows = read_subfields(HERE / "scholarly-fields.tsv")
    valid = {r["field_id"] for r in rows}
    if not set(args.field) <= valid:
        p.error("Unknown field ID; inspect scholarly-fields.tsv")
    selected = [r for r in rows if r["field_id"] in args.field]
    args.output.mkdir(parents=True, exist_ok=False)
    manifest = {
        "source": API, "collection_date": datetime.date.today().isoformat(),
        "seed": args.seed, "quota_per_subfield": args.per_subfield,
        "field_ids": sorted(set(args.field)), "language": "en",
        "work_types": ["article", "review"], "record_kind": "bibliographic_title",
        "status": "incomplete", "subfields": {},
    }
    manifest_path = args.output / "manifest.json"
    def save_manifest():
        manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    save_manifest()
    seen_ids, seen_dois = set(), set()
    with (args.output / "works.jsonl").open("w", encoding="utf-8") as out:
        for row in selected:
            sid = row["subfield_id"]
            works = sample_subfield(sid, args.per_subfield, args.seed, key, fetch_works)
            kept = 0
            for work in works:
                doi = work["doi"].lower().removeprefix("https://doi.org/")
                if work["id"] in seen_ids or (doi and doi in seen_dois):
                    continue
                seen_ids.add(work["id"])
                if doi:
                    seen_dois.add(doi)
                work["collection_subfield"] = row
                out.write(json.dumps(work, ensure_ascii=False) + "\n")
                kept += 1
            out.flush()
            manifest["subfields"][sid] = {"sampled_valid": len(works), "kept": kept}
            save_manifest()
    manifest["status"] = "complete"
    save_manifest()

if __name__ == "__main__":
    main()
