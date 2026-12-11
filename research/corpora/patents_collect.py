#!/usr/bin/env python3
"""Patent text ingestion into graph-only research corpora, by three independent routes.

--route hupd    Harvard USPTO Patent Dataset (Hugging Face): applications filed 2004 to 2018, one yearly archive each.
                Keyless, large; only the first --quota records of each requested year are read, then the stream is closed.
--route google  Google Patents public search pages for --query terms: recent patents, keyless, but an undocumented
                endpoint that may be throttled or change; every failure is recorded, never retried by another route.
--route odp     USPTO Open Data Portal bulk full-text product (needs a free key in the USPTO_ODP_API_KEY environment
                variable; without it this route stops with a message). Written against the published product listing
                and not yet exercised against the live service.

Nothing but counts, graphs, vectors and per-patent provenance (number, URL, content hash) is written; no patent text is
kept. Work units are years (hupd), queries (google) or files (odp), so `--shard I/N` splits them disjointly and
`merge_shards.py` merges the shards exactly.
"""
import argparse
import hashlib
import html
import io
import json
import os
import re
import sys
import tarfile
import tempfile
import time
import zipfile
from pathlib import Path
from urllib.error import URLError
from urllib.parse import quote
from urllib.request import Request, urlopen

import shard as sharding
from archive_collect import STOP
from corpus_graph import write_graph, write_shard

AGENT = "OtherwiseResearch/1.0"
HUPD = "https://huggingface.co/datasets/HUPD/hupd/resolve/main/data/{year}.tar.gz"
GOOGLE_QUERY = "https://patents.google.com/xhr/query?url=q%3D{q}%26num%3D100%26page%3D{page}"
GOOGLE_PAGE = "https://patents.google.com/patent/{number}/en"
ODP_PRODUCT = "https://api.uspto.gov/api/v1/datasets/products/{product}"
KEY_VARIABLE = "USPTO_ODP_API_KEY"
SECTOR, FIELD = "invention", "patents"
MAX_CHARS = 200_000
DEFAULT_QUERIES = ["solar", "battery storage", "gene editing", "machine learning", "3d printing", "open source hardware"]
CPC = {"A": "human_necessities", "B": "operations_and_transport", "C": "chemistry_and_metallurgy", "D": "textiles",
       "E": "fixed_constructions", "F": "mechanical_engineering", "G": "physics_and_computing", "H": "electricity",
       "Y": "emerging_cross_sectional"}


def subfield(cpc):
    """CPC section letter to a subfield name; unknown or empty codes fall back to `unclassified`."""
    letter = (cpc or "").strip()[:1].upper()
    return "cpc_" + letter.lower() + "_" + CPC[letter] if letter in CPC else "unclassified"


def plain(markup):
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", markup))).strip()


def document(number, url, date, sub, text, route):
    text = text[:MAX_CHARS]
    if len(text.split()) < 100:
        return None
    return {"id": hashlib.sha256(("patent/" + number).encode()).hexdigest(), "url": url, "date": date,
            "warc_id": "patent:" + number, "sector": SECTOR, "field": FIELD, "subfield": sub,
            "source": route, "rights": "derived_graph_only", "acquisition": route, "text": text}


def hupd_documents(years, quota, failures, opener=None):
    """Stream each yearly archive and keep the first `quota` records that carry enough text."""
    opener = opener or urlopen
    for year in years:
        url = HUPD.format(year=year)
        taken = 0
        try:
            with opener(Request(url, headers={"User-Agent": AGENT}), timeout=120) as raw:
                with tarfile.open(fileobj=raw, mode="r|gz") as archive:
                    for member in archive:
                        if taken >= quota:
                            break
                        if not member.isfile() or not member.name.endswith(".json"):
                            continue
                        record = json.load(archive.extractfile(member))
                        text = " ".join(str(record.get(k) or "") for k in ("abstract", "claims", "background", "summary"))
                        doc = document(str(record.get("application_number") or member.name), url,
                                       str(record.get("date_published") or ""), subfield(record.get("main_cpc_label")),
                                       text, "hupd")
                        if doc:
                            taken += 1
                            yield doc
        except (URLError, OSError, ValueError, tarfile.TarError, EOFError) as exc:
            failures.append({"unit": f"hupd/{year}", "error": str(exc)})


def section(page, name):
    found = re.search(r'<section itemprop="%s"[^>]*>(.*?)</section>' % name, page, re.S)
    return plain(found.group(1)) if found else ""


def google_documents(queries, quota, failures, opener=None, delay=2.0):
    opener = opener or urlopen

    def get(url):
        time.sleep(delay)
        with opener(Request(url, headers={"User-Agent": AGENT}), timeout=60) as response:
            return response.read(8 * 1024 * 1024).decode("utf-8", errors="replace")

    for query in queries:
        taken, page = 0, 0
        try:
            while taken < quota and page < 10:
                listing = json.loads(get(GOOGLE_QUERY.format(q=quote(quote(query, safe="")), page=page)))
                numbers = [r["patent"]["publication_number"] for c in listing["results"]["cluster"] for r in c["result"]]
                if not numbers:
                    break
                for number in numbers:
                    if taken >= quota:
                        break
                    try:
                        body = get(GOOGLE_PAGE.format(number=number))
                    except (URLError, OSError) as exc:
                        failures.append({"unit": "google/" + number, "error": str(exc)})
                        continue
                    date = re.search(r'<meta name="DC\.date" content="([^"]+)"', body)
                    text = " ".join(section(body, n) for n in ("abstract", "claims", "description"))
                    doc = document(number, GOOGLE_PAGE.format(number=number), date.group(1) if date else "",
                                   "google_patents", text, "google")
                    if doc:
                        taken += 1
                        yield doc
                page += 1
        except (URLError, OSError, ValueError, KeyError) as exc:
            failures.append({"unit": "google/" + query, "error": str(exc)})


def odp_files(product, key, opener=None):
    """List a bulk product's downloadable files from the portal's product listing, newest last."""
    opener = opener or urlopen
    request = Request(ODP_PRODUCT.format(product=product), headers={"User-Agent": AGENT, "X-API-KEY": key})
    with opener(request, timeout=60) as response:
        listing = json.loads(response.read())
    files = []
    for entry in listing.get("bulkDataProductBag", []):
        for item in entry.get("productFileBag", {}).get("fileDataBag", []):
            if item.get("fileDownloadURI") and str(item.get("fileName", "")).endswith(".zip"):
                files.append((item["fileName"], item["fileDownloadURI"]))
    return sorted(files)


def odp_records(xml):
    """Yield (number, date, cpc, text) for each grant in a concatenated full-text XML file."""
    for chunk in re.split(r"(?=<\?xml)", xml):
        number = re.search(r"<publication-reference>.*?<doc-number>([^<]+)</doc-number>", chunk, re.S)
        if not number:
            continue
        date = re.search(r"<publication-reference>.*?<date>(\d+)</date>", chunk, re.S)
        cpc = re.search(r"<classifications-cpc>.*?<section>(\w)</section>", chunk, re.S)
        text = " ".join(plain(m.group(0)) for tag in ("abstract", "claims", "description")
                        for m in [re.search(r"<%s[ >].*?</%s>" % (tag, tag), chunk, re.S)] if m)
        yield number.group(1), date.group(1) if date else "", cpc.group(1) if cpc else "", text


def odp_documents(files, quota, key, failures, opener=None):
    opener = opener or urlopen
    for name, url in files:
        taken = 0
        try:
            with tempfile.TemporaryFile() as spool:
                with opener(Request(url, headers={"User-Agent": AGENT, "X-API-KEY": key}), timeout=300) as response:
                    while True:
                        block = response.read(1 << 20)
                        if not block:
                            break
                        spool.write(block)
                        if spool.tell() > 2 * 1024 ** 3:
                            raise ValueError("file exceeds 2 GiB")
                with zipfile.ZipFile(spool) as archive:
                    for member in archive.namelist():
                        if not member.endswith(".xml"):
                            continue
                        for number, date, cpc, text in odp_records(archive.read(member).decode("utf-8", errors="replace")):
                            if taken >= quota:
                                break
                            doc = document(number, url, date, subfield(cpc), text, "odp")
                            if doc:
                                taken += 1
                                yield doc
        except (URLError, OSError, ValueError, zipfile.BadZipFile) as exc:
            failures.append({"unit": "odp/" + name, "error": str(exc)})


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("topic", help="`patents`, `invention`, or a CPC subfield such as cpc_g_physics_and_computing")
    p.add_argument("--route", choices=["hupd", "google", "odp"], required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--quota", type=int, default=200, help="patents per work unit: per year, per query, per file")
    p.add_argument("--years", default="2016-2018", help="hupd: year or range, 2004-2018 (default 2016-2018)")
    p.add_argument("--query", action="append", help="google: search term (repeatable); defaults to a short emerging-technology list")
    p.add_argument("--product", default="PTGRXML", help="odp: bulk product identifier (default PTGRXML)")
    p.add_argument("--files", type=int, default=4, help="odp: most recent files to read (default 4)")
    p.add_argument("--delay", type=float, default=2.0, help="google: seconds between requests")
    p.add_argument("--shard", metavar="I/N")
    args = p.parse_args()
    if not 1 <= args.quota <= 5000:
        p.error("quota must be between 1 and 5000")
    if args.shard:
        try:
            sharding.parse(args.shard)
        except ValueError as exc:
            p.error(str(exc))
    failures, key = [], os.environ.get(KEY_VARIABLE, "")
    if args.route == "hupd":
        match = re.fullmatch(r"(\d{4})(?:-(\d{4}))?", args.years)
        if not match:
            p.error("years must look like 2016 or 2014-2018")
        low, high = int(match.group(1)), int(match.group(2) or match.group(1))
        if not 2004 <= low <= high <= 2018:
            p.error("HUPD covers 2004 to 2018")
        units = [f"hupd/{y}" for y in range(low, high + 1)]
    elif args.route == "google":
        units = ["google/" + q for q in (args.query or DEFAULT_QUERIES)]
    else:
        if not key:
            raise SystemExit(f"The odp route needs a free USPTO Open Data Portal key in {KEY_VARIABLE}")
        try:
            listed = odp_files(args.product, key)[-args.files:]
        except (URLError, OSError, ValueError) as exc:
            raise SystemExit(f"Cannot list {args.product}: {exc}")
        if not listed:
            raise SystemExit(f"No downloadable files in product {args.product}")
        units = ["odp/" + name for name, _ in listed]
    owned = set(sharding.select(units, args.shard))
    units = [u for u in units if u in owned]
    digest = hashlib.sha256(json.dumps([args.route, FIELD]).encode()).hexdigest()
    args.output.mkdir(parents=True, exist_ok=False)
    manifest = {"status": "incomplete", "topic": args.topic, "route": args.route, "quota": args.quota, "shard": args.shard,
                "units": units, "registry_sha256": digest, "record_kind": "patent_text", "distribution": "graphs and vectors only"}
    path = args.output / "manifest.json"
    path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    if args.route == "hupd":
        docs = hupd_documents([u.split("/")[1] for u in units], args.quota, failures)
    elif args.route == "google":
        docs = google_documents([u[len("google/"):] for u in units], args.quota, failures, delay=args.delay)
    else:
        docs = odp_documents([f for f in listed if "odp/" + f[0] in units], args.quota, key, failures)
    docs = (d for d in docs if args.topic in (d["sector"], d["field"], d["subfield"]))
    if args.shard:
        count = write_shard(docs, args.output, STOP, args.shard, args.topic, digest, units)
    else:
        count = write_graph(docs, args.output, STOP)["documents"]
    manifest.update(status="complete" if count and not failures else "partial" if count else "empty",
                    documents=count, failures=failures)
    path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(f"patents/{args.route}: {len(units)} units, documents {count}, failures {len(failures)}", file=sys.stderr)
    for failure in failures[:10]:
        print("patents failure: " + json.dumps(failure), file=sys.stderr)
    if not count and not args.shard:
        raise SystemExit("No eligible patents acquired")


if __name__ == "__main__":
    main()
