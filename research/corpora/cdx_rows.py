#!/usr/bin/env python3
"""Row-level CDX diagnostic: for each scope, the collector's query, scheme counts of `original`,
how many rows survive sample_captures, and a few sample rows (timestamp, original, mimetype).
No page text is fetched or written."""
import argparse
import csv
import json
from collections import Counter
from pathlib import Path
from urllib.parse import urlsplit

from wayback_collect import Archive, cdx_url, parse_cdx, sample_captures

DEFAULT_SCOPES = ["cdc.gov/", "nasa.gov/", "noaa.gov/", "mayoclinic.org/diseases-conditions/", "nih.gov/", "physicsworld.com/", "nature.com/"]


def inspect(scope, get, per_source=5, start=None):
    host, _, path = scope.partition("/")
    rows = parse_cdx(get(cdx_url({"host": host, "path": "/" + path}, 500, start))[1])
    schemes = Counter(urlsplit(r["original"]).scheme for r in rows)
    ports = Counter(str(urlsplit(r["original"]).port) for r in rows if urlsplit(r["original"]).port)
    return {"scope": scope, "rows": len(rows), "schemes": dict(schemes), "ports": dict(ports),
            "survive_sampling": len(sample_captures(rows, 10**6)),
            "sample": [{k: r[k] for k in ("timestamp", "original", "mimetype")} for r in rows[:per_source]]}


def read_scopes(path, sector=None):
    """Scopes (host/path) from a TSV with host and path columns; a path of / becomes host/. With ``sector``, only
    rows of that sector."""
    with Path(path).open(encoding="utf-8", newline="") as f:
        return [r["host"] + (r["path"] if r["path"] != "/" else "/") for r in csv.DictReader(f, delimiter="\t")
                if sector is None or r.get("sector") == sector]


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--scope", action="append")
    p.add_argument("--scopes-file", type=Path, help="TSV with host and path columns (the runner accepts at most 64 arguments)")
    p.add_argument("--sector", help="with --scopes-file, only rows of this sector")
    p.add_argument("--delay", type=float, default=2.0)
    p.add_argument("--from", dest="start", default=None)
    args = p.parse_args(argv)
    archive = Archive(args.delay)
    results = []
    scopes = list(args.scope or []) + (read_scopes(args.scopes_file if args.scopes_file.exists() else Path(__file__).resolve().parent / args.scopes_file, args.sector) if args.scopes_file else [])
    for scope in scopes or DEFAULT_SCOPES:
        try:
            results.append(inspect(scope, lambda u: archive.get(u, retries=1), start=args.start))
        except Exception as exc:
            results.append({"scope": scope, "error": type(exc).__name__ + ": " + str(exc)[:120]})
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "rows.json").write_text(json.dumps(results, indent=1), encoding="utf-8")
    for r in results:
        print(json.dumps(r))


if __name__ == "__main__":
    main()
