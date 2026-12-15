#!/usr/bin/env python3
"""Diagnose why a Wayback CDX query returns no captures for a registered source.

For each scope, runs the collector's query and several variants (no collapse, status filter only,
one-year window, whole domain, unfiltered) and records HTTP outcome, row count and seconds.
Only counts and timings are written (probe.json); no capture rows or page text.
"""
import argparse
import json
import time
from pathlib import Path
from urllib.error import HTTPError

from cdx_rows import read_scopes
from wayback_collect import Archive, CDX, cdx_url, parse_cdx
from urllib.parse import urlencode

DEFAULT_SCOPES = ["cdc.gov/", "nasa.gov/", "nih.gov/", "noaa.gov/", "usgs.gov/", "mayoclinic.org/diseases-conditions/",
                  "medlineplus.gov/", "mathworld.wolfram.com/", "rsc.org/education/", "cs.libretexts.org/", "hyperphysics.phy-astr.gsu.edu/"]


def variants(scope):
    host, _, path = scope.partition("/")
    path = "/" + path
    src = {"host": host, "path": path}
    base = [("url", host + path), ("output", "json"), ("fl", "timestamp,original,mimetype,statuscode,digest")]
    html = [("filter", "statuscode:200"), ("filter", "mimetype:text/html")]
    yield "collector", cdx_url(src, 500)
    yield "no_collapse", CDX + "?" + urlencode(base + [("matchType", "prefix")] + html + [("limit", "50")])
    yield "status_only", CDX + "?" + urlencode(base + [("matchType", "prefix"), ("filter", "statuscode:200"), ("limit", "50")])
    yield "year_2015", CDX + "?" + urlencode(base + [("matchType", "prefix")] + html + [("collapse", "digest"), ("from", "2015"), ("to", "2015"), ("limit", "50")])
    yield "domain", CDX + "?" + urlencode([("url", host), ("matchType", "domain"), ("output", "json"), ("fl", "timestamp,original"), ("limit", "5")])
    yield "unfiltered", CDX + "?" + urlencode(base + [("limit", "5")])


def probe(scopes, get):
    results = []
    for scope in scopes:
        for name, url in variants(scope):
            started = time.monotonic()
            try:
                _, body = get(url)
                outcome = {"rows": len(parse_cdx(body)), "bytes": len(body)}
            except HTTPError as exc:
                outcome = {"error": f"HTTP {exc.code}"}
            except Exception as exc:  # a probe records every failure; it never stops
                outcome = {"error": type(exc).__name__ + ": " + str(exc)[:120]}
            results.append({"scope": scope, "variant": name, "seconds": round(time.monotonic() - started, 1), **outcome})
    return results


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--scope", action="append", help="host/path scope (repeatable); default: the scopes seen empty")
    p.add_argument("--scopes-file", type=Path, help="TSV with host and path columns (the runner accepts at most 64 arguments)")
    p.add_argument("--delay", type=float, default=2.0)
    args = p.parse_args(argv)
    archive = Archive(args.delay)
    scopes = (args.scope or []) + (read_scopes(args.scopes_file) if args.scopes_file else [])
    results = probe(scopes or DEFAULT_SCOPES, lambda url: archive.get(url, retries=1))
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "probe.json").write_text(json.dumps(results, indent=1), encoding="utf-8")
    for r in results:
        print(json.dumps(r))


if __name__ == "__main__":
    main()
