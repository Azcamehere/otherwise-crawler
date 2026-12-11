#!/usr/bin/env python3
"""Copy a merged crawler graph (the GitLab `merge` job's artifact) into research/corpora/derived/NAME.

Only the files a merge produces are accepted (per-field nodes.tsv, edges.tsv, vectors.jsonl, plus graph-manifest.json and
provenance.jsonl), so no stray or text-bearing file can be committed. A destination that already exists is refused unless
--replace is given, and no file may exceed GitHub's 100 MB limit (checked at 50 MiB, with margin).
"""
import argparse
import re
import shutil
import sys
from pathlib import Path

LIMIT = 50 * 1024 * 1024
TOP = {"graph-manifest.json", "provenance.jsonl"}
PER_FIELD = {"nodes.tsv", "edges.tsv", "vectors.jsonl"}
NAME = re.compile(r"[a-z0-9][a-z0-9._-]{0,62}")
FIELD_DIR = re.compile(r"[a-z0-9_]+--[a-z0-9_]+")


def check(source):
    """Return the files to copy, relative to `source`, or raise ValueError naming what is wrong."""
    source = Path(source)
    if not (source / "graph-manifest.json").is_file():
        raise ValueError("graph-manifest.json is missing: this is not a merged graph")
    files = []
    for path in sorted(source.rglob("*")):
        if path.is_dir():
            continue
        rel = path.relative_to(source)
        parts = rel.parts
        ok = (len(parts) == 1 and parts[0] in TOP) or (len(parts) == 2 and FIELD_DIR.fullmatch(parts[0]) and parts[1] in PER_FIELD)
        if not ok or path.is_symlink():
            raise ValueError(f"Unexpected file in merged graph: {rel}")
        if path.stat().st_size > LIMIT:
            raise ValueError(f"{rel} is larger than {LIMIT} bytes")
        files.append(rel)
    if not any(f.name == "nodes.tsv" for f in files):
        raise ValueError("The merged graph has no field graphs")
    return files


def save(source, name, derived, replace=False):
    if not NAME.fullmatch(name):
        raise ValueError("name must be lowercase letters, digits, dot, dash or underscore")
    files = check(source)
    destination = Path(derived) / name
    if destination.exists():
        if not replace:
            raise ValueError(f"{destination} already exists; pass --replace to overwrite it")
        shutil.rmtree(destination)
    for rel in files:
        (destination / rel).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(Path(source) / rel, destination / rel)
    return destination, len(files)


def main(argv):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--source", required=True, help="extracted merged-output directory")
    p.add_argument("--name", required=True, help="destination directory name under --derived")
    p.add_argument("--derived", default="research/corpora/derived")
    p.add_argument("--replace", action="store_true")
    args = p.parse_args(argv)
    try:
        destination, count = save(args.source, args.name, args.derived, args.replace)
    except ValueError as exc:
        raise SystemExit(f"save_graphs: {exc}")
    print(f"saved {count} files to {destination}")


if __name__ == "__main__":
    main(sys.argv[1:])
