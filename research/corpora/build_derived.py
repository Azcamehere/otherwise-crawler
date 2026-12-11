"""Regenerate the title-corpus graphs and vectors under one output directory (runs on the GitLab pipeline).

Each collection is converted independently with corpus_graph.write_graph and its own hierarchy, so every field keeps
its own context space. The results match research/corpora/derived/<name> byte for byte for nodes, edges and vectors.
`arxiv` and `film` came from a connector-side method that is not reproduced here and stay as committed; `stm` is
re-fetched from its pinned upstream by stm_fulltext.py and included only with --stm (it needs network access).
Manifests gain record_kind, method and source_revision (the pipeline commit). No source text is written.
"""
import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

from archive_collect import STOP
from corpus_graph import title_documents, write_graph

HERE = Path(__file__).resolve().parent
METHOD = "corpus_graph.py local-context count; exact-text deduplication; equal subfield rates; sparse PPMI"
COLLECTIONS = {
    "business": ("business-titles.tsv", "domain-hierarchy.tsv"),
    "creative": ("creative-titles.tsv", "domain-hierarchy.tsv"),
    "music": ("music-titles.tsv", "domain-hierarchy.tsv"),
    "materials": ("materials-science-titles.tsv", "domain-hierarchy.tsv"),
    "crossbee": ("science-titles.tsv", "domain-hierarchy.tsv"),
    "scienceverse": ("scienceverse-titles.tsv", "scienceverse-hierarchy.tsv"),
}


def revision():
    if os.environ.get("CI_COMMIT_SHA"):
        return os.environ["CI_COMMIT_SHA"]
    try:
        return subprocess.run(["git", "rev-parse", "HEAD"], cwd=HERE, capture_output=True, text=True, check=True).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return "unknown"


def annotate(directory, **fields):
    path = directory / "graph-manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    manifest.update(fields)
    path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")


def build(output, names, collections=None, source_revision=None):
    collections = collections or COLLECTIONS
    source_revision = source_revision or revision()
    summary = {}
    for name in names:
        titles, hierarchy = collections[name]
        directory = Path(output) / name
        directory.mkdir(parents=True, exist_ok=False)
        result = write_graph(title_documents([HERE / titles], [HERE / hierarchy]), directory, STOP)
        if not result["documents"]:
            raise SystemExit(f"No documents processed for {name}")
        annotate(directory, record_kind="title", method=METHOD, source_revision=source_revision)
        summary[name] = result["documents"]
    return summary


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output", required=True, type=Path)
    p.add_argument("--only", help="comma-separated collection names (default: all)")
    p.add_argument("--stm", action="store_true", help="also re-fetch and convert the pinned STM full texts")
    args = p.parse_args()
    names = args.only.split(",") if args.only else list(COLLECTIONS)
    unknown = [n for n in names if n not in COLLECTIONS]
    if unknown:
        p.error("unknown collection: " + ", ".join(unknown))
    args.output.mkdir(parents=True, exist_ok=True)
    summary = build(args.output, names)
    if args.stm:
        subprocess.run([sys.executable, str(HERE / "stm_fulltext.py"), "--output", str(args.output / "stm")], check=True)
        summary["stm"] = "fetched"
    (args.output / "build-manifest.json").write_text(json.dumps({"source_revision": revision(), "documents": summary}, indent=2), encoding="utf-8")
    print("built:", summary)


if __name__ == "__main__":
    main()
