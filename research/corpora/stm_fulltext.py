#!/usr/bin/env python3
"""Stream the pinned Elsevier OA-STM full-text catalog into corpus graphs.

Each article is fetched from a commit-pinned URL, handed to
``corpus_graph.write_graph`` and discarded. No article text is written to disk.
The upstream corpus is selected from CC BY Open Access content (see its README);
attribution is by article ID and URL in the provenance output.
"""
import argparse
import csv
import time
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
PIN = "0ed398ec9288fd8936a24f9486647ecfcbf2d972"
RAW = f"https://raw.githubusercontent.com/elsevierlabs/OA-STM-Corpus/{PIN}/"
BLOB = f"https://github.com/elsevierlabs/OA-STM-Corpus/blob/{PIN}/"
RIGHTS = "CC BY; attribution in upstream SourceXML"
MAX_BYTES = 2_000_000


def fetch(url):
    """Bounded HTTPS fetch; the response body lives only in memory."""
    if not url.startswith(RAW):
        raise ValueError("Refusing unpinned URL")
    with urllib.request.urlopen(url, timeout=30) as response:
        body = response.read(MAX_BYTES + 1)
    if len(body) > MAX_BYTES:
        raise ValueError("Article exceeds size bound")
    return body.decode("utf-8")


def field_label(name):
    return "_".join(name.lower().split())


def catalog_documents(catalog, getter=fetch, delay=0.0):
    """Yield one document per catalog row, fetching text on demand."""
    with Path(catalog).open(encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f, delimiter="\t"):
            path = row["source_path"]
            if path.startswith("/") or ".." in path.split("/"):
                raise ValueError("Invalid source path")
            yield {"id": row["article_id"], "sector": "science", "field": field_label(row["field"]),
                   "subfield": "unclassified", "source": "elsevier_oa_stm",
                   "url": BLOB + path, "rights": RIGHTS, "text": getter(RAW + path)}
            if delay:
                time.sleep(delay)


def main():
    from archive_collect import STOP
    from corpus_graph import write_graph
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--catalog", type=Path, default=HERE / "stm-source-catalog.tsv")
    p.add_argument("--output", required=True, type=Path)
    p.add_argument("--delay", type=float, default=0.25)
    p.add_argument("--min-df", type=int, default=2)
    args = p.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    result = write_graph(catalog_documents(args.catalog, delay=args.delay), args.output, STOP, args.min_df)
    if not result["documents"]:
        raise SystemExit("No documents processed")
    print(result["documents"], "documents processed; no text retained")


if __name__ == "__main__":
    main()
