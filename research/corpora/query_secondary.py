#!/usr/bin/env python3
"""Query observed cross-field terminology independently of Otherwise's primary graph."""
import argparse
import csv
import json
from pathlib import Path
import re

HERE = Path(__file__).resolve().parent


def key(term):
    """Fold case and split on anything that is not a letter or digit, accents included."""
    return " ".join(re.findall(r"[^\W_]+", term.lower()))


def query(index, terms, limit=5):
    """Return exact normalized terms, at most limit per field, with original evidence.

    Field rates are supplied by the research index, not inferred mechanism links.
    No score is added to the primary graph. A field's size cannot increase its quota.
    """
    if limit < 0:
        raise ValueError("limit must be nonnegative")
    wanted = {key(t) for t in terms}
    groups = {}
    for row in index:
        if key(row["term"]) not in wanted:
            continue
        for item in row["field_rates"].split("|"):
            field, rate = item.split("=", 1)
            groups.setdefault(field, []).append({
                "term": row["term"], "field": field, "rate": float(rate),
                "domain_evidence": row["qualifying_domain_df_over_size"],
            })
    return {field: sorted(matches, key=lambda m: (-m["rate"], m["term"]))[:limit]
            for field, matches in sorted(groups.items())}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("terms", nargs="+", help="Exact terms or phrases to look up")
    parser.add_argument("--limit", type=int, default=5)
    args = parser.parse_args()
    with (HERE / "cross-field-terms.tsv").open(encoding="utf-8", newline="") as source:
        print(json.dumps(query(csv.DictReader(source, delimiter="\t"), args.terms, args.limit),
                         indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
