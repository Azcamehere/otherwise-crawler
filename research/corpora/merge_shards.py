#!/usr/bin/env python3
"""Merge sharded crawler runs into one graph exactly as an unsharded run would have produced.

Each shard directory holds `counts.jsonl` (document counts and node/edge document frequencies per field and group),
`provenance.jsonl` and `shard.json`. Counts add exactly across shards, and min_df, balancing and PPMI are applied once
here, so the merged graph equals a single run over the same documents. The merge refuses overlapping shards, mixed
parameters and incomplete shard sets, and reports documents that appear in two shards with identical text: shards
cannot subtract those afterward, so the count is recorded in the manifest and source partitioning keeps it near zero.
No source text is read or written.
"""
import argparse
import json
from pathlib import Path

from corpus_graph import Tally, render_graph


def find_shards(roots):
    """Resolve arguments to shard directories: a shard itself, or a directory of shards."""
    found = []
    for root in map(Path, roots):
        if (root / "shard.json").is_file():
            found.append(root)
        else:
            found.extend(sorted(p.parent for p in root.glob("*/shard.json")))
    return found


def merge(shard_dirs, output, min_df=2, allow_partial=False):
    if not shard_dirs:
        raise ValueError("No shards found")
    infos = [json.loads((d / "shard.json").read_text(encoding="utf-8")) for d in shard_dirs]
    for key in ("total", "topic", "registry_sha256", "window"):
        if len({i[key] for i in infos}) != 1:
            raise ValueError(f"Shards disagree on {key}")
    total = infos[0]["total"]
    indexes = [i["index"] for i in infos]
    if len(set(indexes)) != len(indexes):
        raise ValueError("Duplicate shard index")
    if not allow_partial and sorted(indexes) != list(range(1, total + 1)):
        missing = sorted(set(range(1, total + 1)) - set(indexes))
        raise ValueError(f"Incomplete shard set, missing {missing}; pass --allow-partial to merge anyway")
    owned = [s for i in infos for s in i["sources"]]
    if len(set(owned)) != len(owned):
        raise ValueError("Shards overlap: a source appears in more than one shard")
    output = Path(output)
    output.mkdir(parents=True, exist_ok=False)
    tally = Tally()
    digests, duplicates, captures = {}, 0, set()
    with (output / "provenance.jsonl").open("w", encoding="utf-8") as merged:
        for directory, info in sorted(zip(shard_dirs, infos), key=lambda pair: pair[1]["index"]):
            tally.merge(Tally.load(directory / "counts.jsonl"))
            with (directory / "provenance.jsonl").open(encoding="utf-8") as f:
                for line in f:
                    meta = json.loads(line)
                    capture = (meta.get("url"), meta.get("warc_id"))
                    if capture in captures:
                        raise ValueError("Shards overlap: capture " + str(capture) + " appears twice")
                    captures.add(capture)
                    if meta["content_sha256"] in digests:
                        duplicates += 1
                        meta["duplicate_of_shard"] = digests[meta["content_sha256"]]
                    else:
                        digests[meta["content_sha256"]] = info["index"]
                    merged.write(json.dumps(meta, ensure_ascii=False) + "\n")
    if not tally.documents:
        raise ValueError("No documents in any shard")
    summary = render_graph(tally, output, min_df, infos[0]["window"])
    summary.update(shards=sorted(indexes), shard_total=total, topic=infos[0]["topic"],
                   cross_shard_duplicates=duplicates, method="merge_shards.py exact count merge of sharded crawler runs")
    (output / "graph-manifest.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    return summary


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--shards", nargs="+", required=True, help="shard directories, or directories containing them")
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--min-df", type=int, default=2)
    p.add_argument("--allow-partial", action="store_true")
    args = p.parse_args()
    try:
        summary = merge(find_shards(args.shards), args.output, args.min_df, args.allow_partial)
    except ValueError as exc:
        raise SystemExit(f"merge_shards: {exc}")
    print(f"merged {len(summary['shards'])}/{summary['shard_total']} shards, {summary['documents']} documents, "
          f"{summary['cross_shard_duplicates']} cross-shard duplicates")


if __name__ == "__main__":
    main()
