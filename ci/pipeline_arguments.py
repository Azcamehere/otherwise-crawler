"""Build the --arguments-json string for sharded GitLab jobs, so no JSON is assembled in shell quoting.

shard: the caller's ARGUMENTS_JSON plus `--shard INDEX/TOTAL` from CI_NODE_INDEX and CI_NODE_TOTAL.
merge DIR: `--shards DIR` plus `--min-df N` from MERGE_MIN_DF (default 2), for research/corpora/merge_shards.py.
"""
import json
import os
import sys


def shard_arguments(raw, index, total):
    arguments = json.loads(raw or "[]")
    if not isinstance(arguments, list) or not all(isinstance(a, str) for a in arguments):
        raise ValueError("ARGUMENTS_JSON must be an array of strings")
    if any(a == "--shard" or a.startswith("--shard=") for a in arguments):
        raise ValueError("--shard is provided by the pipeline")
    return arguments + ["--shard", f"{int(index)}/{int(total)}"]


def merge_arguments(directory, min_df):
    value = int(min_df or 2)
    if not 1 <= value <= 100:
        raise ValueError("MERGE_MIN_DF must be between 1 and 100")
    return ["--shards", directory, "--min-df", str(value)]


def main(argv, environ):
    if argv[:1] == ["shard"]:
        arguments = shard_arguments(environ.get("ARGUMENTS_JSON"), environ["CI_NODE_INDEX"], environ["CI_NODE_TOTAL"])
    elif len(argv) == 2 and argv[0] == "merge":
        arguments = merge_arguments(argv[1], environ.get("MERGE_MIN_DF"))
    else:
        raise SystemExit(__doc__)
    print(json.dumps(arguments))


if __name__ == "__main__":
    main(sys.argv[1:], os.environ)
