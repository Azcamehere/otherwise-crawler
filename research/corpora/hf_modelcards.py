#!/usr/bin/env python3
"""Stream Hugging Face model cards into graph-only corpora (sector ai, field models_available).

The Hub's public listing returns the most downloaded models for each task (``pipeline_tag``), which is a dated
picture of what is actually available and used. Each model's README (the card) is fetched, its YAML front matter
read for the declared licence and dropped from the text, fenced code, HTML and URLs are removed, and the prose is
handed to ``corpus_graph``. Only graph, vector, provenance and manifest files are written; card text never touches disk.
Provenance keeps the model id, task, declared licence, downloads, likes and the card URL.

Sharding (``--shard I/N``): the first ``--per-task`` models of each task are the same for every shard and shard I
fetches the cards of the ids it owns (``shard.owns``), so shards are disjoint and ``merge_shards.py`` can combine them.
Rankings move daily: the manifest records the collection date, and a snapshot is a dated picture, not a refresh.
"""
import argparse
import datetime
import hashlib
import http.client
import json
import re
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path
from urllib.error import HTTPError, URLError

import shard as sharding

API = "https://huggingface.co/api/models"
RAW = "https://huggingface.co/{id}/raw/main/README.md"
AGENT = "otherwise-research-crawler (research corpus; github.com/azcamehere/otherwise-crawler)"
MAX_LIST_BYTES = 20_000_000
MAX_CARD_BYTES = 400_000
SECTOR, FIELD, SOURCE = "ai", "models_available", "huggingface_hub"

TASKS = ["text-generation", "image-text-to-text", "text-to-image", "image-classification", "object-detection",
         "image-segmentation", "depth-estimation", "video-classification", "automatic-speech-recognition",
         "feature-extraction", "reinforcement-learning", "robotics", "text-to-speech", "translation", "summarization",
         "question-answering", "fill-mask", "zero-shot-classification", "text-to-video", "image-to-text"]


def registry_sha256():
    return hashlib.sha256(json.dumps(TASKS).encode()).hexdigest()


class Client:
    """Polite Hub client: fixed delay, Retry-After aware backoff on 429/5xx, bounded bodies."""

    def __init__(self, delay=1.0, retries=6, sleep=time.sleep, opener=urllib.request.urlopen):
        self.delay, self.retries, self.sleep, self.opener = max(0.0, delay), retries, sleep, opener

    def get(self, url, limit):
        for attempt in range(self.retries + 1):
            if self.delay:
                self.sleep(self.delay)
            try:
                with self.opener(urllib.request.Request(url, headers={"User-Agent": AGENT}), timeout=60) as response:
                    body = response.read(limit + 1)
                return body[:limit]  # a long card is cut at the bound; the opening is enough for graph statistics
            except HTTPError as exc:
                if (exc.code == 429 or exc.code >= 500) and attempt < self.retries:
                    try:
                        wait = float(exc.headers.get("Retry-After", 0) or 0)
                    except (TypeError, ValueError):
                        wait = 0.0
                    self.sleep(min(120.0, max(wait, 5.0 * 2 ** attempt)))
                    continue
                raise
            except (URLError, TimeoutError, http.client.HTTPException):
                if attempt < self.retries:
                    self.sleep(min(120.0, 5.0 * 2 ** attempt))
                    continue
                raise
        raise ValueError("retries exhausted")


FRONT = re.compile(r"\A---\s*\n(.*?)\n---\s*\n", re.S)


def split_card(markdown):
    """(declared licence, prose): front matter is read for ``license`` and dropped; code, HTML and URLs are removed."""
    licence = ""
    match = FRONT.match(markdown)
    if match:
        found = re.search(r"^license:\s*([^\n#]+)", match.group(1), re.M)
        licence = found.group(1).strip().strip("'\"") if found else ""
        markdown = markdown[match.end():]
    markdown = re.sub(r"```.*?```", " ", markdown, flags=re.S)
    markdown = re.sub(r"<[^>]+>", " ", markdown)
    markdown = re.sub(r"https?://\S+", " ", markdown)
    markdown = re.sub(r"[!\[\]()|*_`#>]", " ", markdown)
    return licence, " ".join(markdown.split())


def list_models(client, task, per_task):
    url = API + "?" + urllib.parse.urlencode({"sort": "downloads", "direction": "-1", "limit": min(per_task, 1000),
                                              "pipeline_tag": task})
    return json.loads(client.get(url, MAX_LIST_BYTES))


def guarded_list(get_list, task, failures):
    try:
        return list(get_list(task))
    except (HTTPError, URLError, OSError, ValueError, http.client.HTTPException) as exc:
        failures.append({"task": task, "error": "list: " + str(exc)})
        return []


def collect(tasks, get_list, get_card, per_task, shard=None, stats=None, failures=None, owned_ids=None):
    """Yield one document per owned model whose card has prose; card text is only ever held in memory."""
    stats = {} if stats is None else stats
    failures = [] if failures is None else failures
    owned_ids = set() if owned_ids is None else owned_ids
    count = lambda key, n=1: stats.__setitem__(key, stats.get(key, 0) + n)
    index, total = sharding.parse(shard) if shard else (1, 1)
    seen = set()
    for task in tasks:
        for model in guarded_list(get_list, task, failures)[:per_task]:
            model_id = model.get("id") or ""
            if not model_id or model_id in seen:
                count("skipped_duplicate")
                continue
            seen.add(model_id)
            if not sharding.owns(model_id, index, total):
                continue
            owned_ids.add(model_id)
            try:
                licence, text = split_card(get_card(model_id))
            except HTTPError as exc:
                if exc.code in (401, 403, 404):  # gated or absent card: not a failure of the run
                    count("skipped_no_card")
                else:
                    failures.append({"id": model_id, "error": str(exc)})
                continue
            except ( URLError, OSError, ValueError, http.client.HTTPException) as exc:
                failures.append({"id": model_id, "error": str(exc)})
                continue
            if len(text.split()) < 50:
                count("skipped_short")
                continue
            count("cards_yielded")
            yield {"id": model_id, "sector": SECTOR, "field": FIELD, "subfield": task.replace("-", "_"), "source": SOURCE,
                   "url": "https://huggingface.co/" + model_id, "title": model_id, "task": task,
                   "downloads": model.get("downloads", 0), "likes": model.get("likes", 0),
                   "license": licence or "unspecified", "rights": licence or "unspecified",
                   "acquisition": "huggingface_hub", "text": text}


def main():
    from archive_collect import STOP
    from corpus_graph import budgeted, write_graph, write_shard
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output", required=True, type=Path)
    p.add_argument("--task", action="append", help="pipeline_tag to include (repeatable); default: all %d" % len(TASKS))
    p.add_argument("--per-task", type=int, default=100, help="most downloaded models per task (default 100)")
    p.add_argument("--delay", type=float, default=1.0)
    p.add_argument("--min-df", type=int, default=2)
    p.add_argument("--budget-minutes", type=float, default=0, help="stop collecting after this long and write what was gathered "
                   "(status partial); 0 = no budget")
    p.add_argument("--shard", metavar="I/N", help="work on shard I of N (models partitioned by id); writes counts.jsonl "
                   "and shard.json for merge_shards.py instead of a graph")
    args = p.parse_args()
    tasks = args.task or TASKS
    unknown = [t for t in tasks if t not in TASKS]
    if unknown:
        p.error("unknown task: " + ", ".join(unknown))
    if args.shard:
        try:
            sharding.parse(args.shard)
        except ValueError as exc:
            p.error(str(exc))
    if not 1 <= args.per_task <= 1000:
        p.error("per-task must be 1..1000")
    args.output.mkdir(parents=True, exist_ok=False)
    manifest = {"status": "incomplete", "tasks": tasks, "per_task": args.per_task, "collection_date": datetime.date.today().isoformat(),
                "registry_sha256": registry_sha256(), "record_kind": "model_card",
                "distribution": "local research only", "raw_text_retained": False}
    path = args.output / "manifest.json"
    path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    client = Client(args.delay)
    stats, failures, owned = {}, [], set()
    docs = collect(tasks, lambda t: list_models(client, t, args.per_task),
                   lambda i: client.get(RAW.format(id=i), MAX_CARD_BYTES).decode("utf-8", "replace"),
                   args.per_task, args.shard, stats, failures, owned)
    docs = budgeted(docs, args.budget_minutes, stats)
    if args.shard:
        count = write_shard(docs, args.output, STOP, args.shard, "models_available", manifest["registry_sha256"], owned)
    else:
        count = write_graph(docs, args.output, STOP, args.min_df)["documents"]
    manifest.update(status="complete" if count and not failures and not stats.get("budget_exhausted") else "partial",
                    documents=count, failures=failures, stages=stats)
    path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(f"hf_modelcards: stages {stats}, documents {count}, failures {len(failures)}", file=sys.stderr)
    if not count and not args.shard:
        raise SystemExit("No eligible model cards acquired")


if __name__ == "__main__":
    main()
