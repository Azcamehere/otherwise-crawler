#!/usr/bin/env python3
"""Build independent corpus evidence graphs and sparse distributional vectors.

Consume text once, persist only statistics and document provenance. Edges count
document-level local context, not causal or explicitly asserted relationships.
Vectors are sparse positive-PMI context profiles, not neural embeddings.
"""
import argparse
import csv
import hashlib
import json
import math
import re
import time
from collections import Counter, defaultdict
from itertools import combinations
from pathlib import Path



def budgeted(docs, minutes, stats=None, clock=time.monotonic):
    """Yield from ``docs`` until ``minutes`` have elapsed, then stop cleanly so the caller writes a partial graph
    instead of losing the run to a hard timeout. The deadline is checked between documents (a single slow fetch can
    still overrun it), and ``stats["budget_exhausted"]`` is set when the budget cut the run short. No budget: pass through."""
    if not minutes:
        yield from docs
        return
    deadline = clock() + minutes * 60
    for doc in docs:
        yield doc
        if clock() >= deadline:
            if stats is not None:
                stats["budget_exhausted"] = True
            return

def document_features(text, stop, window=8):
    """Return unique nodes and edges per document; never cross line boundaries."""
    nodes, edges = set(), set()
    for line in text.lower().splitlines():
        words = re.findall(r"[a-z0-9]+", line)
        spans = []
        for start in range(len(words)):
            for length in range(1, min(3, len(words) - start) + 1):
                phrase = words[start:start + length]
                if any(len(w) < 3 or w in stop or w.isdigit() for w in phrase):
                    break
                term = " ".join(phrase)
                nodes.add(term)
                spans.append((start, start + length, term))
        for i, (start, end, left) in enumerate(spans):
            for j in range(i + 1, len(spans)):  # index, not a slice: no copy of the remaining spans per window
                other, finish, right = spans[j]
                if other >= end + window:
                    break
                if other >= end and left != right:
                    edges.add(tuple(sorted((left, right))))
    return nodes, edges


class Tally:
    """Per-(field, group) document counts, node document frequencies and edge document frequencies.

    Tallies add exactly: counting shards separately and summing their tallies equals counting everything at once,
    because document frequencies and group sizes are additive and thresholds (min_df) apply only at render time.
    """

    def __init__(self):
        self.sizes = Counter()
        self.nodes = defaultdict(Counter)
        self.edges = defaultdict(Counter)

    def add(self, key, nodes, edges):
        self.sizes[key] += 1
        self.nodes[key].update(nodes)
        self.edges[key].update(edges)

    def merge(self, other):
        for key, n in other.sizes.items():
            self.sizes[key] += n
            self.nodes[key].update(other.nodes[key])
            self.edges[key].update(other.edges[key])

    @property
    def documents(self):
        return sum(self.sizes.values())

    def dump(self, path):
        """Write one sorted JSON line per group: statistics only, no text and no per-document features."""
        with Path(path).open("w", encoding="utf-8") as f:
            for key in sorted(self.sizes):
                (sector, field), (subfield, source) = key
                f.write(json.dumps({"sector": sector, "field": field, "subfield": subfield, "source": source,
                                    "documents": self.sizes[key],
                                    "nodes": dict(sorted(self.nodes[key].items())),
                                    "edges": [[a, b, n] for (a, b), n in sorted(self.edges[key].items())]},
                                   ensure_ascii=False) + "\n")

    @classmethod
    def load(cls, *paths):
        tally = cls()
        for path in paths:
            with Path(path).open(encoding="utf-8") as f:
                for line in f:
                    row = json.loads(line)
                    key = ((row["sector"], row["field"]), (row["subfield"], row["source"]))
                    tally.sizes[key] += row["documents"]
                    tally.nodes[key].update(row["nodes"])
                    tally.edges[key].update({(a, b): n for a, b, n in row["edges"]})
        return tally


def tally_documents(documents, stop, provenance, window=8):
    """Count documents once each (exact-text deduplication) and write per-document provenance without text."""
    tally, seen = Tally(), set()
    for doc in documents:
        text = doc["text"]
        digest = hashlib.sha256(" ".join(text.split()).encode()).hexdigest()
        if digest in seen:
            continue
        seen.add(digest)
        nodes, edges = document_features(text, stop, window)
        tally.add(((doc["sector"], doc["field"]), (doc["subfield"], doc["source"])), nodes, edges)
        meta = {k: v for k, v in doc.items() if k != "text"}
        meta.update(content_sha256=digest, nodes=len(nodes), edges=len(edges))
        provenance.write(json.dumps(meta, ensure_ascii=False) + "\n")
    return tally


def write_graph(documents, output, stop, min_df=2, window=8):
    """Write per-field graphs and vectors; normalize sites/subfields equally.

    Source text never enters output. Retain per-document feature counts and
    provenance, not reconstructible token sequences. All observed document
    frequencies are counted once per document. Independent field spaces must
    not be compared by coordinate index.
    """
    if min_df < 1 or window < 1:
        raise ValueError("min_df and window must be positive")
    output = Path(output)
    with (output / "provenance.jsonl").open("w", encoding="utf-8") as provenance:
        tally = tally_documents(documents, stop, provenance, window)
    return render_graph(tally, output, min_df, window)


def write_shard(documents, output, stop, spec, topic, registry_sha256, sources, window=8):
    """Write one shard's exact counts, provenance and descriptor for merge_shards.py; returns its document count."""
    import shard
    index, total = shard.parse(spec)
    output = Path(output)
    with (output / "provenance.jsonl").open("w", encoding="utf-8") as provenance:
        tally = tally_documents(documents, stop, provenance, window)
    tally.dump(output / "counts.jsonl")
    (output / "shard.json").write_text(json.dumps({
        "index": index, "total": total, "topic": topic, "registry_sha256": registry_sha256, "window": window,
        "sources": sorted(sources), "documents": tally.documents}, indent=2), encoding="utf-8")
    return tally.documents


def render_graph(tally, output, min_df=2, window=8):
    """Turn a tally into per-field nodes, edges, sparse PPMI vectors and graph-manifest.json."""
    if min_df < 1 or window < 1:
        raise ValueError("min_df and window must be positive")
    output = Path(output)
    sizes, node_counts, edge_counts, count = tally.sizes, tally.nodes, tally.edges, tally.documents
    by_field = defaultdict(lambda: defaultdict(list))
    for field, group in sorted(sizes):
        by_field[field][group[0]].append(group)
    summaries = []
    for field, subs in sorted(by_field.items()):
        groups = [g for gs in subs.values() for g in gs]
        weights = {g: 1 / (len(subs) * len(subs[g[0]]) * sizes[field, g]) for g in groups}
        nd, ed = Counter(), Counter()
        nr, er = Counter(), Counter()
        for g in groups:
            for term, n in node_counts[field, g].items():
                nd[term] += n
                nr[term] += n * weights[g]
            for edge, n in edge_counts[field, g].items():
                ed[edge] += n
                er[edge] += n * weights[g]
        vocab = {term for term, n in nd.items() if n >= min_df}
        kept = {edge: n for edge, n in ed.items() if n >= min_df and all(t in vocab for t in edge)}
        # Distributional vectors use weighted graph adjacency as context mass.
        marginal = Counter()
        for (a, b), _ in kept.items():
            marginal[a] += er[a, b]
            marginal[b] += er[a, b]
        total = sum(marginal.values())
        vectors = defaultdict(dict)
        for a, b in kept:
            pmi = math.log(er[a, b] * total / (marginal[a] * marginal[b]))
            if pmi > 0:
                vectors[a][b] = pmi
                vectors[b][a] = pmi
        directory = output / ("--".join(field))
        if directory.resolve().parent != output.resolve():
            raise ValueError("Invalid field label")
        directory.mkdir(exist_ok=False)
        with (directory / "nodes.tsv").open("w", encoding="utf-8", newline="") as f:
            w = csv.writer(f, delimiter="\t")
            w.writerow(["term", "document_frequency", "balanced_rate"])
            w.writerows((t, nd[t], f"{nr[t]:.8f}") for t in sorted(vocab))
        with (directory / "edges.tsv").open("w", encoding="utf-8", newline="") as f:
            w = csv.writer(f, delimiter="\t")
            w.writerow(["left", "right", "document_frequency", "balanced_rate", "context_ppmi"])
            w.writerows((a, b, kept[a, b], f"{er[a,b]:.8f}", f"{vectors[a].get(b,0):.8f}") for a,b in sorted(kept))
        with (directory / "vectors.jsonl").open("w", encoding="utf-8") as f:
            for term in sorted(vocab):
                vector = vectors.get(term, {})
                norm = math.sqrt(sum(v*v for v in vector.values()))
                f.write(json.dumps({"term":term,"context":{k:round(v/norm,8) for k,v in sorted(vector.items())} if norm else {}})+"\n")
        summaries.append({"sector":field[0],"field":field[1],"documents":sum(sizes[field,g] for g in groups),
                          "nodes":len(vocab),"edges":len(kept),"nonempty_vectors":sum(bool(v) for v in vectors.values())})
    summary = {"documents":count,"fields":summaries,"min_df":min_df,"window":window,
               "vector_method":"L2-normalized sparse positive-PMI weighted context adjacency",
               "raw_text_retained":False}
    (output / "graph-manifest.json").write_text(json.dumps(summary,indent=2)+"\n",encoding="utf-8")
    return summary


def json_documents(paths):
    """Read previously acquired document records without copying their text."""
    for path in paths:
        with path.open(encoding="utf-8") as f:
            for line in f:
                if line.strip():
                    yield json.loads(line)


def title_documents(paths, hierarchy):
    """Adapt existing three-column bibliographic and catalog title collections."""
    mapping = {}
    for path in hierarchy:
        with path.open(encoding="utf-8", newline="") as f:
            for row in csv.DictReader(f, delimiter="\t"):
                if row["domain_id"] in mapping:
                    raise ValueError("Duplicate domain ID")
                mapping[row["domain_id"]] = row
    for path in paths:
        with path.open(encoding="utf-8", newline="") as f:
            for id_, domain, title in csv.reader(f, delimiter="\t", quoting=csv.QUOTE_NONE):  # titles hold literal quotation marks
                r = mapping[domain]
                yield {"id":id_,"sector":r["sector"],"field":r["field"],"subfield":r["subfield"],
                       "source":path.name,"domain":domain,"record_kind":r["record_kind"],"text":title}


def main():
    from archive_collect import STOP
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("inputs", nargs="+", type=Path)
    p.add_argument("--hierarchy", action="append", type=Path, default=[])
    p.add_argument("--output", required=True, type=Path)
    p.add_argument("--min-df", type=int, default=2)
    args = p.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    docs = title_documents(args.inputs,args.hierarchy) if args.hierarchy else json_documents(args.inputs)
    result = write_graph(docs,args.output,STOP,args.min_df)
    if not result["documents"]:
        raise SystemExit("No documents processed")


if __name__ == "__main__":
    main()
