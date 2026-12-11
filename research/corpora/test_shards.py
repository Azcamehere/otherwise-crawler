import json
import tempfile
import unittest
from pathlib import Path

import shard
from archive_collect import STOP
from corpus_graph import Tally, write_graph
from merge_shards import find_shards, merge
from wayback_collect import write_shard


def doc(source, text, subfield="quantum", url=None):
    url = url or f"https://{source}/p/{abs(hash(text)) % 10**6}"
    return {"id": "x", "url": url, "warc_id": "w:" + url, "sector": "science", "field": "physics",
            "subfield": subfield, "source": source, "text": text}


CORPUS = [doc("a.org/s", "quantum wave function collapse measurement\nentangled photon pair detection"),
          doc("a.org/s", "quantum wave function interference pattern\nentangled photon source design"),
          doc("b.org/s", "quantum field theory renormalization\nwave function measurement problem", "field"),
          doc("b.org/s", "quantum field theory gauge symmetry\nwave function collapse debate", "field"),
          doc("c.org/s", "photon pair detection efficiency\nentangled photon source quantum", "optics")]


class Args:
    def __init__(self, output, spec):
        self.output, self.shard, self.topic = output, spec, "physics"


def run_shard(root, spec, docs, keys):
    out = Path(root) / spec.replace("/", "of")
    out.mkdir()
    write_shard(iter(docs), Args(out, spec), [dict(host=k, path="") for k in keys], "reg")
    return out


class PartitionTests(unittest.TestCase):
    def test_every_key_has_exactly_one_owner(self):
        keys = [f"host{i}.org/path" for i in range(200)]
        owners = [[k for k in keys if shard.owns(k, i, 7)] for i in range(1, 8)]
        self.assertEqual(sorted(sum(owners, [])), sorted(keys))
        self.assertTrue(all(owners))

    def test_select_keeps_order_and_none_means_all(self):
        keys = ["b", "a", "c"]
        self.assertEqual(shard.select(keys, None), keys)
        self.assertEqual([k for k in keys if k in shard.select(keys, "1/1")], keys)

    def test_bad_specs(self):
        for spec in ("0/3", "4/3", "x", "1/0", "1/300", "1-3"):
            with self.assertRaises(ValueError):
                shard.parse(spec)


class MergeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def sharded(self):
        parts = {"1/2": CORPUS[:2], "2/2": CORPUS[2:]}
        keys = {"1/2": ["a.org/s"], "2/2": ["b.org/s", "c.org/s"]}
        return [run_shard(self.root, spec, docs, keys[spec]) for spec, docs in parts.items()]

    def test_merge_equals_single_run(self):
        single = self.root / "single"
        single.mkdir()
        write_graph(iter(CORPUS), single, STOP)
        merged = self.root / "merged"
        summary = merge(self.sharded(), merged)
        self.assertEqual(summary["cross_shard_duplicates"], 0)
        for field in ("science--physics",):
            for name in ("nodes.tsv", "edges.tsv", "vectors.jsonl"):
                self.assertEqual((merged / field / name).read_text(), (single / field / name).read_text(), name)
        self.assertEqual(summary["documents"], 5)
        self.assertGreater(len((merged / "science--physics" / "edges.tsv").read_text().splitlines()), 3)

    def test_find_shards_from_parent_directory_and_order_independence(self):
        shards = self.sharded()
        self.assertEqual(find_shards([self.root]), sorted(shards))
        a, b = self.root / "a", self.root / "b"
        merge(shards, a)
        merge(list(reversed(shards)), b)
        self.assertEqual((a / "science--physics" / "edges.tsv").read_text(), (b / "science--physics" / "edges.tsv").read_text())

    def test_refuses_missing_shard_unless_allowed(self):
        first = self.sharded()[0]
        with self.assertRaisesRegex(ValueError, "missing \\[2\\]"):
            merge([first], self.root / "x")
        self.assertEqual(merge([first], self.root / "y", allow_partial=True)["shards"], [1])

    def test_refuses_overlapping_sources_and_captures(self):
        first = run_shard(self.root, "1/2", CORPUS[:2], ["a.org/s"])
        second = run_shard(self.root, "2/2", CORPUS[2:], ["a.org/s"])
        with self.assertRaisesRegex(ValueError, "overlap"):
            merge([first, second], self.root / "o1")
        other = self.root / "other"
        other.mkdir()
        write_shard(iter(CORPUS[:2]), Args(other, "2/2"), [dict(host="z.org/s", path="")], "reg")
        with self.assertRaisesRegex(ValueError, "capture"):
            merge([first, other], self.root / "o2")

    def test_refuses_mixed_registry(self):
        first = run_shard(self.root, "1/2", CORPUS[:2], ["a.org/s"])
        second = run_shard(self.root, "2/2", CORPUS[2:], ["b.org/s"])
        info = json.loads((second / "shard.json").read_text())
        info["registry_sha256"] = "different"
        (second / "shard.json").write_text(json.dumps(info))
        with self.assertRaisesRegex(ValueError, "registry_sha256"):
            merge([first, second], self.root / "m")

    def test_cross_shard_duplicate_text_is_reported(self):
        twin = doc("b.org/s", CORPUS[0]["text"], "field", url="https://b.org/s/mirror")
        first = run_shard(self.root, "1/2", CORPUS[:2], ["a.org/s"])
        second = run_shard(self.root, "2/2", [twin] + CORPUS[2:4], ["b.org/s"])
        summary = merge([first, second], self.root / "d")
        self.assertEqual(summary["cross_shard_duplicates"], 1)
        lines = (self.root / "d" / "provenance.jsonl").read_text().splitlines()
        flagged = [json.loads(l) for l in lines if "duplicate_of_shard" in l]
        self.assertEqual(flagged[0]["duplicate_of_shard"], 1)

    def test_empty_shard_merges_and_all_empty_fails(self):
        empty = run_shard(self.root, "2/2", [], [])
        self.assertEqual(json.loads((empty / "shard.json").read_text())["documents"], 0)
        first = run_shard(self.root, "1/2", CORPUS, ["a.org/s"])
        self.assertEqual(merge([first, empty], self.root / "ok")["documents"], 5)
        lone = Path(self.tmp.name) / "lone"
        lone.mkdir()
        e1 = run_shard(lone, "1/2", [], [])
        e2 = run_shard(lone, "2/2", [], [])
        with self.assertRaisesRegex(ValueError, "No documents"):
            merge([e1, e2], self.root / "none")

    def test_shard_files_hold_no_text(self):
        for directory in self.sharded():
            blob = "".join(p.read_text() for p in directory.iterdir())
            self.assertNotIn("entangled photon pair detection", blob)

    def test_tally_roundtrip(self):
        t = Tally()
        t.add((("s", "f"), ("sub", "src")), {"a", "b"}, {("a", "b")})
        path = self.root / "t.jsonl"
        t.dump(path)
        u = Tally.load(path, path)
        self.assertEqual(u.sizes[(("s", "f"), ("sub", "src"))], 2)
        self.assertEqual(u.edges[(("s", "f"), ("sub", "src"))][("a", "b")], 2)


if __name__ == "__main__":
    unittest.main()
