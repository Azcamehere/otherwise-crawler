import json
import tempfile
import unittest
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from urllib.error import HTTPError

import wikipedia_collect as wc
import wikipedia_fulltext as wf

SENTINEL = "zanzibar quokka sentinel phrase sentence"  # five words: longer than any graph node (max trigram)
STOP = {"the", "and", "for", "with"}
TABLE = [wc._t("science", "physics", "general_physics", "Physics")]


def body(i):
    return (SENTINEL + " alpha%d " % i) + " ".join("quantum field theory particle%d energy" % (j % 7) for j in range(80))


class FakeWiki:
    """Fake MediaWiki: one category with `n` pages; records every extracts request."""
    def __init__(self, n=45, text=body):
        self.n, self.text, self.batches = n, text, []

    def __call__(self, params):
        if params.get("list") == "categorymembers":
            if params["cmtype"] == "subcat":
                return {"query": {"categorymembers": []}}
            return {"query": {"categorymembers": [{"pageid": i, "title": "Article %d" % i} for i in range(1, self.n + 1)]}}
        ids = [int(x) for x in params["pageids"].split("|")]
        self.batches.append(ids)
        return {"query": {"pages": [{"pageid": i, "title": "Article %d" % i, "lastrevid": 1000 + i,
                                     "fullurl": "https://en.wikipedia.org/wiki/Article_%d" % i,
                                     "extract": self.text(i)} for i in ids]}}


def args(output, **kw):
    base = dict(topic="physics", output=Path(output), per_category=100, depth=0, max_articles=1000, max_chars=wf.MAX_CHARS,
                min_df=1, shard=None)
    base.update(kw)
    return SimpleNamespace(**base)


def run(output, fake, **kw):
    orig = wc.SEEDS
    wc.SEEDS[:] = TABLE
    try:
        return wf.run(args(output, **kw), fake, STOP)
    finally:
        wc.SEEDS[:] = orig


class WikipediaFulltextTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.out = Path(self.tmp.name) / "out"

    def test_batches_of_twenty(self):
        fake = FakeWiki(45)
        self.assertEqual(run(self.out, fake), 45)
        self.assertEqual([len(b) for b in fake.batches], [20, 20, 5])
        with self.assertRaises(ValueError):
            wf.fetch_batch([{"pageid": i} for i in range(21)], fake)

    def test_text_never_written_and_only_graph_files(self):
        run(self.out, FakeWiki(30))
        files = [p for p in self.out.rglob("*") if p.is_file()]
        self.assertTrue(files)
        for p in files:
            self.assertIn(p.suffix, {".tsv", ".json", ".jsonl"}, p)
            self.assertNotIn(SENTINEL, p.read_text(encoding="utf-8"), p)
        manifest = json.loads((self.out / "graph-manifest.json").read_text())
        self.assertFalse(manifest["raw_text_retained"])

    def test_provenance_fields_and_license(self):
        run(self.out, FakeWiki(3))
        rows = [json.loads(l) for l in (self.out / "provenance.jsonl").read_text().splitlines()]
        self.assertEqual(len(rows), 3)
        r = rows[0]
        self.assertEqual(r["rights"], "CC BY-SA 4.0 (Wikipedia contributors); attribution by URL")
        self.assertEqual((r["title"], r["pageid"], r["revid"], r["url"]),
                         ("Article 1", 1, 1001, "https://en.wikipedia.org/wiki/Article_1"))
        self.assertNotIn("text", r)
        manifest = json.loads((self.out / "manifest.json").read_text())
        self.assertEqual((manifest["status"], manifest["raw_text_retained"]), ("complete", False))

    def test_size_cap(self):
        docs = list(wf.documents([{"id": "wp1", "pageid": 1, "title": "A", "sector": "s", "field": "f", "subfield": "u"}],
                                 FakeWiki(1, text=lambda i: "word " * 100_000), max_chars=5000))
        self.assertEqual(len(docs[0]["text"]), 5000)

    def test_429_retry_honours_retry_after(self):
        calls, sleeps = [], []
        def urlopen(request, timeout):
            calls.append(request.full_url)
            if len(calls) == 1:
                raise HTTPError(request.full_url, 429, "slow", {"Retry-After": "7"}, BytesIO(b""))
            return BytesIO(json.dumps({"query": {"pages": [{"pageid": 1, "lastrevid": 5, "extract": "x"}]}}).encode())
        fetch = wc.make_fetch(0, sleep=sleeps.append, urlopen=urlopen)
        got = wf.fetch_batch([{"pageid": 1}], fetch)
        self.assertEqual(len(calls), 2)
        self.assertIn(7, sleeps)
        self.assertIn("maxlag=5", calls[0])
        self.assertIn("explaintext=1", calls[0])
        self.assertEqual(got[1][1], 5)

    def test_continue_collects_remaining_extracts(self):
        pages = {1: "one", 2: "two"}
        def fetch(params):
            if "excontinue" not in params:
                return {"query": {"pages": [{"pageid": 1, "extract": "one"}, {"pageid": 2}]}, "continue": {"excontinue": 1}}
            return {"query": {"pages": [{"pageid": 2, "extract": "two"}]}}
        got = wf.fetch_batch([{"pageid": 1}, {"pageid": 2}], fetch)
        self.assertEqual({k: v[0] for k, v in got.items()}, pages)

    def test_shard_partition_disjoint_and_complete(self):
        seen = []
        for i in (1, 2, 3):
            out = Path(self.tmp.name) / ("s%d" % i)
            run(out, FakeWiki(40), shard="%d/3" % i)
            info = json.loads((out / "shard.json").read_text())
            self.assertEqual((info["index"], info["total"], info["topic"]), (i, 3, "physics"))
            self.assertEqual(info["documents"], len(info["sources"]))
            seen += info["sources"]
            self.assertTrue((out / "counts.jsonl").is_file())
        self.assertEqual(len(seen), len(set(seen)))
        self.assertEqual(set(seen), {"wp%d" % i for i in range(1, 41)})

    def test_merge_shards_accepts_output(self):
        import merge_shards
        dirs = []
        for i in (1, 2):
            out = Path(self.tmp.name) / ("s%d" % i)
            run(out, FakeWiki(30), shard="%d/2" % i)
            dirs.append(out)
        summary = merge_shards.merge(dirs, Path(self.tmp.name) / "merged", min_df=1)
        self.assertEqual(summary["documents"], 30)

    def test_refuses_existing_output(self):
        self.out.mkdir()
        with self.assertRaises(FileExistsError):
            run(self.out, FakeWiki(2))

    def test_max_articles(self):
        fake = FakeWiki(45)
        self.assertEqual(run(self.out, fake, max_articles=7), 7)


if __name__ == "__main__":
    unittest.main()
