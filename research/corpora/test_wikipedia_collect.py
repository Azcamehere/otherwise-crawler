import argparse
import json
import pathlib
import tempfile
import unittest

import wikipedia_collect as wc

def row(pid, title, ns=0):
    return {"pageid": pid, "ns": ns, "title": title}

def fake(tree):
    """tree: {(category, type): [pages...]} served 2 rows per call with cmcontinue; records calls."""
    calls = []
    def fetch(params):
        calls.append(dict(params))
        cat = params["cmtitle"][9:]
        rows = tree.get((cat, params["cmtype"]), [])
        start = int(params.get("cmcontinue", 0))
        chunk = rows[start:start + 2]
        data = {"query": {"categorymembers": chunk}}
        if start + 2 < len(rows):
            data["continue"] = {"cmcontinue": str(start + 2)}
        return data
    fetch.calls = calls
    return fetch

class WikipediaTests(unittest.TestCase):
    def test_pagination_with_cmcontinue(self):
        f = fake({("A", "page"): [row(i, f"Item {i}") for i in range(1, 6)]})
        got = list(wc.crawl_seed("A", 10, 0, f, set()))
        self.assertEqual(5, len(got))
        self.assertEqual(3, len(f.calls))
        self.assertEqual("2", f.calls[1]["cmcontinue"])
        self.assertEqual("5", f.calls[0]["maxlag"])

    def test_per_category_limit(self):
        f = fake({("A", "page"): [row(i, f"Item {i}") for i in range(1, 9)]})
        self.assertEqual(3, len(list(wc.crawl_seed("A", 3, 0, f, set()))))

    def test_depth_limit(self):
        tree = {("A", "page"): [row(1, "One")], ("A", "subcat"): [row(100, "Category:B", 14)],
                ("B", "page"): [row(2, "Two")], ("B", "subcat"): [row(101, "Category:C", 14)],
                ("C", "page"): [row(3, "Three")]}
        titles = lambda d: [r["title"] for _, r in wc.crawl_seed("A", 5, d, fake(tree), set())]
        self.assertEqual(["One"], titles(0))
        self.assertEqual(["One", "Two"], titles(1))
        self.assertEqual(["One", "Two", "Three"], titles(2))
        with self.assertRaises(ValueError):
            titles(3)

    def test_dedupe_by_pageid_and_category_cycles(self):
        tree = {("A", "page"): [row(1, "One"), row(1, "One again")], ("A", "subcat"): [row(9, "Category:A", 14)]}
        got = list(wc.crawl_seed("A", 5, 2, fake(tree), set()))
        self.assertEqual([1], [r["pageid"] for _, r in got])

    def test_bad_titles_filtered(self):
        bad = ["List of things", "Talk:Foo", "Mercury (disambiguation)", "1999", "", "Outline of x"]
        rows = [row(i, t) for i, t in enumerate(bad, 10)] + [row(1, "  Good   Title ")]
        got = [r["title"] for _, r in wc.crawl_seed("A", 5, 0, fake({("A", "page"): rows}), set())]
        self.assertEqual(["Good Title"], got)

    def test_collect_records_shape_and_cross_seed_dedupe(self):
        table = [wc._t("science", "physics", "general_physics", "A", "B")]
        f = fake({("A", "page"): [row(1, "One"), row(2, "Two")], ("B", "page"): [row(2, "Two"), row(3, "Three")]})
        recs, stats = wc.collect("physics", 5, 0, f, table=table)
        self.assertEqual(["wp1", "wp2", "wp3"], [r["id"] for r in recs])
        r = recs[0]
        self.assertEqual("wikipedia_title", r["record_kind"])
        self.assertEqual("One", r["text"])
        self.assertEqual("general_physics", r["collection_subfield"]["subfield"])
        self.assertEqual({"A": {"kept": 2}, "B": {"kept": 1}}, stats)

    def test_unknown_topic(self):
        with self.assertRaises(ValueError):
            wc.select_seeds("nonsense")

    def test_shards_partition_seeds(self):
        table = [wc._t("science", "physics", "general_physics", "A", "B", "C", "D")]
        f = fake({(c, "page"): [row(ord(c), f"T {c}")] for c in "ABCD"})
        ids = []
        for spec in ("1/2", "2/2"):
            recs, _ = wc.collect("physics", 5, 0, f, spec, table)
            ids += [r["id"] for r in recs]
        self.assertEqual(sorted(f"wp{ord(c)}" for c in "ABCD"), sorted(ids))

    def args(self, out):
        return argparse.Namespace(topic="invention", per_category=2, depth=0, shard=None, seed=1, output=out)

    def test_manifest_complete_and_output_refuses_overwrite(self):
        with tempfile.TemporaryDirectory() as d:
            out = pathlib.Path(d) / "new"
            f = lambda params: {"query": {"categorymembers": [row(abs(hash(params["cmtitle"])) % 10**6, "T " + params["cmtitle"])]}}
            wc.run(self.args(out), f)
            manifest = json.loads((out / "manifest.json").read_text())
            self.assertEqual("complete", manifest["status"])
            lines = (out / "works.jsonl").read_text().splitlines()
            self.assertEqual(manifest["records"], len(lines))
            self.assertEqual({".json", ".jsonl"}, {p.suffix for p in out.iterdir()})
            with self.assertRaises(FileExistsError):
                wc.run(self.args(out), f)

    def test_retry_on_429_then_success(self):
        import io, urllib.error
        sleeps, attempts = [], []
        class Resp(io.BytesIO):
            def __enter__(self): return self
            def __exit__(self, *a): pass
        def urlopen(req, timeout):
            attempts.append(req.get_header("User-agent"))
            if len(attempts) == 1:
                raise urllib.error.HTTPError(req.full_url, 429, "x", {"Retry-After": "3"}, None)
            return Resp(b'{"query": {"categorymembers": []}}')
        fetch = wc.make_fetch(0, sleeps.append, urlopen)
        self.assertEqual({"query": {"categorymembers": []}}, fetch({"action": "query"}))
        self.assertEqual(2, len(attempts))
        self.assertIn(3.0, sleeps)
        self.assertIn("otherwise-research-crawler", attempts[0])

class TransientNetworkTests(unittest.TestCase):
    """Regression: only HTTPError was retried, so a timeout or truncated response aborted the whole run."""

    def test_timeout_and_truncated_body_are_retried(self):
        import http.client
        import io
        import json as _json
        import urllib.error
        calls = []

        def urlopen(request, timeout):
            calls.append(1)
            if len(calls) == 1:
                raise urllib.error.URLError("timed out")
            if len(calls) == 2:
                raise http.client.IncompleteRead(b"")
            return io.BytesIO(_json.dumps({"query": {}}).encode())

        fetch = wc.make_fetch(delay=0, sleep=lambda s: None, urlopen=urlopen)
        self.assertEqual(fetch({"action": "query"}), {"query": {}})
        self.assertEqual(len(calls), 3)


class AiSeedTests(unittest.TestCase):
    def test_ai_sector_covers_every_field(self):
        fields = {s["field"] for s in wc.select_seeds("ai")}
        self.assertEqual(fields, {"llm", "neural_nets", "computer_vision", "agents_orchestration", "prompting", "safety_alignment",
                                  "hypothetical", "research_experimental", "models_available", "robotics", "automation",
                                  "fiction", "nonfiction"})
        self.assertTrue(all(s["categories"] for s in wc.select_seeds("ai")))


if __name__ == "__main__":
    unittest.main()
