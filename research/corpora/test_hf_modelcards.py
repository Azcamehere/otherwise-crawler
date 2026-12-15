import io
import json
import tempfile
import unittest
from pathlib import Path
from urllib.error import HTTPError

import hf_modelcards as hf

CARD = "---\nlanguage: en\nlicense: apache-2.0\ntags:\n- x\n---\n# Model\n" + "A robust language model for tasks. " * 30 + \
    "\n```python\nhidden_code_block()\n```\nSee https://example.org/page for <b>details</b>.\n"


def lister(per):
    return lambda task: per.get(task, [])


def models(*ids):
    return [{"id": i, "downloads": 10, "likes": 1} for i in ids]


class SplitTests(unittest.TestCase):
    def test_front_matter_licence_and_cleaning(self):
        licence, text = hf.split_card(CARD)
        self.assertEqual(licence, "apache-2.0")
        for gone in ("language: en", "hidden_code_block", "https://", "<b>"):
            self.assertNotIn(gone, text)
        self.assertIn("language model", text)

    def test_card_without_front_matter(self):
        licence, text = hf.split_card("# Title\nSome words here.")
        self.assertEqual((licence, text), ("", "Title Some words here."))


class CollectTests(unittest.TestCase):
    def run_collect(self, per, cards, **kw):
        stats, failures = {}, []
        docs = list(hf.collect(list(per), lister(per), lambda i: cards[i](), kw.pop("per_task", 10), stats=stats,
                               failures=failures, **kw))
        return docs, stats, failures

    def test_yields_cards_and_skips_missing_short_and_duplicates(self):
        def gone():
            raise HTTPError("u", 404, "nf", {}, None)
        per = {"text-generation": models("a/one", "a/two", "a/gone"), "robotics": models("a/one", "b/short")}
        cards = {"a/one": lambda: CARD, "a/two": lambda: CARD, "a/gone": gone, "b/short": lambda: "tiny card"}
        docs, stats, failures = self.run_collect(per, cards)
        self.assertEqual([d["id"] for d in docs], ["a/one", "a/two"])
        self.assertEqual((stats["skipped_no_card"], stats["skipped_short"], stats["skipped_duplicate"]), (1, 1, 1))
        self.assertEqual(failures, [])
        self.assertEqual((docs[0]["sector"], docs[0]["field"], docs[0]["subfield"]), ("ai", "models_available", "text_generation"))
        self.assertEqual(docs[0]["license"], "apache-2.0")

    def test_server_error_on_a_card_is_a_failure(self):
        def boom():
            raise HTTPError("u", 500, "bad", {}, None)
        _, _, failures = self.run_collect({"robotics": models("a/x")}, {"a/x": boom})
        self.assertEqual(failures[0]["id"], "a/x")

    def test_listing_failure_is_recorded(self):
        def bad(task):
            raise ValueError("503")
        failures = []
        self.assertEqual(list(hf.collect(["robotics"], bad, lambda i: CARD, 5, failures=failures)), [])
        self.assertEqual(failures[0]["task"], "robotics")

    def test_per_task_bound(self):
        per = {"robotics": models(*[f"o/m{i}" for i in range(8)])}
        docs, _, _ = self.run_collect(per, {f"o/m{i}": (lambda: CARD) for i in range(8)}, per_task=3)
        self.assertEqual(len(docs), 3)

    def test_shards_are_disjoint_and_cover_the_run(self):
        ids = [f"o/m{i}" for i in range(20)]
        per = {"robotics": models(*ids)}
        cards = {i: (lambda: CARD) for i in ids}
        whole = {d["id"] for d in self.run_collect(per, cards)[0]}
        parts = [{d["id"] for d in self.run_collect(per, cards, shard=f"{n}/3")[0]} for n in (1, 2, 3)]
        self.assertEqual(set().union(*parts), whole)
        self.assertEqual(sum(len(p) for p in parts), len(whole))


class ClientTests(unittest.TestCase):
    def test_retries_5xx_then_returns_bounded_body(self):
        calls, waits = [], []

        def opener(req, timeout=0):
            calls.append(1)
            if len(calls) == 1:
                raise HTTPError(req.full_url, 503, "x", {}, None)
            return io.BytesIO(b"x" * 100)
        client = hf.Client(delay=0, sleep=waits.append, opener=opener)
        self.assertEqual(client.get("https://example.org/x", 10), b"x" * 10)
        self.assertEqual(len(calls), 2)


class OutputTests(unittest.TestCase):
    def test_no_card_text_reaches_disk(self):
        from archive_collect import STOP
        from corpus_graph import write_graph
        ids = [f"o/m{i}" for i in range(6)]
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "o"
            out.mkdir()
            docs = hf.collect(["robotics"], lister({"robotics": models(*ids)}), lambda i: CARD + f" distinct {i} words appear here", 6)
            self.assertEqual(write_graph(docs, out, STOP, 1)["documents"], 6)
            for path in out.rglob("*"):
                if path.is_file():
                    self.assertLessEqual({path.suffix}, {".tsv", ".json", ".jsonl"})
                    self.assertNotIn("A robust language model for tasks. A robust", path.read_text(encoding="utf-8"), path.name)
            rows = [json.loads(l) for l in (out / "provenance.jsonl").read_text().splitlines()]
            self.assertEqual(rows[0]["source"], "huggingface_hub")


if __name__ == "__main__":
    unittest.main()
