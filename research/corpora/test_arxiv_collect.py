import io
import json
import tempfile
import unittest
from pathlib import Path
from urllib.error import HTTPError

import arxiv_collect as ax

FEED = """<?xml version="1.0"?>
<feed xmlns="http://www.w3.org/2005/Atom" xmlns:arxiv="http://arxiv.org/schemas/atom">
<entry><id>http://arxiv.org/abs/2601.00001v2</id><published>2026-01-02T00:00:00Z</published>
<title>  A   study of
 robots </title><summary>%s</summary><arxiv:primary_category term="cs.RO"/><arxiv:doi>10.1/x</arxiv:doi></entry>
<entry><id>http://arxiv.org/api/errors#bad</id><title>Error</title><summary>bad</summary></entry>
</feed>""" % ("word " * 30)

def entry(i, words=30):
    return {"id": f"2601.{i:05d}", "title": f"Title {i}", "summary": "robot arm control " * words,
            "published": "2026-01-02", "doi": "", "category": "cs.RO"}


def pager(per_field_entries):
    def get_page(field, start, size):
        return per_field_entries[field][start:start + size]
    return get_page


class ParseTests(unittest.TestCase):
    def test_parse_feed_strips_version_and_skips_error_entries(self):
        rows = ax.parse_feed(FEED.encode())
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["id"], "2601.00001")
        self.assertEqual(rows[0]["title"], "A study of robots")
        self.assertEqual((rows[0]["category"], rows[0]["doi"], rows[0]["published"]), ("cs.RO", "10.1/x", "2026-01-02"))

    def test_every_field_has_a_query_and_digest_is_stable(self):
        self.assertTrue(all(ax.FIELD_QUERIES.values()))
        self.assertEqual(ax.registry_sha256(), ax.registry_sha256())
        self.assertEqual(ax.select_fields("robotics"), ["robotics"])
        self.assertEqual(ax.select_fields("ai"), sorted(ax.FIELD_QUERIES))
        with self.assertRaises(ValueError):
            ax.select_fields("fiction")


class CollectTests(unittest.TestCase):
    def test_per_field_bound_dedupe_and_short_skip(self):
        pages = {"robotics": [entry(1), entry(2), entry(2), {**entry(3), "summary": "short"}, entry(4)]}
        stats = {}
        docs = list(ax.collect(["robotics"], pager(pages), 4, stats=stats, page_size=2))
        # candidates: 1, 2, (dup skipped), 3 (short), 4 -> bound of 4 distinct reached after 4
        self.assertEqual([d["id"] for d in docs], ["2601.00001", "2601.00002", "2601.00004"])
        self.assertEqual(stats["skipped_duplicate"], 1)
        self.assertEqual(stats["skipped_short"], 1)
        self.assertEqual(docs[0]["sector"], "ai")
        self.assertEqual(docs[0]["url"], "https://arxiv.org/abs/2601.00001")

    def test_shards_are_disjoint_and_cover_the_run(self):
        pages = {"llm": [entry(i) for i in range(1, 21)]}
        whole = {d["id"] for d in ax.collect(["llm"], pager(pages), 20)}
        parts = [{d["id"] for d in ax.collect(["llm"], pager(pages), 20, shard=f"{i}/3")} for i in (1, 2, 3)]
        self.assertEqual(set().union(*parts), whole)
        self.assertEqual(sum(len(p) for p in parts), len(whole))

    def test_search_failure_is_recorded_not_raised(self):
        def boom(field, start, size):
            raise ValueError("503")
        failures = []
        self.assertEqual(list(ax.collect(["llm"], boom, 5, failures=failures)), [])
        self.assertEqual(failures[0]["field"], "llm")


class ClientTests(unittest.TestCase):
    def test_retries_429_with_backoff(self):
        calls, waits = [], []

        def opener(req, timeout=0):
            calls.append(req)
            if len(calls) == 1:
                raise HTTPError(req.full_url, 429, "slow", {"Retry-After": "7"}, None)
            return io.BytesIO(b"ok")
        client = ax.Client(delay=0, sleep=waits.append, opener=opener)
        self.assertEqual(client.get({"search_query": "cat:cs.RO"}), b"ok")
        self.assertEqual(len(calls), 2)
        self.assertIn(10.0, waits)


class OutputTests(unittest.TestCase):
    def test_no_abstract_text_reaches_disk(self):
        from archive_collect import STOP
        from corpus_graph import write_graph
        pages = {"robotics": [entry(i) for i in range(1, 8)]}
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "o"
            out.mkdir()
            count = write_graph(ax.collect(["robotics"], pager(pages), 7), out, STOP, 1)["documents"]
            self.assertEqual(count, 7)
            suffixes = set()
            for path in out.rglob("*"):
                if path.is_file():
                    suffixes.add(path.suffix)
                    self.assertNotIn("robot arm control robot arm control", path.read_text(encoding="utf-8"), path.name)  # the abstract itself
            self.assertLessEqual(suffixes, {".tsv", ".json", ".jsonl"})
            rows = [json.loads(l) for l in (out / "provenance.jsonl").read_text().splitlines()]
            self.assertEqual(rows[0]["source"], "arxiv_api")


if __name__ == "__main__":
    unittest.main()
