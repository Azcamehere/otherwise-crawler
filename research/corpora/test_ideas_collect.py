import gzip
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import ideas_collect as ic
from merge_shards import merge

LINE = "alpha beta gamma delta epsilon zeta eta theta iota kappa"


class Resp(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class Args:
    min_score, pages, delay, batch, items = 1, 2, 0, 12, 100


class IdeaTests(unittest.TestCase):
    def test_batches_group_by_subfield_and_drop_stubs(self):
        items = [("a", "x")] * 5 + [("b", "y")] + [("a", "z")] * 2
        out = list(ic.batches(items, 3))
        self.assertEqual([s for s, _ in out], ["a", "a"])  # b has one item, below max(2, size // 2)
        self.assertEqual(len(out[0][1].splitlines()), 3)

    def test_document_needs_enough_words(self):
        self.assertIsNone(ic.document("r", "u", 0, "f", "s", "short", ""))
        doc = ic.document("r", "u", 0, "f", "s", " ".join([LINE] * 11), "")
        self.assertEqual(doc["warc_id"], "r/u/0")
        self.assertEqual(doc["sector"], "invention")

    def test_kickstarter_lines(self):
        rows = [{"data": {"name": f"Thing {i}", "blurb": LINE, "category": "{'id': 1, 'name': 'Tabletop Games'}"}} for i in range(3)]
        rows.append({"nodata": 1})
        raw = gzip.compress("\n".join(json.dumps(r) for r in rows).encode() + b"\nnot json\n")
        items = list(ic.kickstarter_items("https://x/k.json.gz", lambda r, timeout=0: Resp(raw)))
        self.assertEqual(len(items), 3)
        self.assertEqual(items[0][0], "kickstarter_tabletop_games")
        self.assertEqual(len(list(ic.kickstarter_items("https://x/k.json.gz", lambda r, timeout=0: Resp(raw), cap=2))), 2)

    def test_hackernews_stops_at_last_page(self):
        calls = []

        def opener(request, timeout=0):
            calls.append(request.full_url)
            return Resp(json.dumps({"hits": [{"title": "Show HN: a <b>thing</b>", "story_text": None}], "nbPages": 1}).encode())

        items = list(ic.hackernews_items("diy", 20, 5, opener, delay=0))
        self.assertEqual(len(calls), 1)
        self.assertEqual(items, [("hacker_news", "Show HN: a thing")])

    def test_reddit_filters_removed_and_pages_backwards(self):
        pages = [{"data": [{"title": "t1", "selftext": "[removed]", "score": 5, "created_utc": 200},
                           {"title": "low", "selftext": "x", "score": 0, "created_utc": 150}]},
                 {"data": []}]
        seen = []

        def opener(request, timeout=0):
            seen.append(request.full_url)
            return Resp(json.dumps(pages.pop(0)).encode())

        items = list(ic.reddit_items("DIY", 1, 3, opener, delay=0))
        self.assertEqual(items, [("reddit", "t1.")])
        self.assertIn("before=150", seen[1])

    def test_rss_and_atom(self):
        feed = (b"<rss><channel><item><title>One</title><description>&lt;p&gt;Body&lt;/p&gt;</description></item></channel></rss>")
        self.assertEqual(list(ic.rss_items("https://x/f", lambda r, timeout=0: Resp(feed), delay=0)), [("feeds", "One Body")])
        atom = b'<feed xmlns="http://www.w3.org/2005/Atom"><entry><title>A</title><summary>S</summary></entry></feed>'
        self.assertEqual(list(ic.rss_items("https://x/f", lambda r, timeout=0: Resp(atom), delay=0)), [("feeds", "A S")])

    def test_stackexchange_questions_only(self):
        xml = b'<posts><row PostTypeId="1" Title="How to?" Body="&lt;p&gt;Fix a sink&lt;/p&gt;"/><row PostTypeId="2" Body="answer"/></posts>'
        self.assertEqual(list(ic.stackexchange_items(xml)), [("q_and_a", "How to?. Fix a sink")])

    def test_atom_xhtml_content_keeps_nested_text(self):
        atom = (b'<feed xmlns="http://www.w3.org/2005/Atom" xmlns:h="http://www.w3.org/1999/xhtml"><entry><title>T</title>'
                b'<content type="xhtml"><h:div><h:p>Nested</h:p> <h:p>words</h:p></h:div></content></entry></feed>')
        self.assertEqual(list(ic.rss_items("https://x/f", lambda r, timeout=0: Resp(atom), delay=0)), [("feeds", "T Nested words")])

    def test_stackexchange_streams_from_a_path_and_frees_rows(self):
        import tempfile
        from pathlib import Path
        rows = "".join(f'<row PostTypeId="1" Title="Q{i}" Body="b{i}"/>' for i in range(3))
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "Posts.xml"
            path.write_text(f"<posts>{rows}</posts>", encoding="utf-8")
            self.assertEqual([t for _, t in ic.stackexchange_items(path)], ["Q0. b0", "Q1. b1", "Q2. b2"])

    def test_failed_unit_is_recorded(self):
        def opener(request, timeout=0):
            raise OSError("down")

        failures = []
        self.assertEqual(list(ic.run_unit("hackernews", "diy", Args, failures, opener)), [])
        self.assertEqual(failures[0]["unit"], "hackernews/diy")

    def test_unmapped_subreddit_is_refused(self):
        with mock.patch("sys.argv", ["i", "invention", "--route", "reddit", "--subreddit", "nope", "--output", "/tmp/never-ideas"]):
            with self.assertRaises(SystemExit):
                ic.main()

    def test_shards_are_disjoint_and_merge(self):
        row = {"title": " ".join([LINE] * 2), "selftext": "", "score": 9, "created_utc": 1}
        calls = {"n": 0}

        def opener(request, timeout=0):
            calls["n"] += 1
            return Resp(json.dumps({"data": [dict(row, created_utc=calls["n"] * 1000 - k, title=f"{row['title']} {calls['n']} {k}")
                                             for k in range(40)]} if "before" not in request.full_url else {"data": []}).encode())

        with tempfile.TemporaryDirectory() as tmp, mock.patch("ideas_collect.urlopen", opener):
            out = []
            for i in (1, 2):
                d = Path(tmp) / str(i)
                with mock.patch("sys.argv", ["i", "invention", "--route", "reddit", "--subreddit", "DIY", "--subreddit", "startups",
                                             "--pages", "1", "--delay", "0", "--min-score", "1", "--output", str(d), "--shard", f"{i}/2"]):
                    ic.main()
                out.append(d)
            sets = [set(json.loads((d / "shard.json").read_text())["sources"]) for d in out]
            self.assertFalse(sets[0] & sets[1])
            self.assertEqual(sets[0] | sets[1], {"DIY", "startups"})
            merge(out, Path(tmp) / "merged", min_df=1)


if __name__ == "__main__":
    unittest.main()
