import csv
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import gutenberg_collect as g
from merge_shards import merge

CATALOG = "Text#,Type,Issued,Title,Language,Authors,Subjects,LoCC,Bookshelves\n" + "".join(
    f'{i},Text,2000-01-01,T{i},{lang},"A","S","{locc}",""\n' for i, lang, locc in [
        (1, "en", "QA76"), (2, "en", "QA1"), (3, "fr", "QA1"), (4, "en", "QH431"), (5, "en", "BC25"),
        (6, "en", "PS1000"), (7, "en", ""), (8, "en", "TT100"), (9, "en", "JC11"), (10, "en", "BD21")])


def book(n):
    words = " ".join(f"alpha{n} beta gamma delta epsilon{n % 3} zeta" for _ in range(40))
    return f"Intro\n*** START OF THE PROJECT GUTENBERG EBOOK X ***\n{words}\n*** END OF THE PROJECT GUTENBERG EBOOK X ***\nlicence"


class FakeResponse(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def opener(request, timeout=0):
    n = request.full_url.split("/")[-2]
    if n == "2":
        raise OSError("gone")
    return FakeResponse(book(int(n)).encode())


class GutenbergTests(unittest.TestCase):
    def rows(self):
        return list(csv.DictReader(io.StringIO(CATALOG)))

    def test_classification(self):
        self.assertEqual(g.classify("QA76; TK"), ("science", "mathematics", "classic_texts"))
        self.assertEqual(g.classify("QH431"), ("science", "genetics", "classic_texts"))
        self.assertEqual(g.classify("QH301"), ("science", "biology", "classic_texts"))
        self.assertEqual(g.classify("BC25")[1], "logic")
        self.assertEqual(g.classify("BD21")[1], "philosophy")
        self.assertEqual(g.classify("B1")[1], "philosophy")
        self.assertIsNone(g.classify("BL51"))  # religion is not a registered discipline here
        self.assertEqual(g.classify("TT100")[1], "diy")
        self.assertEqual(g.classify("TA10")[1], "engineering")
        self.assertEqual(g.classify("PE1408")[1], "linguistics")
        self.assertEqual(g.classify("PE")[1], "linguistics")  # bare class codes, as in the real catalog
        self.assertEqual(g.classify("P")[1], "linguistics")
        self.assertIsNone(g.classify("PR"))
        self.assertIsNone(g.classify("PS1000"))  # literature is not a registered discipline here
        self.assertIsNone(g.classify(""))

    def test_select_filters_language_and_topic_and_is_stable(self):
        picked = g.select(self.rows(), "mathematics", 10)
        self.assertEqual(sorted(b for _, b in picked), ["1", "2"])  # book 3 is French
        self.assertEqual(g.select(self.rows(), "mathematics", 1), g.select(list(reversed(self.rows())), "mathematics", 1))
        self.assertEqual(len(g.select(self.rows(), "science", 10)), 3)  # sector topic matches fields below it

    def test_select_tolerates_blank_and_missing_cells(self):
        rows = self.rows() + [{"Text#": "11", "Type": "Text", "Language": None, "LoCC": "QA1"},
                              {"Text#": "", "Type": "Text", "Language": "en", "LoCC": "QA1"},
                              {"Text#": "12", "Type": "Text", "Language": "en", "LoCC": None}]
        self.assertEqual(sorted(b for _, b in g.select(rows, "mathematics", 10)), ["1", "2"])

    def test_catalog_is_never_silently_truncated(self):
        big = lambda request, timeout=0: FakeResponse(b"x" * 100)
        with self.assertRaises(ValueError):
            g.fetch("https://x/c.csv", big, limit=50, strict=True)
        self.assertEqual(len(g.fetch("https://x/c.csv", big, limit=50)), 50)  # a book may be cut
        self.assertEqual(len(g.fetch("https://x/c.csv", big, limit=100, strict=True)), 100)

    def test_strip_licence(self):
        body = g.strip_licence(book(1))
        self.assertNotIn("PROJECT GUTENBERG", body)
        self.assertNotIn("licence", body)
        self.assertTrue(body.strip().startswith("alpha1"))
        self.assertEqual(g.strip_licence("plain"), "plain")

    def test_failures_are_recorded_not_fatal(self):
        failures = []
        docs = list(g.documents(g.select(self.rows(), "mathematics", 10), failures, opener, delay=0))
        self.assertEqual(len(docs), 1)
        self.assertEqual(failures[0]["book"], "2")
        self.assertEqual(docs[0]["rights"], "public_domain")

    def test_shards_are_disjoint_and_merge_to_one_run(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = []
            for i in (1, 2):
                d = Path(tmp) / str(i)
                with mock.patch("gutenberg_collect.urlopen", opener), mock.patch("sys.argv", [
                        "g", "science", "--catalog", str(Path(tmp) / "c.csv"), "--output", str(d), "--shard", f"{i}/2", "--delay", "0"]):
                    (Path(tmp) / "c.csv").write_text(CATALOG, encoding="utf-8")
                    g.main()
                out.append(d)
            failed = [json.loads((d / "manifest.json").read_text())["failures"] for d in out]
            self.assertEqual(sum(len(f) for f in failed), 1)  # book 2 is unreachable in the fake; the fetch was not real
            owned = [set(json.loads((d / "shard.json").read_text())["sources"]) for d in out]
            self.assertFalse(owned[0] & owned[1])
            merge(out, Path(tmp) / "merged", min_df=1, allow_partial=False)
            self.assertTrue((Path(tmp) / "merged").exists())


if __name__ == "__main__":
    unittest.main()
