import io
import json
import pathlib
import tempfile
import unittest
import urllib.error

import doaj_collect as dc


def art(i, **kw):
    b = {"title": f"Example {i}", "year": "2018", "journal": {"title": "J", "language": ["English"]},
         "subject": [{"term": "Physics"}], "identifier": [{"type": "doi", "id": f"10.1000/X{i}"}]}
    b.update(kw)
    return {"id": f"id{i}", "bibjson": b}


class DoajTests(unittest.TestCase):
    def test_paging_and_dedupe(self):
        calls = []
        def fetch(query, params):
            calls.append((query, dict(params)))
            if params["page"] == 1:
                return {"results": [art(i) for i in range(100)]}
            return {"results": [art(99), art(100)]}
        got = dc.sample_subject("Physics", 101, 1, fetch)
        self.assertEqual(101, len(got))
        self.assertEqual([1, 2], [c[1]["page"] for c in calls])
        self.assertIn('bibjson.subject.term:"Physics"', calls[0][0])

    def test_filters_and_shape(self):
        res = {"results": [art(1, journal={"title": "J", "language": ["French"]}),
                           art(2, identifier=[]), art(3, title=""), art(4)]}
        got = dc.sample_subject("P", 10, 1, lambda q, p: res, {"sector": "science"})
        self.assertEqual(["https://doi.org/10.1000/x4"], [r["doi"] for r in got])
        self.assertEqual(2018, got[0]["year"])
        self.assertEqual(["Physics"], got[0]["subjects"])

    def test_mapping_valid(self):
        self.assertEqual(dc.taxonomy(), set(dc.SUBJECT_MAP))
        for subs in dc.SUBJECT_MAP.values():
            self.assertTrue(subs and all(s.strip() for s in subs))

    def test_retry_honors_retry_after(self):
        sleeps, n = [], [0]
        def opener(req, timeout):
            n[0] += 1
            if n[0] == 1:
                raise urllib.error.HTTPError("u", 503, "x", {"Retry-After": "5"}, None)
            return io.BytesIO(b'{"results": []}')
        self.assertEqual({"results": []}, dc.get_json("q", {}, opener, sleeps.append))
        self.assertEqual([5.0], sleeps)

    def test_manifest_and_overwrite(self):
        with tempfile.TemporaryDirectory() as d:
            out = pathlib.Path(d) / "new"
            m = dc.run(out, "music", 2, 1, fetch=lambda q, p: {"results": [art(1), art(2)]}, delay=0, sleep=lambda s: None)
            self.assertEqual("complete", json.loads((out / "manifest.json").read_text())["status"])
            self.assertEqual("bibliographic_title", m["record_kind"])
            self.assertEqual(2, len((out / "works.jsonl").read_text().splitlines()))
            with self.assertRaises(FileExistsError):
                dc.run(out, "music", 2, 1, fetch=None)

class LiveShapeTests(unittest.TestCase):
    """Pins request shapes learned from the live API: language is stored as the code EN, and sort=id is rejected."""

    def test_query_uses_language_code(self):
        self.assertEqual(dc.build_query("Physics"),
                         'bibjson.subject.term:"Physics" AND bibjson.journal.language:"EN"')

    def test_sort_is_newest_first(self):
        seen = []
        def fetch(query, params):
            seen.append(params)
            return {"results": []}
        dc.sample_subject("Physics", 5, 1, fetch)
        self.assertEqual(seen[0]["sort"], "created_date:desc")


if __name__ == "__main__":
    unittest.main()
