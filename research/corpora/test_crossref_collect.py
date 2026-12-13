import io
import json
import pathlib
import tempfile
import unittest
import urllib.error

import crossref_collect as cc


def item(i, **kw):
    d = {"DOI": f"10.1000/X{i}", "title": [f"Example {i}"], "type": "journal-article",
         "issued": {"date-parts": [[2015]]}, "container-title": ["J"], "subject": ["Physics"]}
    d.update(kw)
    return d


def pager(pages):
    calls = []
    def fetch(params):
        calls.append(dict(params))
        n = len(calls)
        items = pages[n - 1] if n <= len(pages) else []
        return {"message": {"items": items, "next-cursor": f"c{n}"}}
    fetch.calls = calls
    return fetch


class CrossrefTests(unittest.TestCase):
    def test_paging_and_dedupe(self):
        fetch = pager([[item(1), item(2)], [item(2), item(3)], [item(4)]])
        got = cc.sample_subject("Physics", 3, 1, fetch)
        self.assertEqual(["https://doi.org/10.1000/x1", "https://doi.org/10.1000/x2", "https://doi.org/10.1000/x3"],
                         [r["doi"] for r in got])
        self.assertEqual(["*", "c1"], [c["cursor"] for c in fetch.calls])
        self.assertIn("type:journal-article", fetch.calls[0]["filter"])

    def test_filters_and_shape(self):
        fetch = pager([[item(1, language="fr"), item(2, type="book-chapter"), item(3, title=[]), item(4, language="en")]])
        got = cc.sample_subject("P", 10, 1, fetch, {"sector": "science"})
        self.assertEqual(1, len(got))
        self.assertEqual(2015, got[0]["year"])
        self.assertEqual("science", got[0]["collection_subfield"]["sector"])

    def test_mapping_valid(self):
        self.assertEqual(cc.taxonomy(), set(cc.SUBJECT_MAP))
        for subs in cc.SUBJECT_MAP.values():
            self.assertTrue(subs and all(s.strip() for s in subs))

    def test_retry_honors_retry_after(self):
        sleeps, n = [], [0]
        def opener(req, timeout):
            n[0] += 1
            if n[0] == 1:
                raise urllib.error.HTTPError("u", 429, "x", {"Retry-After": "7"}, None)
            return io.BytesIO(b'{"ok": 1}')
        self.assertEqual({"ok": 1}, cc.get_json({}, opener, sleeps.append))
        self.assertEqual([7.0], sleeps)

    def test_manifest_and_overwrite(self):
        with tempfile.TemporaryDirectory() as d:
            out = pathlib.Path(d) / "new"
            m = cc.run(out, "music", 2, 1, fetch=lambda p: {"message": {"items": [item(1), item(2)], "next-cursor": "x"}},
                       delay=0, sleep=lambda s: None)
            self.assertEqual("complete", json.loads((out / "manifest.json").read_text())["status"])
            self.assertEqual("bibliographic_title", m["record_kind"])
            self.assertEqual(2, len((out / "works.jsonl").read_text().splitlines()))  # deduped across subjects
            with self.assertRaises(FileExistsError):
                cc.run(out, "music", 2, 1, fetch=None)

    def test_shards_disjoint(self):
        all_units = {"|".join(u) for u in cc.units()}
        got = set()
        for i in (1, 2, 3):
            got |= {k for k in all_units if cc.sharding.owns(k, i, 3)}
        self.assertEqual(all_units, got)


if __name__ == "__main__":
    unittest.main()
