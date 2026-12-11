import io
import json
import os
import tarfile
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest import mock

import patents_collect as pc
from merge_shards import merge

WORDS = " ".join(f"widget{n % 5} bearing flange" for n in range(60))


class Resp(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def tar_year(records):
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as t:
        for name, rec in records:
            data = json.dumps(rec).encode()
            info = tarfile.TarInfo(name)
            info.size = len(data)
            t.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def rec(n, cpc="G06F1730"):
    return {"application_number": str(n), "date_published": "20180628", "main_cpc_label": cpc, "abstract": WORDS,
            "claims": "1. A method " + WORDS, "background": "<SOH> BACKGROUND <EOH>" + WORDS, "summary": ""}


class PatentTests(unittest.TestCase):
    def test_subfield(self):
        self.assertEqual(pc.subfield("G06F1730"), "cpc_g_physics_and_computing")
        self.assertEqual(pc.subfield(""), "unclassified")
        self.assertEqual(pc.subfield(None), "unclassified")
        self.assertEqual(pc.subfield("Z99"), "unclassified")

    def test_hupd_stops_at_quota_and_records_missing_years(self):
        data = {"2017": tar_year([("2017/a.json", rec(1)), ("2017/b.json", rec(2, "A01B")), ("2017/c.json", rec(3))])}

        def opener(request, timeout=0):
            year = request.full_url.rsplit("/", 1)[1][:4]
            if year not in data:
                raise OSError("no archive")
            return Resp(data[year])

        failures = []
        docs = list(pc.hupd_documents(["2017", "2018"], 2, failures, opener))
        self.assertEqual(len(docs), 2)
        self.assertEqual(failures[0]["unit"], "hupd/2018")
        self.assertEqual(docs[0]["acquisition"], "hupd")
        self.assertNotEqual(docs[0]["subfield"], "unclassified")

    def test_short_records_are_dropped(self):
        self.assertIsNone(pc.document("1", "u", "", "x", "too short", "hupd"))

    def test_google_lists_then_fetches_and_records_failures(self):
        page = ('<meta name="DC.date" content="2024-05-01"><section itemprop="abstract"><div>%s</div></section>'
                '<section itemprop="claims">%s</section>' % (WORDS, WORDS))
        listing = {"results": {"cluster": [{"result": [{"patent": {"publication_number": "US1A"}},
                                                         {"patent": {"publication_number": "US2A"}}]}]}}

        def opener(request, timeout=0):
            url = request.full_url
            if "xhr/query" in url:
                return Resp(json.dumps(listing if "page%3D0" in url else {"results": {"cluster": []}}).encode())
            if "US2A" in url:
                raise OSError("throttled")
            return Resp(page.encode())

        failures = []
        docs = list(pc.google_documents(["solar"], 5, failures, opener, delay=0))
        self.assertEqual([d["warc_id"] for d in docs], ["patent:US1A"])
        self.assertEqual(docs[0]["date"], "2024-05-01")
        self.assertEqual(failures[0]["unit"], "google/US2A")

    def test_odp_listing_and_xml(self):
        xml = ('<?xml version="1.0"?><us-patent-grant><publication-reference><document-id><doc-number>1234567</doc-number>'
               '<date>20240102</date></document-id></publication-reference><classifications-cpc><section>H</section>'
               '</classifications-cpc><abstract><p>%s</p></abstract><claims>%s</claims></us-patent-grant>' % (WORDS, WORDS))
        listing = {"bulkDataProductBag": [{"productFileBag": {"fileDataBag": [
            {"fileName": "b.zip", "fileDownloadURI": "https://x/b"}, {"fileName": "a.zip", "fileDownloadURI": "https://x/a"},
            {"fileName": "n.txt", "fileDownloadURI": "https://x/n"}]}}]}
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as z:
            z.writestr("g.xml", xml)

        def opener(request, timeout=0):
            self.assertEqual(request.get_header("X-api-key"), "k")
            return Resp(json.dumps(listing).encode() if "datasets/products" in request.full_url else buf.getvalue())

        files = pc.odp_files("PTGRXML", "k", opener)
        self.assertEqual([n for n, _ in files], ["a.zip", "b.zip"])
        failures = []
        docs = list(pc.odp_documents(files[:1], 5, "k", failures, opener))
        self.assertEqual(docs[0]["subfield"], "cpc_h_electricity")
        self.assertEqual(docs[0]["warc_id"], "patent:1234567")
        self.assertFalse(failures)

    def test_odp_route_needs_a_key(self):
        with mock.patch.dict(os.environ, {}, clear=False), mock.patch("sys.argv", ["p", "patents", "--route", "odp", "--output", "/tmp/x-never"]):
            os.environ.pop(pc.KEY_VARIABLE, None)
            with self.assertRaises(SystemExit) as caught:
                pc.main()
            self.assertIn(pc.KEY_VARIABLE, str(caught.exception))

    def test_hupd_shards_are_disjoint_and_merge(self):
        data = {y: tar_year([(f"{y}/a.json", rec(1)), (f"{y}/b.json", rec(2, "H04L"))]) for y in ("2016", "2017")}

        def opener(request, timeout=0):
            return Resp(data[request.full_url.rsplit("/", 1)[1][:4]])

        with tempfile.TemporaryDirectory() as tmp, mock.patch("patents_collect.urlopen", opener):
            out = []
            for i in (1, 2):
                d = Path(tmp) / str(i)
                with mock.patch("sys.argv", ["p", "patents", "--route", "hupd", "--years", "2016-2017",
                                             "--output", str(d), "--shard", f"{i}/2"]):
                    pc.main()
                out.append(d)
            sets = [set(json.loads((d / "shard.json").read_text())["sources"]) for d in out]
            self.assertFalse(sets[0] & sets[1])
            self.assertEqual(sets[0] | sets[1], {"hupd/2016", "hupd/2017"})
            merge(out, Path(tmp) / "merged", min_df=1)
            self.assertTrue((Path(tmp) / "merged").exists())


if __name__ == "__main__":
    unittest.main()
