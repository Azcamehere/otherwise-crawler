import gzip
import hashlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import archive_collect
import shard
from archive_collect import wet_records, collect, classify, index_documents, crawl_files
from merge_shards import merge
from corpus_graph import write_graph


class ArchiveTests(unittest.TestCase):
    def test_wet_byte_length_and_truncation(self):
        body = "café".encode()
        raw = (b"WARC/1.0\r\nWARC-Type: conversion\r\nWARC-Target-URI: https://example.org/a\r\n"
               b"Content-Length: 5\r\n\r\n" + body + b"\r\n\r\n")
        self.assertEqual(list(wet_records(io.BytesIO(raw)))[0][1], "café")
        with self.assertRaises(ValueError):
            list(wet_records(io.BytesIO(raw[:-5])))

    def test_host_boundary(self):
        rows = [{"host": "example.org", "path": "/science/"}]
        self.assertIsNone(classify("https://evil-example.org/science/a", rows))
        self.assertEqual(classify("https://example.org/science/a", rows), rows[0])
        self.assertIsNone(classify("https://example.org/science-fiction/", rows))

    def test_field_normalization_and_document_presence(self):
        docs = []
        for field, source, texts in [
            ("physics", "a", ["wave wave", "wave"]),
            ("physics", "b", ["other"]),
            ("music", "c", ["wave", "wave"]),
        ]:
            for text in texts:
                docs.append(dict(sector="test", field=field, subfield="general", source=source, text=text))
        result = {r["term"]: r for r in index_documents(docs)}
        self.assertEqual(result["wave"]["field_rates"], "test:music=1.00000000|test:physics=0.50000000")

    def test_exact_duplicate_and_quota(self):
        row = dict(host="example.org", path="/", sector="science", field="biology",
                   subfield="general", rights="review_required")
        h = {"warc-target-uri": "https://example.org/a", "warc-identified-content-language": "eng"}
        text = "biology " * 100
        self.assertEqual(len(list(collect([(h, text), (h, text), (h, "physics " * 100)], [row], 1))), 1)


def wet(url, text):
    data = text.encode()
    return (b"WARC/1.0\r\nWARC-Type: conversion\r\nWARC-Target-URI: " + url.encode() + b"\r\nWARC-Date: 2024-01-01T00:00:00Z\r\n"
            b"WARC-Identified-Content-Language: eng\r\nWARC-Record-ID: <urn:uuid:" + hashlib.md5(url.encode()).hexdigest().encode() +
            b">\r\nContent-Length: " + str(len(data)).encode() + b"\r\n\r\n" + data + b"\r\n\r\n")


class Listing:
    def __init__(self, paths):
        self.raw = io.BytesIO(gzip.compress("\n".join(paths).encode()))

    def __enter__(self):
        return self.raw

    def __exit__(self, *exc):
        self.raw.close()


class CrawlTests(unittest.TestCase):
    PATHS = [f"crawl-data/CC-MAIN-2024-10/segments/{i}/wet/f{i}.warc.wet.gz" for i in range(30)]

    def test_sample_is_deterministic_bounded_and_order_independent(self):
        a = crawl_files("CC-MAIN-2024-10", 7, lambda r, timeout: Listing(self.PATHS))
        b = crawl_files("CC-MAIN-2024-10", 7, lambda r, timeout: Listing(list(reversed(self.PATHS))))
        self.assertEqual(a, b)
        self.assertEqual(len(a), 7)
        self.assertTrue(all(u.startswith("https://data.commoncrawl.org/crawl-data/CC-MAIN-2024-10/") for u in a))

    def test_rejects_bad_crawl_ids_and_foreign_paths(self):
        for bad in ("../x", "CC-MAIN-2024", "cc-main-2024-10", "CC-MAIN-2024-10/x"):
            with self.assertRaises(ValueError):
                crawl_files(bad, 1, lambda r, timeout: Listing(self.PATHS))
        for paths in (["other/x.wet.gz"], ["crawl-data/CC-MAIN-2024-10/../../x"], []):
            with self.assertRaises(ValueError):
                crawl_files("CC-MAIN-2024-10", 1, lambda r, timeout: Listing(paths))

    def test_sharded_files_are_a_disjoint_cover_of_the_sample(self):
        sample = crawl_files("CC-MAIN-2024-10", 20, lambda r, timeout: Listing(self.PATHS))
        parts = [shard.select(sample, f"{i}/4") for i in range(1, 5)]
        self.assertEqual(sorted(sum(parts, [])), sorted(sample))


class ShardedCommonCrawlTests(unittest.TestCase):
    def test_shards_merge_to_the_unsharded_graph_and_bad_file_is_a_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            registry = tmp / "r.tsv"
            registry.write_text("host\tpath\tsector\tfield\tsubfield\trights\n"
                                "a.org\t/\tscience\tphysics\tquantum\treview_required\n"
                                "b.org\t/\tscience\tphysics\tfield\treview_required\n")
            texts = ["quantum wave function collapse measurement photon pair detection entangled " * 12,
                     "quantum wave function interference pattern entangled photon source design " * 12,
                     "quantum field theory renormalization wave function measurement problem " * 15,
                     "quantum field theory gauge symmetry wave function collapse debate photon " * 12]
            files = []
            for n, text in enumerate(texts):
                host = "a.org" if n < 2 else "b.org"
                path = tmp / f"f{n}.wet"
                path.write_bytes(wet(f"https://{host}/p{n}", text))
                files.append(str(path))

            def run(spec, out):
                argv = ["archive_collect.py", *files, "--registry", str(registry), "--output", str(out)]
                if spec:
                    argv += ["--shard", spec]
                with mock.patch.object(sys, "argv", argv):
                    archive_collect.main()

            run(None, tmp / "single")
            run("1/2", tmp / "s1")
            run("2/2", tmp / "s2")
            summary = merge([tmp / "s1", tmp / "s2"], tmp / "merged")
            self.assertEqual(summary["documents"], 4)
            self.assertEqual(summary["cross_shard_duplicates"], 0)
            for name in ("nodes.tsv", "edges.tsv", "vectors.jsonl"):
                self.assertEqual((tmp / "merged/science--physics" / name).read_text(),
                                 (tmp / "single/science--physics" / name).read_text(), name)
            self.assertEqual(json.loads((tmp / "s1/manifest.json").read_text())["shard"], "1/2")
            for directory in (tmp / "s1", tmp / "s2"):
                self.assertNotIn("collapse measurement photon pair detection", "".join(p.read_text() for p in directory.iterdir()))

    def test_unreachable_crawl_file_is_recorded_and_other_files_still_count(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            registry = tmp / "r.tsv"
            registry.write_text("host\tpath\tsector\tfield\tsubfield\trights\na.org\t/\tscience\tphysics\tquantum\treview_required\n")
            good = tmp / "good.wet"
            good.write_bytes(wet("https://a.org/x", "quantum wave function collapse measurement photon " * 30))
            listing = ["crawl-data/CC-MAIN-2024-10/segments/1/wet/a.warc.wet.gz"]
            with mock.patch.object(archive_collect, "crawl_files",
                                   return_value=["https://data.commoncrawl.org/" + listing[0]]), \
                 mock.patch.object(archive_collect, "urlopen", side_effect=archive_collect.URLError("refused")), \
                 mock.patch.object(sys, "argv", ["archive_collect.py", str(good), "--crawl", "CC-MAIN-2024-10", "--registry",
                                                 str(registry), "--output", str(tmp / "o"), "--shard", "1/1"]):
                archive_collect.main()
            manifest = json.loads((tmp / "o/manifest.json").read_text())
            self.assertEqual(manifest["status"], "partial")
            self.assertEqual(manifest["documents"], 1)
            self.assertEqual(manifest["failures"][0]["error"], "<urlopen error refused>")


if __name__ == "__main__":
    unittest.main()
