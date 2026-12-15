import io
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from urllib.error import HTTPError

import europepmc_fulltext as ep
import shard as sharding

HERE = Path(__file__).resolve().parent
SENTINEL = "zyxwvu sentinel phrase quokka"
BODY_WORDS = " ".join(f"enzyme{i} protein pathway" for i in range(30))

SAMPLE_XML = f"""<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE article PUBLIC "-//NLM//DTD JATS (Z39.96) Journal Archiving and Interchange DTD v1.4//EN" "JATS-archivearticle1-4.dtd">
<article><front><article-meta><title-group><article-title>Kinase <italic>signalling</italic> study</article-title></title-group>
<abstract><p>Abstract about kinase signalling {SENTINEL}.</p></abstract></article-meta></front>
<body><sec><title>Introduction</title><p>Cells use kinases <xref ref-type="bibr" rid="B1">[1]</xref> widely. {BODY_WORDS}</p>
<fig><caption><p>FIGURECAPTION</p></caption></fig>
<table-wrap><table><tr><td>TABLECELL</td></tr></table></table-wrap>
<p>Second paragraph with <inline-formula>FORMULA</inline-formula>text.</p></sec></body>
<back><ref-list><ref><mixed-citation>REFERENCETEXT Smith 2001</mixed-citation></ref></ref-list></back></article>"""


def rec(n, license="cc by", **extra):
    r = {"pmcid": f"PMC{n}", "doi": f"10.1/{n}", "title": f"Title {n}", "pubYear": "2024", "license": license,
         "journalInfo": {"journal": {"title": "Journal X"}}}
    r.update(extra)
    return r


def pager(pages):
    """Fake search: pages is a list of record lists; cursor 'c<i>' addresses page i. Records the cursors seen."""
    seen = []

    def get_page(field, cursor, size):
        seen.append(cursor)
        i = 0 if cursor == "*" else int(cursor[1:])
        out = {"resultList": {"result": pages[i] if i < len(pages) else []}}
        if i + 1 < len(pages):
            out["nextCursorMark"] = f"c{i + 1}"
        else:
            out["nextCursorMark"] = cursor
        return out
    get_page.seen = seen
    return get_page


class ExtractTests(unittest.TestCase):
    def test_extracts_and_drops_references_figures_tables(self):
        text = ep.extract_text(SAMPLE_XML)
        self.assertIn("Kinase signalling study", text)
        self.assertIn(SENTINEL, text)
        self.assertIn("Cells use kinases widely.", text)
        self.assertIn("Second paragraph with text.", text)
        for dropped in ("REFERENCETEXT", "FIGURECAPTION", "TABLECELL", "FORMULA", "<", "[1]"):
            self.assertNotIn(dropped, text)

    def test_rejects_entities_and_bad_xml(self):
        with self.assertRaises(ValueError):
            ep.extract_text('<!DOCTYPE a [<!ENTITY x "y">]><a/>')
        with self.assertRaises(ValueError):
            ep.extract_text("<a><b></a>")


class CollectTests(unittest.TestCase):
    def run_collect(self, pages, per_field=10, shard=None, fields=("biology",), xml=SAMPLE_XML, **kw):
        stats, failures, owned = {}, [], set()
        docs = list(ep.collect(fields, pager(pages), lambda pmcid: xml, per_field, shard, stats, failures, owned, **kw))
        return docs, stats, failures, owned

    def test_cursor_paging_follows_next_cursor_until_exhausted(self):
        get_page = pager([[rec(1)], [rec(2)], [rec(3)]])
        ids = [r["pmcid"] for r in ep.search_records(get_page, "biology")]
        self.assertEqual(ids, ["PMC1", "PMC2", "PMC3"])
        self.assertEqual(get_page.seen, ["*", "c1", "c2"])

    def test_license_filter_keeps_only_cc(self):
        pages = [[rec(1), rec(2, license=""), rec(3, license="other"), rec(4, license="CC0"), rec(5, pmcid="")]]
        docs, stats, _, _ = self.run_collect(pages)
        self.assertEqual([d["id"] for d in docs], ["PMC1", "PMC4"])
        self.assertEqual(stats["skipped_license"], 2)
        self.assertEqual(docs[0]["license"], "cc by")
        self.assertEqual(docs[0]["journal"], "Journal X")
        self.assertEqual(docs[0]["doi"], "10.1/1")

    def test_per_field_bound_and_cross_field_dedup(self):
        pages = [[rec(i) for i in range(1, 8)]]
        docs, _, _, _ = self.run_collect(pages, per_field=3, fields=("biology", "genetics"))
        self.assertEqual([d["id"] for d in docs if d["field"] == "biology"], ["PMC1", "PMC2", "PMC3"])
        self.assertEqual([d["id"] for d in docs if d["field"] == "genetics"], ["PMC4", "PMC5", "PMC6"])

    def test_shards_partition_and_union_equals_unsharded(self):
        pages = [[rec(i) for i in range(100, 140)]]
        whole = {d["id"] for d in self.run_collect(pages, per_field=40)[0]}
        parts = [{d["id"] for d in self.run_collect(pages, per_field=40, shard=f"{i}/3")[0]} for i in (1, 2, 3)]
        self.assertEqual(set().union(*parts), whole)
        self.assertEqual(sum(len(p) for p in parts), len(whole))
        self.assertTrue(all(parts))
        for i, part in enumerate(parts, 1):
            self.assertTrue(all(sharding.owns(p, i, 3) for p in part))

    def test_failed_fetch_recorded_not_fatal(self):
        def get_xml(pmcid):
            raise ValueError("Response exceeds size bound")
        stats, failures = {}, []
        docs = list(ep.collect(("biology",), pager([[rec(1)]]), get_xml, 5, None, stats, failures))
        self.assertEqual(docs, [])
        self.assertEqual(failures[0]["id"], "PMC1")


class ClientTests(unittest.TestCase):
    class Resp(io.BytesIO):
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    def test_size_cap(self):
        client = ep.Client(delay=0, sleep=lambda s: None, opener=lambda req, timeout: self.Resp(b"x" * 101))
        with self.assertRaises(ValueError):
            client.get("PMC1/fullTextXML", limit=100)
        client.get("PMC1/fullTextXML", limit=101)

    def test_backoff_on_429_and_5xx_with_user_agent(self):
        calls, sleeps, agents = [], [], []

        def opener(req, timeout):
            agents.append(req.get_header("User-agent"))
            calls.append(1)
            if len(calls) == 1:
                raise HTTPError(req.full_url, 429, "slow", {"Retry-After": "7"}, None)
            if len(calls) == 2:
                raise HTTPError(req.full_url, 503, "down", {}, None)
            return self.Resp(b"ok")
        client = ep.Client(delay=0, sleep=sleeps.append, opener=opener)
        self.assertEqual(client.get("search"), b"ok")
        self.assertEqual(sleeps, [7.0, 10.0])  # Retry-After 7, then 5 * 2 s: patient backoff, capped at 120 s
        self.assertTrue(all(a == ep.AGENT for a in agents))
        self.assertIn("github.com/azcamehere/otherwise-crawler", ep.AGENT)

    def test_client_error_not_retried(self):
        def opener(req, timeout):
            raise HTTPError(req.full_url, 404, "gone", {}, None)
        with self.assertRaises(HTTPError):
            ep.Client(delay=0, sleep=lambda s: None, opener=opener).get("x")

    def test_query_syntax(self):
        q = ep.search_query("genetics")
        self.assertTrue(q.startswith("OPEN_ACCESS:Y AND LICENSE:cc* AND ("))

    def test_every_or_term_is_parenthesised(self):
        # Regression: unparenthesised MESH:"Oceans and Seas" / MESH:"Earth, Planet" collapsed the OR union.
        for field, terms in ep.FIELD_TERMS.items():
            q = ep.search_query(field)
            for term in terms.split(" OR "):
                self.assertIn("(" + term + ")", q, field)
            self.assertEqual(q.count(" OR "), terms.count(" OR "))


class OutputTests(unittest.TestCase):
    def write(self, out, shard=None):
        from archive_collect import STOP
        from corpus_graph import write_graph, write_shard
        pages = [[rec(i) for i in range(1, 7)]]
        owned = set()
        docs = ep.collect(("biology",), pager(pages), lambda pmcid: SAMPLE_XML, 6, shard, None, None, owned)
        if shard:
            return write_shard(docs, out, STOP, shard, "biology", ep.registry_sha256(), owned)
        return write_graph(docs, out, STOP, 1)["documents"]

    def assert_no_text(self, out):
        files = [f for f in Path(out).rglob("*") if f.is_file()]
        self.assertTrue(files)
        for f in files:
            self.assertIn(f.suffix, {".tsv", ".json", ".jsonl"})
            data = f.read_text(encoding="utf-8")
            for banned in (SENTINEL, "REFERENCETEXT", "FIGURECAPTION"):
                self.assertNotIn(banned, data)

    def test_graph_output_has_no_article_text(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "g"
            out.mkdir()
            self.write(out)
            self.assert_no_text(out)
            self.assertFalse(json.loads((out / "graph-manifest.json").read_text())["raw_text_retained"])
            prov = [json.loads(l) for l in (out / "provenance.jsonl").read_text().splitlines()]
            self.assertEqual(prov[0]["pmcid"], "PMC1")
            self.assertEqual(prov[0]["license"], "cc by")

    def test_shard_output_has_no_article_text(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "s"
            out.mkdir()
            n = self.write(out, "1/2")
            self.assert_no_text(out)
            info = json.loads((out / "shard.json").read_text())
            self.assertEqual((info["index"], info["total"], info["documents"]), (1, 2, n))
            self.assertGreaterEqual(len(info["sources"]), n)  # identical texts dedupe to one document

    def test_cli_refuses_existing_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            r = subprocess.run([sys.executable, str(HERE / "europepmc_fulltext.py"), "biology", "--output", tmp],
                                capture_output=True, text=True, cwd=HERE.parent)
            self.assertNotEqual(r.returncode, 0)
            self.assertIn("exist", r.stderr.lower())

class TruncatedBodyTests(unittest.TestCase):
    """Regression: IncompleteRead (a body cut off mid-download) is an HTTPException and escaped retries and handlers."""

    def test_truncated_body_is_retried_then_succeeds(self):
        import http.client
        calls = []

        class Resp:
            def __init__(self, fail):
                self.fail = fail
            def __enter__(self):
                return self
            def __exit__(self, *a):
                return False
            def read(self, n):
                if self.fail:
                    raise http.client.IncompleteRead(b"par")
                return b"<ok/>"

        def opener(req, timeout):
            calls.append(1)
            return Resp(len(calls) < 3)

        client = ep.Client(delay=0, sleep=lambda s: None, opener=opener)
        self.assertEqual(client.get("x"), b"<ok/>")
        self.assertEqual(len(calls), 3)

class SearchFailureTests(unittest.TestCase):
    """Regression: a 503 from the search endpoint, after retries, killed a whole shard four minutes into the run."""

    def test_persistent_search_failure_is_recorded_not_fatal(self):
        failures, stats = [], {}

        def get_page(field, cursor, page_size):
            raise HTTPError("https://example.org", 503, "Service Unavailable", {}, None)

        docs = list(ep.collect(["genetics", "physics"], get_page, lambda pmcid: b"", per_field=5, failures=failures, stats=stats))
        self.assertEqual(docs, [])
        self.assertEqual([f["field"] for f in failures], ["genetics", "physics"])
        self.assertTrue(all(f["error"].startswith("search:") for f in failures))


if __name__ == "__main__":
    unittest.main()
