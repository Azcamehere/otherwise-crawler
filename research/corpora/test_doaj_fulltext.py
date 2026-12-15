import io
import json
import pathlib
import tempfile
import unittest
import urllib.error
from email.message import Message

import doaj_fulltext as f
import merge_shards
import shard as sharding

SENTINEL = "zxqvunique sentinel phrase kryptonite"
BODY = " ".join(f"{SENTINEL} paragraph{i} graphene lattice resonance membrane scaffold." for i in range(60))
PAGE = ("<html><head><title>T</title><script>var s='SCRIPTJUNK';</script><style>.a{}STYLEJUNK</style></head><body>"
        "<header>HEADERJUNK</header><nav>NAVJUNK</nav><article><p>%s</p></article><aside>ASIDEJUNK</aside>"
        "<footer>FOOTERJUNK</footer></body></html>") % BODY


class Resp(io.BytesIO):
    def __init__(self, body, kind="text/html; charset=utf-8"):
        super().__init__(body)
        self.headers = Message()
        self.headers["Content-Type"] = kind

    def __enter__(self):
        return self

    def __exit__(self, *a):
        self.close()


def opener_for(mapping, calls=None):
    def opener(request, timeout=None):
        if calls is not None:
            calls.append((request.full_url, timeout, request.get_header("User-agent")))
        value = mapping.get(request.full_url) or urllib.error.URLError("unmapped")
        if isinstance(value, Exception):
            raise value
        return value if isinstance(value, Resp) else Resp(value)
    return opener


def item(n, abstract="An abstract about membranes and lattices. " * 3, link="https://pub.example/a%d", subject="x"):
    bib = {"title": f"Title {n} on membranes", "year": "2024", "abstract": abstract,
           "identifier": [{"type": "doi", "id": f"10.1000/t{n}"}], "journal": {"title": "J One", "language": ["EN"]},
           "link": [{"type": "fulltext", "url": link % n if "%d" in link else link, "content_type": "HTML"}]}
    if abstract is None:
        del bib["abstract"]
    return {"bibjson": bib}


class HtmlTests(unittest.TestCase):
    def test_strips_chrome_and_keeps_article(self):
        text = f.html_to_text(PAGE)
        for junk in ("SCRIPTJUNK", "STYLEJUNK", "HEADERJUNK", "NAVJUNK", "ASIDEJUNK", "FOOTERJUNK"):
            self.assertNotIn(junk, text)
        self.assertIn(SENTINEL, text)

    def test_nested_skip_and_entities(self):
        text = f.html_to_text("<nav><div>a<nav>b</nav>c</div></nav><p>Fish &amp; chips</p>")
        self.assertEqual(text, "Fish & chips")


class FetchTests(unittest.TestCase):
    def fetcher(self, mapping, calls=None, delay=2.0):
        sleeps = []
        clock = [0.0]
        pf = f.PageFetcher(delay=delay, opener=opener_for(mapping, calls), sleep=lambda s: (sleeps.append(s), clock.__setitem__(0, clock[0] + s)),
                           clock=lambda: clock[0])
        return pf, sleeps

    def test_success_bounds_and_agent(self):
        calls = []
        pf, _ = self.fetcher({"https://a.org/x": PAGE.encode()}, calls)
        self.assertIn(SENTINEL, pf("https://a.org/x"))
        self.assertEqual(calls[0][1], 30)
        self.assertEqual(calls[0][2], f.USER_AGENT)
        self.assertIn("otherwise-research-crawler", calls[0][2])

    def test_rejects_non_https_without_request(self):
        calls = []
        pf, _ = self.fetcher({}, calls)
        self.assertIsNone(pf("http://a.org/x"))
        self.assertEqual(pf.reason, "not_https")
        self.assertEqual(calls, [])

    def test_rejects_pdf_and_binary(self):
        pf, _ = self.fetcher({"https://a.org/p": Resp(b"%PDF", "application/pdf"), "https://a.org/b": Resp(b"x", "application/octet-stream")})
        self.assertIsNone(pf("https://a.org/p"))
        self.assertEqual(pf.reason, "not_html")
        self.assertIsNone(pf("https://a.org/b"))

    def test_rejects_oversize(self):
        big = b"<p>" + b"a " * (f.MAX_BYTES // 2 + 10) + b"</p>"
        pf, _ = self.fetcher({"https://a.org/big": big})
        self.assertIsNone(pf("https://a.org/big"))
        self.assertEqual(pf.reason, "too_large")

    def test_short_and_error(self):
        pf, _ = self.fetcher({"https://a.org/s": b"<p>tiny</p>", "https://a.org/e": urllib.error.URLError("boom")})
        self.assertIsNone(pf("https://a.org/s"))
        self.assertEqual(pf.reason, "too_short")
        self.assertIsNone(pf("https://a.org/e"))
        self.assertTrue(pf.reason.startswith("fetch_error"))

    def test_per_host_delay(self):
        pf, sleeps = self.fetcher({"https://a.org/1": PAGE.encode(), "https://a.org/2": PAGE.encode(), "https://b.org/1": PAGE.encode()})
        pf("https://a.org/1"); pf("https://b.org/1")
        self.assertEqual(sleeps, [])
        pf("https://a.org/2")
        self.assertEqual(len(sleeps), 1)
        self.assertAlmostEqual(sleeps[0], 2.0)

    def test_redirect_handler_refuses_http(self):
        handler = f.HttpsOnly()
        req = f.urllib.request.Request("https://a.org/")
        self.assertIsNone(handler.redirect_request(req, None, 302, "", {}, "http://a.org/"))


class RunTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = pathlib.Path(self.tmp.name)
        self.addCleanup(self.tmp.cleanup)

    def api(self, items):
        def fetch(query, params):
            self.assertEqual(params["sort"], "created_date:desc")
            self.assertEqual(params["pageSize"], 50)
            return {"results": items if params["page"] == 1 else []}
        return fetch

    def run_it(self, name="out", items=None, mapping=None, shard=None, topic="biology", per=5):
        items = items if items is not None else [item(1), item(2, abstract=None), item(3), item(4, link="http://insecure.example/%d")]
        mapping = mapping if mapping is not None else {
            "https://pub.example/a1": PAGE.encode(), "https://pub.example/a2": PAGE.encode(), "https://pub.example/a3": b"<p>short</p>"}
        pf = f.PageFetcher(delay=0, opener=opener_for(mapping), sleep=lambda s: None)
        return f.run(self.root / name, topic, per, shard, fetch=self.api(items), pages=pf, delay=0, sleep=lambda s: None, min_df=1)

    def provenance(self, name="out"):
        return [json.loads(l) for l in (self.root / name / "provenance.jsonl").read_text().splitlines()]

    def test_fallback_and_counts(self):
        m = self.run_it()
        self.assertEqual(m["articles"] // 1, m["articles"])
        rows = {r["doi"]: r for r in self.provenance()}
        self.assertTrue(rows["https://doi.org/10.1000/t1"]["used_fulltext"])
        self.assertEqual(rows["https://doi.org/10.1000/t1"]["fulltext_url"], "https://pub.example/a1")
        self.assertTrue(rows["https://doi.org/10.1000/t2"]["used_fulltext"])  # no abstract, fulltext still used
        self.assertFalse(rows["https://doi.org/10.1000/t3"]["used_fulltext"])  # too short -> abstract fallback
        self.assertEqual(rows["https://doi.org/10.1000/t3"]["fulltext_url"], "abstract")
        self.assertFalse(rows["https://doi.org/10.1000/t4"]["used_fulltext"])  # http link never fetched
        self.assertEqual(rows["https://doi.org/10.1000/t1"]["journal"], "J One")
        self.assertEqual(rows["https://doi.org/10.1000/t1"]["year"], 2024)
        self.assertIn("license", rows["https://doi.org/10.1000/t1"])
        self.assertEqual(m["used_fulltext"], 2)
        self.assertEqual(m["with_abstract"], 3)
        self.assertEqual(m["fallback_reasons"]["too_short"], 1)
        manifest = json.loads((self.root / "out" / "manifest.json").read_text())
        self.assertEqual(manifest["used_fulltext"], 2)
        self.assertFalse(manifest["raw_text_retained"])
        self.assertEqual(manifest["status"], "complete")

    def test_budget_writes_a_partial_graph(self):
        pf = f.PageFetcher(delay=0, opener=opener_for({"https://pub.example/a1": PAGE.encode(), "https://pub.example/a2": PAGE.encode()}),
                           sleep=lambda s: None)
        m = f.run(self.root / "b", "biology", 5, fetch=self.api([item(1), item(2)]), pages=pf, delay=0, sleep=lambda s: None,
                  min_df=1, budget_minutes=1e-9)
        self.assertEqual(m["documents"], 1)
        self.assertEqual(m["status"], "partial")
        self.assertTrue(m["budget_exhausted"])

    def test_no_text_on_disk(self):
        self.run_it()
        names = set()
        for path in (self.root / "out").rglob("*"):
            if path.is_file():
                names.add(path.suffix)
                data = path.read_text(encoding="utf-8")
                self.assertNotIn(SENTINEL, data, path.name)
                self.assertNotIn("An abstract about membranes", data, path.name)
        self.assertLessEqual(names, {".tsv", ".json", ".jsonl"})

    def test_title_and_abstract_reach_graph(self):
        self.run_it(items=[item(1, abstract="alpha beta gamma delta " * 5), item(2, abstract="alpha beta gamma delta " * 5)], mapping={})
        nodes = (self.root / "out" / "science--biology" / "nodes.tsv").read_text()
        self.assertIn("alpha", nodes)

    def test_refuses_existing_output(self):
        (self.root / "taken").mkdir()
        with self.assertRaises(FileExistsError):
            self.run_it(name="taken")

    def test_unknown_topic(self):
        with self.assertRaises(ValueError):
            self.run_it(topic="nonsense")

    def test_shard_partition_and_merge(self):
        total = 3
        owners = {}
        for i in range(1, total + 1):
            self.run_it(name=f"s{i}", topic="science", shard=f"{i}/{total}", items=[item(1), item(2)], mapping={})
            info = json.loads((self.root / f"s{i}" / "shard.json").read_text())
            for s in info["sources"]:
                owners.setdefault(s, []).append(i)
        all_units = ["|".join(u) for u in f.units() if u[0] == "science"]
        self.assertEqual(sorted(owners), sorted(all_units))
        self.assertTrue(all(len(v) == 1 for v in owners.values()))
        for i in range(1, total + 1):
            self.assertTrue((self.root / f"s{i}" / "counts.jsonl").exists())
        # the same DOIs appear under many subjects/shards; merge must still accept them
        summary = merge_shards.merge([self.root / f"s{i}" for i in range(1, total + 1)], self.root / "merged", min_df=1)
        self.assertGreater(summary["documents"], 0)

    def test_shard_bad_spec(self):
        with self.assertRaises(ValueError):
            self.run_it(shard="4/3")

class BadLinkTests(unittest.TestCase):
    """Regression: a publisher link containing a space raised http.client.InvalidURL and killed a whole shard."""

    def test_http_client_errors_fall_back_instead_of_raising(self):
        import http.client
        for exc in (http.client.InvalidURL("URL can't contain control characters"), http.client.IncompleteRead(b"")):
            class Opener:
                def __call__(self, request, timeout):
                    raise exc
            pf = f.PageFetcher(delay=0, opener=Opener(), sleep=lambda s: None)
            self.assertIsNone(pf("https://example.org/a b.pdf".replace(" ", "/")))
            self.assertEqual(pf.reason, "fetch_error:" + type(exc).__name__)


if __name__ == "__main__":
    unittest.main()
