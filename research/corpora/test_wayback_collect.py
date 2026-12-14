import json
import unittest
from urllib.error import HTTPError, URLError

from archive_collect import collect
from translate_en import Translator, Unavailable
from wayback_collect import Archive, archived_key, ArchiveRedirect, captures, capture_date, cdx_url, parse_cdx, replay_url, sample_captures

SOURCE = dict(host="example.org", path="/science/", sector="science", field="physics",
              subfield="quantum", rights="review_required")
HEADER = ["timestamp", "original", "mimetype", "statuscode", "digest"]


def row(ts, url, digest="D"):
    return [ts, url, "text/html", "200", digest]


class WaybackTests(unittest.TestCase):
    def test_cdx_scope_and_filters(self):
        url = cdx_url(SOURCE, 50, "2010")
        for part in ("url=example.org%2Fscience%2F", "matchType=prefix", "statuscode%3A200",
                     "mimetype%3Atext%2Fhtml", "collapse=urlkey", "limit=50", "from=2010"):
            self.assertIn(part, url)
        self.assertEqual(parse_cdx(""), [])

    def test_sampling_spreads_years_and_deduplicates_urls(self):
        rows = parse_cdx(json.dumps([HEADER,
            row("20050101000000", "https://example.org/science/a"),
            row("20050202000000", "https://example.org/science/b"),
            row("20150101000000", "https://example.org/science/c"),
            row("20150303000000", "https://example.org/science/a"),
            row("20150404000000", "http://example.org/science/insecure")]))
        picked = sample_captures(rows, 2)
        self.assertEqual([r["original"][-1] for r in picked], ["a", "c"])

    def test_http_originals_count_as_their_https_equivalent(self):
        self.assertEqual(archived_key("http://www.noaa.gov:80/"), "https://www.noaa.gov/")
        self.assertEqual(archived_key("http://noaa.gov/a?x=1"), "https://noaa.gov/a?x=1")
        self.assertEqual(archived_key("https://noaa.gov/a"), "https://noaa.gov/a")
        for refused in ("http://noaa.gov:8080/", "http://user:pw@noaa.gov/", "ftp://noaa.gov/", "http://[bad"):
            self.assertIsNone(archived_key(refused), refused)
        rows = parse_cdx(json.dumps([HEADER,
            row("20180101000000", "http://example.org:80/science/a"),
            row("20190101000000", "https://example.org/science/a"),
            row("20190202000000", "http://example.org/science/b")]))
        picked = sample_captures(rows, 5)
        self.assertEqual([r["original"] for r in picked], ["http://example.org:80/science/a", "http://example.org/science/b"])
        self.assertEqual(replay_url(picked[0]), "https://web.archive.org/web/20180101000000id_/http://example.org:80/science/a")

    def test_replay_is_unmodified_capture(self):
        r = dict(timestamp="20150101000000", original="https://example.org/science/a")
        self.assertEqual(replay_url(r), "https://web.archive.org/web/20150101000000id_/https://example.org/science/a")
        self.assertEqual(capture_date("20150101000000"), "2015-01-01T00:00:00+00:00")

    def test_redirects_stay_inside_archive(self):
        handler = ArchiveRedirect()
        self.assertIsNone(handler.redirect_request(None, None, 302, "", {}, "https://evil.example/x"))

    def test_records_feed_collector_and_failures_are_recorded(self):
        body = json.dumps([HEADER, row("20050101000000", "https://example.org/science/a"),
                           row("20150101000000", "https://example.org/science/b", "E")])

        def fetch(url):
            if url.endswith("/b"):
                raise HTTPError(url, 403, "blocked", {}, None)
            return "text/html", '<html lang="en"><p>' + "quantum wave " * 100 + "</p></html>"

        failures, stats = [], {}
        records = captures([SOURCE], "physics", lambda u: body, fetch, 5, failures, stats=stats)
        docs = list(collect(records, [SOURCE], 5))
        self.assertEqual(len(docs), 1)
        self.assertEqual(docs[0]["date"], "2005-01-01T00:00:00+00:00")
        self.assertEqual(failures[0]["timestamp"], "20150101000000")
        self.assertEqual(stats, {"sources_queried": 1, "captures_selected": 2, "pages_yielded": 1})
        with self.assertRaises(ValueError):
            list(captures([SOURCE], "missing", lambda u: body, fetch, 5, []))


    def test_diagnostics_name_empty_sources_and_count_short_pages(self):
        empty = json.dumps([HEADER])
        stats = {}
        self.assertEqual(list(captures([SOURCE], "physics", lambda u: empty, lambda u: None, 5, [], stats=stats)), [])
        self.assertEqual(stats["sources_without_captures"], [SOURCE["host"] + SOURCE["path"]])
        body = json.dumps([HEADER, row("20050101000000", "https://example.org/science/a")])
        short = lambda u: ("text/html", '<html lang="en"><p>too short</p></html>')
        stats = {}
        self.assertEqual(list(captures([SOURCE], "physics", lambda u: body, short, 5, [], stats=stats)), [])
        self.assertEqual(stats.get("skipped_short"), 1)
        self.assertNotIn("pages_yielded", stats)

    def test_empty_cdx_answer_is_asked_again_before_it_is_believed(self):
        empty, body = json.dumps([HEADER]), json.dumps([HEADER, row("20050101000000", "https://example.org/science/a")])
        answers = iter([empty, empty, body])
        stats = {}
        list(captures([SOURCE], "physics", lambda u: next(answers), lambda u: ("text/html", "<html lang=\"en\"></html>"), 5, [], stats=stats))
        self.assertEqual(stats["cdx_empty_retried"], 2)
        self.assertEqual(stats["captures_selected"], 1)
        self.assertNotIn("sources_without_captures", stats)
        calls, stats = [], {}
        list(captures([SOURCE], "physics", lambda u: calls.append(u) or empty, lambda u: None, 5, [], stats=stats, empty_retries=1))
        self.assertEqual(len(calls), 2)
        self.assertEqual(stats["sources_without_captures"], [SOURCE["host"] + SOURCE["path"]])

    def test_transient_timeouts_are_retried_then_raised(self):
        client = Archive(delay=1.0)
        client.delay = 0
        client.backoff = 0
        calls = []

        class Opener:
            def open(self, request, timeout):
                calls.append(1)
                raise URLError("timed out")

        client.opener = Opener()
        with self.assertRaises(URLError):
            client.get("https://web.archive.org/x")
        self.assertEqual(len(calls), 5)

    def test_truncated_responses_are_retried_then_become_url_errors(self):
        """Regression: a chunked response cut off mid-body raised IncompleteRead, which no caller handled."""
        import http.client
        client = Archive(delay=1.0)
        client.delay = 0
        client.backoff = 0
        calls = []

        class Opener:
            def open(self, request, timeout):
                calls.append(1)
                raise http.client.IncompleteRead(b"")

        client.opener = Opener()
        with self.assertRaises(URLError):
            client.get("https://web.archive.org/x")
        self.assertEqual(len(calls), 5)


    def test_untagged_and_foreign_pages_are_detected_and_translated(self):
        body = json.dumps([HEADER, row("20050101000000", "https://example.org/science/a"),
                           row("20060101000000", "https://example.org/science/b", "E"),
                           row("20070101000000", "https://example.org/science/c", "F"),
                           row("20080101000000", "https://example.org/science/d", "G")])
        languages = {"untagged-es": "es", "untagged-en": "en", "untagged-xx": "xx", "tagged-fr": "fr"}
        names = {"a": "untagged-es", "b": "untagged-en", "c": "untagged-xx", "d": "tagged-fr"}

        def fetch(url):
            lang = ' lang="fr"' if url.endswith("d") else ""
            return "text/html", f"<html{lang}><p>" + (names[url[-1]] + " ") * 200 + "</p></html>"

        def detect(text):
            return languages[text.split()[0]]

        def loader(code):
            if code == "xx":
                raise Unavailable("no model")
            return lambda text: "translated " + text

        t = Translator(loader=loader, detect=detect)
        stats = {}
        records = list(captures([SOURCE], "physics", lambda u: body, fetch, 5, [], stats=stats, translator=t))
        self.assertEqual(sorted(h["warc-record-id"] for h, _ in records),
                         ["wayback:20050101000000:D:translated-es", "wayback:20060101000000:E", "wayback:20080101000000:G:translated-fr"])
        self.assertEqual(sorted(text.split()[0] for _, text in records), ["translated", "translated", "untagged-en"])
        self.assertEqual(stats["translated"], 2)
        self.assertEqual(stats["detected_english"], 1)
        self.assertEqual(stats["skipped_untranslatable"], 1)

    def test_without_a_translator_untagged_pages_are_still_dropped(self):
        body = json.dumps([HEADER, row("20050101000000", "https://example.org/science/a")])
        stats = {}
        self.assertEqual(list(captures([SOURCE], "physics", lambda u: body, lambda u: ("text/html", "<html><p>x</p></html>"), 5, [], stats=stats)), [])
        self.assertEqual(stats["skipped_not_english"], 1)

class ShardedMainTests(unittest.TestCase):
    def test_shard_owns_only_its_sources_and_empty_shard_succeeds(self):
        import sys
        import tempfile
        from pathlib import Path
        from unittest import mock

        import shard
        import wayback_collect
        with tempfile.TemporaryDirectory() as tmp:
            registry = Path(tmp) / "r.tsv"
            registry.write_text("host\tpath\tsector\tfield\tsubfield\trights\n"
                                "example.org\t/science/\tscience\tphysics\tquantum\treview_required\n")
            owner = next(i for i in (1, 2) if shard.owns("example.org/science/", i, 2))
            idle = 3 - owner
            out = Path(tmp) / "idle"
            argv = ["wayback_collect.py", "physics", "--registry", str(registry), "--no-translate", "--shard", f"{idle}/2",
                    "--output", str(out)]
            with mock.patch.object(sys, "argv", argv), mock.patch.object(wayback_collect, "Archive") as archive:
                wayback_collect.main()
            archive.return_value.get.assert_not_called()
            info = json.loads((out / "shard.json").read_text())
            self.assertEqual((info["sources"], info["documents"], info["index"], info["total"]), ([], 0, idle, 2))
            self.assertEqual(json.loads((out / "manifest.json").read_text())["documents"], 0)
            argv = ["wayback_collect.py", "physics", "--registry", str(registry), "--shard", "3/2", "--output", str(Path(tmp) / "bad")]
            with mock.patch.object(sys, "argv", argv), self.assertRaises(SystemExit):
                wayback_collect.main()


class DefaultWindowTests(unittest.TestCase):
    def test_cdx_query_defaults_to_the_https_era_and_an_explicit_from_wins(self):
        import sys
        import tempfile
        from pathlib import Path
        from unittest import mock

        import wayback_collect
        with tempfile.TemporaryDirectory() as tmp:
            registry = Path(tmp) / "r.tsv"
            registry.write_text("host\tpath\tsector\tfield\tsubfield\trights\n"
                                "example.org\t/science/\tscience\tphysics\tquantum\treview_required\n")
            for extra, expected in (([], "from=" + wayback_collect.DEFAULT_FROM), (["--from", "2005"], "from=2005")):
                argv = ["wayback_collect.py", "physics", "--registry", str(registry), "--no-translate",
                        "--output", str(Path(tmp) / ("o" + expected)), *extra]
                with mock.patch.object(sys, "argv", argv), mock.patch.object(wayback_collect, "Archive") as archive, \
                        mock.patch.object(wayback_collect.time, "sleep"), self.assertRaises(SystemExit):
                    archive.return_value.get.return_value = ("application/json", "[]")
                    wayback_collect.main()
                urls = [c.args[0] for c in archive.return_value.get.call_args_list]
                self.assertTrue(any(expected in u for u in urls), (expected, urls))

class CollapseTests(unittest.TestCase):
    """Regression: collapse=digest returned hundreds of versions of one page; one row per URL is what sampling needs."""

    def test_query_collapses_on_url_not_digest(self):
        url = cdx_url({"host": "example.org", "path": "/"}, 500)
        self.assertIn("collapse=urlkey", url)
        self.assertNotIn("collapse=digest", url)

class SecondPassTests(unittest.TestCase):
    """Regression: sources whose CDX query timed out were lost for the whole run (5 of 18 creative sources)."""

    PAGE = '<html lang="en"><p>' + "quantum wave " * 100 + "</p></html>"

    def test_failed_index_query_is_retried_after_the_other_sources(self):
        other = dict(SOURCE, host="other.org", path="/")
        body = json.dumps([HEADER, row("20050101000000", "https://example.org/science/a")])
        order = []

        def query(url):
            order.append("example" if "example.org" in url else "other")
            if "example.org" in url and order.count("example") == 1:
                raise URLError("timed out")
            return body

        failures, stats = [], {}
        records = captures([SOURCE, other], "science", query, lambda u: ("text/html", self.PAGE), 5, failures,
                           stats=stats, second_pass_pause=0)
        self.assertEqual(len(list(records)), 2)
        self.assertEqual(order, ["example", "other", "example"])
        self.assertEqual((stats["cdx_deferred"], stats["cdx_recovered"]), (1, 1))
        self.assertEqual(failures, [])

    def test_a_source_that_fails_twice_is_recorded_once(self):
        failures = []

        def query(url):
            raise URLError("timed out")

        records = captures([SOURCE], "physics", query, lambda u: None, 5, failures, second_pass_pause=0)
        self.assertEqual(list(records), [])
        self.assertEqual([f["source"] for f in failures], ["example.org/science/"])


if __name__ == "__main__":
    unittest.main()
