import tempfile
import unittest
from pathlib import Path

from cdx_rows import read_scopes, run_scopes


class ScopesFileTests(unittest.TestCase):
    def test_scopes_come_from_host_and_path_columns(self):
        with tempfile.TemporaryDirectory() as d:
            f = Path(d) / "c.tsv"
            f.write_text("host\tpath\tsector\nexample.org\t/\tscience\ncriterion.com\t/current\tcreative\n", encoding="utf-8")
            self.assertEqual(read_scopes(f), ["example.org/", "criterion.com/current"])

    def test_sector_filter(self):
        with tempfile.TemporaryDirectory() as d:
            f = Path(d) / "c.tsv"
            f.write_text("host\tpath\tsector\na.org\t/\tai\nb.org\t/x\tscience\n", encoding="utf-8")
            self.assertEqual(read_scopes(f, "ai"), ["a.org/"])
            self.assertEqual(read_scopes(f), ["a.org/", "b.org/x"])

    def test_candidate_file_has_no_registered_hosts(self):
        here = Path(__file__).resolve().parent
        registered = {l.split("\t")[0] for l in (here / "archive-sources.tsv").read_text(encoding="utf-8").splitlines()[1:]}
        self.assertFalse({s.split("/")[0] for s in read_scopes(here / "candidate-sources.tsv")} & registered)


class RetryPassTests(unittest.TestCase):
    ROWS = '[["timestamp","original","mimetype","statuscode","digest"],["20240101000000","https://a.org/p","text/html","200","D1"]]'

    def fake(self, failures):
        """A get that raises for a scope's first `failures[scope]` calls and then answers one https row."""
        calls = {}

        def get(url):
            scope = next(s for s in failures if s.split("/")[0] in url)
            calls[scope] = calls.get(scope, 0) + 1
            if calls[scope] <= failures[scope]:
                raise OSError("connection refused")
            return "application/json", self.ROWS.replace("a.org", scope.split("/")[0])
        return get, calls

    def test_a_failed_scope_is_asked_again_after_a_pause_and_succeeds(self):
        get, calls = self.fake({"a.org/": 1, "b.org/": 0})
        pauses = []
        out = run_scopes(["a.org/", "b.org/"], get, passes=3, pause=7, sleep=pauses.append)
        self.assertEqual([r["scope"] for r in out], ["a.org/", "b.org/"])
        self.assertTrue(all("error" not in r for r in out))
        self.assertEqual(pauses, [7])
        self.assertEqual(calls, {"a.org/": 2, "b.org/": 1})

    def test_a_scope_that_never_answers_keeps_its_last_error_and_pass_count(self):
        get, _ = self.fake({"a.org/": 99})
        out = run_scopes(["a.org/"], get, passes=3, pause=0, sleep=lambda s: None)
        self.assertEqual(out[0]["passes"], 3)
        self.assertIn("OSError", out[0]["error"])

    def test_one_pass_is_the_old_behaviour_and_never_sleeps(self):
        get, calls = self.fake({"a.org/": 1})
        out = run_scopes(["a.org/"], get, passes=1, sleep=lambda s: self.fail("slept"))
        self.assertIn("error", out[0])
        self.assertEqual(calls["a.org/"], 1)

    def test_an_answered_scope_with_no_usable_rows_is_not_retried(self):
        calls = []

        def get(url):
            calls.append(url)
            return "application/json", "[]"
        out = run_scopes(["a.org/"], get, passes=3, sleep=lambda s: self.fail("slept"))
        self.assertEqual(len(calls), 1)
        self.assertEqual(out[0].get("rows"), 0)


if __name__ == "__main__":
    unittest.main()
