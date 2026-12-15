import json
import tempfile
import unittest
from pathlib import Path
from urllib.error import HTTPError

import cdx_probe as cp


class ProbeTests(unittest.TestCase):
    def test_records_rows_errors_and_every_variant(self):
        def get(url):
            if "matchType=domain" in url:
                raise HTTPError(url, 503, "busy", {}, None)
            if "collapse=urlkey" in url and "from=" not in url:
                return "application/json", ""
            return "application/json", json.dumps([["timestamp", "original"], ["2015", "http://x/"]])
        results = cp.probe(["nasa.gov/"], get)
        self.assertEqual([r["variant"] for r in results], ["collector", "no_collapse", "status_only", "year_2015", "domain", "unfiltered"])
        by = {r["variant"]: r for r in results}
        self.assertEqual(by["collector"]["rows"], 0)
        self.assertEqual(by["no_collapse"]["rows"], 1)
        self.assertEqual(by["domain"]["error"], "HTTP 503")

    def test_main_writes_counts_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "o"
            cp.Archive = lambda delay: type("A", (), {"get": lambda self, url, retries=1: ("t", "")})()
            cp.main(["--output", str(out), "--scope", "a.org/"])
            data = json.loads((out / "probe.json").read_text())
            self.assertEqual(len(data), 6)
            self.assertTrue(all("rows" in r for r in data))

    def test_scopes_file_supplies_scopes(self):
        with tempfile.TemporaryDirectory() as tmp:
            tsv = Path(tmp) / "s.tsv"
            tsv.write_text("host\tpath\ta.org\t/\nb.org\t/x/\n", encoding="utf-8")
            out = Path(tmp) / "o"
            cp.Archive = lambda delay: type("A", (), {"get": lambda self, url, retries=1: ("t", "")})()
            cp.main(["--output", str(out), "--scopes-file", str(tsv)])
            data = json.loads((out / "probe.json").read_text())
            self.assertEqual({r["scope"] for r in data}, {"a.org/", "b.org/x/"})


if __name__ == "__main__":
    unittest.main()
