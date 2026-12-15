import tempfile
import unittest
from pathlib import Path

from cdx_rows import read_scopes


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


if __name__ == "__main__":
    unittest.main()
