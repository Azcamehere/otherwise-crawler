import tempfile
import unittest
from pathlib import Path

from stm_fulltext import RAW, catalog_documents, fetch


class StmFulltextTests(unittest.TestCase):
    def catalog(self, tmp, rows):
        path = Path(tmp) / "catalog.tsv"
        path.write_text("article_id\tfield\tsource_path\n" + "".join("\t".join(r) + "\n" for r in rows))
        return path

    def test_documents_are_pinned_and_labeled(self):
        seen = []
        with tempfile.TemporaryDirectory() as tmp:
            path = self.catalog(tmp, [("A1", "Computer Science", "SimpleText/SimpleText_auto/A1.txt")])
            docs = list(catalog_documents(path, getter=lambda url: seen.append(url) or "body"))
        self.assertEqual(seen, [RAW + "SimpleText/SimpleText_auto/A1.txt"])
        self.assertEqual(docs[0]["field"], "computer_science")
        self.assertIn("CC BY", docs[0]["rights"])

    def test_rejects_path_escape_and_unpinned_url(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self.catalog(tmp, [("A1", "Medicine", "../x.txt")])
            with self.assertRaises(ValueError):
                list(catalog_documents(path, getter=lambda url: ""))
        with self.assertRaises(ValueError):
            fetch("https://example.com/x.txt")


if __name__ == "__main__":
    unittest.main()
