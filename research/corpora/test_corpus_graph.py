import json
import tempfile
import unittest
from pathlib import Path

import time

from corpus_graph import document_features, title_documents, write_graph


class CorpusGraphTests(unittest.TestCase):
    def test_local_context_and_phrase(self):
        nodes, edges = document_features("quantum wave\nmusic rhythm", set())
        self.assertIn("quantum wave", nodes)
        self.assertIn(("quantum", "wave"), edges)
        self.assertNotIn(("music", "wave"), edges)

    def test_document_frequency_and_no_text_retention(self):
        def doc(id_, text, source):
            return dict(id=id_, sector="science", field="physics", subfield="general",
                        source=source, text=text)
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp)
            summary = write_graph([doc("a","wave pulse wave pulse","one"),
                                   doc("b","wave pulse","one"),
                                   doc("c","other term","two"),
                                   doc("duplicate","wave pulse","two")],p,set())
            self.assertEqual(summary["documents"],3)
            rows = (p/"science--physics"/"nodes.tsv").read_text().splitlines()
            self.assertIn("wave\t2\t0.50000000",rows)
            provenance = [json.loads(x) for x in (p/"provenance.jsonl").read_text().splitlines()]
            self.assertTrue(all("text" not in r for r in provenance))
            self.assertFalse((p/"documents.jsonl").exists())


    def test_context_window_extraction_is_linear_in_line_length(self):
        start = time.perf_counter()
        nodes, edges = document_features("quantum wave " * 20000, set())
        self.assertIn(("quantum", "wave"), edges)
        self.assertLess(time.perf_counter() - start, 5)

    def test_title_tsv_quotes_are_literal(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp)
            (p / "hier.tsv").write_text("domain_id\tsector\tfield\tsubfield\trecord_kind\nd\tscience\tphysics\tgeneral\ttitle\n")
            (p / "titles.tsv").write_text('1\td\t"Hadron-in-fat-jet\'\'\n2\td\tsecond title\n3\td\tthird title\n')
            docs = list(title_documents([p / "titles.tsv"], [p / "hier.tsv"]))
            self.assertEqual([d["id"] for d in docs], ["1", "2", "3"])
            self.assertTrue(docs[0]["text"].startswith('"Hadron'))


if __name__ == "__main__":
    unittest.main()
