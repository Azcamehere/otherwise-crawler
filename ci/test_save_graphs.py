import tempfile
import unittest
from pathlib import Path

import save_graphs as sg


def graph(root, extra=None):
    root = Path(root)
    (root / "science--physics").mkdir(parents=True)
    for name in ("nodes.tsv", "edges.tsv", "vectors.jsonl"):
        (root / "science--physics" / name).write_text("x", encoding="utf-8")
    (root / "graph-manifest.json").write_text("{}", encoding="utf-8")
    (root / "provenance.jsonl").write_text("", encoding="utf-8")
    for rel in extra or []:
        (root / rel).parent.mkdir(parents=True, exist_ok=True)
        (root / rel).write_text("x", encoding="utf-8")
    return root


class SaveGraphTests(unittest.TestCase):
    def test_saves_a_merged_graph_and_refuses_to_overwrite(self):
        with tempfile.TemporaryDirectory() as tmp:
            src, derived = graph(Path(tmp) / "src"), Path(tmp) / "derived"
            destination, count = sg.save(src, "cc-2026", derived)
            self.assertEqual(count, 5)
            self.assertTrue((destination / "science--physics" / "nodes.tsv").is_file())
            with self.assertRaises(ValueError):
                sg.save(src, "cc-2026", derived)
            sg.save(src, "cc-2026", derived, replace=True)

    def test_rejects_unexpected_files_and_non_graphs(self):
        with tempfile.TemporaryDirectory() as tmp:
            for extra in (["notes.txt"], ["science--physics/book.txt"], ["a/b/c.tsv"], ["Bad Dir/nodes.tsv"]):
                with self.assertRaises(ValueError, msg=extra):
                    sg.check(graph(Path(tmp) / ("g" + str(abs(hash(extra[0])))), extra))
            empty = Path(tmp) / "empty"
            empty.mkdir()
            with self.assertRaises(ValueError):
                sg.check(empty)

    def test_rejects_oversized_files_and_bad_names(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = graph(Path(tmp) / "src")
            with open(src / "provenance.jsonl", "wb") as f:
                f.truncate(sg.LIMIT + 1)
            with self.assertRaises(ValueError):
                sg.check(src)
            for name in ("../x", "A", "", "a b"):
                with self.assertRaises(ValueError):
                    sg.save(graph(Path(tmp) / ("n" + str(len(name)) + name.replace("/", "_"))), name, Path(tmp) / "d")


if __name__ == "__main__":
    unittest.main()
