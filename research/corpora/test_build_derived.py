import json
import tempfile
import unittest
from pathlib import Path

import build_derived


class BuildDerivedTests(unittest.TestCase):
    def test_builds_independent_collections_and_annotates_manifests(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            titles = tmp / "t.tsv"
            titles.write_text("a:1\tx_one\tquantum wave pulse\na:2\tx_one\tquantum wave echo\n")
            hierarchy = tmp / "h.tsv"
            hierarchy.write_text("domain_id\tsector\tfield\tsubfield\trecord_kind\nx_one\tscience\tphysics\tgeneral\tresearch_title\n")
            original = build_derived.HERE
            build_derived.HERE = tmp
            try:
                summary = build_derived.build(tmp / "out", ["demo"], {"demo": ("t.tsv", "h.tsv")}, "abc123")
            finally:
                build_derived.HERE = original
            self.assertEqual(summary, {"demo": 2})
            manifest = json.loads((tmp / "out" / "demo" / "graph-manifest.json").read_text())
            self.assertEqual((manifest["record_kind"], manifest["source_revision"]), ("title", "abc123"))
            self.assertTrue((tmp / "out" / "demo" / "science--physics" / "vectors.jsonl").is_file())
            self.assertFalse(any(p.suffix in {".txt", ".html"} for p in (tmp / "out").rglob("*")))

    def test_every_registered_input_exists(self):
        for name, (titles, hierarchy) in build_derived.COLLECTIONS.items():
            self.assertTrue((build_derived.HERE / titles).is_file(), name)
            self.assertTrue((build_derived.HERE / hierarchy).is_file(), name)


if __name__ == "__main__":
    unittest.main()
