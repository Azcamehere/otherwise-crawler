import unittest
from query_secondary import query


class SecondaryQueryTests(unittest.TestCase):
    def test_field_budget_and_evidence(self):
        rows = [
            {"term": "wave", "field_rates": "science:physics=0.2|creative:music=0.1",
             "qualifying_domain_df_over_size": "physics:2/10|music:2/20"},
            {"term": "pulse", "field_rates": "science:physics=0.3",
             "qualifying_domain_df_over_size": "physics:3/10"},
        ]
        result = query(rows, ["WAVE", "pulse"], 1)
        self.assertEqual(result["science:physics"][0]["term"], "pulse")
        self.assertEqual(result["creative:music"][0]["domain_evidence"], "physics:2/10|music:2/20")
        self.assertEqual(len(result["science:physics"]), 1)
        self.assertEqual(query(rows, ["missing"]), {})

    def test_hyphens_apostrophes_and_accents_reach_the_index(self):
        rows = [{"term": term, "field_rates": "science:physics=0.1", "qualifying_domain_df_over_size": "physics:2/10"}
                for term in ("long-term", "x-ray", "schrödinger", "don't")]
        for asked, stored in (("long-term", "long-term"), ("X-Ray", "x-ray"), ("Schrödinger", "schrödinger"), ("don't", "don't")):
            self.assertEqual([m["term"] for m in query(rows, [asked])["science:physics"]], [stored])

    def test_real_index_entries_are_reachable(self):
        import csv
        from query_secondary import HERE
        with (HERE / "cross-field-terms.tsv").open(encoding="utf-8", newline="") as source:
            rows = list(csv.DictReader(source, delimiter="\t"))
        found = {m["term"] for field in query(rows, ["long-term", "x-ray", "schrödinger"], 100).values() for m in field}
        self.assertEqual(found, {"long-term", "x-ray", "schrödinger"})


if __name__ == "__main__":
    unittest.main()
