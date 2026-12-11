import unittest
from collect_openalex import sample_subfield

def work(i, sid="3103"):
    return {"id": f"https://openalex.org/W{i}", "title": f"Example {i}",
            "primary_topic": {"subfield": {"id": f"https://openalex.org/subfields/{sid}"}}}

class CollectionTests(unittest.TestCase):
    def test_pagination_and_dedup(self):
        seen = []
        def fetch(params, key):
            seen.append(params.copy())
            return [work(i) for i in range(100)] if params["page"] == 1 else [work(99), work(100)]
        got = sample_subfield("3103", 101, 42, "mock", fetch)
        self.assertEqual([f"W{i}" for i in range(101)], [r["id"] for r in got])
        self.assertEqual([1, 2], [p["page"] for p in seen])
        self.assertEqual("primary_topic.subfield.id:3103,language:en,type:article|review", seen[0]["filter"])
    def test_wrong_subfield_rejected(self):
        with self.assertRaises(ValueError):
            sample_subfield("3103", 1, 42, "mock", lambda *_: [work(1, "3104")])
    def test_blank_titles_excluded(self):
        blank = work(1)
        blank["title"] = None
        got = sample_subfield("3103", 2, 42, "mock", lambda *_: [blank, work(2)])
        self.assertEqual(["W2"], [r["id"] for r in got])

if __name__ == "__main__":
    unittest.main()
