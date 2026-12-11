import unittest

from topic_crawl import Page, canonical, crawl
from archive_collect import collect


class TopicTests(unittest.TestCase):
    def test_extract_and_follow_only_registered_topic(self):
        registry = [
            dict(host="example.org", path="/science/", sector="science", field="physics",
                 subfield="quantum", rights="review_required"),
            dict(host="other.org", path="/", sector="creative", field="music",
                 subfield="theory", rights="review_required"),
        ]
        seen = []

        def fetch(url):
            seen.append(url)
            page = Page()
            page.feed('<html lang="en"><nav>hidden</nav><p>' + "quantum wave " * 100 +
                      '</p><a href="/science/next#x">next</a><a href="/private">private</a>'
                      '<a href="https://other.org/">other</a></html>')
            return page

        docs = list(collect(crawl(registry, "physics", fetch, 10, keywords=["quantum"]), registry, 5))
        self.assertEqual(seen, ["https://example.org/science/", "https://example.org/science/next"])
        self.assertEqual(len(docs), 1)
        self.assertNotIn("hidden", docs[0]["text"])
        self.assertEqual(docs[0]["field"], "physics")

    def test_budget_and_language(self):
        registry = [dict(host="example.org", path="/", sector="science", field="physics", subfield="general")]
        seen = []

        def fetch(url):
            seen.append(url)
            page = Page()
            page.feed('<html lang="fr"><a href="/next">next</a></html>')
            return page

        self.assertEqual(list(crawl(registry, "physics", fetch, 1)), [])
        self.assertEqual(len(seen), 1)

    def test_canonical(self):
        self.assertIsNone(canonical("http://example.org/a"))
        self.assertIsNone(canonical("https://user@example.org/a"))
        self.assertEqual(canonical("https://EXAMPLE.org/a?q=1#x"), "https://example.org/a?q=1")

    def test_malformed_links_are_skipped_not_fatal(self):
        self.assertIsNone(canonical("https://elsewhere.org:invalid/path"))
        self.assertIsNone(canonical("https://[bad/path"))
        registry = [dict(host="example.org", path="/", sector="science", field="physics", subfield="general")]
        seen = []

        def fetch(url):
            seen.append(url)
            page = Page()
            page.feed('<html lang="en"><p>' + "quantum wave " * 100 + '</p><a href="https://elsewhere.org:invalid/x">bad</a>'
                      '<a href="/ok">ok</a></html>')
            return page

        docs = list(crawl(registry, "physics", fetch, 5, keywords=["quantum"]))
        self.assertEqual(seen, ["https://example.org/", "https://example.org/ok"])
        self.assertEqual(len(docs), 2)


if __name__ == "__main__":
    unittest.main()
