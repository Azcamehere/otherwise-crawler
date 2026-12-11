import unittest

from translate_en import MAX_LANGUAGES, Translator, Unavailable, chunks, download


class TranslateTests(unittest.TestCase):
    def test_chunks_respect_size_and_keep_every_word(self):
        text = "One two three. Four five six! " * 40 + "x" * 1000
        pieces = chunks(text, 100)
        self.assertTrue(all(len(p) <= 100 for p in pieces))
        self.assertEqual("".join(" ".join(pieces).split()), "".join(text.split()))

    def test_model_downloads_are_https_on_the_model_host_only(self):
        for bad in ("http://argos-net.com/v1/m.argosmodel", "https://example.org/m.argosmodel", "file:///etc/passwd"):
            with self.assertRaises(ValueError, msg=bad):
                download(bad, None)

    def test_models_are_loaded_once_per_language_and_capped(self):
        loads = []

        def loader(code):
            loads.append(code)
            return lambda text: f"[{code}] {text}"

        t = Translator(loader=loader, detect=lambda text: "de")
        self.assertEqual(t.translate("a", "de"), "[de] a")
        t.translate("b", "de")
        self.assertEqual(loads, ["de"])
        for n in range(MAX_LANGUAGES - 1):
            t.translate("x", f"l{n}")
        with self.assertRaises(Unavailable):
            t.translate("x", "one-too-many")

    def test_long_text_is_truncated_before_translation(self):
        t = Translator(loader=lambda code: len, detect=lambda text: "de")
        self.assertEqual(t.translate("a" * 100_000, "de"), 20_000)


if __name__ == "__main__":
    unittest.main()
