import io
import json
import unittest
from contextlib import redirect_stdout

import pipeline_arguments as pa


class PipelineArgumentTests(unittest.TestCase):
    def run_main(self, argv, environ):
        out = io.StringIO()
        with redirect_stdout(out):
            pa.main(argv, environ)
        return json.loads(out.getvalue())

    def test_shard_appends_index_and_total(self):
        env = {"ARGUMENTS_JSON": '["science","--per-source","10"]', "CI_NODE_INDEX": "3", "CI_NODE_TOTAL": "8"}
        self.assertEqual(self.run_main(["shard"], env), ["science", "--per-source", "10", "--shard", "3/8"])

    def test_quotes_and_spaces_survive(self):
        env = {"ARGUMENTS_JSON": '["a \\"b\\" c"]', "CI_NODE_INDEX": "1", "CI_NODE_TOTAL": "2"}
        self.assertEqual(self.run_main(["shard"], env)[0], 'a "b" c')

    def test_caller_cannot_set_shard_or_pass_non_strings(self):
        for raw in ('["--shard","1/2"]', '["--shard=1/2"]', '[1]', '{}'):
            with self.assertRaises(ValueError):
                pa.shard_arguments(raw, 1, 2)

    def test_merge_arguments(self):
        self.assertEqual(self.run_main(["merge", "/x/shards"], {}), ["--shards", "/x/shards", "--min-df", "2"])
        self.assertEqual(self.run_main(["merge", "/x/shards"], {"MERGE_MIN_DF": "5"}), ["--shards", "/x/shards", "--min-df", "5"])
        for bad in ("0", "101", "x"):
            with self.assertRaises(ValueError, msg=bad):
                self.run_main(["merge", "/x/shards"], {"MERGE_MIN_DF": bad})

    def test_unknown_mode_exits(self):
        with self.assertRaises(SystemExit):
            pa.main(["bogus"], {})


if __name__ == "__main__":
    unittest.main()
