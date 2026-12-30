import io
import json
import unittest

import run


class BenchmarkTests(unittest.TestCase):
    def test_only_complete_successful_output_matches(self):
        for name, output, wrong in [
            ("02-pr-checks-jq", "none failing", "none failing?"),
            ("07-python-four-children", "170", "171"),
            ("08-python-compute", "150 7149", "150 7148"),
        ]:
            with self.subTest(task=name):
                _, expected = run.fixtures.TASKS[name]
                sample = {"exit": 0, "output": output, "truncated": False}
                self.assertTrue(run.correct(name, sample, expected))
                for change in [{"exit": 1}, {"truncated": True}, {"output": wrong}]:
                    with self.subTest(change=change):
                        self.assertFalse(run.correct(name, {**sample, **change}, expected))

    def test_late_warmup_and_other_script_do_not_count(self):
        def row(trace, peak, **fields):
            return json.dumps({"message": "memory.store", "trace_id": trace,
                               "provider": "gh", "memory.peak.bytes": peak, **fields})

        log = io.BytesIO("\n".join([
            row("a", 8, span={"fuel.consumed": 100}),
            row("b", 4, span={"fuel.consumed": 102}),
            row("warmup", 99, span={"fuel.consumed": 500}),
            row("a", 7, capability="gh.pull-request.read", **{"fuel.consumed": 5}),
            row("help", 10, span={"fuel.consumed": 80}),
            row("b", 6, capability="gh.pull-request.read", **{"fuel.consumed": 7}),
        ]).encode())
        records = run.stores(log, {"a", "b", "help"})
        self.assertNotIn("warmup", records)
        self.assertEqual(run.usage(records, "01-pr-view", ["a", "b"]), {"gh": (107, 8)})
        self.assertEqual(run.usage(records, "12-gh-help", ["help"]), {"gh": (80, 10)})

    def test_missing_sample_cannot_be_offset_by_duplicate_records(self):
        records = {"a": [("gh", 1, 2)] * 4, "b": []}
        with self.assertRaises(RuntimeError):
            run.usage(records, "01-pr-view", ["a", "b"])


if __name__ == "__main__":
    unittest.main()
