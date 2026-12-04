import contextlib
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest

from reporting import compare, finalize


def one_case(samples):
    report = {"schema_version": 1, "suites": ["schedule-burst"], "errors": [],
              "config": {"concurrency": [1]}, "template": {"tier": "default"},
              "cases": [{"suite": "schedule-burst", "case": "c=1", "samples": samples, "wall_ms": 20}]}
    finalize(report)
    return report


class BundleTest(unittest.TestCase):
    def test_failed_trial_is_counted_but_excluded_from_percentiles(self):
        report = one_case([{"api_ack_ms": 10}, {"error": "HTTP 503"}])
        self.assertEqual(report["status"], "failed")
        row = report["cases"][0]
        self.assertEqual((row["successful"], row["attempted"]), (1, 2))
        self.assertEqual(row["latency_ms"]["api_ack_ms"]["p95"], 10)
        self.assertEqual(one_case([])["status"], "failed")

    def test_compare_gate_and_compatibility(self):
        with TemporaryDirectory() as directory, contextlib.redirect_stdout(io.StringIO()):
            args = SimpleNamespace(baseline=Path(directory) / "a", candidate=Path(directory) / "b", fail_percent=10)
            args.baseline.write_text(json.dumps(one_case([{"api_ack_ms": 100}])))
            args.candidate.write_text(json.dumps(one_case([{"api_ack_ms": 110}])))
            self.assertEqual(compare(args), 0)
            candidate = one_case([{"api_ack_ms": 111}])
            args.candidate.write_text(json.dumps(candidate))
            self.assertEqual(compare(args), 3)
            candidate["config"]["concurrency"] = [2]
            args.candidate.write_text(json.dumps(candidate))
            with self.assertRaises(ValueError):
                compare(args)
