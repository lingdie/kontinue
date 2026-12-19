"""Verify soak accounting without a client, credentials or a running cluster."""

import argparse
import json
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import retention_soak as soak


class RetentionSoakTest(unittest.TestCase):
    def test_missed_interval(self) -> None:
        self.assertFalse(soak.missed_interval(120, 120, 120.1))
        self.assertTrue(soak.missed_interval(120, 120, 3_600))
        self.assertTrue(soak.missed_interval(120, 180, 180))
        self.assertTrue(soak.missed_interval(120, 120, 10))

    def test_failed_job_redacts_error_details(self) -> None:
        work = MagicMock()
        work.create.side_effect = TimeoutError("sensitive request detail")
        self.assertEqual(
            soak.exercise(work, 0), {"failed_stage": "create", "error": "TimeoutError"}
        )

    def test_gap_restarts_clock_and_preserves_failed_window(self) -> None:
        args = argparse.Namespace(
            context="kind-test",
            seconds=120,
            interval=120,
            concurrency=1,
            hold=0,
            image="example",
            drain=0,
        )
        clock = [0.0]
        waits = iter([3600, 120])

        def sleep(_: float) -> None:
            clock[0] += next(waits)

        client = MagicMock()
        client.create_template.return_value = {"phase": "Ready", "goldenSnapshotId": "snap"}
        cluster = {"workers": [{"name": "test-worker"}]}
        usage = {"test-worker": {"busy": False, "skippedMounts": 0, "groups": {}}}
        with (
            tempfile.TemporaryFile(mode="w+") as out,
            patch.object(soak, "cluster_metadata", return_value=cluster),
            patch.object(soak, "Client", return_value=client),
            patch.object(soak, "inventory", return_value=usage),
            patch.object(soak, "exercise", return_value={"verified_ms": 10}),
            patch.object(soak, "time") as timer,
        ):
            timer.monotonic.side_effect = lambda: clock[0]
            timer.time.side_effect = lambda: clock[0]
            timer.sleep.side_effect = sleep
            self.assertFalse(soak.run(args, out))
            out.seek(0)
            rows = [json.loads(line) for line in out]
        end = next(r for r in rows if r["event"] == "end")
        self.assertEqual((end["rounds"], end["continuous_rounds"], end["duration_s"]), (2, 1, 120))
        self.assertEqual(rows[-1]["gaps"], 1)
        self.assertTrue(rows[-1]["drained"])
        client.delete_template.assert_called_once()
        client._request.assert_called_once_with("DELETE", "/v1/snapshots/snap")
