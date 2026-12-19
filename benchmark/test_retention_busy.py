"""Check the busy-worker drill without a cluster or tenant credentials."""

import argparse
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import retention_busy as busy


class BusyRetentionTest(unittest.TestCase):
    def test_requires_live_template(self) -> None:
        with patch.object(busy.subprocess, "check_output", return_value=b"/snap/old\0"):
            with self.assertRaises(ValueError):
                busy.retired_directories("node", "golden")
        listing = b"/snap/golden\0/snap/old\0"
        with patch.object(busy.subprocess, "check_output", return_value=listing):
            self.assertEqual(busy.retired_directories("node", "golden"), 1)

    def test_rejects_replacement_guest(self) -> None:
        guest = MagicMock()
        guest.get_info.return_value = {"currentNodeId": "worker", "executionId": 2}
        with patch.object(busy, "inventory", return_value={"worker": {"busy": True}}):
            with self.assertRaises(ValueError):
                busy.observe("worker", "golden", guest, {"executionId": 1}, "probe", "marker")

    def test_requires_both_backlogs_and_a_colocated_job(self) -> None:
        for case in ("drained", "elsewhere", "no-records", "no-snapshots", "failed", "timeout"):
            with self.subTest(case=case):
                self.assertEqual(self.run_drill(case), case == "drained")

    def run_drill(self, case: str) -> bool:
        args = argparse.Namespace(
            context="kind-test", rounds=1, concurrency=1, image="example", drain=15
        )
        node = "test-worker"
        cluster = {"workers": [{"name": node}]}
        client = MagicMock()
        client.create_template.return_value = {"phase": "Ready", "goldenSnapshotId": "golden"}
        workload = MagicMock()
        workload.create.return_value = (MagicMock(), {"currentNodeId": node})
        workload.audit.return_value = []
        row = {"origin": node if case != "elsewhere" else "test-worker2"}
        if case == "failed":
            row["error"] = "TimeoutError"
        empty = {"retired_directories": 0, "release_records": 0}
        backlog = {
            "retired_directories": int(case != "no-snapshots"),
            "release_records": int(case != "no-records"),
        }
        with (
            tempfile.TemporaryFile(mode="w+") as out,
            patch.object(busy, "cluster_metadata", return_value=cluster),
            patch.object(busy, "Client", return_value=client),
            patch.object(busy, "Workload", return_value=workload),
            patch.object(busy, "marker_process", return_value=("probe", "marker")),
            patch.object(busy, "exercise", return_value=row),
            patch.object(busy, "observe", side_effect=[empty, backlog, empty]),
            patch.object(busy, "time") as timer,
        ):
            timer.monotonic.side_effect = [0, 16 if case == "timeout" else 1, 11]
            passed = busy.run(args, out)
        self.assertEqual(workload.cleanup.call_count, 2)
        client.delete_template.assert_called_once()
        client._request.assert_called_once_with("DELETE", "/v1/snapshots/golden")
        return passed
