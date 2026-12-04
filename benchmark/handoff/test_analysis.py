import unittest

from audit import peak
from occupancy import account
from scheduler import intervals, overlap
from split import split


class TimelineTest(unittest.TestCase):
    def test_peak_excludes_touching_intervals(self):
        self.assertEqual(peak([(1, 4), (2, 3), (3, 5)]), 2)

    def test_sync_overlap_clips_and_unions_concurrent_backends(self):
        self.assertEqual(overlap((10, 30), [(21, 35), (5, 15), (12, 18), (40, 42)]), 17)

    def test_schedule_and_clock(self):
        def event(us, body):
            return f"postgres-12 [001] ...1. 100.000{us:03}: {body}"

        lines = [
            "# entries-in-buffer/entries-written: 6/6",
            event(0, "tracing_mark_write: clock 200000000000"),
            event(2, "sys_fdatasync(fd: 0x11)"),
            event(4, "sched_wakeup: comm=postgres pid=12 prio=120 target_cpu=001"),
            event(
                8,
                "sched_switch: prev_comm=a prev_pid=13 prev_prio=120 prev_state=S ==> next_comm=postgres next_pid=12 next_prio=120",
            ),
            event(9, "sys_fdatasync -> 0x0"),
            event(10, "tracing_mark_write: clock 200000010000"),
        ]
        sync, waits, drift = intervals(lines)
        self.assertEqual(sync, [(200000002, 200000009)])
        self.assertEqual(waits, [(200000004, 200000008, "postgres")])
        self.assertEqual(drift, 0)
        usage = account(lines, 200000003, 200000009)
        self.assertEqual(usage["postgres_cpu_ms"], 0.001)
        self.assertEqual(usage["postgres_ready_ms"], 0.004)
        self.assertEqual(usage["other_cpu_ms"], 0.005)
        lines[0] = "# entries-in-buffer/entries-written: 5/6"
        with self.assertRaises(AssertionError):
            intervals(lines)

    def test_receive_wait_overlaps_api_work(self):
        def stamp(ms):
            return f"2026-01-01T00:00:00.{ms:03}Z"

        times = [
            ("apiserver.create_sandbox", 0, 100),
            ("handoff.intent", 0, 10),
            ("placement.select_and_claim_slot", 10, 40),
            ("handoff.fence", 35, 38),
            ("handoff.reserve", 38, 39),
            ("handoff.save", 40, 44),
            ("db.update", 41, 44),
            ("handoff.finish", 44, 45),
            ("handoff.unlock", 45, 46),
            ("handoff.send", 46, 47),
            ("handoff.receive", 24, 48),
            ("hydrator.hydrate_slot", 49, 90),
            ("runsc.restore", 55, 80),
        ]
        w = {
            "block": 0,
            "arm": "normal",
            "rows": [
                {
                    "tid": "t",
                    "node": "n",
                    "ready": 120,
                    "api": 105,
                    "pool": "WARM_POOL",
                    "arena": "L1_TMPFS",
                    "prepared": False,
                }
            ],
            "spans": [
                {"tid": "t", "name": n, "start": stamp(a), "end": stamp(b)}
                for n, a, b in times
            ],
        }
        (row,) = split(w)
        self.assertEqual(row["claim_to_worker"], 10)
        self.assertEqual(row["gap"], 9)
        self.assertEqual(row["transport"], 2)
        self.assertEqual(row["admit"], 1)
        self.assertEqual(row["gap_other"], 0)
        self.assertEqual(row["save_update"], 3)


if __name__ == "__main__":
    unittest.main()
