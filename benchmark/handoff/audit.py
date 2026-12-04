"""Check identities and quantify concurrency, admission delays and resource counters."""

import json
import statistics as st
import sys
from collections import Counter, defaultdict
from itertools import accumulate
from pathlib import Path

from split import split, ts


def peak(intervals):
    events = sorted((t, delta) for a, b in intervals for t, delta in ((a, 1), (b, -1)))
    return max(accumulate(delta for _, delta in events))


def audit(paths):
    seen = set()
    peaks = defaultdict(Counter)
    ranks = defaultdict(list)
    counts = Counter()
    for path in paths:
        with path.open() as src:
            for line in src:
                wave = json.loads(line)
                if wave["block"] < 0:
                    continue
                assert len(wave["rows"]) == 16 and wave["pool"] == [20, 20]
                for r in wave["rows"]:
                    assert r["id"] not in seen
                    seen.add(r["id"])
                for name in ("pgscan_direct", "pswpin", "pswpout"):
                    counts[name] += wave["post"][name] - wave["pre"][name]
                for before, after in zip(
                    wave["node_before"], wave["node_after"], strict=True
                ):
                    counts["nr_throttled"] += (
                        after["nr_throttled"] - before["nr_throttled"]
                    )
                starts = {}
                for name in ("hydrator.hydrate_slot", "runsc.restore"):
                    windows = {
                        s["tid"]: (ts(s["start"]), ts(s["end"]))
                        for s in wave["spans"]
                        if s["name"] == name
                    }
                    assert len(windows) == 16
                    peaks[name][peak(windows.values())] += 1
                    if name == "runsc.restore":
                        starts = {tid: span[0] for tid, span in windows.items()}
                per_node = defaultdict(list)
                for row in split(wave):
                    per_node[row["node"]].append(row)
                for node_rows in per_node.values():
                    assert len(node_rows) == 8
                    for i, row in enumerate(
                        sorted(node_rows, key=lambda r: starts[r["tid"]])
                    ):
                        ranks[path.stem, wave["arm"], i // 4].append(row)
    print(
        "Distinct sandbox IDs",
        len(seen),
        "peak concurrency histograms",
        dict(peaks),
        "counter increments",
        counts,
    )
    for group, rows in sorted(ranks.items()):
        print(
            group,
            "mean ms",
            {
                k: round(st.mean(float(r[k]) for r in rows), 3)
                for k in ("queue", "native", "worker", "ready")
            },
        )


if __name__ == "__main__":
    audit(map(Path, sys.argv[1:]))
