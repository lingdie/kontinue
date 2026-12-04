"""Validate paired warm.py output and report SDK latency and stage durations."""

import argparse
import csv
import json
import statistics as st
from collections import Counter
from pathlib import Path

from audit import peak
from report import paired, pct, waves
from split import split, ts


def measured(waves, pairs):
    """Reject incomplete runs rather than dropping slow or incomplete waves."""
    expected = {(block, arm) for block in range(-1, pairs) for arm in ("now", "idle")}
    ids = set()
    for wave in waves:
        key = wave["block"], wave["arm"]
        if key not in expected:
            raise ValueError(f"Unexpected or duplicated wave {key}")
        expected.remove(key)
        rows = wave["rows"]
        if (
            wave["pool"] != [20, 20]
            or len(rows) != 16
            or sorted(Counter(r["template"] for r in rows).values()) != [8, 8]
        ):
            raise ValueError(f"Unexpected pool, concurrency or template mix for {key}")
        tids = {r["tid"] for r in rows}
        if len(tids) != 16:
            raise ValueError("Duplicate trace ID")
        peaks = {}
        for name, label in [
            ("hydrator.wait_native_restore", None),
            ("hydrator.hydrate_slot", "peak_worker"),
            ("runsc.restore", "peak_native"),
        ]:
            spans = [s for s in wave["spans"] if s["name"] == name]
            if len(spans) != 16 or {s["tid"] for s in spans} != tids:
                raise ValueError(f"Missing or duplicate {name} for {key}")
            if label:
                peaks[label] = peak((ts(s["start"]), ts(s["end"])) for s in spans)
        for raw, row in zip(rows, split(wave), strict=True):
            if raw["id"] in ids:
                raise ValueError("Repeated sandbox ID")
            ids.add(raw["id"])
            if key[0] >= 0:
                yield {**row, "api": raw["api"], **peaks}
    if expected:
        raise ValueError(f"Missing waves {sorted(expected)}")


def wave_summary(rows):
    for (block, arm), group in waves(rows).items():
        times = [r["ready"] for r in group]
        yield {
            "block": block,
            "arm": arm,
            "min": min(times),
            "median": st.median(times),
            "max": max(times),
            "peak_worker": group[0]["peak_worker"],
            "peak_native": group[0]["peak_native"],
            **{
                "mean_" + key: round(st.mean(r[key] for r in group), 3)
                for key in (
                    "ready",
                    "api",
                    "command",
                    "to_worker",
                    "placement",
                    "gap",
                    "worker",
                    "queue",
                    "native",
                )
            },
        }


def describe(rows):
    print("All durations in ms. Columns are mean, P50, P95, P99 and maximum.")
    for arm in ("now", "idle"):
        group = [r for r in rows if r["arm"] == arm]
        print(arm, len(group), "requests", Counter(r["node"] for r in group))
        for key in ("peak_worker", "peak_native"):
            print(key, "waves", Counter({r["block"]: r[key] for r in group}.values()))
        for key in (
            "ready",
            "api",
            "command",
            "to_worker",
            "placement",
            "gap",
            "worker",
            "queue",
            "native",
        ):
            values = [r[key] for r in group]
            print(
                key,
                *(
                    round(x, 3)
                    for x in (
                        st.mean(values),
                        pct(values, 50),
                        pct(values, 95),
                        pct(values, 99),
                        max(values),
                    )
                ),
            )
    print("Paired means, difference, 95% interval and count of lower idle waves.")
    print("Final four metrics use pooled percentiles or P90 minus P10 of wave maxima.")
    paired(rows, "idle", len(rows) // 32, control="now")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--pairs", type=int, default=20)
    args = parser.parse_args()
    if not __debug__ or args.pairs < 2 or args.pairs % 2:
        parser.error("Enable assertions and use a positive even pair count")
    with (args.directory / "waves.jsonl").open() as f:
        rows = list(measured(map(json.loads, f), args.pairs))
    for name, records in [
        ("requests.csv", rows),
        ("waves.csv", list(wave_summary(rows))),
    ]:
        with (args.directory / name).open("w", newline="") as out:
            writer = csv.DictWriter(out, fieldnames=records[0], lineterminator="\n")
            writer.writeheader()
            writer.writerows(records)
    describe(rows)
