"""Summarize same-request stages and paired whole-burst differences."""

import csv
import math
import random
import statistics as st
import sys
from collections import Counter, defaultdict
from pathlib import Path


def read(path):
    with path.open() as f:
        return list(csv.DictReader(f))


def pct(seq, p):
    return sorted(seq)[math.ceil(len(seq) * p / 100) - 1]


def mean(rows, key):
    return st.mean(float(r[key]) for r in rows)


def waves(rows):
    groups = defaultdict(list)
    for r in rows:
        groups[int(r["block"]), r["arm"]].append(r)
    assert all(len(x) == 16 for x in groups.values())
    return groups


def stages(rows):
    groups = waves(rows)
    ordered = sorted(groups.values(), key=lambda z: mean(z, "ready"))
    assert len(ordered) == 24
    nodes = sorted({r["node"] for r in rows})
    assert len(nodes) == 2
    for key in ("ready", "to_worker", "claim_to_worker", "worker", "native"):
        series = [
            [
                st.median(float(r[key]) for r in wave if r["node"] == node)
                for wave in ordered
            ]
            for node in nodes
        ]
        print(
            "Cross-node correlation of wave medians",
            key,
            round(st.correlation(*series), 3),
        )
    fastest = [r for wave in ordered[:6] for r in wave]
    slowest = [r for wave in ordered[-6:] for r in wave]
    print("stage mean, P50, P95, fast and slow quartile wave means")
    for k in [
        "ready",
        "to_worker",
        "before",
        "placement",
        "gap",
        "claim_to_worker",
        "claim_return",
        "save",
        "save_acquire",
        "save_update",
        "finish",
        "unlock",
        "send",
        "transport",
        "admit",
        "gap_other",
        "intent",
        "intent_acquire",
        "intent_begin",
        "intent_advisory",
        "intent_template",
        "intent_snapshot",
        "intent_insert",
        "intent_commit",
        "nodes",
        "lookup",
        "cold",
        "preview",
        "idle",
        "capacity",
        "eligibility",
        "fence",
        "fence_acquire",
        "reserve",
        "queue",
        "native",
        "worker",
        "after",
        "outside",
        "command",
    ]:
        vals = [float(r[k]) for r in rows]
        print(
            k,
            *[
                round(x, 3)
                for x in (
                    mean(rows, k),
                    pct(vals, 50),
                    pct(vals, 95),
                    mean(fastest, k),
                    mean(slowest, k),
                )
            ],
        )
    print(
        "Wave mean ready range", mean(ordered[0], "ready"), mean(ordered[-1], "ready")
    )
    print(
        "Slowest 5% distribution",
        Counter(
            r["block"] for r in sorted(rows, key=lambda r: -float(r["ready"]))[:20]
        ),
    )


def summary(directory):
    old = read(directory / "previous.csv")
    assert len(old) == 1280
    for arm in ("base", "once", "aot", "graph"):
        z = sorted(
            (r for r in old if r["arm"] == arm), key=lambda r: -float(r["ready"])
        )
        assert len(z) == 320
        for subset in (z, z[:16]):
            print(
                arm,
                len(subset),
                {
                    k: round(mean(subset, k), 3)
                    for k in ("before", "placement", "gap", "to_worker")
                },
            )
    stages(read(directory / "detail.csv"))


def paired(rows, candidate, count, sensors=None, control="quiet"):
    """Use the same block indices for both arms. Never resample individual requests."""
    groups = waves(rows)
    names = [control, candidate]
    rng = random.Random(1616)
    draws = [rng.choices(range(count), k=count) for _ in range(5000)]
    print(control, "->", candidate)

    def compare(k, a, b):
        diffs = [y - x for x, y in zip(a, b)]
        boot = [sum(diffs[i] for i in ix) / count for ix in draws]
        print(
            k,
            round(st.mean(a), 3),
            round(st.mean(b), 3),
            round(st.mean(diffs), 3),
            [round(pct(boot, p), 3) for p in (2.5, 97.5)],
            sum(v < 0 for v in diffs),
        )

    keys = [
        "ready",
        "to_worker",
        "before",
        "placement",
        "gap",
        "worker",
        "queue",
        "native",
        "after",
        "outside",
        "command",
    ]
    if "save" in rows[0]:
        keys += [
            "intent",
            "intent_acquire",
            "intent_commit",
            "preview",
            "eligibility",
            "save",
            "transport",
        ]
    for k in keys:
        compare(k, *[[mean(groups[i, arm], k) for i in range(count)] for arm in names])
    if sensors:
        sensor = {(int(r["block"]), r["arm"]): r for r in sensors}
        assert len(sensor) == 2 * count
        for k in list(sensors[0])[3:]:
            compare(
                k, *[[float(sensor[i, arm][k]) for i in range(count)] for arm in names]
            )
        for arm in names:
            for k, stage in [
                ("first_CPU", "to_worker"),
                ("early_CPU", "to_worker"),
                ("native_probe_us", "native"),
                ("native_probe_us", "ready"),
                ("sentry_runqueue_p95_ms", "native"),
                ("sync_mean_ms", "save"),
            ]:
                if stage not in rows[0]:
                    continue
                x = [float(sensor[i, arm][k]) for i in range(count)]
                y = [mean(groups[i, arm], stage) for i in range(count)]
                print("Pearson", arm, k, stage, round(st.correlation(x, y), 3))
        print(
            "max clock marker offset change us",
            max(float(r["clock_delta_us"]) for r in sensors),
        )
        print(
            "Minimum time from first probe completion to API start (ms)",
            min(
                float(r["first_to_api_ms"]) - float(r["first_Wall"]) / 1000
                for r in sensors
            ),
        )

    def metrics(seq):
        maxima = [max(z) for z in seq]
        flat = sorted(x for z in seq for x in z)
        return (
            pct(flat, 50),
            pct(flat, 95),
            pct(flat, 99),
            pct(maxima, 90) - pct(maxima, 10),
        )

    data = [
        [[float(r["ready"]) for r in groups[i, arm]] for i in range(count)]
        for arm in names
    ]
    a, b = map(metrics, data)
    boot = []
    for ix in draws:
        x, y = [metrics([g[i] for i in ix]) for g in data]
        boot.append([v - u for u, v in zip(x, y)])
    for j, k in enumerate(("P50", "P95", "P99", "spread")):
        print(
            k,
            round(a[j], 3),
            round(b[j], 3),
            round(b[j] - a[j], 3),
            [round(pct([v[j] for v in boot], p), 3) for p in (2.5, 97.5)],
        )


if __name__ == "__main__":
    directory = Path(sys.argv[1])
    summary(directory)
    for filename in ("occupancy.csv", "idle-occupancy.csv"):
        occupancy = read(directory / filename)
        for arm in sorted({r["arm"] for r in occupancy}):
            subset = [r for r in occupancy if r["arm"] == arm]
            print(
                "Native window means",
                arm,
                {
                    k: round(mean(subset, k), 3)
                    for k in subset[0]
                    if k not in ("arm", "block")
                },
            )
    paired(
        read(directory / "pulse.csv"), "pulse", 20, read(directory / "scheduler.csv")
    )
    for candidate in ("guest", "host"):
        paired(read(directory / "confirm.csv"), candidate, 18)
    paired(
        read(directory / "idle.csv"),
        "idle",
        16,
        read(directory / "idle-scheduler.csv"),
        control="now",
    )
