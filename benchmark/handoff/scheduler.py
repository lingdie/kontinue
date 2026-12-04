"""Join the VM scheduler, PostgreSQL sync windows and fixed-work samples to SDK waves."""

import argparse
import csv
import gzip
import json
import re
import statistics as st
from collections import defaultdict
from pathlib import Path

from report import pct
from split import ts

EVENT = re.compile(r"^\s*(.*?)-(\d+)\s+\[\d+\]\s+\S+\s+(\d+)\.(\d+): (.*)")
SWITCH = re.compile(
    r"sched_switch: prev_comm=(.*?) prev_pid=(\d+) prev_prio=\d+ prev_state=(\S+) ==> next_comm=(.*?) next_pid=(\d+) "
)
WAKE = re.compile(r"sched_wakeup(?:_new)?: comm=(.*?) pid=(\d+) ")


def intervals(lines):
    markers, sync, waits = [], [], []
    ready, pending = {}, {}
    checked = False
    for line in lines:
        if "entries-in-buffer/entries-written:" in line:
            a, b = re.search(r"(\d+)/(\d+)", line).groups()
            assert a == b, "trace overflow"
            checked = True
        m = EVENT.match(line)
        if not m:
            continue
        name, pid, sec, frac, body = m.groups()
        t = int(sec) * 1000000 + int(frac[:6].ljust(6, "0"))
        if body.startswith("tracing_mark_write: clock "):
            markers.append((t, int(body.split()[-1]) // 1000))
        elif name.startswith("postgres") and body.startswith("sys_fdatasync"):
            if "(fd:" in body:
                pending[pid] = t
            elif pid in pending:
                assert body.endswith("-> 0x0")
                sync.append((pending.pop(pid), t))
        elif m := SWITCH.match(body):
            _prev, p, state, nxt, n = m.groups()
            if p != "0" and state.startswith("R"):
                ready[p] = t
            else:
                ready.pop(p, None)
            if n in ready:
                start = ready.pop(n)
                if t >= start:
                    waits.append((start, t, nxt))
        elif m := WAKE.match(body):
            ready.setdefault(m[2], t)
    assert checked and len(markers) == 2
    offsets = [b - a for a, b in markers]
    offset = round(st.mean(offsets))
    return (
        [(a + offset, b + offset) for a, b in sync],
        [(a + offset, b + offset, n) for a, b, n in waits],
        abs(offsets[1] - offsets[0]),
    )


def overlap(window, spans):
    start, end = window
    total = 0
    for a, b in sorted(spans):
        lo, hi = max(a, start), min(b, end)
        if hi > lo:
            total += hi - lo
            start = hi
    return total


def extract(w, path):
    with gzip.open(path, "rt") as f:
        sync, waits, drift = intervals(f)
    spans = defaultdict(dict)
    for s in w["spans"]:
        spans[s["tid"]].setdefault(s["name"], []).append((ts(s["start"]), ts(s["end"])))

    def by_request(name):
        return [spans[r["tid"]][name][0] for r in w["rows"]]

    start = min(a for a, b in by_request("apiserver.create_sandbox"))
    end = max(b for a, b in by_request("hydrator.hydrate_slot"))
    pts = w["points"]
    assert len({p["Result"] for p in pts}) == 1
    row = {"block": w["block"], "arm": w["arm"], "clock_delta_us": drift}
    for k, points in [
        ("first", pts[:1]),
        ("early", pts[:4]),
        ("all", [p for p in pts if p["Start"] // 1000 <= end]),
    ]:
        for field in ("CPU", "Wall"):
            row[k + "_" + field] = round(st.median(p[field] for p in points) / 1000, 3)
    # Compare fixed elapsed windows, weighting each wave equally.
    for lo, hi in [(0, 60), (90, 120)]:
        samples = [
            p["CPU"] / 1000
            for p in pts
            if lo <= (p["Start"] - pts[0]["Start"]) / 1e6 < hi
        ]
        row[f"cpu_us_{lo}_{hi}ms"] = round(st.median(samples), 3)
    # Native intervals overlap. Count each diagnostic sample once.
    native = by_request("runsc.restore")
    active = [p for p in pts if any(a <= p["Start"] // 1000 <= b for a, b in native)]
    row["native_probe_us"] = round(st.median(p["CPU"] for p in active) / 1000, 3)
    row["native_wall_us"] = round(st.median(p["Wall"] for p in active) / 1000, 3)
    row["native_samples"] = len(active)
    row["first_to_api_ms"] = round((start - pts[0]["Start"] / 1000) / 1000, 3)
    for k, name in [("save", "handoff.save"), ("intent", "handoff.intent")]:
        if name not in spans[w["rows"][0]["tid"]]:
            continue
        windows = by_request(name)
        row[k + "_sync_overlap_ms"] = round(
            st.mean(overlap(win, sync) for win in windows) / 1000, 3
        )
    times = [b - a for a, b in sync if start <= a <= b <= end]
    row["sync_count"] = len(times)
    row["sync_mean_ms"] = round(st.mean(times) / 1000, 3)
    for k, prefix in [
        ("pg", "postgres"),
        ("kube", "kube-apiserver"),
        ("service", "service"),
        ("sentry", "gvisor_sentry"),
    ]:
        delays = [
            b - a
            for a, b, n in waits
            if n.startswith(prefix) and start <= a <= b <= end
        ]
        row[k + "_runqueue_p95_ms"] = round(pct(delays, 95) / 1000, 3)
    return row


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("waves", type=Path)
    ap.add_argument("traces", type=Path)
    ap.add_argument("output", type=Path)
    args = ap.parse_args()
    with args.waves.open() as src, args.output.open("w", newline="") as out:
        writer = None
        for line in src:
            w = json.loads(line)
            if w["block"] < 0:
                continue
            path = args.traces / f"{args.waves.stem}-{w['arm']}-{w['block']}.gz"
            row = extract(w, path)
            if writer is None:
                writer = csv.DictWriter(out, fieldnames=row, lineterminator="\n")
                writer.writeheader()
            writer.writerow(row)
            out.flush()


if __name__ == "__main__":
    main()
