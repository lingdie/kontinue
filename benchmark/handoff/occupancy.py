"""Account scheduled thread time in the VM during the native restore burst."""

import csv
import gzip
import json
import re
import statistics as st
import sys
from collections import Counter
from pathlib import Path

from scheduler import EVENT, SWITCH, intervals
from split import ts


def role(comm):
    if comm.startswith("swapper/"):
        return "idle"
    if comm in ("gvisor_sentry", "runsc", "exe"):
        return "runtime"
    if comm in ("service", "postgres", "redis-server", "kube-apiserver", "kthandoff"):
        return comm
    if comm in (
        "ptp",
        "host-local",
        "portmap",
        "loopback",
        "iptables",
        "nft",
        "ip",
        "kindnetd",
    ):
        return "network"
    if comm.startswith(("containerd", "kubelet", "runc", "systemd", "etcd")):
        return "node"
    return "other"


def account(lines, start, end):
    _sync, waits, _drift = intervals(lines)
    markers = []
    switches = []
    for line in lines:
        if "sched_switch:" not in line and "tracing_mark_write:" not in line:
            continue
        m = EVENT.match(line)
        if not m:
            continue
        body = m[5]
        t = int(m[3]) * 1000000 + int(m[4][:6].ljust(6, "0"))
        if body.startswith("tracing_mark_write: clock "):
            markers.append(int(body.split()[-1]) // 1000 - t)
        elif sw := SWITCH.match(body):
            cpu = int(re.search(r"\[(\d+)\]\s+\S+\s+\d+\.", line)[1])
            switches.append((t, cpu, sw[1], sw[4]))
    offset = round(st.mean(markers))
    cpu_time, ready = Counter(), Counter()
    last = {}
    for t, cpu, prev, nxt in switches:
        t += offset
        since = last.get(cpu, (start, None))[0]
        cpu_time[role(prev)] += max(0, min(end, t) - max(start, since))
        last[cpu] = (t, nxt)
    for since, nxt in last.values():
        cpu_time[role(nxt)] += max(0, end - max(start, since))
    assert sum(cpu_time.values()) == len(last) * (end - start)
    for a, b, name in waits:
        ready[role(name)] += max(0, min(end, b) - max(start, a))
    result = {"window_ms": (end - start) / 1000, "observed_cpus": len(last)}
    for k in (
        "idle",
        "runtime",
        "service",
        "postgres",
        "redis-server",
        "kube-apiserver",
        "node",
        "network",
        "kthandoff",
        "other",
    ):
        result[k + "_cpu_ms"] = cpu_time[k] / 1000
        result[k + "_ready_ms"] = ready[k] / 1000
    return result


def main(src, traces, dest):
    with src.open() as f, dest.open("w", newline="") as out:
        writer = None
        for line in f:
            w = json.loads(line)
            if w["block"] < 0:
                continue
            native = [s for s in w["spans"] if s["name"] == "runsc.restore"]
            assert len(native) == 16
            a = min(ts(s["start"]) for s in native)
            b = max(ts(s["end"]) for s in native)
            path = traces / f"{src.stem}-{w['arm']}-{w['block']}.gz"
            with gzip.open(path, "rt") as events:
                row = dict(
                    block=w["block"], arm=w["arm"], **account(events.readlines(), a, b)
                )
            if src.stem == "handoffidle":
                creates = [
                    s
                    for s in w["spans"]
                    if s["name"] == "replenisher.create_carrier_pod"
                ]
                row["pod_create_overlaps"] = sum(
                    ts(s["start"]) < b and ts(s["end"]) > a for s in creates
                )
            if writer is None:
                writer = csv.DictWriter(out, fieldnames=row, lineterminator="\n")
                writer.writeheader()
            writer.writerow(row)


if __name__ == "__main__":
    main(*map(Path, sys.argv[1:]))
