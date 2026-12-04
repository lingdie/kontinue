#!/usr/bin/env python3
"""Run repeatable workloads against Kontinue's public API and Gateway."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import secrets
import sys
from threading import Lock
import time

from opensandbox_m1 import TEMPLATE_WARMUP, create_to_ping
from reporting import cluster_metadata, compare, finalize, new_report, write_bundle

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "sdk/python"))
from kontinue import APIError, Client, Sandbox

PROFILES = json.loads((HERE / "profiles.json").read_text())
SUITES = ("schedule-burst", "cold-start", "steady-churn", "pause-resume", "stateful-fork", "wake-storm")
IMAGE = "ghcr.io/lingdie/kontinue/python-agent:dev"


def elapsed(start):
    return round((time.perf_counter() - start) * 1000, 3)


def error_label(exc):
    # API error bodies can contain deployment-specific details. Archive the status only.
    if isinstance(exc, APIError):
        return f"HTTP {exc.status} {exc.code}".strip()
    return str(exc) if type(exc) is ValueError else type(exc).__name__


class Workload:
    def __init__(self, client, template, prefix):
        self.client = client
        self.template = template
        self.prefix = prefix
        self.pending = set()
        self.reserved = set()
        self.lock = Lock()

    def reserve(self):
        sandbox_id = f"{self.prefix}-{secrets.token_hex(6)}"
        with self.lock:
            self.pending.add(sandbox_id)
            self.reserved.add(sandbox_id)
        return sandbox_id

    def create(self, cold=False, idle_timeout=300):
        sandbox_id = self.reserve()
        args = {"tier": sandbox_id} if cold else {}
        row = self.client.create_sandbox(sandboxId=sandbox_id, templateId=self.template,
                                         idleTimeoutSeconds=idle_timeout, **args)
        if row["sandboxId"] != sandbox_id:
            raise ValueError("server returned an unexpected sandbox ID")
        return Sandbox(self.client, row), row

    def delete(self, sandbox_id):
        self.client.delete_sandbox(sandbox_id)
        with self.lock:
            self.pending.remove(sandbox_id)

    def cleanup(self):
        def remove(sandbox_id):
            try:
                self.delete(sandbox_id)
            except APIError as exc:
                if exc.status != 404:
                    raise
                with self.lock:
                    self.pending.remove(sandbox_id)

        # IDs are reserved before the request so a lost response still has a cleanup path.
        if self.pending:
            with ThreadPoolExecutor(max_workers=8) as pool:
                list(pool.map(remove, sorted(self.pending)))

    def audit(self):
        def absent(sandbox_id):
            try:
                Sandbox(self.client, {"sandboxId": sandbox_id}).get_info()
            except APIError as exc:
                if exc.status == 404:
                    return True
                raise
            return False

        with ThreadPoolExecutor(max_workers=8) as pool:
            ids = sorted(self.reserved)
            return [sid for sid, gone in zip(ids, pool.map(absent, ids)) if not gone]

    def startup(self, cold=False, churn=False):
        start = time.perf_counter()
        sandbox, info = self.create(cold)
        ack = elapsed(start)
        if sandbox.commands.run("echo ready").stdout.strip() != "ready":
            raise ValueError("first guest command returned unexpected output")
        first_exec = elapsed(start)
        allocation = info["poolAllocation"]
        if cold and allocation != "COLD_FALLBACK":
            raise ValueError("fresh tier did not allocate a cold Carrier")
        row = {"api_ack_ms": ack, "first_exec_ms": first_exec, "allocation": allocation,
               "node": info.get("currentNodeId"), "arena": info.get("arenaTier")}
        if churn:
            self.delete(sandbox.sandbox_id)
            row["cycle_ms"] = elapsed(start)
        return row


def marker_process(sandbox):
    # The random value exists only in the environment of this live guest process.
    proc = sandbox.commands.run('exec env KT_BENCH_MARKER="$(cat /proc/sys/kernel/random/uuid)" sleep 600',
                                background=True)
    probe = f"tr '\\000' '\\n' < /proc/{proc.pid}/environ | sed -n 's/^KT_BENCH_MARKER=//p'"
    for _ in range(25):
        value = sandbox.commands.run(probe).stdout.strip()
        if len(value) == 36:
            return probe, value
        time.sleep(0.04)
    raise ValueError("guest marker process did not become ready")


def verify_marker(sandbox, probe, expected):
    start = time.perf_counter()
    if sandbox.commands.run(probe).stdout.strip() != expected:
        raise ValueError("restored guest process marker differs")
    return elapsed(start)


def trial(task, index):
    try:
        return task(index)
    except Exception as exc:
        return {"error": error_label(exc), "sample": index}


def batch(case, count, concurrency, task, rate=0):
    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        futures = []
        for i in range(count):
            if rate:
                time.sleep(max(0, start + i / rate - time.perf_counter()))
            futures.append(pool.submit(trial, task, i))
        case["samples"].extend(f.result() for f in futures)
    if rate:
        time.sleep(max(0, start + count / rate - time.perf_counter()))
    case["wall_ms"] += elapsed(start)


def run_suite(name, work, profile, cases):
    def case(label):
        row = {"suite": name, "case": label, "samples": [], "wall_ms": 0}
        cases.append(row)
        return row

    if name == "create-to-ping":
        concurrency = profile["concurrency"]
        for round_no in range(1, profile["rounds"] + 1):
            print(f"Readiness round {round_no}/{profile['rounds']}", flush=True)
            for _ in range(profile["warmup"]):
                create_to_ping(work, profile, warmup=True)
            row = case(f"round {round_no}, c={concurrency}")
            total = profile["samples_per_round"]
            for offset in range(0, total, concurrency):
                batch(row, min(concurrency, total - offset), concurrency, lambda _: create_to_ping(work, profile))
                work.cleanup()
                if offset + concurrency < total:
                    time.sleep(profile["batch_pause_s"])
        return

    if name in ("schedule-burst", "cold-start"):
        cold = name == "cold-start"
        for c in ([2] if cold else profile["concurrency"]):
            row = case(f"c={c}")
            count = profile["cold_samples"] if cold else profile["samples_per_level"]
            for offset in range(0, count, c):
                batch(row, min(c, count - offset), c, lambda _: work.startup(cold=cold))
                work.cleanup()
        return

    if name == "steady-churn":
        rate = profile["churn_rps"]
        count = rate * profile["churn_seconds"]
        batch(case(f"{rate} cycles/s"), count, max(profile["concurrency"]),
              lambda _: work.startup(churn=True), rate=rate)
        return

    rounds = profile["state_rounds"]
    if name == "wake-storm":
        callers = profile["wake_callers"]
        row = case(f"{callers} callers/guest")
        for _ in range(rounds):
            sandbox, initial = work.create()
            probe, marker = marker_process(sandbox)
            sandbox.pause()
            batch(row, callers, callers, lambda _: {"wake_exec_ms": verify_marker(sandbox, probe, marker)})
            if sandbox.get_info()["executionId"] != initial["executionId"] + 1:
                raise ValueError("wake fan-out did not advance the execution exactly once")
            work.cleanup()
        return

    children = profile["fork_children"]
    row = case("explicit resume" if name == "pause-resume" else f"1 to {children}")

    def restore(_):
        sandbox, _ = work.create()
        probe, marker = marker_process(sandbox)
        if name == "pause-resume":
            start = time.perf_counter()
            sandbox.pause()
            pause = elapsed(start)
            start = time.perf_counter()
            sandbox.resume()
            resume = elapsed(start)
            verify_marker(sandbox, probe, marker)
            return {"suspend_ms": pause, "resume_ms": resume, "resume_to_verified_ms": elapsed(start)}

        ids = [work.reserve() for _ in range(children)]
        start = time.perf_counter()
        forks = work.client.fork(sandbox.sandbox_id, count=children,
                                 children=[{"sandboxId": child} for child in ids])
        fork_ms = elapsed(start)
        if {r.get("sandboxId") for r in forks} != set(ids) or len(forks) != children:
            raise ValueError("fork returned partial or unexpected children")
        for info in forks:
            verify_marker(Sandbox(work.client, info), probe, marker)
        return {"fork_ms": fork_ms, "fork_to_verified_ms": elapsed(start)}

    for _ in range(rounds):
        batch(row, 1, 1, restore)
        work.cleanup()


def run(args):
    profile = PROFILES[args.profile]
    supported = profile.get("suites", SUITES)
    suites = list(dict.fromkeys(args.suite or supported))
    if not set(suites).issubset(supported):
        raise ValueError(f"profile {args.profile} supports {', '.join(supported)}")
    prefix = "bench-" + secrets.token_hex(8)
    out = args.output or HERE.parent / "tmp" / "benchmark" / prefix
    out.mkdir(parents=True, exist_ok=False)
    report = new_report(prefix, args.profile, profile, suites)
    client = Client(base_url=os.getenv("KONTINUE_API_URL", "http://127.0.0.1:18081"),
                    gateway_url=os.getenv("KONTINUE_GATEWAY_URL", "http://127.0.0.1:18080"),
                    timeout=profile.get("request_timeout_s", 120), retries=0)
    template_id = args.template_id or "tpl-" + prefix
    work = Workload(client, template_id, prefix)
    own_template = False
    try:
        if args.context:
            report["cluster"] = cluster_metadata(args.context)
        if args.template_id:
            tpl = client.get_template(template_id)
        else:
            own_template = True
            tpl = client.create_template(templateId=template_id, name=prefix, baseImage=args.image,
                                         warmupScript=TEMPLATE_WARMUP if "create-to-ping" in suites else "echo ready",
                                         pinInL1Tmpfs=True, traceHotPages=True)
        if tpl["phase"] != "Ready" or tpl["templateId"] != template_id:
            raise ValueError("expected a ready benchmark template")
        report["template"] = {key: tpl.get(key) for key in ("baseImage", "tier", "pinInL1Tmpfs", "traceHotPages")}
        if "create-to-ping" not in suites:
            for _ in range(profile["warmup"]):
                work.startup()
                work.cleanup()
        for suite in suites:
            print(f"Running {suite}", flush=True)
            run_suite(suite, work, profile, report["cases"])
            work.cleanup()
    except KeyboardInterrupt:
        report["errors"].append("interrupted")
        raise
    except Exception as exc:
        report["errors"].append(error_label(exc))
    finally:
        report["cleanup"] = {"reservedSandboxes": len(work.reserved), "verifiedAbsent": False}
        try:
            work.cleanup()
            surviving = work.audit()
            if surviving:
                work.pending.update(surviving)
                work.cleanup()
                surviving = work.audit()
            if surviving:
                work.pending.update(surviving)
                raise ValueError("benchmark sandboxes remain visible after deletion")
            report["cleanup"]["verifiedAbsent"] = True
        except Exception as exc:
            report["errors"].append(f"sandbox cleanup: {error_label(exc)}")
        report["cleanup"]["pendingSandboxes"] = sorted(work.pending)
        if own_template:
            try:
                client.delete_template(template_id)
                client.get_template(template_id)
                report["errors"].append(f"template still visible after deletion: {template_id}")
            except APIError as exc:
                if exc.status != 404:
                    report["errors"].append(f"delete {template_id}: {error_label(exc)}")
            except Exception as exc:
                report["errors"].append(f"delete {template_id}: {error_label(exc)}")
        finalize(report)
        write_bundle(out, report)
    print(f"{report['status']}: {out / 'summary.md'}", flush=True)
    return int(report["status"] != "passed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    cmds = parser.add_subparsers(dest="command", required=True)
    run_cmd = cmds.add_parser("run", help="run benchmarks and write a new report directory")
    run_cmd.add_argument("--profile", choices=PROFILES, default="smoke")
    run_cmd.add_argument("--suite", choices=(*SUITES, "create-to-ping"), action="append", help="repeat to select multiple suites")
    run_cmd.add_argument("--context", help="kubectl context for optional read-only environment metadata")
    run_cmd.add_argument("--template-id", help="reuse a ready template")
    run_cmd.add_argument("--image", default=IMAGE, help="base image when baking a template")
    run_cmd.add_argument("--output", type=Path, help="new bundle directory (default tmp/benchmark/<run-id>)")
    diff = cmds.add_parser("compare", help="compare P95 latency for matching workloads")
    diff.add_argument("baseline", type=Path)
    diff.add_argument("candidate", type=Path)
    diff.add_argument("--fail-percent", type=float, help="fail when a P95 increase exceeds this percentage")
    args = parser.parse_args()
    try:
        return run(args) if args.command == "run" else compare(args)
    except (OSError, ValueError, KeyError) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    sys.exit(main())
