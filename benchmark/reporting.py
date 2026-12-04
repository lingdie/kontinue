"""Benchmark bundle format, environment inventory and offline comparison."""
from collections import Counter
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import platform
import subprocess


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def new_report(run_id, profile, config, suites):
    repo = Path(__file__).resolve().parent.parent
    def git(*args):
        try:
            return subprocess.check_output(["git", *args], cwd=repo, text=True,
                                           stderr=subprocess.DEVNULL).strip()
        except (OSError, subprocess.CalledProcessError):
            return None

    dirty = git("status", "--porcelain")
    return {"schema_version": 1, "run_id": run_id, "started_at": utc_now(),
            "client": {"os": platform.system(), "arch": platform.machine(),
                       "python": platform.python_version(), "git_head": git("rev-parse", "HEAD"),
                       "dirty": bool(dirty) if dirty is not None else None,
                       "github_run_id": os.getenv("GITHUB_RUN_ID")},
            "profile": profile, "config": config, "suites": suites, "cases": [], "errors": []}


def cluster_metadata(context):
    def get(*args):
        return json.loads(subprocess.check_output(["kubectl", "--context", context, "--request-timeout=8s",
                                                   "get", *args, "-o", "json"], timeout=12))
    workers = []
    for node in get("nodes", "-l", "kontinue.sh/memory-ckpt-ready=true")["items"]:
        status = node["status"]
        workers.append({"name": node["metadata"]["name"], "cpu": status["capacity"]["cpu"],
                        "memory": status["capacity"]["memory"],
                        **{k: status["nodeInfo"][k] for k in ("architecture", "kubeletVersion", "kernelVersion")}})
    images = {}
    for pod in get("pods", "-n", "kontinue-system")["items"]:
        for c in pod["status"].get("containerStatuses", []):
            images.setdefault(c["image"], set()).add(c["imageID"])
    deployment = get("deploy/kontinue-apiserver", "-n", "kontinue-system")
    flags = deployment["spec"]["template"]["spec"]["containers"][0]["args"]
    return {"context": context, "workers": workers, "images": {k: sorted(v) for k, v in images.items()},
            "pool_flags": [f for f in flags if f.startswith(("--min-idle-slots=", "--idle-burst-buffer=",
                                                             "--cold-burst-extra="))]}


def finalize(report):
    for row in report["cases"]:
        samples = row["samples"]
        good = [s for s in samples if "error" not in s]
        row["attempted"], row["successful"] = len(samples), len(good)
        row["wall_ms"] = round(row["wall_ms"], 3)
        row["successful_per_s"] = round(1000 * len(good) / row["wall_ms"], 3) if row["wall_ms"] else 0
        row["allocations"] = dict(Counter(s["allocation"] for s in good if "allocation" in s))
        row["latency_ms"] = {}
        for key in sorted({k for s in good for k in s if k.endswith("_ms")}):
            values = sorted(s[key] for s in good if key in s)
            row["latency_ms"][key] = {f"p{p}": values[math.ceil(p * len(values) / 100) - 1] for p in (50, 95, 99)}
    complete = {r["suite"] for r in report["cases"]} == set(report["suites"])
    passed = all(r["attempted"] and r["successful"] == r["attempted"] for r in report["cases"])
    report["status"] = "passed" if complete and passed and not report["errors"] else "failed"
    report["finished_at"] = utc_now()


def summary(report):
    lines = ["# Kontinue benchmark", "", f"**{report['profile']} · {report['status']}** · {report['started_at']}",
             "", f"Client checkout `{report['client']['git_head']}` (dirty: {report['client']['dirty']}). "
             f"Load generator: {report['client']['os']} {report['client']['arch']}, Python {report['client']['python']}."]
    if "cluster" in report:
        cluster = report["cluster"]
        lines += ["", f"Kubernetes context `{cluster['context']}`, {len(cluster['workers'])} worker(s). "
                  + " ".join(f"`{flag}`" for flag in cluster["pool_flags"])]
        for worker in cluster["workers"]:
            lines.append(f"- {worker['name']} · {worker['architecture']} · Kubernetes {worker['kubeletVersion']} · "
                         f"node-reported {worker['cpu']} CPUs / {worker['memory']} memory")
    lines += ["", "## Workloads", "",
              "| Suite | Load | Successful / attempted | Successful/s | Carrier allocations |",
              "|---|---|---:|---:|---|"]
    for row in report["cases"]:
        allocations = ", ".join(f"{k} {v}" for k, v in row["allocations"].items())
        lines.append(f"| {row['suite']} | {row['case']} | {row['successful']} / {row['attempted']} | "
                     f"{row['successful_per_s']:.2f} | {allocations or '—'} |")
    lines += ["", "## Client latency", "", "| Suite | Load | Operation | P50 ms | P95 ms | P99 ms |",
              "|---|---|---|---:|---:|---:|"]
    for row in report["cases"]:
        for name, q in row["latency_ms"].items():
            lines.append(f"| {row['suite']} | {row['case']} | {name.removesuffix('_ms')} | "
                         f"{q['p50']:.2f} | {q['p95']:.2f} | {q['p99']:.2f} |")
    errors = list(report["errors"])
    for row in report["cases"]:
        errors.extend(f"{row['suite']} {row['case']}: {s['error']}" for s in row["samples"] if "error" in s)
    if errors:
        lines += ["", "## Failures", ""] + [f"- {e} ({n}×)" for e, n in Counter(errors).items()]
    lines += ["", "Nearest-rank percentiles use successful trials. At small sample counts P95 and P99 can "
              "both be the slowest observation. The JSON includes raw observations, effective profile, "
              "environment and cleanup status. [Report data](./report.json)", ""]
    return "\n".join(lines)


def write_bundle(directory, report):
    (directory / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    (directory / "summary.md").write_text(summary(report))


def load_report(path):
    data = json.loads((path / "report.json" if path.is_dir() else path).read_text())
    if data["schema_version"] != 1 or data["status"] != "passed":
        raise ValueError(f"{path}: expected a passing version 1 report")
    return data


def compare(args):
    base, cand = load_report(args.baseline), load_report(args.candidate)
    if base["config"] != cand["config"] or base["template"] != cand["template"]:
        raise ValueError("workload profile or template configuration differs")
    if args.fail_percent is not None and not (math.isfinite(args.fail_percent) and args.fail_percent >= 0):
        raise ValueError("--fail-percent must be finite and nonnegative")

    def metrics(report):
        return {(r["suite"], r["case"], metric): value["p95"]
                for r in report["cases"] for metric, value in r["latency_ms"].items()}

    old, new = metrics(base), metrics(cand)
    if not old or old.keys() != new.keys():
        raise ValueError("reports contain different or empty sets of latency measurements")
    print("| Suite | Load | Operation | Baseline P95 ms | Candidate P95 ms | Change |")
    print("|---|---|---|---:|---:|---:|")
    failed = False
    for key, before in old.items():
        after = new[key]
        change = 100 * (after - before) / before if before else (math.inf if after else 0)
        print(f"| {' | '.join(key)} | {before:.2f} | {after:.2f} | {change:+.1f}% |")
        if args.fail_percent is not None and change > args.fail_percent:
            failed = True
    return 3 if failed else 0
