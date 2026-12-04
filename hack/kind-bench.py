#!/usr/bin/env python3
"""
Comprehensive one-click performance benchmark suite for local Kontinue Kind clusters.

Automatically discovers the cluster's configured warm-pool topology
(--min-idle-slots + --idle-burst-buffer per worker node) and sizes each suite
to match that warm pool without inflating excess idle carriers:

  1. template   - Golden template bake via Kubelet /checkpoint -> L1 tmpfs
  2. warm       - Warm-pool sandbox clone within minIdle floor (100% WARM_POOL)
  3. exec       - Steady-state Gateway /v1/process/exec RTT & QPS (echo & Python)
  4. fork       - Live 1-to-K stateful fork within minIdle floor
  5. cold       - Pure cold-fallback carrier pod creation & hydration
  6. overflow   - Burst (2x targetIdle) -> stateful exec -> suspend -> warm wake storm
  7. sustained  - Paced steady-state lifecycle churn matched to warm replenishment rate

Outputs structured JSON and Markdown reports under tmp/kind-bench-*.{json,md}
and keeps tmp/kind-bench-latest.{json,md} updated.
"""

from __future__ import annotations

import argparse
import collections
import concurrent.futures
import json
import os
import secrets
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import benchmark_overflow as bo


DEFAULT_SUITES = ("template", "warm", "exec", "fork", "cold", "overflow", "sustained")


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--suites",
        default=os.environ.get("BENCH_SUITES", "all"),
        help="Comma-separated list of suites or 'all' (default: all)",
    )
    parser.add_argument(
        "--quick",
        action="store_true",
        default=os.environ.get("BENCH_QUICK") == "1",
        help="Run reduced sample sizes for fast smoke benchmarking",
    )
    parser.add_argument(
        "--allow-dirty",
        action="store_true",
        default=os.environ.get("BENCH_ALLOW_DIRTY") == "1",
        help="Proceed even if existing sandboxes are running in the cluster",
    )
    parser.add_argument(
        "--drain-only",
        action="store_true",
        help="Drain all sandboxes and trim excess blank carrier pods back to targetIdle, then exit",
    )
    parser.add_argument(
        "--report-dir",
        default=bo.REPORT_DIR,
        help="Directory for JSON and Markdown benchmark reports",
    )
    return parser.parse_args()


def resolve_suites(spec: str):
    if spec.strip().lower() in ("", "all"):
        return list(DEFAULT_SUITES)
    chosen = [s.strip().lower() for s in spec.split(",") if s.strip()]
    unknown = [s for s in chosen if s not in DEFAULT_SUITES]
    if unknown:
        raise ValueError(f"unknown suite(s): {', '.join(unknown)}; valid: {', '.join(DEFAULT_SUITES)}")
    return chosen


def kubectl_json(*args):
    raw = subprocess.check_output(["kubectl", *args, "-o", "json"], text=True, timeout=15)
    return json.loads(raw)


def cluster_snapshot(topo: dict):
    nodes_info = []
    for n in kubectl_json("get", "nodes").get("items", []):
        cap = n.get("status", {}).get("capacity", {})
        labels = n.get("metadata", {}).get("labels", {})
        nodes_info.append(
            {
                "name": n["metadata"]["name"],
                "role": "worker" if labels.get("kontinue.sh/memory-ckpt-ready") == "true" else "control-plane",
                "cpu": cap.get("cpu"),
                "memory": cap.get("memory"),
                "podsCapacity": cap.get("pods"),
                "kubeletVersion": n.get("status", {}).get("nodeInfo", {}).get("kubeletVersion"),
                "architecture": n.get("status", {}).get("nodeInfo", {}).get("architecture"),
            }
        )
    pod_counts = collections.Counter()
    terminating = 0
    for p in kubectl_json("-n", "kontinue-sandboxes", "get", "pods").get("items", []):
        if p.get("metadata", {}).get("deletionTimestamp"):
            terminating += 1
            pod_counts["Terminating"] += 1
        else:
            pod_counts[p.get("status", {}).get("phase", "Unknown")] += 1

    _, dash, _ = bo.http_req("GET", f"{bo.API_BASE}/v1/dashboard")
    idle_pool = bo.query_redis_idle_pool()
    return {
        "context": subprocess.check_output(["kubectl", "config", "current-context"], text=True).strip(),
        "poolTopology": topo,
        "nodes": nodes_info,
        "idlePool": idle_pool,
        "idleTotal": sum(v for v in idle_pool.values() if v >= 0),
        "carrierPods": dict(pod_counts),
        "terminatingPods": terminating,
        "existingSandboxes": dash.get("sandboxCounts", {}),
    }


def safe_delete_template(tpl_id: str | None, tracked: set[str] | None = None):
    if not tpl_id:
        return
    if tracked is not None:
        tracked.discard(tpl_id)
    try:
        bo.http_req("DELETE", f"{bo.API_BASE}/v1/templates/{tpl_id}")
    except Exception:
        pass


def safe_delete_sandboxes(sandboxes):
    if not sandboxes:
        return
    with concurrent.futures.ThreadPoolExecutor(max_workers=min(32, max(4, len(sandboxes)))) as pool:
        futs = [pool.submit(bo.http_req, "DELETE", f"{bo.API_BASE}/v1/sandboxes/{sbx_id}") for sbx_id in sandboxes]
        for fut in futs:
            try:
                fut.result()
            except Exception:
                pass


def drain_cluster(topo: dict):
    _, dash, _ = bo.http_req("GET", f"{bo.API_BASE}/v1/dashboard")
    sbxs = [s["sandboxId"] for s in dash.get("sandboxes", [])]
    print(f"[Drain] Existing sandboxes: {dash.get('sandboxCounts', {})} (count={len(sbxs)})")
    if sbxs:
        safe_delete_sandboxes(sbxs)
        deadline = time.perf_counter() + 30.0
        while time.perf_counter() < deadline:
            _, d2, _ = bo.http_req("GET", f"{bo.API_BASE}/v1/dashboard")
            counts = d2.get("sandboxCounts", {})
            if not counts:
                break
            print(f"[Drain] Waiting for remaining transitions: {counts}")
            time.sleep(2.0)
    trimmed = bo.trim_excess_idle_pool(topo["targetIdlePerNode"])
    settled = bo.wait_for_pool_ready(topo["targetIdleTotal"], timeout_s=30.0)
    _, dash_after, _ = bo.http_req("GET", f"{bo.API_BASE}/v1/dashboard")
    print(
        f"[Drain] Done: trimmedPods={trimmed} remainingSandboxes={dash_after.get('sandboxCounts', {})} "
        f"idlePool={settled['idle']} total={settled['total']}"
    )


def bake_named_template(name: str, tracked: set[str]):
    _, tpl, tpl_ms = bo.http_req(
        "POST",
        f"{bo.API_BASE}/v1/templates",
        body={
            "name": name,
            "baseImage": os.environ.get("BASE_IMAGE", "ghcr.io/lingdie/kontinue/python-agent:dev"),
            "warmupScript": "python3 -c 'open(\"/tmp/tpl_ready\",\"w\").write(\"ok\")'",
            "pinInL1Tmpfs": True,
            "traceHotPages": True,
        },
    )
    tracked.add(tpl["templateId"])
    return tpl, tpl_ms


def bench_template_bake(runs: int, tracked_templates: set[str]):
    print(f"\n[1/7 template] Baking {runs} golden memory templates (Kubelet /checkpoint -> L1 tmpfs)...")
    latencies = []
    shared_tpl = None
    for i in range(runs):
        tpl, ms = bake_named_template(f"bench-kind-tpl-{secrets.token_hex(3)}-{i}", tracked_templates)
        latencies.append(ms)
        if shared_tpl is not None:
            safe_delete_template(shared_tpl, tracked_templates)
        shared_tpl = tpl["templateId"]
    res = {
        "runs": runs,
        "latency_ms": bo.stats_dict(latencies),
        "sharedTemplateId": shared_tpl,
    }
    print(f"  Template bake: {bo.fmt_stats(latencies)}")
    return res, shared_tpl


def bench_warm_clone(tpl_id: str, count: int, target_idle: int):
    settled = bo.wait_for_pool_ready(target_idle)
    n = min(count, max(1, settled["total"]))
    print(f"\n[2/7 warm] Cloning {n} warm sandboxes concurrently (idle={settled['idle']}, <= minIdle floor)...")
    sandboxes = []
    create_lats, ready_lats = [], []
    warm, cold = [], []
    nodes = collections.Counter()
    errors = []

    def one(idx):
        t0 = time.perf_counter()
        sbx, c_ms = bo.create_sandbox(tpl_id, idx, f"bench-warm-{secrets.token_hex(4)}-{idx}")
        bo.first_command(sbx)
        r_ms = (time.perf_counter() - t0) * 1000.0
        return sbx, c_ms, r_ms

    t_wall = time.perf_counter()
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=n) as pool:
            futs = [pool.submit(one, i) for i in range(n)]
            for fut in concurrent.futures.as_completed(futs):
                try:
                    sbx, c_ms, r_ms = fut.result()
                    sandboxes.append(sbx["sandboxId"])
                    create_lats.append(c_ms)
                    ready_lats.append(r_ms)
                    nodes[sbx.get("currentNodeId", "?")] += 1
                    if sbx.get("poolAllocation") == "COLD_FALLBACK":
                        cold.append(c_ms)
                    else:
                        warm.append(c_ms)
                except Exception as exc:
                    errors.append(str(exc))
        wall_ms = (time.perf_counter() - t_wall) * 1000.0
    finally:
        safe_delete_sandboxes(sandboxes)

    qps = len(create_lats) / (wall_ms / 1000.0) if wall_ms else 0.0
    print(f"  Wall={wall_ms:.1f}ms QPS={qps:.2f} Warm={len(warm)}/{n} Nodes={dict(nodes)}")
    print(f"  Create API   : {bo.fmt_stats(create_lats)}")
    print(f"  First Command: {bo.fmt_stats(ready_lats)}")
    return {
        "requested": n,
        "succeeded": len(create_lats),
        "errors": len(errors),
        "wall_ms": round(wall_ms, 2),
        "qps": round(qps, 2),
        "warmHitPercent": round(100.0 * len(warm) / max(1, len(create_lats)), 2),
        "nodes": dict(nodes),
        "create_ms": bo.stats_dict(create_lats),
        "first_command_ms": bo.stats_dict(ready_lats),
        "warm_create_ms": bo.stats_dict(warm),
        "cold_create_ms": bo.stats_dict(cold),
    }


def bench_exec(tpl_id: str, sandbox_count: int, echo_calls: int, py_calls: int, target_idle: int):
    bo.wait_for_pool_ready(target_idle)
    print(f"\n[3/7 exec] Steady-state Gateway /v1/process/exec across {sandbox_count} live sandboxes...")
    sandboxes = []
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=sandbox_count) as pool:
            futs = [
                pool.submit(bo.create_sandbox, tpl_id, i, f"bench-exec-{secrets.token_hex(4)}-{i}")
                for i in range(sandbox_count)
            ]
            for fut in concurrent.futures.as_completed(futs):
                sbx, _ = fut.result()
                sandboxes.append(sbx)

        def run_burst(total_calls: int, conc: int, command: list[str], expected_substr: str):
            lats = []
            errs = []

            def call(idx):
                sbx = sandboxes[idx % len(sandboxes)]
                _, res, ms = bo.http_req(
                    "POST",
                    f"{bo.GATEWAY_BASE}/v1/process/exec",
                    body={"command": command},
                    headers={"X-Kontinue-Sandbox-ID": sbx["sandboxId"], "X-Kontinue-Token": sbx["accessToken"]},
                )
                if res.get("exitCode") != 0 or expected_substr not in res.get("stdout", ""):
                    raise RuntimeError(f"unexpected exec result: {res}")
                return ms

            t0 = time.perf_counter()
            with concurrent.futures.ThreadPoolExecutor(max_workers=conc) as pool:
                futs = [pool.submit(call, i) for i in range(total_calls)]
                for fut in concurrent.futures.as_completed(futs):
                    try:
                        lats.append(fut.result())
                    except Exception as exc:
                        errs.append(str(exc))
            wall_ms = (time.perf_counter() - t0) * 1000.0
            qps = len(lats) / (wall_ms / 1000.0) if wall_ms else 0.0
            return {
                "calls": total_calls,
                "concurrency": conc,
                "ok": len(lats),
                "errors": len(errs),
                "wall_ms": round(wall_ms, 2),
                "qps": round(qps, 2),
                "latency_ms": bo.stats_dict(lats),
            }, lats

        echo_res, echo_lats = run_burst(echo_calls, min(12, echo_calls), ["/bin/echo", "ok"], "ok")
        print(f"  Echo Exec (n={echo_calls}, c={echo_res['concurrency']}): QPS={echo_res['qps']:.2f} | {bo.fmt_stats(echo_lats)}")
        py_res, py_lats = run_burst(
            py_calls,
            min(6, py_calls),
            ["python3", "-c", "import json; print(json.dumps({'ok': True}))"],
            '"ok": true',
        )
        print(f"  Python Exec (n={py_calls}, c={py_res['concurrency']}): QPS={py_res['qps']:.2f} | {bo.fmt_stats(py_lats)}")
        return {"sandboxes": sandbox_count, "echo": echo_res, "python": py_res}
    finally:
        safe_delete_sandboxes([s["sandboxId"] for s in sandboxes])


def bench_fork(tpl_id: str, parent_count: int, children_per_parent: int, target_idle: int):
    bo.wait_for_pool_ready(target_idle)
    print(f"\n[4/7 fork] Live 1-to-{children_per_parent} Stateful Fork ({parent_count} parents -> {parent_count * children_per_parent} children)...")
    created_ids = []
    parents = []
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=parent_count) as pool:
            futs = [
                pool.submit(bo.create_sandbox, tpl_id, i, f"bench-fork-src-{secrets.token_hex(4)}-{i}")
                for i in range(parent_count)
            ]
            for i, fut in enumerate(futs):
                sbx, _ = fut.result()
                parents.append((i, sbx))
                created_ids.append(sbx["sandboxId"])

        for i, sbx in parents:
            seed = f"seed-parent-{i}"
            _, res, _ = bo.http_req(
                "POST",
                f"{bo.GATEWAY_BASE}/v1/process/exec",
                body={"command": ["/bin/sh", "-c", f"printf '%s' '{seed}' > /tmp/fork-seed.txt"]},
                headers={"X-Kontinue-Sandbox-ID": sbx["sandboxId"], "X-Kontinue-Token": sbx["accessToken"]},
            )
            if res.get("exitCode") != 0:
                raise RuntimeError(f"seed write failed on {sbx['sandboxId']}")

        fork_lats, child_exec_lats = [], []
        all_children = []
        errors = []

        def do_fork(item):
            idx, sbx = item
            _, rows, f_ms = bo.http_req(
                "POST",
                f"{bo.API_BASE}/v1/sandboxes/{sbx['sandboxId']}/fork",
                body={"count": children_per_parent},
            )
            return idx, rows, f_ms

        t_wall = time.perf_counter()
        with concurrent.futures.ThreadPoolExecutor(max_workers=parent_count) as pool:
            futs = [pool.submit(do_fork, item) for item in parents]
            for fut in concurrent.futures.as_completed(futs):
                try:
                    idx, rows, f_ms = fut.result()
                    fork_lats.append(f_ms)
                    for child in rows:
                        created_ids.append(child["sandboxId"])
                        all_children.append((idx, child))
                except Exception as exc:
                    errors.append(str(exc))
        fork_wall = (time.perf_counter() - t_wall) * 1000.0

        def verify_child(item):
            idx, child = item
            _, res, e_ms = bo.http_req(
                "POST",
                f"{bo.GATEWAY_BASE}/v1/process/exec",
                body={"command": ["/bin/cat", "/tmp/fork-seed.txt"]},
                headers={"X-Kontinue-Sandbox-ID": child["sandboxId"], "X-Kontinue-Token": child["accessToken"]},
            )
            expected = f"seed-parent-{idx}"
            if res.get("exitCode") != 0 or res.get("stdout") != expected:
                raise RuntimeError(f"forked child {child['sandboxId']} state mismatch: {res}")
            return e_ms

        with concurrent.futures.ThreadPoolExecutor(max_workers=max(4, len(all_children))) as pool:
            futs = [pool.submit(verify_child, item) for item in all_children]
            for fut in concurrent.futures.as_completed(futs):
                try:
                    child_exec_lats.append(fut.result())
                except Exception as exc:
                    errors.append(str(exc))

        fork_qps = len(all_children) / (fork_wall / 1000.0) if fork_wall else 0.0
        print(f"  Fork API (parents={parent_count}, children={len(all_children)}): ChildQPS={fork_qps:.2f} | {bo.fmt_stats(fork_lats)}")
        print(f"  Child State Exec: {bo.fmt_stats(child_exec_lats)}")
        return {
            "parents": parent_count,
            "childrenPerParent": children_per_parent,
            "totalChildren": len(all_children),
            "verifiedChildren": len(child_exec_lats),
            "errors": len(errors),
            "wall_ms": round(fork_wall, 2),
            "child_qps": round(fork_qps, 2),
            "fork_api_ms": bo.stats_dict(fork_lats),
            "child_first_exec_ms": bo.stats_dict(child_exec_lats),
        }
    finally:
        safe_delete_sandboxes(created_ids)


def bench_cold_fallback(tpl_id: str, count: int, conc: int):
    tier = f"bench-cold-{secrets.token_hex(4)}"
    print(f"\n[5/7 cold] Pure COLD_FALLBACK startup (n={count}, conc={conc}, tier={tier})...")
    sandboxes = []
    samples = []
    create_lats, ready_lats = [], []
    errors = []

    def one(idx):
        sandbox_id = f"{tier}-{idx}"
        t0 = time.perf_counter()
        sbx, c_ms = bo.create_sandbox(tpl_id, idx, sandbox_id, tier=tier)
        bo.first_command(sbx)
        r_ms = (time.perf_counter() - t0) * 1000.0
        return {
            "sandboxId": sandbox_id,
            "pool": sbx["poolAllocation"],
            "carrierPodName": sbx.get("carrierPodName"),
            "node": sbx.get("currentNodeId"),
            "create_ms": round(c_ms, 2),
            "first_command_ms": round(r_ms, 2),
        }

    t_wall = time.perf_counter()
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=conc) as pool:
            futs = [pool.submit(one, i) for i in range(count)]
            for fut in concurrent.futures.as_completed(futs):
                try:
                    row = fut.result()
                    sandboxes.append(row["sandboxId"])
                    samples.append(row)
                    create_lats.append(row["create_ms"])
                    ready_lats.append(row["first_command_ms"])
                except Exception as exc:
                    errors.append(str(exc))
        wall_ms = (time.perf_counter() - t_wall) * 1000.0
    finally:
        safe_delete_sandboxes(sandboxes)

    trace_info = bo.startup_trace_timings(samples) if os.environ.get("KONTINUE_TRACE_TOKEN") else {}
    qps = len(samples) / (wall_ms / 1000.0) if wall_ms else 0.0
    cold_pct = 100.0 * sum(s["pool"] == "COLD_FALLBACK" for s in samples) / max(1, len(samples))
    print(f"  Wall={wall_ms:.1f}ms QPS={qps:.2f} ColdHit={cold_pct:.0f}% ({len(samples)}/{count})")
    print(f"  Cold Create API   : {bo.fmt_stats(create_lats)}")
    print(f"  Cold First Command: {bo.fmt_stats(ready_lats)}")
    return {
        "requested": count,
        "concurrency": conc,
        "succeeded": len(samples),
        "errors": len(errors),
        "coldFallbackPercent": round(cold_pct, 2),
        "wall_ms": round(wall_ms, 2),
        "qps": round(qps, 2),
        "create_ms": bo.stats_dict(create_lats),
        "first_command_ms": bo.stats_dict(ready_lats),
        "cold_phases_ms": trace_info.get("cold_phases_ms", {}),
    }


def bench_overflow(total_sandboxes: int, wake_sandboxes: int, callers_per_wake: int, topo: dict):
    bo.trim_excess_idle_pool(topo["targetIdlePerNode"])
    bo.wait_for_pool_ready(topo["targetIdleTotal"])
    print(
        f"\n[6/7 overflow] Burst overflow ({total_sandboxes} = 2x {topo['targetIdleTotal']} pool; "
        f"warm-scaled wake={wake_sandboxes}x{callers_per_wake} <= {topo['targetIdleTotal']} pool)..."
    )
    prev_callers = bo.CALLERS_PER_WAKE
    bo.CALLERS_PER_WAKE = callers_per_wake
    report = {"mode": "overflow"}
    try:
        bo.run_overflow(report, total_override=total_sandboxes, wake_override=wake_sandboxes)
        return report
    finally:
        bo.CALLERS_PER_WAKE = prev_callers


def bench_sustained_paced(tpl_id: str, conc: int, target_rate: float, duration_s: float, topo: dict):
    bo.trim_excess_idle_pool(topo["targetIdlePerNode"])
    bo.wait_for_pool_ready(topo["targetIdleTotal"])
    print(
        f"\n[7/7 sustained] Paced warm steady-state lifecycle churn "
        f"(conc={conc}, target_rate={target_rate:.2f}/s <= {topo['targetIdleTotal']}/5s replenish, duration={duration_s:.0f}s)..."
    )
    t0 = time.perf_counter()
    stop_at = t0 + duration_s
    interval = 1.0 / max(0.1, target_rate)
    mu = threading.Lock()
    schedule = {"next": t0, "i": 0}
    create_lats, ready_lats, delete_lats, cycle_lats = [], [], [], []
    alloc = collections.Counter()
    errors = []

    def worker():
        while True:
            with mu:
                slot_at = schedule["next"]
                if slot_at >= stop_at:
                    return
                schedule["next"] = slot_at + interval
                idx = schedule["i"]
                schedule["i"] += 1
            delay = slot_at - time.perf_counter()
            if delay > 0:
                time.sleep(delay)
            sbx_id = f"bench-sust-{secrets.token_hex(4)}-{idx}"
            t_cycle = time.perf_counter()
            sbx = None
            try:
                sbx, c_ms = bo.create_sandbox(tpl_id, idx, sbx_id)
                bo.first_command(sbx)
                r_ms = (time.perf_counter() - t_cycle) * 1000.0
                _, _, d_ms = bo.http_req("DELETE", f"{bo.API_BASE}/v1/sandboxes/{sbx['sandboxId']}")
                tot_ms = (time.perf_counter() - t_cycle) * 1000.0
                with mu:
                    create_lats.append(c_ms)
                    ready_lats.append(r_ms)
                    delete_lats.append(d_ms)
                    cycle_lats.append(tot_ms)
                    alloc[sbx.get("poolAllocation", "?")] += 1
            except Exception as exc:
                if sbx is not None:
                    safe_delete_sandboxes([sbx["sandboxId"]])
                with mu:
                    errors.append(str(exc))

    with concurrent.futures.ThreadPoolExecutor(max_workers=conc) as pool:
        futs = [pool.submit(worker) for _ in range(conc)]
        for fut in futs:
            fut.result()
    wall_s = time.perf_counter() - t0
    completed = len(create_lats)
    qps = completed / wall_s if wall_s > 0 else 0.0
    warm_pct = 100.0 * alloc.get("WARM_POOL", 0) / max(1, completed)
    print(f"  Completed={completed} wall={wall_s:.2f}s Cycles/s={qps:.2f} WarmHit={warm_pct:.1f}% alloc={dict(alloc)} errors={len(errors)}")
    print(f"  Create API   : {bo.fmt_stats(create_lats)}")
    print(f"  First Command: {bo.fmt_stats(ready_lats)}")
    return {
        "concurrency": conc,
        "targetRate": round(target_rate, 2),
        "duration_s": round(wall_s, 2),
        "completed": completed,
        "errors": len(errors),
        "cycles_per_sec": round(qps, 2),
        "warmHitPercent": round(warm_pct, 2),
        "alloc": dict(alloc),
        "create_ms": bo.stats_dict(create_lats),
        "first_command_ms": bo.stats_dict(ready_lats),
        "delete_ms": bo.stats_dict(delete_lats),
        "full_cycle_ms": bo.stats_dict(cycle_lats),
    }


def render_markdown_report(report: dict) -> str:
    base = report["baseline"]
    topo = base["poolTopology"]
    workers = [n for n in base["nodes"] if n["role"] == "worker"]
    lines = [
        "# Kontinue Local Kind Cluster Performance Report",
        "",
        f"- **Generated (UTC)**: `{report['finishedAt']}`",
        f"- **Cluster Context**: `{base['context']}` ({len(workers)} workers: "
        + ", ".join(f"`{w['name']}` {w['cpu']} vCPU / {w['memory']} / {w['architecture']}" for w in workers)
        + ")",
        f"- **Configured Warm Pool**: `minIdle={topo['minIdlePerNode']}/node ({topo['minIdleTotal']} total)`, "
        f"`burstBuffer={topo['idleBurstBuffer']}/node`, `targetIdle={topo['targetIdlePerNode']}/node ({topo['targetIdleTotal']} total)`",
        f"- **Initial Idle Warm Pool**: `{base['idlePool']}` (total `{base['idleTotal']}`)",
        f"- **Pre-Test Active Sandboxes**: `{base['existingSandboxes']}`",
        "",
        "## Summary Matrix",
        "",
        "| Suite / Operation | Samples / Scale | Throughput | Min (ms) | P50 (ms) | P95 (ms) | P99 (ms) | Max (ms) | Avg (ms) | Notes |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---|",
    ]

    def add_row(label: str, scale: str, throughput: str, st: dict, notes: str = ""):
        if not st or st.get("count", 0) == 0:
            return
        lines.append(
            f"| {label} | {scale} | {throughput} | {st['min']:.1f} | {st['p50']:.1f} | "
            f"{st['p95']:.1f} | {st['p99']:.1f} | {st['max']:.1f} | {st['avg']:.1f} | {notes} |"
        )

    suites = report.get("suites", {})
    if "template" in suites:
        s = suites["template"]
        add_row("Golden Template Bake", f"{s['runs']} sequential", "-", s["latency_ms"], "Kubelet /checkpoint -> L1 tmpfs")
    if "warm" in suites:
        s = suites["warm"]
        add_row("Warm Clone (`POST /v1/sandboxes`)", f"n={s['succeeded']}/{s['requested']}", f"{s['qps']:.2f}/s", s["create_ms"], f"Warm hit {s['warmHitPercent']}%")
        add_row("Warm Clone -> First Exec", f"n={s['succeeded']}/{s['requested']}", "-", s["first_command_ms"], "Create + `/bin/echo ready`")
    if "exec" in suites:
        s = suites["exec"]
        add_row("Gateway Exec (`/bin/echo`)", f"n={s['echo']['ok']}, c={s['echo']['concurrency']}", f"{s['echo']['qps']:.2f}/s", s["echo"]["latency_ms"], f"Errors {s['echo']['errors']}")
        add_row("Gateway Exec (`python3`)", f"n={s['python']['ok']}, c={s['python']['concurrency']}", f"{s['python']['qps']:.2f}/s", s["python"]["latency_ms"], f"Errors {s['python']['errors']}")
    if "fork" in suites:
        s = suites["fork"]
        add_row("Live Stateful Fork (1->2)", f"{s['parents']} parents -> {s['totalChildren']} children", f"{s['child_qps']:.2f} child/s", s["fork_api_ms"], f"Verified {s['verifiedChildren']}/{s['totalChildren']}")
        add_row("Forked Child First Exec", f"n={s['verifiedChildren']}", "-", s["child_first_exec_ms"], "State inherited `/tmp/fork-seed.txt`")
    if "cold" in suites:
        s = suites["cold"]
        add_row("Cold Fallback Create API", f"n={s['succeeded']}, c={s['concurrency']}", f"{s['qps']:.2f}/s", s["create_ms"], f"Cold {s['coldFallbackPercent']}%")
        add_row("Cold Fallback -> First Exec", f"n={s['succeeded']}, c={s['concurrency']}", "-", s["first_command_ms"], "Pod + CNI + gVisor + hydrate")
    if "overflow" in suites:
        s = suites["overflow"]
        w1 = s["wave1"]
        add_row("Overflow Wave1 Warm", f"n={w1['warm'].get('count', 0)}", f"{w1['qps']:.2f}/s total", w1["warm"], "Pool-matched warm share")
        add_row("Overflow Wave1 Cold", f"n={w1['cold'].get('count', 0)}", "-", w1["cold"], "Burst overflow fallback")
        w2 = s["wave2_exec"]
        add_row("Overflow Wave2 Python Exec", f"n={w2['ok']}", f"{w2['qps']:.2f}/s", w2["latency"], f"Errors {w2['errors']}")
        w3 = s["wave3_suspend"]
        add_row("Overflow Wave3 Suspend", f"n={w3['latency'].get('count', 0)}", f"{w3['qps']:.2f}/s", w3["latency"], "Kubelet /checkpoint + 2MiB diff")
        w4 = s["wave4_wake"]
        add_row("Overflow Wave4 Warm Wake Storm", f"n={w4['ok']}", f"{w4['qps']:.2f}/s", w4["latency"], f"Singleflight wake split={w4['split']}, err={w4['errors']}")
    if "sustained" in suites:
        s = suites["sustained"]
        add_row("Paced Warm Lifecycle Create API", f"{s['completed']} cycles @ {s['targetRate']}/s", f"{s['cycles_per_sec']:.2f} cycles/s", s["create_ms"], f"Warm hit {s['warmHitPercent']}%")
        add_row("Paced Full Cycle (Create+Exec+Del)", f"{s['completed']} cycles", f"{s['cycles_per_sec']:.2f} cycles/s", s["full_cycle_ms"], f"Errors {s['errors']}")

    trace_rollup = report.get("traceRollup", {})
    if trace_rollup and "error" not in trace_rollup:
        lines.extend([
            "",
            "## Control/Data Plane Span Breakdown (`/debug/traces`)",
            "",
            "| Span | Count | P50 (ms) | P95 (ms) | P99 (ms) | Avg (ms) |",
            "|---|---:|---:|---:|---:|---:|",
        ])
        for name in sorted(trace_rollup):
            st = trace_rollup[name]
            if st.get("count", 0) > 0:
                lines.append(
                    f"| `{name}` | {st['count']} | {st['p50']:.2f} | {st['p95']:.2f} | {st['p99']:.2f} | {st['avg']:.2f} |"
                )

    lines.extend([
        "",
        "## Post-Test Cluster State",
        "",
        f"- **Idle Warm Pool Recovered**: `{report.get('postIdlePool', {})}`",
        f"- **Carrier Pods**: `{report.get('postCarrierPods', {})}`",
        f"- **Duration**: `{report.get('duration_s', 0):.2f}s`",
        "",
    ])
    return "\n".join(lines)


def main():
    args = parse_args()
    bo.ensure_tokens()
    topo = bo.configured_pool_topology()

    if args.drain_only:
        drain_cluster(topo)
        return

    suites = resolve_suites(args.suites)
    t_suite_start = time.perf_counter()
    print("=" * 88)
    print(
        f"Kontinue Kind Performance Benchmark Suite | suites={suites} | quick={args.quick} | "
        f"pool(min={topo['minIdleTotal']}, target={topo['targetIdleTotal']})"
    )
    print("=" * 88)

    base = cluster_snapshot(topo)
    if base["existingSandboxes"] and not args.allow_dirty:
        raise RuntimeError(
            f"Cluster is not empty (existingSandboxes={base['existingSandboxes']}). "
            "Run 'make kind-drain' first or pass BENCH_ALLOW_DIRTY=1."
        )

    trimmed = bo.trim_excess_idle_pool(topo["targetIdlePerNode"])
    if trimmed:
        print(f"[Preflight] Trimmed {trimmed} excess idle Carrier pods to target={topo['targetIdlePerNode']}/node")
    settled0 = bo.wait_for_pool_ready(topo["targetIdleTotal"], timeout_s=30.0)
    base["idlePool"] = settled0["idle"]
    base["idleTotal"] = settled0["total"]
    print(f"[Baseline] context={base['context']} idlePool={base['idlePool']} total={base['idleTotal']} pods={base['carrierPods']}")

    report = {
        "startedAt": datetime.now(timezone.utc).isoformat(),
        "quick": args.quick,
        "requestedSuites": suites,
        "api": bo.API_BASE,
        "gateway": bo.GATEWAY_BASE,
        "baseline": base,
        "suites": {},
    }

    tracked_templates: set[str] = set()
    shared_tpl = None

    def get_shared_tpl():
        nonlocal shared_tpl
        if shared_tpl is None:
            tpl, _ = bake_named_template(f"bench-kind-shared-{secrets.token_hex(4)}", tracked_templates)
            shared_tpl = tpl["templateId"]
        return shared_tpl

    min_idle_total = topo["minIdleTotal"]
    target_idle_total = topo["targetIdleTotal"]

    try:
        if "template" in suites:
            runs = 2 if args.quick else int(os.environ.get("BENCH_TEMPLATE_RUNS", "3"))
            report["suites"]["template"], shared_tpl = bench_template_bake(runs, tracked_templates)

        if "warm" in suites:
            default_warm = min_idle_total if not args.quick else min(8, min_idle_total)
            count = int(os.environ.get("BENCH_WARM_SANDBOXES", str(default_warm)))
            report["suites"]["warm"] = bench_warm_clone(get_shared_tpl(), count, target_idle_total)

        if "exec" in suites:
            sbx_n = min(4 if args.quick else 10, max(2, min_idle_total // 2))
            echo_n = 30 if args.quick else int(os.environ.get("BENCH_EXEC_ECHO_CALLS", "60"))
            py_n = 12 if args.quick else int(os.environ.get("BENCH_EXEC_PY_CALLS", "24"))
            report["suites"]["exec"] = bench_exec(get_shared_tpl(), sbx_n, echo_n, py_n, target_idle_total)

        if "fork" in suites:
            parents = 2 if args.quick else min(5, max(1, min_idle_total // 6))
            children = 2
            report["suites"]["fork"] = bench_fork(get_shared_tpl(), parents, children, target_idle_total)

        if "cold" in suites:
            cold_n = 4 if args.quick else int(os.environ.get("BENCH_COLD_SANDBOXES", "8"))
            cold_c = 2 if args.quick else int(os.environ.get("BENCH_COLD_CONC", "4"))
            report["suites"]["cold"] = bench_cold_fallback(get_shared_tpl(), cold_n, cold_c)

        if "overflow" in suites:
            default_ov = target_idle_total + (10 if args.quick else target_idle_total)
            ov_n = int(os.environ.get("BENCH_OVERFLOW_SANDBOXES", str(default_ov)))
            default_wake = min(12 if args.quick else 32, max(4, target_idle_total - 4))
            wake_n = int(os.environ.get("BENCH_WAKE_SANDBOXES", str(default_wake)))
            callers = 3 if args.quick else int(os.environ.get("BENCH_CALLERS_PER_WAKE", "4"))
            report["suites"]["overflow"] = bench_overflow(ov_n, wake_n, callers, topo)

        if "sustained" in suites:
            default_rate = max(1.0, (target_idle_total / 5.0) * 0.8)
            rate = float(os.environ.get("BENCH_SUSTAINED_RATE", f"{default_rate:.2f}"))
            conc = max(4, min(8, int(round(rate))))
            dur = 6.0 if args.quick else float(os.environ.get("BENCH_SUSTAINED_SEC", "12"))
            report["suites"]["sustained"] = bench_sustained_paced(get_shared_tpl(), conc, rate, dur, topo)

    finally:
        for tpl_id in list(tracked_templates):
            safe_delete_template(tpl_id, tracked_templates)

    bo.trim_excess_idle_pool(topo["targetIdlePerNode"])
    settled = bo.wait_for_pool_ready(target_idle_total, timeout_s=30.0)
    post_snap = cluster_snapshot(topo)
    report["postIdlePool"] = settled["idle"]
    report["postCarrierPods"] = post_snap["carrierPods"]
    report["traceRollup"] = bo.fetch_trace_rollup()
    report["duration_s"] = round(time.perf_counter() - t_suite_start, 2)
    report["finishedAt"] = datetime.now(timezone.utc).isoformat()

    report_dir = os.path.abspath(args.report_dir)
    os.makedirs(report_dir, exist_ok=True)
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    json_path = os.path.join(report_dir, f"kind-bench-{ts}.json")
    md_path = os.path.join(report_dir, f"kind-bench-{ts}.md")
    latest_json = os.path.join(report_dir, "kind-bench-latest.json")
    latest_md = os.path.join(report_dir, "kind-bench-latest.md")

    md = render_markdown_report(report)
    with open(json_path, "w") as f:
        json.dump(report, f, indent=2)
    with open(latest_json, "w") as f:
        json.dump(report, f, indent=2)
    with open(md_path, "w") as f:
        f.write(md)
    with open(latest_md, "w") as f:
        f.write(md)

    print("\n" + "=" * 88)
    print(md)
    print(f"JSON Report    : {json_path}")
    print(f"Markdown Report: {md_path}")
    print(f"Latest Markdown: {latest_md}")


if __name__ == "__main__":
    main()
