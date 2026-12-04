#!/usr/bin/env python3
"""
Kontinue performance harness.

Modes (BENCH_MODE):
  startup       - measure each create through its first completed guest command
  overflow      - create beyond warm pool, exec, suspend, wake storm (default)
  warm-only     - create N <= pool size (all WARM), measure QPS/latency
  sustained-qps - open-loop fixed concurrency creates for BENCH_DURATION_SEC

Emits stdout summary + JSON report under tmp/bench-*.json with latency, QPS,
warm/cold split, pool depth samples, optional /debug/traces rollup, carrier RSS.
"""

from __future__ import annotations

import base64
import collections
import concurrent.futures
import json
import os
import secrets
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

API_BASE = os.environ.get("KONTINUE_API_URL", "http://127.0.0.1:18081")
GATEWAY_BASE = os.environ.get("KONTINUE_GATEWAY_URL", "http://127.0.0.1:18080")
BENCH_MODE = os.environ.get("BENCH_MODE", "overflow")
TOTAL_SANDBOXES = int(os.environ.get("BENCH_SANDBOXES", "40"))
WAKE_SANDBOXES = int(os.environ.get("BENCH_WAKE_SANDBOXES", "30"))
CALLERS_PER_WAKE = int(os.environ.get("BENCH_CALLERS_PER_WAKE", "4"))
SUSTAINED_CONC = int(os.environ.get("BENCH_CONCURRENCY", "12"))
SUSTAINED_SEC = float(os.environ.get("BENCH_DURATION_SEC", "15"))
REPORT_DIR = os.environ.get("BENCH_REPORT_DIR", os.path.join(os.path.dirname(__file__), "..", "tmp"))


def ensure_tokens():
    """Populate KONTINUE_TENANT_TOKEN and KONTINUE_TRACE_TOKEN from Kind secret if unset."""
    if os.environ.get("KONTINUE_TENANT_TOKEN") and os.environ.get("KONTINUE_TRACE_TOKEN"):
        return
    try:
        raw = subprocess.check_output(
            ["kubectl", "-n", "kontinue-system", "get", "secret", "kontinue-api-credentials", "-o", "json"],
            text=True,
            stderr=subprocess.DEVNULL,
            timeout=10,
        )
        data = json.loads(raw).get("data", {})
        if not os.environ.get("KONTINUE_TENANT_TOKEN") and "tenants.json" in data:
            tenants = json.loads(base64.b64decode(data["tenants.json"]).decode("utf-8"))
            if tenants.get("local"):
                os.environ["KONTINUE_TENANT_TOKEN"] = tenants["local"]
        if not os.environ.get("KONTINUE_TRACE_TOKEN") and "trace-token" in data:
            os.environ["KONTINUE_TRACE_TOKEN"] = base64.b64decode(data["trace-token"]).decode("utf-8").strip()
    except Exception:
        pass


def http_req(method: str, url: str, body=None, headers=None, timeout: int = 90):
    hdrs = dict(headers or {})
    if url.startswith(API_BASE.rstrip("/") + "/") and os.environ.get("KONTINUE_TENANT_TOKEN"):
        hdrs["Authorization"] = "Bearer " + os.environ["KONTINUE_TENANT_TOKEN"]
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    t0 = time.perf_counter()
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
        ms = (time.perf_counter() - t0) * 1000.0
        parsed = json.loads(raw.decode("utf-8")) if raw else None
        return resp.status, parsed, ms


def percentile(sorted_vals, pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int(round((pct / 100.0) * (len(sorted_vals) - 1)))))
    return sorted_vals[idx]


def fmt_stats(latencies):
    if not latencies:
        return "count=0"
    s = sorted(latencies)
    return (
        f"count={len(s):2d} | min={s[0]:6.1f}ms | p50={percentile(s, 50):6.1f}ms | "
        f"p95={percentile(s, 95):6.1f}ms | p99={percentile(s, 99):6.1f}ms | max={s[-1]:6.1f}ms | "
        f"avg={statistics.mean(s):6.1f}ms"
    )


def stats_dict(latencies):
    if not latencies:
        return {"count": 0}
    s = sorted(latencies)
    return {
        "count": len(s),
        "min": round(s[0], 2),
        "p50": round(percentile(s, 50), 2),
        "p90": round(percentile(s, 90), 2),
        "p95": round(percentile(s, 95), 2),
        "p99": round(percentile(s, 99), 2),
        "max": round(s[-1], 2),
        "avg": round(statistics.mean(s), 2),
    }


def worker_nodes():
    raw = subprocess.check_output(["kubectl", "get", "nodes", "-l", "kontinue.sh/memory-ckpt-ready=true", "-o", "json"], text=True)
    return [n["metadata"]["name"] for n in json.loads(raw)["items"]]


def configured_pool_topology():
    """Read configured warm-pool watermarks from deploy/kontinue-apiserver and worker count."""
    nodes = worker_nodes()
    min_idle, burst = 6, 4
    try:
        raw = subprocess.check_output(
            ["kubectl", "-n", "kontinue-system", "get", "deploy/kontinue-apiserver", "-o", "json"],
            text=True,
            stderr=subprocess.DEVNULL,
            timeout=10,
        )
        args = json.loads(raw)["spec"]["template"]["spec"]["containers"][0].get("args", [])
        for a in args:
            if a.startswith("--min-idle-slots="):
                min_idle = int(a.split("=", 1)[1])
            elif a.startswith("--idle-burst-buffer="):
                burst = int(a.split("=", 1)[1])
    except Exception:
        pass
    target_per_node = min_idle + burst
    n_workers = max(1, len(nodes))
    return {
        "workers": nodes,
        "workerCount": len(nodes),
        "minIdlePerNode": min_idle,
        "idleBurstBuffer": burst,
        "targetIdlePerNode": target_per_node,
        "minIdleTotal": min_idle * n_workers,
        "targetIdleTotal": target_per_node * n_workers,
    }


def query_redis_idle_pool(tier="default"):
    out = {}
    for node in worker_nodes():
        try:
            res = subprocess.check_output(
                [
                    "kubectl",
                    "-n",
                    "kontinue-system",
                    "exec",
                    "deploy/kontinue-redis",
                    "--",
                    "redis-cli",
                    "SCARD",
                    f"kt:pool:idle:{node}:{tier}",
                ],
                text=True,
            ).strip()
            out[node] = int(res)
        except Exception:
            out[node] = -1
    return out


def wait_for_pool_ready(target_idle: int, timeout_s: float = 45.0):
    """Wait for terminating/creating carrier pods to drain and warm pool to reach target_idle."""
    t_start = time.perf_counter()
    deadline = t_start + timeout_s
    last_idle = None
    stable_ticks = 0
    while time.perf_counter() < deadline:
        raw_pods = subprocess.check_output(
            ["kubectl", "-n", "kontinue-sandboxes", "get", "pods", "-o", "json"],
            text=True,
            timeout=15,
        )
        pods = json.loads(raw_pods).get("items", [])
        terminating = sum(1 for p in pods if p.get("metadata", {}).get("deletionTimestamp"))
        pending_pods = sum(
            1
            for p in pods
            if not p.get("metadata", {}).get("deletionTimestamp")
            and (
                p.get("status", {}).get("phase") != "Running"
                or any(not cs.get("ready") for cs in p.get("status", {}).get("containerStatuses", []))
            )
        )
        idle = query_redis_idle_pool()
        total = sum(v for v in idle.values() if v >= 0)
        if terminating == 0 and total >= target_idle:
            return {"idle": idle, "total": total, "terminating": terminating, "settled": True}
        if terminating == 0 and pending_pods == 0 and (time.perf_counter() - t_start) >= 6.0 and last_idle == total and total > 0:
            stable_ticks += 1
            if stable_ticks >= 3:
                return {"idle": idle, "total": total, "terminating": terminating, "settled": True}
        else:
            stable_ticks = 0
        last_idle = total
        time.sleep(1.0)
    idle = query_redis_idle_pool()
    return {"idle": idle, "total": sum(v for v in idle.values() if v >= 0), "settled": False}


def trim_excess_idle_pool(target_per_node: int, tier: str = "default"):
    """Delete excess idle Carrier pods above target_per_node and prune Failed carrier pods."""
    try:
        subprocess.run(
            ["kubectl", "-n", "kontinue-sandboxes", "delete", "pods", "--field-selector=status.phase=Failed", "--ignore-not-found"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=20,
            check=False,
        )
    except Exception:
        pass
    deleted = 0
    for node in worker_nodes():
        try:
            raw = subprocess.check_output(
                [
                    "kubectl",
                    "-n",
                    "kontinue-system",
                    "exec",
                    "deploy/kontinue-redis",
                    "--",
                    "redis-cli",
                    "SMEMBERS",
                    f"kt:pool:idle:{node}:{tier}",
                ],
                text=True,
                timeout=10,
            )
            slots = sorted(x.strip() for x in raw.splitlines() if x.strip())
            if len(slots) > target_per_node:
                excess_pods = [s.removeprefix("slot-") for s in slots[target_per_node:]]
                subprocess.check_call(
                    ["kubectl", "-n", "kontinue-sandboxes", "delete", "pod", "--wait=false", *excess_pods],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=20,
                )
                deleted += len(excess_pods)
        except Exception:
            continue
    if deleted > 0:
        time.sleep(2.0)
    return deleted


def sample_carrier_rss():
    """Best-effort RSS (KiB) for carrier containers via crictl on Kind workers."""
    rows = []
    for node in worker_nodes():
        try:
            raw = subprocess.check_output(
                [
                    "docker",
                    "exec",
                    node,
                    "bash",
                    "-lc",
                    "crictl ps -a --name sandbox 2>/dev/null | awk 'NR>1{print $1}' | head -20",
                ],
                text=True,
                stderr=subprocess.DEVNULL,
            )
            ids = [x.strip() for x in raw.splitlines() if x.strip()]
            for cid in ids[:8]:
                try:
                    st = subprocess.check_output(
                        ["docker", "exec", node, "crictl", "stats", "--id", cid, "--no-stream"],
                        text=True,
                        stderr=subprocess.DEVNULL,
                    )
                    # MEMORY column varies; also try /proc
                    mem = None
                    for line in st.splitlines()[1:]:
                        parts = line.split()
                        if len(parts) >= 3:
                            mem = parts[2]
                    rows.append({"node": node, "containerId": cid[:12], "memory": mem})
                except Exception:
                    continue
        except Exception:
            continue
    # Fallback: docker stats on pause-like processes is hard; report pod count
    try:
        pods = subprocess.check_output(
            ["kubectl", "-n", "kontinue-sandboxes", "get", "pods", "-l", "kontinue.sh/role=carrier-pod", "--no-headers"],
            text=True,
        )
        rows.append({"carrierPods": len([l for l in pods.splitlines() if l.strip()])})
    except Exception:
        pass
    return rows


def fetch_api_spans():
    req = urllib.request.Request(f"{API_BASE}/debug/traces?limit=4000")
    if os.environ.get("KONTINUE_TRACE_TOKEN"):
        req.add_header("Authorization", "Bearer " + os.environ["KONTINUE_TRACE_TOKEN"])
    with urllib.request.urlopen(req, timeout=5) as r:
        return json.load(r).get("spans", [])


def fetch_trace_rollup():
    out = collections.defaultdict(list)
    try:
        for s in fetch_api_spans():
            name = s.get("name") or ""
            if any(
                x in name
                for x in (
                    "create_sandbox",
                    "claim",
                    "hydrate",
                    "restore",
                    "wait_slot",
                    "create_carrier",
                    "allocate_cold",
                    "init",
                    "fork_sandbox",
                    "suspend_sandbox",
                    "resume_sandbox",
                    "auto_resume",
                    "acquire_execution_lock",
                )
            ):
                out[name].append(float(s.get("durationMs") or 0))
    except Exception as e:
        return {"error": str(e)}
    roll = {}
    for k, vals in out.items():
        roll[k] = stats_dict(vals)
    return roll


def startup_trace_timings(samples):
    try:
        spans = fetch_api_spans()
    except (OSError, ValueError) as exc:
        return {"error": str(exc)}
    create_traces = {
        span.get("attributes", {}).get("sandbox.id"): span["traceId"]
        for span in spans if span["name"] == "apiserver.create_sandbox"
    }
    by_trace = collections.defaultdict(list)
    for span in spans:
        by_trace[span["traceId"]].append(span)

    phases = {
        "apiserver.acquire_execution_lock": "lifecycle_lock",
        "apiserver.reacquire_activation_lock": "lifecycle_lock",
        "postgres.acquire_advisory_connection": "postgres_connection",
        "replenisher.create_carrier_pod": "carrier_create",
        "replenisher.wait_slot_ready": "carrier_ready",
    }
    cold_phases = collections.defaultdict(list)
    matched = 0
    for sample in samples:
        trace = create_traces.get(sample["sandboxId"])
        if not trace:
            continue
        matched += 1
        rows = by_trace[trace]
        retries = {span["spanId"] for span in rows if span["name"] == "apiserver.reacquire_activation_lock"}
        timings = collections.defaultdict(float)
        for span in rows:
            phase = phases.get(span["name"])
            # Reacquisition includes the PostgreSQL lock attempts and sleep
            # between retries. Count the enclosing span only.
            if phase and span.get("parentSpanId") not in retries:
                timings[phase] += span["durationMs"]
            attrs = span.get("attributes", {})
            if phase == "carrier_create" and attrs.get("carrier.pod_name") == sample.get("carrierPodName"):
                sample["carrier_created_at"] = span["endTime"]
            if phase == "carrier_ready":
                sample["carrier_observed_at"] = span["endTime"]
        sample["traceId"] = trace
        sample["phases_ms"] = {phase: round(ms, 2) for phase, ms in timings.items()}
        if sample["pool"] == "COLD_FALLBACK":
            for phase, ms in timings.items():
                cold_phases[phase].append(ms)
    return {"matched": matched, "cold_phases_ms": {phase: stats_dict(ms) for phase, ms in cold_phases.items()}}


def bake_template():
    _, tpl, tpl_ms = http_req(
        "POST",
        f"{API_BASE}/v1/templates",
        body={
            "name": f"bench-{BENCH_MODE}",
            "baseImage": os.environ.get("BASE_IMAGE", "ghcr.io/lingdie/kontinue/python-agent:dev"),
            "warmupScript": "python3 -c 'open(\"/tmp/tpl_ready\",\"w\").write(\"ok\")'",
            "pinInL1Tmpfs": True,
            "traceHotPages": True,
        },
    )
    return tpl["templateId"], tpl_ms


def create_sandbox(tpl_id, idx, sandbox_id=None, tier=None):
    body = {"templateId": tpl_id, "sandboxId": sandbox_id or "", "envVars": {"BENCH_IDX": str(idx)}, "idleTimeoutSeconds": 600}
    if tier:
        body["tier"] = tier
    _, sbx, ms = http_req(
        "POST",
        f"{API_BASE}/v1/sandboxes",
        body=body,
    )
    return sbx, ms


def first_command(sbx):
    _, res, _ = http_req("POST", f"{GATEWAY_BASE}/v1/process/exec",
                         body={"command": ["/bin/echo", "ready"]},
                         headers={"X-Kontinue-Sandbox-ID": sbx["sandboxId"], "X-Kontinue-Token": sbx["accessToken"]})
    if res["exitCode"] != 0 or res["stdout"].strip() != "ready":
        raise RuntimeError("first command did not complete")


def run_startup(report):
    tpl, report["template_ms"] = bake_template()
    prefix = "bench-" + secrets.token_hex(6)
    # A unique tier exercises normal placement with no pre-existing Carriers.
    # The background replenisher manages only the default tier.
    empty_pool = os.environ.get("BENCH_EMPTY_POOL") == "1"
    tier = prefix if empty_pool else "default"
    report["carrier_tier"] = tier
    report["idle_before"] = query_redis_idle_pool(tier)
    if empty_pool and (not report["idle_before"] or any(report["idle_before"].values())):
        raise RuntimeError(f"expected zero idle Carriers in benchmark tier {tier}")
    ids = [f"{prefix}-{i}" for i in range(TOTAL_SANDBOXES)]

    def measure(item):
        i, sandbox_id = item
        start = time.perf_counter()
        sbx, created_ms = create_sandbox(tpl, i, sandbox_id, tier)
        first_command(sbx)
        elapsed_ms = (time.perf_counter() - start) * 1000
        return {
            "sandboxId": sandbox_id, "pool": sbx["poolAllocation"], "tier": sbx.get("arenaTier"),
            "carrierPodName": sbx.get("carrierPodName"), "node": sbx.get("currentNodeId"),
            "restoreViewCopiedBytes": sbx.get("restoreViewCopiedBytes"),
            "create_ms": round(created_ms, 2), "first_command_ms": round(elapsed_ms, 2),
        }

    samples, errors = [], []
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=SUSTAINED_CONC) as pool:
            futures = {pool.submit(measure, item): item[1] for item in enumerate(ids)}
            for task in concurrent.futures.as_completed(futures):
                try:
                    samples.append(task.result())
                except Exception as exc:
                    errors.append({"sandboxId": futures[task], "error": str(exc)})
        report.update(requested=len(ids), concurrency=SUSTAINED_CONC, samples=samples, errors=errors)
        report["failure_rate_percent"] = 100 * len(errors) / len(ids)
        if os.environ.get("KONTINUE_TRACE_TOKEN"):
            report["startup_traces"] = startup_trace_timings(samples)
        report["all_first_command_ms"] = stats_dict([sample["first_command_ms"] for sample in samples])
        report["first_command_ms"] = {
            kind: stats_dict([r["first_command_ms"] for r in samples if r["pool"] == kind])
            for kind in ("WARM_POOL", "COLD_FALLBACK")
        }
        warm_hits = sum(r["pool"] == "WARM_POOL" for r in samples)
        report["warm_hit_percent"] = 100 * warm_hits / len(ids)
        print(json.dumps({k: report[k] for k in ("requested", "concurrency", "warm_hit_percent", "first_command_ms")}))
        if errors:
            raise RuntimeError(f"{len(errors)} startup requests failed")
    finally:
        delete_all([(i, {"sandboxId": sandbox_id}) for i, sandbox_id in enumerate(ids)])
        delete_template(tpl)


def delete_all(sandboxes):
    if not sandboxes:
        return
    with concurrent.futures.ThreadPoolExecutor(max_workers=max(8, len(sandboxes))) as pool:
        list(
            pool.map(
                lambda it: http_req("DELETE", f"{API_BASE}/v1/sandboxes/{it[1]['sandboxId']}"),
                sandboxes,
            )
        )


def delete_template(tpl_id):
    if not tpl_id or os.environ.get("BENCH_KEEP_TEMPLATE") == "1":
        return
    try:
        http_req("DELETE", f"{API_BASE}/v1/templates/{tpl_id}")
    except Exception:
        pass


def run_overflow(report, total_override=None, wake_override=None):
    topo = configured_pool_topology()
    total_sandboxes = (
        total_override
        if total_override is not None
        else (TOTAL_SANDBOXES if "BENCH_SANDBOXES" in os.environ else max(TOTAL_SANDBOXES, 2 * topo["targetIdleTotal"]))
    )
    idle_before = query_redis_idle_pool()
    total_warm = sum(v for v in idle_before.values() if v >= 0)
    print(f"[Baseline] Idle pool={idle_before} total={total_warm} (target={topo['targetIdleTotal']}, overflow_n={total_sandboxes})")
    report["idle_before"] = idle_before
    report["carrier_rss_before"] = sample_carrier_rss()

    tpl_id, tpl_ms = bake_template()
    report["template_ms"] = tpl_ms
    print(f"[Setup] template {tpl_id} in {tpl_ms:.1f}ms")

    pool_series = [{"t": 0.0, "idle": query_redis_idle_pool()}]
    t_wave1 = time.perf_counter()

    def create_one(idx):
        t0 = time.perf_counter()
        sbx, ms = create_sandbox(tpl_id, idx)
        first_command(sbx)
        return idx, sbx, ms, (time.perf_counter()-t0)*1000

    sandboxes = []
    cleaned = False
    try:
        first_exec = collections.defaultdict(list)
        warm_lat, cold_lat = [], []
        node_dist = collections.Counter()
        with concurrent.futures.ThreadPoolExecutor(max_workers=total_sandboxes) as pool:
            futs = [pool.submit(create_one, i) for i in range(total_sandboxes)]
            for f in concurrent.futures.as_completed(futs):
                idx, sbx, ms, ready_ms = f.result()
                first_exec[sbx["poolAllocation"]].append(ready_ms)
                sandboxes.append((idx, sbx))
                node_dist[sbx["currentNodeId"]] += 1
                if sbx.get("poolAllocation") == "COLD_FALLBACK":
                    cold_lat.append(ms)
                else:
                    warm_lat.append(ms)
        wave1_wall = (time.perf_counter() - t_wave1) * 1000.0
        sandboxes.sort(key=lambda x: x[0])
        create_qps = total_sandboxes / (wave1_wall / 1000.0) if wave1_wall > 0 else 0
        print(f"  Creates wall={wave1_wall:.1f}ms QPS={create_qps:.2f}")
        print(f"  Nodes {dict(node_dist)}")
        print(f"  WARM  {fmt_stats(warm_lat)}")
        print(f"  COLD  {fmt_stats(cold_lat)}")
        pool_series.append({"t": round(wave1_wall, 1), "idle": query_redis_idle_pool()})
        report["wave1"] = {
            "wall_ms": round(wave1_wall, 2),
            "qps": round(create_qps, 2),
            "nodes": dict(node_dist),
            "warm": stats_dict(warm_lat),
            "cold": stats_dict(cold_lat),
        }

        # Wave 2 exec all (collect failures instead of aborting the whole suite)
        t2 = time.perf_counter()
        exec_errors = []

        def exec_one(item):
            idx, sbx = item
            cmd = (
                "python3 -c 'import hashlib,json,os; idx=int(os.environ[\"BENCH_IDX\"]); "
                "dig=hashlib.sha256(f\"kontinue-{idx}\".encode()).hexdigest()[:12]; "
                "d={\"idx\":idx,\"digest\":dig}; open(\"/root/proof.json\",\"w\").write(json.dumps(d)); print(json.dumps(d))'"
            )
            last_err = None
            for attempt in range(4):
                try:
                    _, res, ms = http_req(
                        "POST",
                        f"{GATEWAY_BASE}/v1/process/exec",
                        body={"command": ["/bin/sh", "-c", cmd]},
                        headers={"X-Kontinue-Sandbox-ID": sbx["sandboxId"], "X-Kontinue-Token": sbx["accessToken"]},
                    )
                    parsed = json.loads(res["stdout"].strip())
                    assert parsed["idx"] == idx
                    return ms
                except Exception as e:
                    last_err = e
                    time.sleep(0.1 * (attempt + 1))
            exec_errors.append({"sandboxId": sbx["sandboxId"], "idx": idx, "error": str(last_err)})
            return None

        with concurrent.futures.ThreadPoolExecutor(max_workers=total_sandboxes) as pool:
            raw_exec = list(pool.map(exec_one, sandboxes))
        exec_lats = [x for x in raw_exec if x is not None]
        w2 = (time.perf_counter() - t2) * 1000
        print(f"  Exec wall={w2:.1f}ms ok={len(exec_lats)}/{len(sandboxes)} QPS={len(exec_lats)/(w2/1000):.2f} | {fmt_stats(exec_lats)}")
        if exec_errors:
            print(f"  Exec errors ({len(exec_errors)}): {exec_errors[:3]}...")
        report["wave2_exec"] = {
            "wall_ms": round(w2, 2),
            "qps": round(len(exec_lats) / (w2 / 1000), 2) if w2 else 0,
            "ok": len(exec_lats),
            "errors": len(exec_errors),
            "latency": stats_dict(exec_lats),
        }

        report["first_command_ms"] = {k: stats_dict(v) for k, v in first_exec.items()}
        report["warm_hit_percent"] = 100 * len(warm_lat) / len(sandboxes)

        # Suspend
        t3 = time.perf_counter()

        def suspend_one(item):
            _, sbx = item
            _, _, ms = http_req("POST", f"{API_BASE}/v1/sandboxes/{sbx['sandboxId']}/suspend")
            return ms

        with concurrent.futures.ThreadPoolExecutor(max_workers=total_sandboxes) as pool:
            susp = list(pool.map(suspend_one, sandboxes))
        w3 = (time.perf_counter() - t3) * 1000
        print(f"  Suspend wall={w3:.1f}ms QPS={len(susp)/(w3/1000):.2f} | {fmt_stats(susp)}")
        report["wave3_suspend"] = {"wall_ms": round(w3, 2), "qps": round(len(susp) / (w3 / 1000), 2), "latency": stats_dict(susp)}
        pool_series.append({"t": "post-suspend", "idle": query_redis_idle_pool()})

        # Wake (wait for 5s replenisher tick so warm singleflight wake isn't starved by Wave 1/3)
        wake_n = min(
            len(sandboxes),
            wake_override
            if wake_override is not None
            else (
                WAKE_SANDBOXES
                if "BENCH_WAKE_SANDBOXES" in os.environ
                else min(32, max(1, topo["targetIdleTotal"] - 4))
            ),
        )
        t_wait = time.perf_counter()
        wake_settled = wait_for_pool_ready(min(topo["targetIdleTotal"], wake_n), timeout_s=25.0)
        wake_pool_wait_ms = (time.perf_counter() - t_wait) * 1000.0
        pool_series.append({"t": "pre-wake", "wait_ms": round(wake_pool_wait_ms, 1), "idle": wake_settled["idle"]})
        target = sandboxes[:wake_n]
        tasks = [(idx, sbx, c) for idx, sbx in target for c in range(CALLERS_PER_WAKE)]
        t4 = time.perf_counter()

        wake_errors = []

        def wake(task):
            idx, sbx, _ = task
            try:
                _, res, ms = http_req(
                    "POST",
                    f"{GATEWAY_BASE}/v1/process/exec",
                    body={"command": ["/bin/sh", "-c", "cat /root/proof.json"]},
                    headers={"X-Kontinue-Sandbox-ID": sbx["sandboxId"], "X-Kontinue-Token": sbx["accessToken"]},
                )
                proof = json.loads(res["stdout"].strip())
                assert proof["idx"] == idx
                return ms
            except Exception as e:
                wake_errors.append(str(e))
                return None

        with concurrent.futures.ThreadPoolExecutor(max_workers=min(128, len(tasks))) as pool:
            wake_raw = list(pool.map(wake, tasks))
        wake_lats = [x for x in wake_raw if x is not None]
        w4 = (time.perf_counter() - t4) * 1000
        wake_alloc = collections.Counter()
        for _, sbx in target:
            try:
                _, info, _ = http_req("GET", f"{API_BASE}/v1/sandboxes/{sbx['sandboxId']}")
                wake_alloc[info.get("poolAllocation", "UNKNOWN")] += 1
            except Exception:
                wake_alloc["ERR"] += 1
        print(f"  Wake (n={wake_n}x{CALLERS_PER_WAKE}, pool_wait={wake_pool_wait_ms:.0f}ms) wall={w4:.1f}ms ok={len(wake_lats)}/{len(tasks)} QPS={len(wake_lats)/(w4/1000) if w4 else 0:.2f} split={dict(wake_alloc)}")
        print(f"  Wake {fmt_stats(wake_lats)}")
        report["wave4_wake"] = {
            "wakeSandboxes": wake_n,
            "callersPerWake": CALLERS_PER_WAKE,
            "poolWait_ms": round(wake_pool_wait_ms, 2),
            "wall_ms": round(w4, 2),
            "qps": round(len(wake_lats) / (w4 / 1000), 2) if w4 else 0,
            "ok": len(wake_lats),
            "errors": len(wake_errors),
            "split": dict(wake_alloc),
            "latency": stats_dict(wake_lats),
        }

        delete_all(sandboxes)
        cleaned = True
        trim_excess_idle_pool(topo["targetIdlePerNode"])
        report["pool_series"] = pool_series
        report["trace_rollup"] = fetch_trace_rollup()
        report["carrier_rss_after"] = sample_carrier_rss()
        print("OVERFLOW BENCH PASSED")
    finally:
        if not cleaned:
            delete_all(sandboxes)
        delete_template(tpl_id)


def run_warm_only(report):
    topo = configured_pool_topology()
    idle = query_redis_idle_pool()
    total = sum(v for v in idle.values() if v >= 0)
    cap = TOTAL_SANDBOXES if "BENCH_SANDBOXES" in os.environ else topo["minIdleTotal"]
    n = min(cap, max(1, total))
    print(f"[warm-only] idle={idle} creating n={n} (pool minIdle={topo['minIdleTotal']}, targetIdle={topo['targetIdleTotal']})")
    report["idle_before"] = idle
    report["carrier_rss_before"] = sample_carrier_rss()
    tpl_id, _ = bake_template()
    warm, cold, sandboxes = [], [], []
    cleaned = False
    try:
        t0 = time.perf_counter()
        with concurrent.futures.ThreadPoolExecutor(max_workers=n) as pool:
            futs = [pool.submit(create_sandbox, tpl_id, i) for i in range(n)]
            for f in concurrent.futures.as_completed(futs):
                sbx, ms = f.result()
                sandboxes.append((0, sbx))
                (cold if sbx.get("poolAllocation") == "COLD_FALLBACK" else warm).append(ms)
        wall = (time.perf_counter() - t0) * 1000
        qps = n / (wall / 1000)
        print(f"  wall={wall:.1f}ms QPS={qps:.2f}")
        print(f"  WARM {fmt_stats(warm)}")
        print(f"  COLD {fmt_stats(cold)}")
        report["warm_only"] = {
            "n": n,
            "wall_ms": round(wall, 2),
            "qps": round(qps, 2),
            "warm": stats_dict(warm),
            "cold": stats_dict(cold),
        }
        report["trace_rollup"] = fetch_trace_rollup()
        delete_all(sandboxes)
        cleaned = True
        print("WARM-ONLY BENCH PASSED")
    finally:
        if not cleaned:
            delete_all(sandboxes)
        delete_template(tpl_id)


def run_sustained(report):
    topo = configured_pool_topology()
    idle = query_redis_idle_pool()
    print(f"[sustained-qps] conc={SUSTAINED_CONC} duration={SUSTAINED_SEC}s idle={idle}")
    tpl_id, _ = bake_template()
    import threading

    latencies = []
    alloc = collections.Counter()
    sandboxes = []
    stop_at = time.perf_counter() + SUSTAINED_SEC
    counter = {"i": 0}
    mu = threading.Lock()
    cleaned = False

    def worker():
        while time.perf_counter() < stop_at:
            with mu:
                i = counter["i"]
                counter["i"] += 1
            try:
                sbx, ms = create_sandbox(tpl_id, i)
                with mu:
                    latencies.append(ms)
                    alloc[sbx.get("poolAllocation", "?")] += 1
                    sandboxes.append((i, sbx))
            except Exception as e:
                with mu:
                    alloc[f"ERR:{type(e).__name__}"] += 1

    try:
        t0 = time.perf_counter()
        with concurrent.futures.ThreadPoolExecutor(max_workers=SUSTAINED_CONC) as pool:
            futs = [pool.submit(worker) for _ in range(SUSTAINED_CONC)]
            for f in futs:
                f.result()
        wall = time.perf_counter() - t0
        n = len(latencies)
        qps = n / wall if wall > 0 else 0
        print(f"  completed={n} wall={wall:.2f}s QPS={qps:.2f} alloc={dict(alloc)}")
        print(f"  latency {fmt_stats(latencies)}")
        report["sustained"] = {
            "completed": n,
            "wall_s": round(wall, 3),
            "qps": round(qps, 2),
            "alloc": dict(alloc),
            "latency": stats_dict(latencies),
        }
        delete_all(sandboxes)
        cleaned = True
        trim_excess_idle_pool(topo["targetIdlePerNode"])
        report["trace_rollup"] = fetch_trace_rollup()
        print("SUSTAINED BENCH PASSED")
    finally:
        if not cleaned:
            delete_all(sandboxes)
        delete_template(tpl_id)


def main():
    ensure_tokens()
    print("=" * 86)
    print(f"Kontinue Bench mode={BENCH_MODE} sandboxes={TOTAL_SANDBOXES}")
    print("=" * 86)
    report = {
        "mode": BENCH_MODE,
        "startedAt": datetime.now(timezone.utc).isoformat(),
        "api": API_BASE,
        "gateway": GATEWAY_BASE,
    }
    try:
        if BENCH_MODE == "startup":
            run_startup(report)
        elif BENCH_MODE == "warm-only":
            run_warm_only(report)
        elif BENCH_MODE == "sustained-qps":
            run_sustained(report)
        else:
            run_overflow(report)
    except Exception as e:
        report["error"] = str(e)
        raise
    finally:
        os.makedirs(REPORT_DIR, exist_ok=True)
        path = os.path.join(
            REPORT_DIR,
            f"bench-{BENCH_MODE}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}.json",
        )
        report["finishedAt"] = datetime.now(timezone.utc).isoformat()
        with open(path, "w") as f:
            json.dump(report, f, indent=2)
        print(f"Report: {path}")


if __name__ == "__main__":
    try:
        main()
    except urllib.error.URLError as e:
        print(f"API unreachable: {e}", file=sys.stderr)
        sys.exit(2)
