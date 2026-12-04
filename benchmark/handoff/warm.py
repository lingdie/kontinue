"""Run paired C16 bursts on a dedicated two-worker Kind deployment."""

import argparse
import base64
import contextlib
import json
import random
import re
import secrets
import subprocess
import sys
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from split import split

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import bench

local = threading.local()


class Client(bench.Client):
    def _request_raw(self, url, method, body, headers, raw=False):
        tid = getattr(local, "trace", None)
        if tid:
            headers = {**headers, "traceparent": f"00-{tid}-{secrets.token_hex(8)}-01"}
        return super()._request_raw(url, method, body, headers, raw)


def forward(stack, k, service, port, folder):
    log = folder / (service + ".log")
    stream = stack.enter_context(log.open("w"))
    proc = subprocess.Popen(
        [*k, "port-forward", "--address=127.0.0.1", "svc/" + service, ":" + str(port)],
        stdout=stream,
        stderr=stream,
    )
    stack.callback(proc.wait)
    stack.callback(proc.terminate)
    for _ in range(150):
        match = re.search(r"Forwarding from 127.0.0.1:(\d+)", log.read_text())
        if match:
            return "http://127.0.0.1:" + match[1]
        if proc.poll() is not None:
            break
        time.sleep(0.1)
    raise RuntimeError(f"Port forwarding failed, see {log}")


def wait_full(k, nodes, snapshots):
    def redis(*args):
        return subprocess.check_output(
            [*k, "exec", "deploy/kontinue-redis", "--", "redis-cli", "--raw", *args],
            text=True,
        ).splitlines()

    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        counts = list(
            map(
                int,
                redis(
                    "EVAL_RO",
                    "return {redis.call('SCARD',KEYS[1]),redis.call('SCARD',KEYS[2])}",
                    "2",
                    *[f"kt:pool:idle:{w}:default" for w in nodes],
                ),
            )
        )
        if counts == [20, 20]:
            status = [
                json.loads(s)
                for s in redis("MGET", *["kt:node:status:" + w for w in nodes])
                if s
            ]
            if len(status) == 2 and all(
                snapshots <= set(s.get("l1Snapshots") or []) for s in status
            ):
                return counts
        time.sleep(0.2)
    raise RuntimeError(
        f"Timed out waiting for two L1 snapshots and full pools, counts {counts}"
    )


def traces(api, nodes, token, ids):
    auth = "Bearer " + token
    suffix = "/debug/traces?limit=4000"

    def get(node):
        if node is None:
            req = urllib.request.Request(api + suffix, headers={"Authorization": auth})
            with urllib.request.urlopen(req, timeout=20) as r:
                return json.load(r)["spans"] or []
        data = subprocess.check_output(
            [
                "docker",
                "exec",
                "-i",
                node,
                "curl",
                "-fsS",
                "--max-time",
                "20",
                "-H",
                "@-",
                "http://127.0.0.1:8082" + suffix,
            ],
            input="Authorization: " + auth + "\n",
            text=True,
        )
        return json.loads(data)["spans"] or []

    with ThreadPoolExecutor(3) as ex:
        spans = [
            s
            for batch in ex.map(get, [None, *nodes])
            for s in batch
            if s["traceId"] in ids
        ]
    if any(
        (s.get("attributes") or {}).get("hydrator.prepared_guest") == "true"
        for s in spans
    ):
        raise ValueError("Unexpected prepared guest")
    wanted = {
        "apiserver.create_sandbox",
        "placement.select_and_claim_slot",
        "hydrator.hydrate_slot",
        "runsc.restore",
        "hydrator.wait_native_restore",
    }
    return [
        {
            "tid": s["traceId"],
            "name": s["name"],
            "start": s["startTime"],
            "end": s["endTime"],
        }
        for s in spans
        if s["name"] in wanted
    ]


def burst(client, work, templates):
    barrier = threading.Barrier(16)

    def one(tpl):
        sid = work.reserve()
        local.trace = secrets.token_hex(16)
        barrier.wait(timeout=10)
        start = time.perf_counter()
        info = client.create_sandbox(
            sandboxId=sid, templateId=tpl, idleTimeoutSeconds=300
        )
        ack = time.perf_counter()
        if info["sandboxId"] != sid or info["templateId"] != tpl:
            raise ValueError("Unexpected sandbox")
        result = bench.Sandbox(client, info).commands.run("echo ready")
        end = time.perf_counter()
        if result.stdout.strip() != "ready":
            raise ValueError("Echo failed")
        return {
            "id": sid,
            "tid": local.trace,
            "template": tpl,
            "node": info["currentNodeId"],
            "pool": info["poolAllocation"],
            "arena": info["arenaTier"],
            "prepared": False,
            "api": round((ack - start) * 1000, 3),
            "ready": round((end - start) * 1000, 3),
        }

    with ThreadPoolExecutor(16) as ex:
        return list(ex.map(one, templates))


def run(args, stack):
    k = ["kubectl", "--context", "kind-" + args.cluster, "-n", "kontinue-system"]
    nodes = [args.cluster + "-worker", args.cluster + "-worker2"]
    args.out.mkdir(parents=True, exist_ok=False)
    out = stack.enter_context((args.out / "waves.jsonl").open("x"))
    data = json.loads(
        subprocess.check_output(
            [*k, "get", "secret", "kontinue-api-credentials", "-o", "json"]
        )
    )["data"]
    tenant = json.loads(base64.b64decode(data["tenants.json"]))["local"]
    token = base64.b64decode(data["trace-token"]).decode()
    api = forward(stack, k, "kontinue-apiserver", 8081, args.out)
    gateway = forward(stack, k, "kontinue-gateway", 8080, args.out)
    cli = Client(
        base_url=api,
        gateway_url=gateway,
        tenant_token=tenant[0] if isinstance(tenant, list) else tenant,
        retries=0,
        timeout=90,
    )
    prefix = "warm-" + secrets.token_hex(5)
    templates = [prefix + "-" + x for x in "ab"]
    snapshots = set()
    for tpl in templates:
        info = cli.create_template(
            templateId=tpl,
            name=tpl,
            baseImage=bench.IMAGE,
            warmupScript="echo " + tpl,
            pinInL1Tmpfs=True,
            traceHotPages=True,
        )
        stack.callback(cli.delete_template, tpl)
        if info["phase"] != "Ready":
            raise RuntimeError("Template not ready")
        snapshots.add(info["goldenSnapshotId"])
    assert len(snapshots) == 2
    work = bench.Workload(cli, templates[0], prefix)
    order = [False, True] * (args.pairs // 2)
    random.Random(1616).shuffle(order)
    for block, flip in enumerate([False, *order], start=-1):
        choices = templates * 8
        random.Random(900 + block).shuffle(choices)
        for arm in ["idle", "now"] if flip else ["now", "idle"]:
            pool = wait_full(k, nodes, snapshots)
            if arm == "idle":
                time.sleep(0.69)
            try:
                rows = burst(cli, work, choices)
                spans = traces(api, nodes, token, {r["tid"] for r in rows})
                wave = {
                    "block": block,
                    "arm": arm,
                    "pool": pool,
                    "rows": rows,
                    "spans": spans,
                }
                assert len(list(split(wave))) == 16
                out.write(json.dumps(wave) + "\n")
                out.flush()
                print(
                    block, arm, round(sum(r["ready"] for r in rows) / 16, 2), flush=True
                )
            finally:
                work.cleanup()
    if work.audit():
        raise RuntimeError("Benchmark IDs still present")
    print("Verified deletion of", len(work.reserved), "sandboxes including warm-up")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cluster")
    parser.add_argument("out", type=Path)
    parser.add_argument("--pairs", type=int, default=20)
    args = parser.parse_args()
    if not __debug__ or args.pairs < 2 or args.pairs % 2:
        parser.error("Enable assertions and use a positive even pair count")
    with contextlib.ExitStack() as stack:
        run(args, stack)
