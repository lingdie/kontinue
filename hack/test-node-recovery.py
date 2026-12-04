#!/usr/bin/env python3
"""Exercise daemon loss on a dedicated two-worker Kind cluster with Kontinue installed."""
import argparse
from collections import Counter
import base64
import hashlib
import json
import re
import secrets
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from datetime import datetime

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--cluster", required=True, help="dedicated recovery test Kind cluster")
parser.add_argument("--kubeconfig", required=True)
parser.add_argument("--base-image", required=True, help="preloaded image with Python and ktd")
parser.add_argument("--case", choices=["all", "live", "views", "pin-pressure", "template-start-failure", "missing", "arenafs", "large", "core", "l2-page-cache", "cordon", "paging", "pager-loss", "pager-offline", "pager-placement", "pager-cancel", "fingerprint", "incomplete-capture", "capture-scratch", "reused-page-repair"], default="all")
args = parser.parse_args()


def run(*command, data=None):
    result = subprocess.run(command, input=data, text=True, capture_output=True, timeout=120)
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or result.stdout.strip())
    return result.stdout.strip()


def kubectl(*command):
    return run("kubectl", "--kubeconfig", args.kubeconfig, "--context", "kind-" + args.cluster, *command)


def node_exec(node, *command, data=None):
    assert node in nodes, node
    return run("docker", "exec", "-i", node, *command, data=data)


def http(path, method="GET", body=None, sandbox=None, expect=None):
    port = 30080 if sandbox else 30081
    headers = ["-H", "Content-Type: application/json"]
    if sandbox:
        headers += ["-H", "X-Kontinue-Sandbox-ID: " + sandbox["sandboxId"],
                    "-H", "X-Kontinue-Token: " + sandbox["accessToken"]]
    else:
        headers += ["-H", "Authorization: Bearer " + tenant_token]
    raw = node_exec(control, "curl", "-sS", "--max-time", "100", "-w", "\n%{http_code}",
                    "-X", method, *headers, *(["--data-binary", "@-"] if body else []),
                    f"http://127.0.0.1:{port}{path}", data=json.dumps(body) if body else None)
    raw_body, status = raw.rsplit("\n", 1) if "\n" in raw else ("", raw)
    status = int(status)
    if expect is None and not 200 <= status < 300:
        raise RuntimeError(f"{method} {path}: {status} {raw_body}")
    if expect is not None:
        assert status in expect, (path, status)
    return status, json.loads(raw_body) if status < 300 and raw_body.startswith("{") else {}


def eventually(fn, timeout=60):
    deadline = time.monotonic() + timeout
    while True:
        try:
            return fn()
        except (AssertionError, RuntimeError) as err:
            if time.monotonic() >= deadline:
                raise RuntimeError(f"timed out: {err}") from err
            time.sleep(1)


def create():
    sandbox_id = "restart-" + secrets.token_hex(6)
    _, sb = http("/v1/sandboxes", "POST", {"sandboxId": sandbox_id,
                 "baseImage": args.base_image, "idleTimeoutSeconds": 86400})
    return sb


def api(sb, action="", method="GET"):
    return http("/v1/sandboxes/" + sb["sandboxId"] + action, method)[1]


def execute(sb, code, background=False):
    _, result = http("/v1/process/exec", "POST", {"command": ["python3", "-c", code],
                     "background": background}, sb)
    assert result["exitCode"] == 0, result.get("stderr")
    return result.get("stdout", "").strip()


def start_marker(sb, memory_mib=8, pattern=None):
    # Recompute the digest for each request so the destination must fault in the entire buffer.
    size = memory_mib * 1024 * 1024
    memory = f"os.urandom({size})" if pattern is None else f"{pattern.encode()!r}*{size // len(pattern)}"
    execute(sb, f"""import hashlib,os,socket
pages={memory}
sock=socket.socket()
sock.bind(('127.0.0.1',23465))
sock.listen()
while True:
 conn,_=sock.accept()
 conn.sendall((str(os.getpid()) + " " + hashlib.sha256(pages).hexdigest()).encode())
 conn.close()""", True)
    return eventually(lambda: read_marker(sb))


def read_marker(sb):
    return execute(sb, "import socket; s=socket.create_connection(('127.0.0.1',23465),2); s.settimeout(75); print(s.makefile().read())")


def owner(sb):
    node = api(sb)["currentNodeId"]
    # Return only public identity fields, excluding the journal credential.
    raw = node_exec(node, "sh", "-c",
                    """jq -cs --arg id "$1" '[.[]|select(.sandboxId==$id)|{phase,containerId,slot:.slot.slotId,viewPath,arenaFS:.view.arenaFs,executionId,failureReason}]' /var/lib/kontinue-arena/cas/scratch/ownership/*.json""",
                    "sh", sb["sandboxId"])
    owners = json.loads(raw)
    assert len(owners) == 1, owners
    return node, owners[0]


def daemon(node):
    endpoint = ["crictl", "--runtime-endpoint", "unix:///run/containerd/containerd.sock"]
    cid = node_exec(node, *endpoint, "ps", "--name", "^kontinued$", "-q")
    assert cid and "\n" not in cid, cid
    pid = json.loads(node_exec(node, *endpoint, "inspect", cid))["info"]["pid"]
    assert pid > 1 and node_exec(node, "readlink", f"/proc/{pid}/exe") == "/usr/local/bin/service"
    return cid, pid


def restart(node):
    before, pid = daemon(node)
    node_exec(node, "kill", "-KILL", str(pid))

    def replaced():
        after, _ = daemon(node)
        assert before != after
        node_exec(node, "curl", "-fsS", "http://127.0.0.1:8082/healthz")
        return after

    # Repeated SIGKILL on the same Pod can reach kubelet's five-minute restart backoff.
    after = eventually(replaced, timeout=360)
    print(f"{node} kontinued {before} -> {after}", flush=True)


def redis(*command):
    return kubectl("-n", "kontinue-system", "exec", "deploy/kontinue-redis", "--", "redis-cli", "--raw", *command)


def check_pager_heartbeat(node, available):
    hb = json.loads(redis("GET", "kt:node:status:" + node) or "{}")
    assert hb.get("remoteMemoryRestore") is available, node


def prove_adoption(sb, marker, node, initial, memory_mib=8):
    def check():
        assert read_marker(sb) == marker, "guest RAM marker changed"
        route = json.loads(redis("GET", "kt:route:" + sb["sandboxId"]) or "{}")
        assert route.get("ownerKey") and route["executionId"] == initial["executionId"], route
        assert redis("HGET", route["ownerKey"], "state") == "ready"
        logs = kubectl("-n", "kontinue-system", "get", "pods", "-l", "app=kontinued",
                       "--field-selector", "spec.nodeName=" + node, "-o", "name")
        assert f"adopted slot {initial['slot']} sandbox {sb['sandboxId']} generation {initial['executionId']}" in kubectl("-n", "kontinue-system", "logs", logs)
    eventually(check)
    assert owner(sb)[1]["containerId"] == initial["containerId"]
    pid, value = marker.split()
    print(f"{sb['sandboxId']} generation {initial['executionId']} runsc {initial['containerId']} "
          f"guest PID {pid} before/after {memory_mib}MiB guest memory SHA256 {value}", flush=True)


@contextmanager
def stopped_process(node, pid):
    pid = str(pid)
    stamp = node_exec(node, "awk", "{print $22}", f"/proc/{pid}/stat")

    def signal(sig):
        script = """test "$(awk '{print $22}' "/proc/$1/stat")" = "$2" && kill "-$3" "$1" """
        node_exec(node, "sh", "-ec", script, "sh", pid, stamp, sig)

    signal("STOP")
    try:
        yield
    finally:
        signal("CONT")


def recover_with_delayed_runtime(sb, node, rec, marker):
    peer = create()
    try:
        peer_node, peer_rec = owner(peer)
        assert peer_node == node
        peer_marker = start_marker(peer)
        cid = rec["containerId"]
        state = json.loads(node_exec(node, "kontinue-runsc", "--root=/run/kontinue/runsc", "state", cid))
        assert state["id"] == cid and state["status"] == "running" and state["pid"] > 1
        assert state["bundle"] == "/var/lib/kontinue-arena/bundles/" + cid
        with stopped_process(node, state["pid"]):
            restart(node)
            prove_adoption(peer, peer_marker, node, peer_rec)

            def withheld():
                pod = kubectl("-n", "kontinue-system", "get", "pod", "-l", "app=kontinued",
                              "--field-selector", "spec.nodeName=" + node, "-o", "name")
                assert "reconcile slot " + rec["slot"] + ":" in kubectl("-n", "kontinue-system", "logs", pod)
                assert not redis("GET", "kt:route:" + sb["sandboxId"])
                assert api(sb)["state"] == "RUNNING"
            eventually(withheld)
            assert read_marker(peer) == peer_marker
        prove_adoption(sb, marker, node, rec)
    finally:
        api(peer, method="DELETE")


def assert_failed(sb, reason):
    def check():
        state = api(sb)
        assert state["state"] == "FAILED" and state.get("failureCode") == "sandbox_failed", (state["state"], state.get("failureCode"))
        assert state.get("failureReason") == "sandbox execution failed", state.get("failureReason")
        assert not redis("GET", "kt:route:" + sb["sandboxId"])
    eventually(check)
    for _ in range(3):
        status, _ = http("/v1/process/exec", "POST", {"command": ["echo", "should-not-forward"]},
                         sb, expect=range(400, 600))
    rows = kubectl("-n", "kontinue-system", "exec", "deploy/kontinue-postgres", "--",
                   "psql", "-U", "kontinue", "-d", "kontinue", "-At", "-c",
                   "SELECT sandbox_id,state,payload_json->>'failureReason' FROM kt_sandboxes WHERE state='FAILED'")
    assert any(row.startswith(sb["sandboxId"] + "|FAILED|") and reason in row for row in rows.splitlines())
    node, rec = owner(sb)
    assert rec["phase"] == "lost", rec
    print(f"{sb['sandboxId']} {node} {rec['containerId']} FAILED {reason}; PostgreSQL row verified; Redis route absent; gateway HTTP {status}", flush=True)


def checkpoint_trace(node, pod, snapshot):
    def spans(url, *curl_options):
        return json.loads(node_exec(node, "curl", "-fsS", *curl_options, url))["spans"]

    def one(rows, name):
        matches = [r for r in rows if r["name"] == name]
        assert len(matches) == 1, (name, len(matches))
        return matches[0]

    by_snapshot = spans("http://127.0.0.1:8082/debug/traces?snapshot_id=" + snapshot,
                        "-H", "Authorization: Bearer " + trace_token)
    execute = one(by_snapshot, "hydrator.execute_checkpoint")
    driver = one(by_snapshot, "hydrator.driver_checkpoint")
    ingest = one(by_snapshot, "arena.ingest_checkpoint")
    upload = one(by_snapshot, "arena.upload_snapshot")
    shim = one(spans("http://localhost/debug/traces?trace_id=" + execute["traceId"],
                     "--unix-socket", "/run/kontinue/cri-shim-admin.sock"), "crishim.checkpoint_container")
    api_rows = spans("http://127.0.0.1:30081/debug/traces?limit=4096", "-H", "Authorization: Bearer " + trace_token)
    # The Kubelet starts its own CRI trace. Match this unique Carrier and capture interval.
    kubelet = one([r for r in api_rows if r.get("attributes", {}).get("k8s.pod") == pod
                   and datetime.fromisoformat(r["startTime"]) <= datetime.fromisoformat(execute["startTime"])
                   and datetime.fromisoformat(r["endTime"]) >= datetime.fromisoformat(execute["endTime"])], "kubelet.checkpoint_api")
    archive = shim["attributes"]["cri.location"]
    assert pod in archive
    entries = node_exec(node, "tar", "-tf", archive).splitlines()
    assert entries == ["kontinue-descriptor.json", "kontinue-manifest.json"], entries
    for entry in entries:
        assert node_exec(node, "sh", "-ec", 'tar -xOf "$1" "$2" | jq -er .snapshotId',
                         "sh", archive, entry) == snapshot
    print("checkpoint " + json.dumps({"snapshot": snapshot, "pod": pod, "apiTrace": kubelet["traceId"],
          "nodeTrace": execute["traceId"], "ms": {r["name"]: r["durationMs"]
          for r in (kubelet, shim, execute, driver, ingest, upload)}}), flush=True)


def golden_pin(tpl):
    snapshot = tpl["goldenSnapshotId"].replace("'", "''")
    digest = sql(f"SELECT manifest_digest FROM kt_snapshots WHERE snapshot_id='{snapshot}'")
    assert re.fullmatch("[0-9a-f]{64}", digest), "missing catalog digest for golden pin"
    return "/run/kontinue-arena/l1-tmpfs/" + digest


def pin_pressure():
    root = "/run/kontinue-arena/l1-tmpfs"
    worker, *peers = sorted(nodes - {control})
    with ExitStack() as stack:
        for peer in peers:
            if kubectl("get", "node", peer, "-o", "jsonpath={.spec.unschedulable}") != "true":
                kubectl("cordon", peer)
                stack.callback(kubectl, "uncordon", peer)

        def template():
            _, tpl = http("/v1/templates", "POST", {"name": "pin-pressure-" + secrets.token_hex(4),
                          "baseImage": args.base_image, "pinInL1Tmpfs": True})
            stack.callback(http, "/v1/templates/" + tpl["templateId"], "DELETE")
            pin = golden_pin(tpl)
            node_exec(worker, "test", "-d", pin)
            return tpl, pin

        def clone(tpl):
            _, sb = http("/v1/sandboxes", "POST", {"templateId": tpl["templateId"], "idleTimeoutSeconds": 86400})
            stack.callback(api, sb, method="DELETE")
            return sb

        tpl_a, pin_a = template()
        active = clone(tpl_a)
        assert active["arenaTier"] == "L1_TMPFS" and active["restoreViewCopiedBytes"] == 0
        marker = start_marker(active)
        node, rec = owner(active)
        assert node == worker
        tpl_b, pin_b = template()
        restart(node)
        prove_adoption(active, marker, node, rec)
        # Put the active pin first, then the idle pin, irrespective of prior drills.
        entries = node_exec(node, "find", root, "-mindepth", "1", "-maxdepth", "1", "-type", "d",
                            "-printf", "%T@ %f\n").splitlines()
        oldest = min(int(float(stamp)) for stamp, name in (line.split(" ", 1) for line in entries)
                     if re.fullmatch("[0-9a-f]{64}", name))
        node_exec(node, "touch", "-d", f"@{oldest - 2}", pin_a)
        node_exec(node, "touch", "-d", f"@{oldest - 1}", pin_b)
        assert node_exec(node, "findmnt", "-n", "-T", root, "-o", "TARGET,FSTYPE").split() == [root, "tmpfs"]
        blocks, free, block = map(int, node_exec(node, "stat", "-f", "-c", "%b %f %S", root).split())
        limit = (blocks - free + 1) * block
        original = blocks * block
        assert 0 < limit < original
        # Limit this test mount without allocating filler pages on the host.
        def resize(size):
            node_exec(node, "mount", "-o", f"remount,size={size}", root)
        resize(limit)
        try:
            tpl_c, pin_c = template()
            node_exec(node, "test", "!", "-e", pin_b)
            a_inode = node_exec(node, "stat", "-c", "%d:%i", pin_a + "/pages.img")
            assert a_inode == node_exec(node, "stat", "-c", "%d:%i", rec["viewPath"] + "/pages.img")
            assert read_marker(active) == marker
        finally:
            resize(original)
        recovered = clone(tpl_b)
        assert recovered["arenaTier"] == "L2_NVME" and recovered["restoreViewCopiedBytes"] > 0
        assert execute(recovered, "print(6 * 7)") == "42"
        # Damage only this drill's idle pin. Keep its length and verify the
        # resulting L2 view against the original before executing guest code.
        pages = pin_c + "/pages.img"
        size, links = map(int, node_exec(node, "stat", "-c", "%s %h", pages).split())
        assert size > 0 and links == 1
        digest = node_exec(node, "sha256sum", pages).split()[0]
        original_byte = int(node_exec(node, "od", "-An", "-tu1", "-N1", pages))
        def write_byte(value):
            node_exec(node, "sh", "-ec", 'printf "%b" "$1" | dd of="$2" bs=1 count=1 conv=notrunc status=none',
                      "sh", f"\\0{value:03o}", pages)
        write_byte(original_byte ^ 1)
        try:
            assert int(node_exec(node, "stat", "-c", "%s", pages)) == size
            assert node_exec(node, "sha256sum", pages).split()[0] != digest
            checked = clone(tpl_c)
            assert checked["arenaTier"] == "L2_NVME" and checked["restoreViewCopiedBytes"] > 0
            _, checked_owner = owner(checked)
            assert node_exec(node, "sha256sum", checked_owner["viewPath"] + "/pages.img").split()[0] == digest
            assert execute(checked, "print(14 * 3)") == "42"
        finally:
            write_byte(original_byte)
        print(f"same-size damage to a {size}-byte L1 page image fell back to a verified L2 view", flush=True)
        print(f"{node} tmpfs limit {limit} bytes, active pages inode {a_inode}, new pin {pin_c}, "
              f"evicted clone restored through L2 with {recovered['restoreViewCopiedBytes']} copied bytes", flush=True)


def template_start_failure():
    template_id = "drill-start-" + secrets.token_hex(6)
    path = "/v1/templates/" + template_id
    workers = nodes - {control}
    before = {node: daemon(node)[0] for node in workers}
    # Keep the failed image request on the worker's own loopback interface.
    http("/v1/templates", "POST", {"templateId": template_id, "name": template_id,
         "baseImage": "127.0.0.1:1/missing:" + template_id}, expect=[500, 503])
    try:
        def released():
            tpl = http(path)[1]
            assert tpl["phase"] == "Failed" and not tpl.get("goldenSnapshotId")
            logs = http(path + "/logs")[1]["logs"]
            assert logs.count("template builder activation failed") == logs.count("carrier released") == 1
            assert sql(f"SELECT build IS NULL FROM kt_templates WHERE template_id='{template_id}'") == "t"
            for node in workers:
                rows = node_exec(node, "sh", "-ec", """find /var/lib/kontinue-arena/cas/scratch/ownership -maxdepth 1 -name '*.json' -exec jq -r '.sandboxId' {} +""")
                assert "builder-" + template_id not in rows.splitlines()
        eventually(released)
        assert all(daemon(node)[0] == before[node] for node in workers)
        _, tpl = http(path + "/builds", "POST", {"baseImage": args.base_image})
        assert tpl["phase"] == "Ready" and tpl["version"] == 2 and tpl["goldenSnapshotId"]
        _, sb = http("/v1/sandboxes", "POST", {"templateId": template_id})
        try:
            assert execute(sb, "print(21 * 2)") == "42"
        finally:
            api(sb, method="DELETE")
        print("failed image activation released its Carrier on the same daemon; "
              "version 2 captured a golden snapshot and served a guest", flush=True)
    finally:
        http(path, "DELETE")


def views():
    _, tpl = http("/v1/templates", "POST", {"name": "restart-l1", "baseImage": args.base_image, "pinInL1Tmpfs": True})
    try:
        verify_pinned_clone(tpl)
    finally:
        http("/v1/templates/" + tpl["templateId"], "DELETE")


def verify_pinned_clone(tpl):
    _, sb = http("/v1/sandboxes", "POST", {"templateId": tpl["templateId"], "idleTimeoutSeconds": 86400})
    try:
        assert sb["arenaTier"] == "L1_TMPFS" and sb["restoreViewCopiedBytes"] == 0
        marker = start_marker(sb)
        node, rec = owner(sb)
        assert node_exec(node, "findmnt", "-n", "-T", rec["viewPath"], "-o", "FSTYPE") == "tmpfs"
        pin = golden_pin(tpl)
        files = ("checkpoint.img", "pages_meta.img", "pages.img")
        identities = {}
        for filename in files:
            identity = node_exec(node, "stat", "-c", "%d:%i", pin + "/" + filename)
            assert node_exec(node, "stat", "-c", "%d:%i", rec["viewPath"] + "/" + filename) == identity
            identities[filename] = identity
        restart(node)
        prove_adoption(sb, marker, node, rec)
    finally:
        api(sb, method="DELETE")
    node_exec(node, "test", "!", "-e", rec["viewPath"])
    for filename in files:
        assert node_exec(node, "stat", "-c", "%d:%i", pin + "/" + filename) == identities[filename]
    print(f"L1 zero copied bytes, identical pin/view device and inodes {identities}; pin survived clone release", flush=True)


def live():
    sb = create()
    marker = start_marker(sb)
    node, rec = owner(sb)
    restart(node)
    prove_adoption(sb, marker, node, rec)
    snap = api(sb, "/suspend", "POST")
    assert snap["snapshotId"] and api(sb)["state"] == "SUSPENDED"
    checkpoint_trace(node, sb["carrierPodName"], snap["snapshotId"])
    resumed = api(sb, "/resume", "POST")
    assert resumed["arenaTier"] == "L2_NVME" and resumed["restoreViewCopiedBytes"] > 0, resumed.get("arenaTier")
    print(f'L2 materialized {resumed["restoreViewCopiedBytes"]} bytes', flush=True)
    node, rec = owner(sb)
    assert rec["viewPath"] and rec["arenaFS"] is False, rec
    assert read_marker(sb) == marker, "checkpoint/resume changed RAM"
    restart(node)
    prove_adoption(sb, marker, node, rec)
    api(sb, method="DELETE")
    assert rec["containerId"] not in node_exec(node, "kontinue-runsc", "--root=/run/kontinue/runsc", "list", "--quiet").split()
    node_exec(node, "test", "!", "-e", rec["viewPath"])
    print(f"snapshot {snap['snapshotId']}; adopted materialized view and runtime released", flush=True)


def missing():
    sb = create()
    assert execute(sb, "print(42)") == "42"
    node, rec = owner(sb)
    node_exec(node, "kontinue-runsc", "--root=/run/kontinue/runsc", "delete", "--force", rec["containerId"])
    restart(node)
    assert_failed(sb, "runsc instance is unavailable")
    api(sb, method="DELETE")


def cordon():
    workers = nodes - {control}
    assert len(workers) == 2
    for node in workers:
        assert kubectl("get", "node", node, "-o", "jsonpath={.spec.unschedulable}") != "true"
        eventually(lambda: check_pager_heartbeat(node, True))
    sb = create()
    waiting = "maintenance-" + secrets.token_hex(6)
    cordoned = set()
    try:
        marker = start_marker(sb, 32)
        origin, _ = owner(sb)
        destination, = workers - {origin}
        kubectl("cordon", origin)
        cordoned.add(origin)
        assert read_marker(sb) == marker
        snapshot = api(sb, "/suspend", "POST")["snapshotId"]
        resumed = api(sb, "/resume", "POST")
        assert resumed["currentNodeId"] == destination and resumed["arenaTier"] == "L3_ARENAFS"
        assert read_marker(sb) == marker
        trace = node_exec(destination, "curl", "-fsS", "-H", "Authorization: Bearer " + trace_token,
                          "http://127.0.0.1:8082/debug/traces?snapshot_id=" + snapshot + "&limit=4096")
        hashes = {r["attributes"]["chunk.blake3"] for r in json.loads(trace)["spans"]
                  if r.get("attributes", {}).get("chunk.source") == "p2p_peer"}
        assert hashes, "restored guest never read the reachable origin's unique memory chunks"
        kubectl("cordon", destination)
        cordoned.add(destination)
        http("/v1/sandboxes", "POST", {"sandboxId": waiting, "baseImage": args.base_image}, expect=[503])
        assert read_marker(sb) == marker
        kubectl("uncordon", origin)
        cordoned.remove(origin)

        def placed():
            row = api({"sandboxId": waiting})
            assert row["state"] == "RUNNING" and row["currentNodeId"] == origin
        eventually(placed)
        print(f"cordon kept the running guest available, restored 32 MiB on {destination} "
              f"through {len(hashes)} peer chunks, then recovered the queued create on uncordon", flush=True)
    finally:
        for node in cordoned:
            kubectl("uncordon", node)
        http("/v1/sandboxes/" + waiting, "DELETE", expect=[204, 404])
        api(sb, method="DELETE")


def pod_on(node, app):
    raw = kubectl("-n", "kontinue-system", "get", "pod", "-l", "app=" + app,
                  "--field-selector", "spec.nodeName=" + node, "-o", "json")
    pods = [p for p in json.loads(raw)["items"] if not p["metadata"].get("deletionTimestamp")]
    assert len(pods) == 1
    pod = pods[0]
    states = pod["status"].get("containerStatuses", [])
    assert len(states) == 1
    state = states[0]
    assert state["ready"]
    return pod["metadata"]["name"], pod["metadata"]["uid"], state["containerID"]


def paging(lose_pager=False):
    sb = create()
    cordoned = False
    fifo = gate = opened = None
    try:
        marker = start_marker(sb, 96)
        origin, _ = owner(sb)
        destination, = nodes - {control, origin}
        assert kubectl("get", "node", origin, "-o", "jsonpath={.spec.unschedulable}") != "true"
        kubectl("cordon", origin)
        cordoned = True
        snapshot = api(sb, "/suspend", "POST")["snapshotId"]
        assert re.fullmatch(r"[a-zA-Z0-9_-]+", snapshot)
        cas = "/var/lib/kontinue-arena/cas"
        mf = json.loads(node_exec(origin, "cat", f"{cas}/snapshots/{snapshot}/kontinue-manifest.json"))
        chunks = [c["blake3Hash"] for c in mf["chunks"] if not c.get("zeroChunk")]
        digest = chunks[len(chunks) // 2]
        assert re.fullmatch(r"[a-f0-9]{64}", digest)
        path = f"{cas}/cas/chunks/{digest[:4]}/{digest}.bin"
        gate = "/tmp/kontinue-page-" + secrets.token_hex(12)
        opened = gate + ".opened"
        # A FIFO holds one local cache read. Closing the writer returns an
        # empty chunk, which the real reader validates and refetches from CAS.
        node_exec(destination, "mkdir", "-p", path.rsplit("/", 1)[0])
        node_exec(destination, "mkfifo", "-m", "0600", path)
        fifo = path
        node_exec(destination, "touch", gate)
        run("docker", "exec", "-d", destination, "timeout", "300", "sh", "-ec",
            'exec 3>"$1"; touch "$2"; while test -e "$3"; do sleep .1; done', "sh", fifo, opened, gate)
        resumed = api(sb, "/resume", "POST")
        assert resumed["currentNodeId"] == destination and resumed["arenaTier"] == "L3_ARENAFS"
        node, rec = owner(sb)
        eventually(lambda: node_exec(node, "test", "-e", opened))
        page_pod = pod_on(node, "kontinue-arenafs")
        probe = "cat /tmp/paging-restart-proof"
        proof = secrets.token_hex(16)

        def shell(cmd):
            _, out = http("/v1/process/exec", "POST", {"command": ["/bin/sh", "-ec", cmd]}, sb)
            assert out["exitCode"] == 0
            return out.get("stdout", "").strip()

        def loading():
            p = subprocess.run(["docker", "exec", node, "timeout", "0.5", "kontinue-runsc",
                                "--root=/run/kontinue/runsc", "wait", "--restore", rec["containerId"]],
                               capture_output=True, timeout=5)
            assert p.returncode == 124, f"expected unfinished background restore, got {p.returncode}"

        def adopted():
            route = json.loads(redis("GET", "kt:route:" + sb["sandboxId"]) or "{}")
            assert route.get("executionId") == rec["executionId"]
            assert redis("HGET", route["ownerKey"], "state") == "ready"
            assert owner(sb)[1]["containerId"] == rec["containerId"]
            assert shell(probe) == proof
            assert pod_on(node, "kontinue-arenafs") == page_pod
            loading()

        loading()
        shell("echo " + proof + " > /tmp/paging-restart-proof")
        if lose_pager:
            controller = pod_on(node, "kontinued")
            kubectl("-n", "kontinue-system", "delete", "pod", page_pod[0], "--timeout=90s")
            assert_failed(sb, "runsc instance is unavailable")
            assert pod_on(node, "kontinued") == controller
        else:
            restart(node)
            eventually(adopted)
            pod, uid, _ = pod_on(node, "kontinued")
            kubectl("-n", "kontinue-system", "delete", "pod", pod, "--wait=true", "--timeout=90s")

            def replaced():
                assert pod_on(node, "kontinued")[1] != uid
            eventually(replaced)
            eventually(adopted)
            node_exec(node, "rm", gate)
            node_exec(node, "kontinue-runsc", "--root=/run/kontinue/runsc", "wait", "--restore", rec["containerId"])
            prove_adoption(sb, marker, node, rec, 96)
            assert shell(probe) == proof
            print("one pending page survived controller SIGKILL and Pod replacement; original guest and pager verified", flush=True)
    finally:
        if gate:
            node_exec(destination, "rm", "-f", gate)
        if fifo:
            node_exec(destination, "sh", "-ec", 'if test -p "$1"; then rm "$1"; fi; rm -f "$2"', "sh", fifo, opened)
        if cordoned:
            kubectl("uncordon", origin)
        api(sb, method="DELETE")
    view_id = rec["viewPath"].rsplit("/", 1)[1]
    for path in (rec["viewPath"], f"{cas}/staging/{view_id}", f"{cas}/page-views/{view_id}.json"):
        node_exec(node, "test", "!", "-e", path)


def sql(query):
    return kubectl("-n", "kontinue-system", "exec", "deploy/kontinue-postgres", "--",
                   "psql", "-U", "kontinue", "-d", "kontinue", "-v", "ON_ERROR_STOP=1", "-Atc", query)


@contextmanager
def pagers_on(hostname):
    scope = ["-n", "kontinue-system"]
    ds = json.loads(kubectl(*scope, "get", "ds/kontinue-arenafs", "-o", "json"))
    selector = ds["spec"]["template"]["spec"]["nodeSelector"]
    path = "/spec/template/spec/nodeSelector"
    limited = {**selector, "kubernetes.io/hostname": hostname}

    def replace(old, new):
        kubectl(*scope, "patch", "ds/kontinue-arenafs", "--type=json", "-p", json.dumps([
            {"op": "test", "path": path, "value": old}, {"op": "replace", "path": path, "value": new}]))

    def reported(expected):
        for node in nodes - {control}:
            want = expected.get("kubernetes.io/hostname", node) == node
            count = kubectl(*scope, "get", "pod", "-l", "app=kontinue-arenafs",
                            "--field-selector", "spec.nodeName=" + node, "-o", "name")
            assert bool(count) == want
            check_pager_heartbeat(node, want)

    replace(selector, limited)
    try:
        eventually(lambda: reported(limited))
        yield
    finally:
        replace(limited, selector)
        eventually(lambda: reported(selector))


@contextmanager
def hold_assigned_restore(sandbox_id):
    # Stop the durable transition immediately before the worker activation RPC.
    assert re.fullmatch(r"restart-[a-f0-9]+", sandbox_id)
    trigger = "hold_restore_" + secrets.token_hex(6)
    sql(f"""CREATE FUNCTION {trigger}() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'held for pager outage'; END $$;
        CREATE TRIGGER {trigger} BEFORE UPDATE ON kt_sandboxes FOR EACH ROW
        WHEN (NEW.sandbox_id='{sandbox_id}' AND NEW.payload_json->'pendingPlacement'->>'hydrationStarted'='true')
        EXECUTE FUNCTION {trigger}();""")
    try:
        yield
    finally:
        sql(f"DROP TRIGGER {trigger} ON kt_sandboxes; DROP FUNCTION {trigger}()")


def pager_offline():
    sb = create()
    origin, _ = owner(sb)
    destination, = nodes - {control, origin}
    cordoned = False
    try:
        marker = start_marker(sb)
        assert kubectl("get", "node", origin, "-o", "jsonpath={.spec.unschedulable}") != "true"
        kubectl("cordon", origin)
        cordoned = True
        api(sb, "/suspend", "POST")
        # Keep the paging outage in effect after unblocking activation.
        with ExitStack() as outage:
            with hold_assigned_restore(sb["sandboxId"]):
                http("/v1/sandboxes/" + sb["sandboxId"] + "/resume", "POST", expect=[500])
                pending = api(sb)
                assert pending["state"] == "RESUMING" and pending["currentNodeId"] == destination
                outage.enter_context(pagers_on(origin))
            status, _ = http("/v1/sandboxes/" + sb["sandboxId"] + "/resume", "POST", expect=[503])
            _, rec = owner(sb)
            assert rec["phase"] == "retrying-page-mount"
            assert not redis("GET", "kt:route:" + sb["sandboxId"])
            restart(destination)

        def resumed():
            row = api(sb)
            assert row["state"] == "RUNNING"
            assert row["arenaTier"] == "L3_ARENAFS" and row["executionId"] == pending["executionId"]
            assert row["carrierPodName"] == pending["carrierPodName"] and row["currentNodeId"] == destination
            assert owner(sb)[1]["slot"] == rec["slot"]
        eventually(resumed)
        assert read_marker(sb) == marker
        print(f"offline pager returned HTTP {status}; the original reservation resumed after controller and pager replacement", flush=True)
    finally:
        if cordoned:
            kubectl("uncordon", origin)
        eventually(lambda: http("/v1/sandboxes/" + sb["sandboxId"], "DELETE", expect=[204, 404]))


def pager_placement():
    sb = create()
    origin, _ = owner(sb)
    destination, = nodes - {origin, control}
    sb_id = sb["sandboxId"]
    assert re.fullmatch(r"restart-[a-f0-9]+", sb_id)
    try:
        marker = start_marker(sb, 32)
        api(sb, "/suspend", "POST")
        with pagers_on("offline-" + secrets.token_hex(8)):
            local = api(sb, "/resume", "POST")
            assert local["currentNodeId"] == origin and local["arenaTier"] == "L2_NVME"
            assert read_marker(sb) == marker
            snap = api(sb, "/suspend", "POST")["snapshotId"]
            assert re.fullmatch(r"[a-zA-Z0-9_-]+", snap)
            cas = "/var/lib/kontinue-arena/cas"
            mf = json.loads(node_exec(origin, "cat", f"{cas}/snapshots/{snap}/kontinue-manifest.json"))
            hashes = [c["blake3Hash"] for c in mf["chunks"] if not c.get("zeroChunk")]
            digest = hashes[len(hashes) // 2]
            assert re.fullmatch(r"[a-f0-9]{64}", digest)
            chunk = f"{cas}/cas/chunks/{digest[:4]}/{digest}.bin"
            held = chunk + ".held-" + secrets.token_hex(8)
            node_exec(origin, "ln", chunk, held)
            try:
                node_exec(origin, "rm", chunk)
                http("/v1/sandboxes/" + sb_id + "/resume", "POST", expect=[503])
                row = api(sb)
                assert row["state"] == "RESUMING" and not row.get("currentNodeId")
                life, assigned = sql(f"SELECT payload_json->>'lifecycleId', payload_json ? 'pendingPlacement' "
                                     f"FROM kt_sandboxes WHERE sandbox_id='{sb_id}'").split("|")
                assert life and assigned == "f" and not redis("GET", "kt:placement:" + life)
                assert not redis("GET", "kt:route:" + sb_id)
                with pagers_on(destination):
                    def resumed():
                        restored = api(sb)
                        assert restored["state"] == "RUNNING" and restored["arenaTier"] == "L3_ARENAFS"
                        assert restored["currentNodeId"] == destination and restored["executionId"] == row["executionId"]
                    eventually(resumed)
                    assert read_marker(sb) == marker
                    # Release the guest before removing its only live pager.
                    api(sb, method="DELETE")
            finally:
                node_exec(origin, "sh", "-ec", 'ln "$1" "$2" || cmp -s "$1" "$2"; rm "$1"', "sh", held, chunk)
        print("full local restore succeeded without a pager; one missing chunk kept the next generation "
              "unassigned until the other node could serve its 32 MiB guest", flush=True)
    finally:
        eventually(lambda: http("/v1/sandboxes/" + sb_id, "DELETE", expect=[204, 404]))


@contextmanager
def after_runtime_checkpoint(node, container, action):
    assert re.fullmatch(r"[a-zA-Z0-9_-]+", container)
    binary = "/usr/local/bin/kontinue-runsc"
    backup = binary + ".drill-" + secrets.token_hex(8)
    # Only alter a completed capture for this disposable sandbox. All other
    # runtime calls on the worker continue to run the original binary.
    wrapper = f"""#!/bin/sh
set -eu
dir=
id=
for arg in "$@"; do
    case "$arg" in --image-path=*) dir=${{arg#--image-path=}};; esac
    id=$arg
done
if [ "$id" = '{container}' ] && [ -n "$dir" ]; then
    '{backup}' "$@"
    {action}
    exit 0
fi
exec '{backup}' "$@"
"""
    node_exec(node, "sh", "-ec", 'ln "$1" "$2"', "sh", binary, backup)
    try:
        node_exec(node, "sh", "-ec", 'cat > "$2.new"; chmod 0755 "$2.new"; mv "$2.new" "$1"',
                  "sh", binary, backup, data=wrapper)
        yield
    finally:
        node_exec(node, "sh", "-ec", 'mv -f "$2" "$1"; rm -f "$2.new"', "sh", binary, backup)


def incomplete_capture():
    sb = create()
    sb_id = sb["sandboxId"]
    assert re.fullmatch(r"restart-[a-f0-9]+", sb_id)
    origin, rec = owner(sb)
    destination, = nodes - {control, origin}
    assert kubectl("get", "node", origin, "-o", "jsonpath={.spec.unschedulable}") != "true"
    try:
        marker = start_marker(sb)
        with after_runtime_checkpoint(origin, rec["containerId"], 'rm "$dir/pages_meta.img"'):
            http("/v1/sandboxes/" + sb_id + "/suspend", "POST", expect=[500, 502, 503])
            snapshot = sql(f"SELECT payload_json->>'pendingSnapshotId' FROM kt_sandboxes WHERE sandbox_id='{sb_id}'")
            assert re.fullmatch(r"snap-susp-[a-f0-9]+", snapshot)
            assert api(sb)["state"] == "SUSPENDING"
            assert sql(f"SELECT count(*) FROM kt_snapshots WHERE snapshot_id='{snapshot}'") == "0"
            node_exec(origin, "test", "!", "-e", "/var/lib/kontinue-arena/cas/snapshots/" + snapshot + "/kontinue-manifest.json")
            minio = kubectl("-n", "kontinue-system", "get", "svc", "kontinue-minio", "-o", "jsonpath={.spec.clusterIP}")
            uri = f"http://{minio}:9000/kontinue/snapshots/{snapshot}/kontinue-manifest.json"
            assert node_exec(origin, "curl", "-sS", "-o", "/dev/null", "-w", "%{http_code}", uri) == "404"
            # Suspend has drained the gateway. Probe ktd on the original Pod.
            ip = kubectl("-n", sb["carrierPodNamespace"], "get", "pod", sb["carrierPodName"], "-o", "jsonpath={.status.podIP}")
            def thawed():
                health = json.loads(node_exec(origin, "curl", "-fsS", f"http://{ip}:49983/internal/health"))
                assert health["sandboxId"] == sb_id and health["executionId"] == rec["executionId"]
                assert health["initialized"] and not health["frozen"]
            eventually(thawed)
        def suspended():
            row = api(sb)
            assert row["state"] == "SUSPENDED" and row["activeSnapshotId"] == snapshot and not row.get("currentSlotId")
        eventually(suspended)
        kubectl("cordon", origin)
        try:
            restored = api(sb, "/resume", "POST")
            assert restored["currentNodeId"] == destination and read_marker(sb) == marker
        finally:
            kubectl("uncordon", origin)
        print(f"{snapshot} stayed unpublished with missing page metadata; the source thawed and "
              "the same capture retried and restored the original PID and 8 MiB checksum on its peer", flush=True)
    finally:
        eventually(lambda: http("/v1/sandboxes/" + sb_id, "DELETE", expect=[204, 404]))


def capture_scratch():
    sb = create()
    sb_id = sb["sandboxId"]
    assert re.fullmatch(r"restart-[a-f0-9]+", sb_id)
    origin, rec = owner(sb)
    destination, = nodes - {control, origin}
    gate = "/tmp/kt-capture-" + secrets.token_hex(8)
    scratch = "/var/lib/kontinue-arena/cas/scratch"
    try:
        assert kubectl("get", "node", origin, "-o", "jsonpath={.spec.unschedulable}") != "true"
        marker = start_marker(sb, 32)
        store, = json.loads(kubectl("-n", "kontinue-system", "get", "pod", "-l", "app=kontinue-minio", "-o", "json"))["items"]
        store_node = store["spec"]["nodeName"]
        status, = [c for c in store["status"]["containerStatuses"] if c["name"] == "minio"]
        cid = status["containerID"].removeprefix("containerd://")
        assert re.fullmatch(r"[a-f0-9]{64}", cid)
        pid = json.loads(node_exec(store_node, "crictl", "--runtime-endpoint", "unix:///run/containerd/containerd.sock",
                                   "inspect", cid))["info"]["pid"]
        assert pid > 1 and node_exec(store_node, "cat", f"/proc/{pid}/comm") == "minio"

        action = f'''if [ -f "{gate}.hold" ]; then
            readlink /proc/$$/fd/3 > "{gate}.lease"
            echo "$dir" > "{gate}.path"
            while [ -f "{gate}.hold" ]; do sleep 0.1; done
        fi'''
        with ThreadPoolExecutor(max_workers=1) as pool, after_runtime_checkpoint(origin, rec["containerId"], action):
            node_exec(origin, "touch", gate + ".hold")
            try:
                pending = pool.submit(http, f"/v1/sandboxes/{sb_id}/suspend", "POST", expect=[200, 409, 500, 502, 503, 504])
                raw = eventually(lambda: node_exec(origin, "cat", gate + ".path"))
                snapshot = sql(f"SELECT payload_json->>'pendingSnapshotId' FROM kt_sandboxes WHERE sandbox_id='{sb_id}'")
                assert re.fullmatch(r"snap-susp-[a-f0-9]+", snapshot)
                lease = f"{scratch}/raw-captures/" + hashlib.sha256(snapshot.encode()).hexdigest()
                assert raw == lease + "/input" and node_exec(origin, "cat", gate + ".lease") == lease
                node_exec(origin, "sh", "-ec", '! flock -n "$1" true', "sh", lease)
                raw_bytes = int(node_exec(origin, "stat", "-c", "%s", raw + "/pages.img"))
                assert raw_bytes >= 32 << 20, raw_bytes

                def staged():
                    query = 'any(.[]; .sandboxId == $id and .stagedCheckpoint.result.manifest.snapshotId == $snap)'
                    node_exec(origin, "sh", "-ec", 'jq -se --arg id "$1" --arg snap "$2" "$3" "$4"/ownership/*.json',
                              "sh", sb_id, snapshot, query, scratch)
                    node_exec(origin, "test", "!", "-e", raw)

                with stopped_process(store_node, pid):
                    node_exec(origin, "rm", gate + ".hold")
                    eventually(staged)
                    restart(origin)
                    staged()
                    eventually(lambda: node_exec(origin, "test", "!", "-e", lease))
            finally:
                node_exec(origin, "rm", "-f", gate + ".hold")
            pending.result()

        def suspended():
            row = api(sb)
            assert row["state"] == "SUSPENDED" and row["activeSnapshotId"] == snapshot
        eventually(suspended, timeout=120)
        kubectl("cordon", origin)
        try:
            assert api(sb, "/resume", "POST")["currentNodeId"] == destination
            assert read_marker(sb) == marker
        finally:
            kubectl("uncordon", origin)
        print(f"{snapshot} released {raw_bytes} raw page bytes during a store outage; the restarted worker "
              "published the staged capture and the peer restored the original PID and 32 MiB checksum", flush=True)
    finally:
        node_exec(origin, "rm", "-f", gate + ".hold", gate + ".lease", gate + ".path")
        eventually(lambda: http("/v1/sandboxes/" + sb_id, "DELETE", expect=[204, 404]))


def reused_page_repair():
    sb = create()
    sb_id = sb["sandboxId"]
    origin, _ = owner(sb)
    destination, = nodes - {control, origin}
    assert kubectl("get", "node", origin, "-o", "jsonpath={.spec.unschedulable}") != "true"
    minio = kubectl("-n", "kontinue-system", "get", "svc", "kontinue-minio", "-o", "jsonpath={.spec.clusterIP}")
    bucket = f"http://{minio}:9000/kontinue"
    def manifest(snap):
        assert re.fullmatch(r"snap-susp-[a-f0-9]+", snap)
        return json.loads(node_exec(origin, "curl", "-fsS", f"{bucket}/snapshots/{snap}/kontinue-manifest.json"))
    try:
        pattern = secrets.token_hex(32)
        marker = start_marker(sb, 32, pattern)
        parent = api(sb, "/suspend", "POST")["snapshotId"]
        counts = Counter(ch["blake3Hash"] for ch in manifest(parent)["chunks"] if ch.get("blake3Hash"))
        for digest, count in counts.most_common():
            if count < 2:
                raise RuntimeError("could not identify the guest marker in split pages")
            assert re.fullmatch(r"[a-f0-9]{64}", digest)
            key = f"cas/chunks/{digest[:4]}/{digest}.bin"
            uri = f"{bucket}/{key}"
            prefix = node_exec(origin, "sh", "-ec", 'curl -fsS --range 0-159 "$1" | base64 -w0', "sh", uri)
            if pattern.encode() in base64.b64decode(prefix):
                break
        else:
            raise RuntimeError("no reusable marker chunk")
        local = "/var/lib/kontinue-arena/cas/" + key
        resumed = api(sb, "/resume", "POST")
        assert resumed["currentNodeId"] == origin and read_marker(sb) == marker
        backup = local + ".drill-" + secrets.token_hex(8)
        node_exec(origin, "cp", local, backup)
        try:
            node_exec(origin, "sh", "-ec",
                      'test "$(stat -c %s "$1")" = 2097152; dd if=/dev/zero of="$1" bs=2M count=1 status=none; '
                      'curl -fsS -T "$1" "$2" >/dev/null', "sh", local, uri)
            child = api(sb, "/suspend", "POST")["snapshotId"]
            mf = manifest(child)
            assert mf["parentSnapshotId"] == parent
            assert any(ch.get("blake3Hash") == digest and ch.get("reusedFromParent") for ch in mf["chunks"])
            node_exec(origin, "sh", "-ec", 'cmp "$1" "$2"; curl -fsS "$3" | cmp "$2" -', "sh", local, backup, uri)
        except BaseException:
            node_exec(origin, "sh", "-ec", 'cp "$2" "$1" && curl -fsS -T "$2" "$3" >/dev/null',
                      "sh", local, backup, uri)
            raise
        finally:
            node_exec(origin, "rm", backup)
        kubectl("cordon", origin)
        try:
            assert api(sb, "/resume", "POST")["currentNodeId"] == destination
            assert read_marker(sb) == marker
        finally:
            kubectl("uncordon", origin)
        print(f"{child} repaired identical-length corruption in a reused 2 MiB page on the source and "
              "in MinIO; the peer restored the original PID and 32 MiB checksum", flush=True)
    finally:
        eventually(lambda: http("/v1/sandboxes/" + sb_id, "DELETE", expect=[204, 404]))


def fingerprint():
    workers = nodes - {control}
    for node in workers:
        assert kubectl("get", "node", node, "-o", "jsonpath={.spec.unschedulable}") != "true"
    sb = create()
    sb_id = sb["sandboxId"]
    assert re.fullmatch(r"restart-[a-f0-9]+", sb_id)
    origin = sb["currentNodeId"]
    destination, = workers - {origin}
    try:
        marker = start_marker(sb, 32)
        snap = api(sb, "/suspend", "POST")
        snap_id, fp = snap["snapshotId"], snap["fingerprint"]
        assert re.fullmatch(r"[a-zA-Z0-9_-]+", snap_id)
        profile = fp["cpuProfileHash"]
        assert re.fullmatch(r"[a-f0-9]{64}", profile)
        path = f"/var/lib/kontinue-arena/cas/snapshots/{snap_id}/kontinue-manifest.json"
        assert json.loads(node_exec(origin, "jq", "-c", ".fingerprint", path)) == fp
        where = f"WHERE snapshot_id='{snap_id}'"
        assert json.loads(sql(f"SELECT fingerprint_json FROM kt_snapshots {where}")) == fp
        for node in workers:
            hb = json.loads(redis("GET", "kt:node:status:" + node))["fingerprint"]
            version = node_exec(node, "/usr/local/bin/kontinue-runsc", "--version").splitlines()[0]
            assert hb == fp and version.startswith("runsc version ") and version == fp["runscVersion"]
            arch = kubectl("get", "node", node, "-o", "jsonpath={.status.nodeInfo.architecture}")
            assert arch == fp["architecture"]
            if arch == "arm64":
                assert isinstance(fp.get("arm64NoPauth"), bool)

        kubectl("cordon", origin)
        try:
            sql(f"UPDATE kt_snapshots SET fingerprint_json=fingerprint_json-'cpuProfileHash' {where}")
            try:
                http(f"/v1/sandboxes/{sb_id}/resume", "POST", expect=[503])
                waiting = api(sb)
                assert waiting["state"] == "RESUMING" and not waiting.get("currentNodeId")
                life, assigned = sql(f"SELECT payload_json->>'lifecycleId', payload_json ? 'pendingPlacement' "
                                     f"FROM kt_sandboxes WHERE sandbox_id='{sb_id}'").split("|")
                assert life and assigned == "f" and not redis("GET", "kt:placement:" + life)
                assert not redis("GET", "kt:route:" + sb_id)
            finally:
                sql(f"UPDATE kt_snapshots SET fingerprint_json=jsonb_set(fingerprint_json, "
                    f"'{{cpuProfileHash}}', to_jsonb('{profile}'::text)) {where}")
            def resumed():
                row = api(sb)
                assert row["state"] == "RUNNING" and row["executionId"] == waiting["executionId"]
                assert row["currentNodeId"] == destination and row["restoreMode"] == "memory"
            eventually(resumed)
            assert read_marker(sb) == marker
            print(f"{fp['runscVersion']} matched the worker heartbeats and checkpoint; "
                  "missing CPU identity held placement until the same execution restored 32 MiB on its peer",
                  flush=True)
        finally:
            kubectl("uncordon", origin)
    finally:
        eventually(lambda: http(f"/v1/sandboxes/{sb_id}", "DELETE", expect=[204, 404]))


def pager_cancel():
    sb = create()
    sb_id = sb["sandboxId"]
    assert re.fullmatch(r"restart-[a-f0-9]+", sb_id)
    origin, _ = owner(sb)
    destination, = nodes - {control, origin}
    cordoned = False
    try:
        api(sb, "/suspend", "POST")
        assert kubectl("get", "node", destination, "-o", "jsonpath={.spec.unschedulable}") != "true"
        kubectl("cordon", destination)
        cordoned = True
        with pagers_on(destination), ThreadPoolExecutor(1) as pool:
            _, pid = daemon(origin)
            with stopped_process(origin, pid):
                # The live controller heartbeat still permits a local check. The
                # stopped process cannot answer its node RPC or start a guest.
                pending = pool.submit(http, "/v1/sandboxes/" + sb_id + "/resume", "POST", expect=[409])
                node_exec(origin, "timeout", "2", "sh", "-ec",
                          """until ss -Hnt 'sport = :9090' | awk '$1=="ESTAB" && $2>0 {found=1} END {exit !found}'; do sleep .02; done""")
                life, state, assigned = sql(f"SELECT payload_json->>'lifecycleId', state, payload_json ? 'pendingPlacement' "
                                            f"FROM kt_sandboxes WHERE sandbox_id='{sb_id}'").split("|")
                assert state == "RESUMING" and assigned == "f" and not pending.done()
                api(sb, method="DELETE")
                assert not sql(f"SELECT 1 FROM kt_sandboxes WHERE sandbox_id='{sb_id}'")
                assert not pending.done(), "local check returned before deletion completed"
            assert pending.result()[0] == 409
            assert not sql(f"SELECT 1 FROM kt_sandboxes WHERE sandbox_id='{sb_id}'")
            assert not redis("GET", "kt:placement:" + life)
            assert not redis("GET", "kt:route:" + sb_id)
            print("deletion completed during the page check; the original resume returned HTTP 409 and left no reservation", flush=True)
    finally:
        if cordoned:
            kubectl("uncordon", destination)
        eventually(lambda: http("/v1/sandboxes/" + sb_id, "DELETE", expect=[204, 404]))


def seed_damaged_core(origin, destination, snapshot):
    assert snapshot and "/" not in snapshot
    directory = "/var/lib/kontinue-arena/cas/snapshots/" + snapshot
    node_exec(destination, "mkdir", directory)
    expected = {}
    manifest_path = directory + "/kontinue-manifest.json"
    manifest = json.loads(node_exec(origin, "cat", manifest_path))
    expected_pages = hashlib.sha256(json.dumps(manifest["chunks"], sort_keys=True).encode()).digest()
    next(chunk for chunk in manifest["chunks"] if not chunk.get("zeroChunk"))["blake3Hash"] = ""
    node_exec(destination, "sh", "-c", 'umask 077 && cat > "$1"', "sh", manifest_path, data=json.dumps(manifest))
    for name in ("checkpoint.img", "pages_meta.img"):
        path = directory + "/" + name
        size = node_exec(origin, "stat", "-c", "%s", path)
        assert int(size) > 0
        expected[path] = node_exec(origin, "sha256sum", path).split()[0]
        node_exec(destination, "truncate", "-s", size, path)
        assert node_exec(destination, "sha256sum", path).split()[0] != expected[path]
    return expected, expected_pages


def verify_page_cache_restore(sb, marker, node, rec, snapshot):
    root = "/var/lib/kontinue-arena/cas"
    cache = root + "/page-cache"

    def fetched_spans():
        trace = node_exec(node, "curl", "-fsS", "-H", "Authorization: Bearer " + trace_token,
                          "http://127.0.0.1:8082/debug/traces?snapshot_id=" + snapshot + "&limit=4096")
        return {span["spanId"]: span["attributes"]["chunk.blake3"] for span in json.loads(trace)["spans"]
                if span.get("attributes", {}).get("chunk.source") == "s3_cas"}

    node_exec(node, "kontinue-runsc", "--root=/run/kontinue/runsc", "wait", "--restore", rec["containerId"])
    before = fetched_spans()
    downloaded = set(before.values())
    assert downloaded, "expected pages from object storage with the origin offline"
    local = node_exec(node, "find", cache, "-mindepth", "2", "-maxdepth", "2", "-type", "f", "-name", "*.bin", "-printf", "%f\n")
    cached = {name.removesuffix(".bin") for name in local.splitlines()}
    assert cached & downloaded, "destination never retained a downloaded page"
    absent = downloaded - cached
    manifest = json.loads(node_exec(node, "cat", root + "/snapshots/" + snapshot + "/kontinue-manifest.json"))
    lengths = {ch["blake3Hash"]: ch["length"] for ch in manifest["chunks"] if ch.get("blake3Hash")}
    block, blocks = map(int, node_exec(node, "stat", "-f", "-c", "%S %b", cache).split())
    if sum(lengths[h] for h in downloaded) > block * blocks:
        assert absent, "working set exceeds cache capacity"

    clone_id = "cache-clone-" + secrets.token_hex(6)
    try:
        _, clone = http("/v1/sandboxes", "POST", {"sandboxId": clone_id, "snapshotId": snapshot, "idleTimeoutSeconds": 86400})
        assert clone["currentNodeId"] == node and read_marker(clone) == marker
        _, clone_rec = owner(clone)
        node_exec(node, "kontinue-runsc", "--root=/run/kontinue/runsc", "wait", "--restore", clone_rec["containerId"])
        after = fetched_spans()
        refetched = absent & {after[k] for k in after.keys() - before.keys()}
        if absent:
            assert refetched, "independent clone did not fetch an evicted page"
    finally:
        eventually(lambda: http("/v1/sandboxes/" + clone_id, "DELETE", expect=[204, 404]))

    child = api(sb, "/suspend", "POST")["snapshotId"]
    child_map = json.loads(node_exec(node, "cat", root + "/snapshots/" + child + "/kontinue-manifest.json"))
    assert child_map["parentSnapshotId"] == snapshot
    resumed = api(sb, "/resume", "POST")
    assert resumed["currentNodeId"] == node and resumed["arenaTier"] == "L2_NVME"
    assert read_marker(sb) == marker
    print(f"{len(downloaded)} unique pages from object storage, {len(downloaded & cached)} retained, "
          f"{len(refetched)} absent pages fetched again by the clone; child restored from L2", flush=True)


def cross_node(memory_mib, lose_daemon, damage_core=False, check_page_cache=False):
    sb = create()
    try:
        restore_on_peer(sb, memory_mib, lose_daemon, damage_core, check_page_cache)
    finally:
        eventually(lambda: http("/v1/sandboxes/" + sb["sandboxId"], "DELETE", expect=[204, 404]))


def restore_on_peer(sb, memory_mib, lose_daemon, damage_core, check_page_cache):
    marker = start_marker(sb, memory_mib)
    origin, _ = owner(sb)
    snapshot = api(sb, "/suspend", "POST")["snapshotId"]
    expected_files = {}
    if damage_core:
        destination, = nodes - {origin, control}
        node_exec(destination, "mkdir", "-p", "/var/lib/kontinue-arena/cas/snapshots")
        expected_files, expected_pages = seed_damaged_core(origin, destination, snapshot)
    # Evict only the daemon from this dedicated test node so the next restore
    # cannot select the origin's materialized cache.
    label = "kontinue.sh/memory-ckpt-ready"
    kubectl("label", "node", origin, label + "-")
    try:
        def offline():
            assert not kubectl("-n", "kontinue-system", "get", "pod", "-l", "app=kontinued",
                               "--field-selector", "spec.nodeName=" + origin, "-o", "name")
        eventually(offline)
        def peer_ready():
            assert not redis("GET", "kt:node:status:" + origin)
            destination, = nodes - {origin, control}
            check_pager_heartbeat(destination, True)
        eventually(peer_ready)
        start = time.monotonic()
        _, echo = http("/v1/process/exec", "POST", {"command": ["/bin/echo", "ready"]}, sb)
        wake_ms = (time.monotonic() - start) * 1000
        assert echo["exitCode"] == 0 and echo["stdout"].strip() == "ready"
        assert read_marker(sb) == marker
        verified_ms = (time.monotonic() - start) * 1000
        restored = api(sb)
        assert restored["executionId"] == sb["executionId"] + 1 and restored["arenaTier"] == "L3_ARENAFS"
        node, rec = owner(sb)
        assert node != origin and rec["arenaFS"] is True, rec
        assert "fuse" in node_exec(node, "findmnt", "-n", "-T", rec["viewPath"], "-o", "FSTYPE")
        staging = "/var/lib/kontinue-arena/cas/staging/" + rec["viewPath"].rsplit("/", 1)[1]
        node_exec(node, "test", "-d", staging)
        for path, digest in expected_files.items():
            assert node_exec(node, "sha256sum", path).split()[0] == digest
        if expected_files:
            path = "/var/lib/kontinue-arena/cas/snapshots/" + snapshot + "/kontinue-manifest.json"
            chunks = json.loads(node_exec(node, "cat", path))["chunks"]
            assert hashlib.sha256(json.dumps(chunks, sort_keys=True).encode()).digest() == expected_pages
            print("verified replacement of the damaged page map and both core cache files", flush=True)
        pid, digest = marker.split()
        print(f"{sb['sandboxId']} {origin} -> {node} guest PID {pid}, FUSE gateway wake through echo {wake_ms:.2f} ms, "
              f"through {memory_mib}MiB SHA256 {digest} {verified_ms:.2f} ms; "
              f"view preparation copied {restored['restoreViewCopiedBytes']} bytes", flush=True)
        if check_page_cache:
            verify_page_cache_restore(sb, marker, node, rec, snapshot)
        if lose_daemon:
            node_exec(node, "kontinue-runsc", "--root=/run/kontinue/runsc", "wait", "--restore", rec["containerId"])
            # Once all memory is resident the guest can also survive loss
            # of the FUSE owner. Require recovery from its disconnected view.
            pager, uid, _ = pod_on(node, "kontinue-arenafs")
            kubectl("-n", "kontinue-system", "delete", "pod", pager, "--timeout=90s")

            def new_pager():
                assert pod_on(node, "kontinue-arenafs")[1] != uid
            eventually(new_pager)
            prove_adoption(sb, marker, node, rec)
            recover_with_delayed_runtime(sb, node, rec, marker)
            assert api(sb, "/suspend", "POST")["snapshotId"]
            assert not node_exec(node, "awk", "-v", "p=" + rec["viewPath"], "$5 == p {print $5}", "/proc/self/mountinfo")
            assert read_marker(sb) == marker, "checkpoint after ArenaFS server exit changed guest memory"
            assert api(sb)["executionId"] == rec["executionId"] + 1
        api(sb, method="DELETE")
        http("/v1/sandboxes/" + sb["sandboxId"], expect=[404])
        assert not node_exec(node, "awk", "-v", "p=" + rec["viewPath"], "$5 == p {print $5}", "/proc/self/mountinfo")
        node_exec(node, "test", "!", "-e", rec["viewPath"])
        node_exec(node, "test", "!", "-e", staging)
        print("explicit delete removed the mount, view, staging and sandbox row", flush=True)
    finally:
        kubectl("label", "node", origin, label + "=true", "--overwrite")
        kubectl("-n", "kontinue-system", "rollout", "status", "ds/kontinued", "--timeout=90s")


nodes = set(run("kind", "get", "nodes", "--name", args.cluster).split())
control = args.cluster + "-control-plane"
assert control in nodes and args.cluster != "kontinue-dev"
for node in nodes:
    assert run("docker", "inspect", "--format", '{{index .Config.Labels "io.x-k8s.kind.cluster"}}', node) == args.cluster
secret = kubectl("-n", "kontinue-system", "get", "secret", "kontinue-api-credentials",
                 "-o", r"jsonpath={.data.tenants\.json}")
local_keys = json.loads(base64.b64decode(secret))["local"]
tenant_token = local_keys[0] if isinstance(local_keys, list) else local_keys
trace_token = base64.b64decode(kubectl("-n", "kontinue-system", "get", "secret", "kontinue-api-credentials",
                                     "-o", "jsonpath={.data.trace-token}")).decode()
cases = {"live": live, "views": views, "pin-pressure": pin_pressure, "template-start-failure": template_start_failure, "missing": missing, "arenafs": lambda: cross_node(8, True),
         "large": lambda: cross_node(1024, False), "core": lambda: cross_node(8, False, damage_core=True),
         "l2-page-cache": lambda: cross_node(96, False, check_page_cache=True),
         "cordon": cordon, "paging": paging, "pager-loss": lambda: paging(True), "pager-offline": pager_offline,
         "pager-placement": pager_placement, "pager-cancel": pager_cancel, "fingerprint": fingerprint,
         "incomplete-capture": incomplete_capture, "capture-scratch": capture_scratch, "reused-page-repair": reused_page_repair}
for name, test_case in cases.items():
    if args.case in ("all", name):
        print(f"Testing {name}", flush=True)
        test_case()
