#!/usr/bin/env python3
"""Prepare a suspended guest on one cluster and verify its recovered state on another."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import tempfile
import time
from drill_client import request, run_guest


def save_receipt(path, state):
    with tempfile.NamedTemporaryFile(dir=path.parent, mode="w", delete=False) as f:
        json.dump(state, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name, path)


def exec_guest(state, code, background=False):
    return run_guest(args.gateway, state["sandbox"], state["accessToken"], ["python3", "-c", code], background)


def memory_marker(state):
    code = """import socket
with socket.create_connection(('127.0.0.1',23465),5) as s:
 s.settimeout(90)
 print(s.makefile().read())
"""
    marker = exec_guest(state, code)
    if not re.fullmatch(r"[1-9][0-9]* [0-9a-f]{64}", marker):
        raise RuntimeError("guest did not return a PID and memory checksum")
    return marker


def volume_marker(state):
    marker = exec_guest(state, """import hashlib,os,stat
p='/data/dr-proof'
s=os.stat(p)
print(hashlib.sha256(open(p,'rb').read()).hexdigest(),s.st_uid,s.st_gid,oct(stat.S_IMODE(s.st_mode)))""")
    if not re.fullmatch(r"[0-9a-f]{64} [0-9]+ [0-9]+ 0o640", marker):
        raise RuntimeError("guest volume proof is incomplete or has the wrong mode")
    return marker


def prepare():
    # Reserve the receipt name before creating server resources. Cleanup can use
    # the saved IDs even if setup stops before the suspend call.
    suffix = secrets.token_hex(12)
    state = {"sandbox": "dr-" + suffix, "volume": "dr-vol-" + suffix}
    with os.fdopen(os.open(args.receipt, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as f:
        json.dump(state, f)
    api("POST", "/v1/volumes", {"volumeId": state["volume"]})
    guest = api("POST", "/v1/sandboxes", {"sandboxId": state["sandbox"], "baseImage": args.base_image,
                "idleTimeoutSeconds": 86400, "volumes": [{"volumeId": state["volume"], "mountPath": "/data"}]})
    state.update(accessToken=guest["accessToken"], sourceNode=guest["currentNodeId"], execution=guest["executionId"])
    save_receipt(args.receipt, state)
    exec_guest(state, """import os
with open('/data/dr-proof','xb') as f:
 f.write(os.urandom(65536))
 os.fchmod(f.fileno(),0o640)
 f.flush()
 os.fsync(f.fileno())""")
    state["file"] = volume_marker(state)
    exec_guest(state, f"""import hashlib,os,socket
pages=os.urandom({args.memory_mib}*1024*1024)
with socket.socket() as listener:
 listener.bind(('127.0.0.1',23465))
 listener.listen()
 while True:
  c,_=listener.accept()
  with c: c.sendall((str(os.getpid())+' '+hashlib.sha256(pages).hexdigest()).encode())""", True)
    for attempt in range(60):
        try:
            state["memory"] = memory_marker(state)
            break
        except RuntimeError:
            if attempt == 59:
                raise
            time.sleep(1)
    state["signedURL"] = api("POST", "/v1/sandboxes/" + state["sandbox"] + "/files/urls",
                             {"path": "/data/dr-proof", "operation": "read", "expiresInSeconds": 3600})["url"]
    state["snapshot"] = api("POST", "/v1/sandboxes/" + state["sandbox"] + "/suspend")["snapshotId"]
    save_receipt(args.receipt, state)
    print(f"Suspended {state['sandbox']} with {args.memory_mib} MiB of random memory and a 64 KiB volume file")


def verify(state):
    path = "/v1/sandboxes/" + state["sandbox"]
    before = api("GET", path)
    if before["state"] == "SUSPENDED":
        if before["activeSnapshotId"] != state["snapshot"]:
            raise RuntimeError("restored metadata references a different checkpoint")
        api("POST", path + "/resume")
    current = api("GET", path)
    if current["state"] != "RUNNING" or current["executionId"] != state["execution"] + 1:
        raise RuntimeError("restored execution identity mismatch")
    if args.expected_node and current["currentNodeId"] != args.expected_node:
        raise RuntimeError("guest restored on an unexpected node")
    if memory_marker(state) != state["memory"] or volume_marker(state) != state["file"]:
        raise RuntimeError("guest PID, memory checksum, volume checksum, owner or mode differs")
    if args.check_signed_url:
        data = request(args.api, "GET", state["signedURL"], {}, binary=True)
        if hashlib.sha256(data).hexdigest() != state["file"].split()[0]:
            raise RuntimeError("pre-backup signed link returned different volume data")
    print(f"Verified {state['sandbox']} on {current['currentNodeId']} with original guest PID, RAM, volume data and permissions")


parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("action", choices=["prepare", "verify", "cleanup"])
parser.add_argument("--api", required=True)
parser.add_argument("--gateway", required=True)
parser.add_argument("--receipt", type=Path, required=True, help="private client receipt shared between prepare and verify")
parser.add_argument("--base-image", default="docker.io/kontinue/python-agent:dev")
parser.add_argument("--memory-mib", type=int, default=64)
parser.add_argument("--expected-node")
parser.add_argument("--check-signed-url", action="store_true", help="exercise the original signed URL within its one-hour validity")
args = parser.parse_args()
if args.memory_mib < 1:
    parser.error("--memory-mib must be positive")
token = os.environ["KONTINUE_TENANT_TOKEN"]


def api(method, path, body=None, missing_ok=False):
    return request(args.api, method, path, {"Authorization": "Bearer " + token}, body, missing_ok=missing_ok)


if args.action == "prepare":
    prepare()
else:
    saved = json.loads(args.receipt.read_text())
    if args.action == "verify":
        verify(saved)
    else:
        api("DELETE", "/v1/sandboxes/" + saved["sandbox"], missing_ok=True)
        api("DELETE", "/v1/volumes/" + saved["volume"], missing_ok=True)
