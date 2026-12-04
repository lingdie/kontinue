#!/usr/bin/env python3
"""Verify sandbox egress inheritance against an echo service in a test-owned guest."""
import argparse
import contextlib
import ipaddress
import json
import os
import secrets
import subprocess
from urllib.parse import urlsplit

from drill_client import request, run_guest

PORTS = [23841, 23842]
IMAGE = "ghcr.io/lingdie/kontinue/python-agent:dev"

SERVER = """
import pathlib, socket, sys, threading, time
address, marker = sys.argv[1], sys.argv[2].encode()
family = socket.AF_INET6 if ':' in address else socket.AF_INET
def serve(sock):
    if sock.type == socket.SOCK_STREAM:
        while True:
            conn, _ = sock.accept()
            with conn: conn.sendall(marker)
    else:
        while True:
            data, peer = sock.recvfrom(128)
            if data == marker: sock.sendto(marker, peer)
for port in map(int, sys.argv[3:]):
    for kind in [socket.SOCK_STREAM, socket.SOCK_DGRAM]:
        sock = socket.socket(family, kind)
        sock.bind((address, port))
        if kind == socket.SOCK_STREAM: sock.listen()
        threading.Thread(target=serve, args=(sock,), daemon=True).start()
pathlib.Path('/tmp/egress-fixture-ready').touch()
while True: time.sleep(60)
"""

CLIENT = """
import json, socket, sys
address, marker = sys.argv[1], sys.argv[2].encode()
family = socket.AF_INET6 if ':' in address else socket.AF_INET
for proto, port, expected in json.loads(sys.argv[3]):
    with socket.socket(family, socket.SOCK_STREAM if proto == 'tcp' else socket.SOCK_DGRAM) as sock:
        sock.settimeout(1)
        try:
            sock.connect((address, port))
            if proto == 'udp': sock.send(marker)
            data = sock.recv(128) if proto == 'udp' else sock.makefile('rb').read(len(marker))
        except OSError:
            reached = False
        else:
            assert data == marker, 'unexpected echo fixture response'
            reached = True
        assert reached == expected, (proto, port, reached, expected)
print('checked')
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api", required=True)
    parser.add_argument("--gateway", required=True)
    parser.add_argument("--base-image", default=IMAGE, help="image with Python 3 and ktd")
    parser.add_argument("--move-on-resume", action="store_true", help="temporarily cordon the guest's worker in a dedicated test cluster")
    parser.add_argument("--kubeconfig")
    parser.add_argument("--context")
    args = parser.parse_args()
    if args.move_on_resume and not (args.kubeconfig and args.context):
        parser.error("--move-on-resume requires --kubeconfig and --context")
    headers = {"Authorization": "Bearer " + os.environ["KONTINUE_TENANT_TOKEN"]}
    prefix = "egress-" + secrets.token_hex(8)

    def api(method, path, body=None):
        return request(args.api, method, path, headers, body)

    def guest(box, command, background=False):
        return run_guest(args.gateway, box["sandboxId"], box["accessToken"], command, background)

    def kube(*command):
        return subprocess.check_output(["kubectl", "--kubeconfig", args.kubeconfig, "--context", args.context, *command], text=True).strip()

    def remove(path):
        request(args.api, "DELETE", path, headers, missing_ok=True)

    with contextlib.ExitStack() as cleanup:
        def create(name, **fields):
            box_id = prefix + "-" + name
            cleanup.callback(remove, "/v1/sandboxes/" + box_id)
            return api("POST", "/v1/sandboxes", {"sandboxId": box_id, "idleTimeoutSeconds": 3600, **fields})

        fixture = create("fixture", baseImage=args.base_image, egressPolicy={"allow": []})
        endpoint = fixture["podIp"]
        try:
            address = str(ipaddress.ip_address(endpoint))
        except ValueError:
            address = str(ipaddress.ip_address(urlsplit("//" + endpoint).hostname))
        cidr = str(ipaddress.ip_network(address))
        marker = secrets.token_hex(24)
        guest(fixture, ["python3", "-c", SERVER, address, marker, *map(str, PORTS)], background=True)
        guest(fixture, ["sh", "-ec", "for i in $(seq 1 30); do [ ! -f /tmp/egress-fixture-ready ] || exit 0; sleep 1; done; exit 1"])
        all_pairs = [(proto, port) for proto in ["tcp", "udp"] for port in PORTS]
        first_port = [(proto, PORTS[0]) for proto in ["tcp", "udp"]]
        tcp_only = [("tcp", PORTS[0])]

        def check(box, allowed):
            matrix = [(proto, port, (proto, port) in allowed) for proto, port in all_pairs]
            assert guest(box, ["python3", "-c", CLIENT, address, marker, json.dumps(matrix)]) == "checked"

        def policy(protocols, ports):
            return {"allow": [{"cidr": cidr, "protocol": proto, "ports": ports} for proto in protocols]}

        control = create("control", baseImage=args.base_image)
        check(control, all_pairs)
        template = prefix + "-template"
        cleanup.callback(remove, "/v1/templates/" + template)
        built = api("POST", "/v1/templates", {"templateId": template, "name": template, "baseImage": args.base_image,
                                             "warmupScript": "touch /tmp/egress-template-warmed"})
        golden = built["goldenSnapshotId"]
        cleanup.callback(remove, "/v1/snapshots/" + golden)
        source = create("source", templateId=template, egressPolicy=policy(["tcp", "udp"], PORTS[:1]))
        guest(source, ["test", "-f", "/tmp/egress-template-warmed"])
        check(source, first_port)
        children = [{"sandboxId": prefix + "-inherited"}, {"sandboxId": prefix + "-narrow", "egressPolicy": policy(["tcp"], PORTS)}]
        for child in children:
            cleanup.callback(remove, "/v1/sandboxes/" + child["sandboxId"])
        inherited, narrow = api("POST", "/v1/sandboxes/" + source["sandboxId"] + "/fork", {"children": children})
        check(inherited, first_port)
        check(narrow, tcp_only)
        print("Template clone and both fork policies verified.", flush=True)

        path = "/v1/sandboxes/" + narrow["sandboxId"]
        snapshot = prefix + "-snapshot"
        cleanup.callback(remove, "/v1/snapshots/" + snapshot)
        saved = api("POST", path + "/snapshots", {"snapshotId": snapshot})
        assert saved["egressPolicy"] == narrow["egressPolicy"] == policy(["tcp"], PORTS[:1])
        with contextlib.ExitStack() as placement:
            if args.move_on_resume:
                node = narrow["currentNodeId"]
                if kube("get", "node", node, "-o", "jsonpath={.spec.unschedulable}") == "true":
                    raise RuntimeError("source worker is already cordoned")
                kube("cordon", node)
                placement.callback(kube, "uncordon", node)
            api("POST", path + "/suspend")
            check(narrow, tcp_only)  # Wake through the gateway's guest credential.
            resumed = api("GET", path)
            assert resumed["executionId"] > narrow["executionId"]
            if args.move_on_resume:
                assert resumed["currentNodeId"] != node
        remove(path)
        remove("/v1/templates/" + template)
        golden_clone = create("golden-restore", snapshotId=golden, egressPolicy={"allow": []})
        guest(golden_clone, ["test", "-f", "/tmp/egress-template-warmed"])
        for name, fields, allowed in [
            ("restore", {}, tcp_only),
            ("broader", {"egressPolicy": policy(["tcp", "udp"], PORTS)}, tcp_only),
            ("offline", {"egressPolicy": {"allow": []}}, []),
        ]:
            restored = create(name, snapshotId=snapshot, **fields)
            assert restored["tier"] == narrow["tier"] and restored["executionId"] == narrow["executionId"]
            check(restored, allowed)
        check(control, all_pairs)
        print("Gateway wake, golden clone and three persistent restores after source and template deletion verified.", flush=True)


if __name__ == "__main__":
    main()
