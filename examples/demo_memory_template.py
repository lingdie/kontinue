"""Bake a running Python service once and read its in-memory state in two clones."""

from contextlib import ExitStack
import os
import shlex

from demo_lifecycle import API_BASE, GATEWAY_BASE, http_call


# This program runs inside the builder. Its marker and counter live only in RAM.
SERVICE = """
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import secrets

marker = secrets.token_hex(8)
index = {f"term-{i}": i for i in range(2048)}
hits = 0

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/state":
            return self.send_error(404)
        self.reply()

    def do_POST(self):
        global hits
        if self.path != "/inc":
            return self.send_error(404)
        hits += 1
        self.reply()

    def reply(self):
        body = json.dumps({"marker": marker, "hits": hits, "answer": index["term-42"]}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

HTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
"""


def main():
    warmup = (
        f"python3 -c {shlex.quote(SERVICE)} </dev/null >/dev/null 2>&1 &\n"
        "curl -fsS --retry 6 --retry-connrefused --retry-delay 1 "
        "--max-time 2 http://127.0.0.1:8000/state >/dev/null"
    )
    with ExitStack() as cleanup:
        _, template, _, _ = http_call("POST", f"{API_BASE}/v1/templates", {
            "name": "python-memory-demo",
            "baseImage": os.environ.get("BASE_IMAGE", "ghcr.io/lingdie/kontinue/python-agent:dev"),
            "warmupScript": warmup,
            "pinInL1Tmpfs": True,
        })
        template_id = template["templateId"]
        cleanup.callback(http_call, "DELETE", f"{API_BASE}/v1/templates/{template_id}")
        assert template["phase"] == "Ready", template["phase"]
        print(f"Template {template_id}  snapshot {template['goldenSnapshotId']}")

        clones = {}
        for label in ("A", "B"):
            _, sandbox, _, _ = http_call("POST", f"{API_BASE}/v1/sandboxes", {
                "templateId": template_id,
                "idleTimeoutSeconds": 120,
            })
            sandbox_id = sandbox["sandboxId"]
            cleanup.callback(http_call, "DELETE", f"{API_BASE}/v1/sandboxes/{sandbox_id}")
            clones[label] = sandbox
            print(f"{label}: {sandbox_id}  {sandbox['carrierPodName']}  {sandbox['arenaTier']}")

        assert clones["A"]["sandboxId"] != clones["B"]["sandboxId"]
        assert clones["A"]["accessToken"] != clones["B"]["accessToken"]
        marker = None
        print("Clone  Request      Bake marker       Hits  Index lookup")
        for label, method, path, expected_hits in (
            ("A", "GET", "/state", 0), ("B", "GET", "/state", 0),
            ("A", "POST", "/inc", 1), ("B", "GET", "/state", 0),
        ):
            sandbox = clones[label]
            _, state, _, _ = http_call(method, GATEWAY_BASE + path, headers={
                "Host": f"8000-{sandbox['sandboxId']}.sandbox.local",
                "X-Kontinue-Token": sandbox["accessToken"],
            })
            if marker is None:
                marker = state["marker"]
            print(f"{label:5}  {method:4} {path:6}  {state['marker']}  {state['hits']:4}  {state['answer']}")
            assert state == {"marker": marker, "hits": expected_hits, "answer": 42}, state


if __name__ == "__main__":
    main()
