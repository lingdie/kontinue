"""Kontinue guest HTTP readiness probe for the OpenSandbox M1 workload."""
import http.client
import time
from urllib.parse import urlsplit

# Bake the listener into the running template. Every measured request reaches a clone.
TEMPLATE_WARMUP = """set -eu
mkdir -p /tmp/kontinue-bench-http
printf 'pong' > /tmp/kontinue-bench-http/ping
python3 -m http.server 8000 --directory /tmp/kontinue-bench-http </dev/null >/dev/null 2>&1 &
curl -fsS --retry 10 --retry-connrefused --retry-delay 1 http://127.0.0.1:8000/ping
"""


def create_to_ping(work, config, warmup=False):
    gateway = urlsplit(work.client.gateway_url)
    connection = {"http": http.client.HTTPConnection, "https": http.client.HTTPSConnection}[gateway.scheme]
    start = time.perf_counter()
    sandbox, info = work.create(idle_timeout=3600)
    ack = time.perf_counter()
    deadline = start + config["warmup_timeout_s" if warmup else "ready_timeout_s"]
    attempts = 0
    try:
        while time.perf_counter() < deadline:
            attempts += 1
            timeout = min(config["request_timeout_s"], deadline - time.perf_counter())
            if timeout <= 0:
                break
            conn = connection(gateway.hostname, gateway.port, timeout=timeout)
            try:
                conn.request("GET", gateway.path.rstrip("/") + "/ping", headers={
                    "Host": f"8000-{sandbox.sandbox_id}.sandbox.local",
                    "X-Kontinue-Token": sandbox.access_token,
                })
                response = conn.getresponse()
                body = response.read(64)
                if response.status == 200:
                    if body != b"pong":
                        raise ValueError("unexpected body from guest /ping")
                    return {"first_ping_ms": round((time.perf_counter() - start) * 1000, 3),
                            "api_ack_ms": round((ack - start) * 1000, 3),
                            "allocation": info["poolAllocation"], "probe_attempts": attempts}
                if response.status not in (404, 502, 503, 504):
                    raise ValueError(f"guest /ping returned HTTP {response.status}")
            except (OSError, http.client.HTTPException):
                pass
            finally:
                conn.close()
            time.sleep(config["poll_ms"] / 1000)
        raise ValueError("guest /ping readiness deadline exceeded")
    finally:
        # Like upstream, each successful caller starts deletion immediately; the wave waits for all.
        work.delete(sandbox.sandbox_id)
