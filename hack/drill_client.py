"""HTTP client for the Kubernetes recovery and storage drills."""
import json
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, Request, build_opener


class ResponseError(RuntimeError):
    def __init__(self, method, path, status):
        super().__init__(f"{method} {path.split('?')[0]} returned HTTP {status}")
        self.status = status


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


http = build_opener(NoRedirect())


def request(base, method, path, headers, body=None, binary=False, missing_ok=False):
    data = None if body is None else json.dumps(body).encode()
    req = Request(base.rstrip("/") + path, data=data, method=method,
                  headers={"Content-Type": "application/json", **headers})
    try:
        with http.open(req, timeout=120) as response:
            raw = response.read()
    except HTTPError as err:
        if missing_ok and err.code == 404:
            return None
        raise ResponseError(method, path, err.code) from None
    return raw if binary else (json.loads(raw) if raw else {})


def run_guest(gateway, sandbox_id, token, command, background=False):
    headers = {"X-Kontinue-Sandbox-ID": sandbox_id, "X-Kontinue-Token": token}
    result = request(gateway, "POST", "/v1/process/exec", headers, {"command": command, "background": background})
    if result["exitCode"] != 0:
        detail = result.get("stderr", "").strip()[-1000:]
        raise RuntimeError(f"guest command failed with exit code {result['exitCode']}, stderr={detail!r}")
    return result.get("stdout", "").strip()
