"""Verify retirement while an unrelated guest keeps a Kind worker busy."""

import argparse
import os
import secrets
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, TextIO

from bench import IMAGE, Workload, marker_process, verify_marker
from kontinue import Client
from reporting import cluster_metadata
from retention_soak import exercise, failure, inventory, record


def retired_directories(node: str, golden: str) -> int:
    # The test uses a dedicated cluster. Only its live template may remain.
    listing = subprocess.check_output(
        [
            "docker",
            "exec",
            node,
            "find",
            "/var/lib/kontinue-arena/cas/snapshots",
            "-mindepth",
            "1",
            "-maxdepth",
            "1",
            "-print0",
        ],
        stderr=subprocess.DEVNULL,
        timeout=15,
    )
    names = {path.rsplit(b"/", 1)[-1] for path in listing.split(b"\0") if path}
    if golden.encode() not in names:
        raise ValueError("live template missing")
    return len(names) - 1


def observe(
    node: str, golden: str, guest: Any, initial: dict[str, Any], probe: str, marker: str
) -> dict[str, Any]:
    usage = inventory([node])[node]
    info = guest.get_info()
    if (
        not usage["busy"]
        or info["currentNodeId"] != node
        or info["executionId"] != initial["executionId"]
    ):
        raise ValueError("resident guest moved or restarted")
    latency = verify_marker(guest, probe, marker)
    return {
        "retired_directories": retired_directories(node, golden),
        "release_records": usage["groups"].get("releaseRecords", {}).get("inodes", 0),
        "verify_ms": latency,
        "usage": usage,
    }


def run(args: argparse.Namespace, output: TextIO) -> bool:
    cluster = cluster_metadata(args.context)
    workers = [item["name"] for item in cluster["workers"]]
    if not workers or any(
        not name.startswith(args.context.removeprefix("kind-") + "-worker") for name in workers
    ):
        raise ValueError("expected local Kind workers")
    prefix = "busy-" + secrets.token_hex(6)
    client = Client(timeout=120, retries=0)
    resident = Workload(client, prefix, prefix)
    golden = ""
    record(
        output,
        "setup",
        cluster=cluster,
        concurrency=args.concurrency,
        rounds=args.rounds,
        drain_s=args.drain,
        template=prefix,
    )
    try:
        template = client.create_template(
            template_id=prefix,
            name=prefix,
            base_image=args.image,
            warmup_script="echo ready",
            pin_in_l1_tmpfs=False,
        )
        golden = template["goldenSnapshotId"]
        if template["phase"] != "Ready" or not golden:
            raise ValueError("template did not become ready")
        guest, initial = resident.create()
        node = initial["currentNodeId"]
        if node not in workers:
            raise ValueError("API and Kind context disagree")
        probe, marker = marker_process(guest)
        before = observe(node, golden, guest, initial, probe, marker)
        record(output, "resident", node=node, **before)
        if before["retired_directories"]:
            raise ValueError("unexpected snapshots on dedicated worker")
        shared = 0
        errors = 0
        with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
            for index in range(args.rounds):
                work = Workload(client, prefix, prefix)
                try:
                    rows = list(
                        pool.map(exercise, [work] * args.concurrency, [0] * args.concurrency)
                    )
                    errors += sum("error" in row for row in rows)
                    shared += sum("error" not in row and row.get("origin") == node for row in rows)
                    record(output, "round", index=index + 1, jobs=rows)
                finally:
                    work.cleanup()
                    if work.audit():
                        raise ValueError("worker sandbox cleanup incomplete")
        start = time.monotonic()
        peak = 0
        peak_records = 0
        while True:
            sample = observe(node, golden, guest, initial, probe, marker)
            peak = max(peak, sample["retired_directories"])
            peak_records = max(peak_records, sample["release_records"])
            age = time.monotonic() - start
            record(output, "sample", elapsed_s=round(age, 3), **sample)
            drained = not sample["retired_directories"] and not sample["release_records"]
            if drained or age >= args.drain:
                break
            time.sleep(min(args.drain - age, 10))
        passed = bool(shared and peak and peak_records and not errors and drained)
    finally:
        resident.cleanup()
        if resident.audit():
            raise ValueError("resident sandbox cleanup incomplete")
        if golden:
            client.delete_template(prefix)
            client._request("DELETE", f"/v1/snapshots/{golden}")
    record(output, "result", shared_jobs=shared, failed_jobs=errors, drained=drained, passed=passed)
    return passed


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rounds", type=int, default=4)
    parser.add_argument("--concurrency", type=int, default=2)
    parser.add_argument("--drain", type=int, default=210)
    parser.add_argument("--image", default=os.getenv("BASE_IMAGE", IMAGE))
    args = parser.parse_args()
    if not args.context.startswith("kind-") or min(args.rounds, args.concurrency, args.drain) <= 0:
        parser.error("use a dedicated Kind context and positive workload parameters")
    with args.output.open("x", encoding="utf-8") as output:
        try:
            return 0 if run(args, output) else 1
        except Exception as exc:
            record(output, "aborted", error=failure(exc))
            return 1


if __name__ == "__main__":
    raise SystemExit(main())
