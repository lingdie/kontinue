"""Exercise real memory restores and measure retired files on a dedicated Kind cluster."""

import argparse
import json
import os
import secrets
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, TextIO

from bench import IMAGE, Workload, elapsed, marker_process, verify_marker
from kontinue import APIError, Client
from reporting import cluster_metadata, utc_now


def record(output: TextIO, event: str, **data: Any) -> None:
    output.write(json.dumps({"time": utc_now(), "event": event, **data}) + "\n")
    output.flush()
    os.fsync(output.fileno())


def failure(exc: BaseException) -> str:
    # Never archive responses, guest output, environment or signed URLs.
    return f"HTTP {exc.status}" if isinstance(exc, APIError) else type(exc).__name__


def inventory(workers: list[str]) -> dict[str, Any]:
    result = {}
    for node in workers:
        data = json.loads(
            subprocess.check_output(
                ["docker", "exec", node, "ktctl", "arena-usage"],
                stderr=subprocess.DEVNULL,
                timeout=15,
            )
        )
        result[node] = {key: data[key] for key in ("total", "groups", "busy", "skippedMounts")}
    return result


def missed_interval(interval: int, elapsed_s: float, wall_s: float) -> bool:
    """Detect missed load during system sleep even if the monotonic clock paused."""
    return max(elapsed_s, wall_s) > interval + 15 or abs(wall_s - elapsed_s) > 15


def exercise(work: Workload, hold: int) -> dict[str, Any]:
    row: dict[str, Any] = {}
    stage = "create"
    try:
        start = time.perf_counter()
        guest, initial = work.create()
        row["create_ms"] = elapsed(start)
        row["origin"] = initial.get("currentNodeId")
        stage = "process"
        probe, marker = marker_process(guest)
        stage = "suspend"
        start = time.perf_counter()
        guest.pause()
        row["suspend_ms"] = elapsed(start)
        time.sleep(hold)
        stage = "resume"
        start = time.perf_counter()
        guest.resume()
        row["resume_ms"] = elapsed(start)
        stage = "verify"
        verify_marker(guest, probe, marker)
        info = guest.get_info()
        if info["executionId"] != initial["executionId"] + 1:
            raise ValueError("unexpected execution generation")
        row["resumed"] = info.get("currentNodeId")
        row["verified_ms"] = elapsed(start)
        stage = "release"
        work.delete(guest.sandbox_id)
    except Exception as exc:
        row.update(failed_stage=stage, error=failure(exc))
    return row


def run(args: argparse.Namespace, output: TextIO) -> bool:
    cluster = cluster_metadata(args.context)
    nodes = [item["name"] for item in cluster["workers"]]
    if not nodes or any(
        not name.startswith(args.context.removeprefix("kind-") + "-worker") for name in nodes
    ):
        raise ValueError("expected local Kind workers")
    prefix = "retention-" + secrets.token_hex(6)
    client = Client(timeout=120, retries=0)
    template = "tpl-" + prefix
    record(
        output,
        "setup",
        cluster=cluster,
        seconds=args.seconds,
        interval=args.interval,
        suspended_seconds=args.hold,
        concurrency=args.concurrency,
        template=template,
        baseline=inventory(nodes),
    )
    errors = 0
    rounds = 0
    gaps = 0
    snapshot = ""
    try:
        info = client.create_template(
            template_id=template,
            name=template,
            base_image=args.image,
            warmup_script="echo ready",
            pin_in_l1_tmpfs=False,
        )
        snapshot = info["goldenSnapshotId"]
        if info["phase"] != "Ready" or not snapshot:
            raise ValueError("template did not become ready")
        record(output, "start", workers=inventory(nodes))
        start = time.monotonic()
        window_start_round = 0
        with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
            while True:
                tick, wall = time.monotonic(), time.time()
                if tick - start >= args.seconds:
                    break
                work = Workload(client, template, prefix)
                rows = list(
                    pool.map(exercise, [work] * args.concurrency, [args.hold] * args.concurrency)
                )
                errors += sum("error" in row for row in rows)
                rounds += 1
                details: dict[str, Any] = {}
                try:
                    work.cleanup()
                    if work.audit():
                        raise ValueError("sandbox still present after delete")
                except Exception as exc:
                    details["cleanup_error"] = failure(exc)
                    errors += 1
                try:
                    details["workers"] = inventory(nodes)
                except Exception as exc:
                    details["inventory_error"] = failure(exc)
                    errors += 1
                record(
                    output,
                    "round",
                    index=rounds,
                    elapsed_s=round(time.monotonic() - start, 3),
                    jobs=rows,
                    **details,
                )
                time.sleep(
                    max(0, min(tick + args.interval, start + args.seconds) - time.monotonic())
                )
                # A sleeping host must never turn a few samples into a 24-hour result.
                delta = time.monotonic() - tick
                wall_delta = time.time() - wall
                if missed_interval(args.interval, delta, wall_delta):
                    gaps += 1
                    record(output, "gap", seconds=round(wall_delta, 3), after_round=rounds)
                    window_start_round = rounds
                    start = time.monotonic()
        record(
            output,
            "end",
            duration_s=round(time.monotonic() - start, 3),
            continuous_rounds=rounds - window_start_round,
            rounds=rounds,
            gaps=gaps,
            errors=errors,
            workers=inventory(nodes),
        )
    finally:
        try:
            client.delete_template(template)
            if snapshot:
                client._request("DELETE", f"/v1/snapshots/{snapshot}")
        except Exception as exc:
            errors += 1
            record(output, "template_cleanup_error", error=failure(exc))
    baseline = time.monotonic()
    while True:
        current = inventory(nodes)
        drained = all(
            not s["busy"]
            and not s["skippedMounts"]
            and s["groups"].get("snapshots", {}).get("inodes", 0) <= 1
            and s["groups"].get("releaseRecords", {}).get("inodes", 0) == 0
            for s in current.values()
        )
        record(
            output,
            "drain",
            workers=current,
            drained=drained,
            elapsed_s=round(time.monotonic() - baseline, 3),
        )
        if drained or time.monotonic() - baseline >= args.drain:
            break
        time.sleep(15)
    record(output, "result", rounds=rounds, errors=errors, gaps=gaps, drained=drained)
    return errors == 0 and gaps == 0 and drained


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--seconds", type=int, default=86400)
    parser.add_argument("--interval", type=int, default=120)
    parser.add_argument(
        "--hold",
        type=int,
        default=45,
        help="seconds to keep each guest suspended across collection ticks",
    )
    parser.add_argument("--concurrency", type=int, default=2)
    parser.add_argument("--drain", type=int, default=360)
    parser.add_argument("--image", default=os.getenv("BASE_IMAGE", IMAGE))
    args = parser.parse_args()
    if (
        not args.context.startswith("kind-")
        or min(args.seconds, args.interval, args.concurrency) <= 0
        or not 0 <= args.hold < min(args.interval, 500)
        or args.drain < 0
    ):
        parser.error("use a dedicated Kind context and positive workload parameters")
    with args.output.open("x", encoding="utf-8") as output:
        try:
            return 0 if run(args, output) else 1
        except (Exception, KeyboardInterrupt) as exc:
            record(output, "aborted", error=failure(exc))
            return 1


if __name__ == "__main__":
    raise SystemExit(main())
